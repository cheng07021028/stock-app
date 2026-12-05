# -*- coding: utf-8 -*-
"""Positive corporate-action receipts and read-only duplicate identity review.
Never turn missing reports into 'no event', or reference prices into fills.
"""
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path
import hashlib, json, re, time, calendar
import godpick_h190_market_archive as ar

VERSION='H258R28_ACTION_RECEIPT_V1'
_WINDOW_ATTEMPTS={}
URLS={'TWSE':'https://www.twse.com.tw/rwd/zh/exRight/TWT49U',
      'TPEX':'https://www.tpex.org.tw/www/zh-tw/announce/market/ex/cal'}
# Published dated API route; retain old receipt provenance for re-verification.
TPEX_ACTION_API='https://www.tpex.org.tw/www/zh-tw/bulletin/exDailyQ'
ALIASES={'day':('資料日期','除權息日期','除權息交易日','日期'), 'code':('股票代號','證券代號','代號'),
         'before':('除權息前收盤價','除權息前收盤價格'), 'reference':('除權息參考價','除權息參考價格'),
         'kind':('權/息','權息','權息別','除權息別')}
# Corporate-action reports include separate securities (preferred shares, TDRs, funds).
# Do not broaden H190 quote identities or strip a suffix to match ordinary shares.
_ACTION_EXTRA_CODE=re.compile(r'(?:[1-9]\d{3}[A-W]|[1-9]\d{3}Z[1-9]|\d{6}|\d{5}[ST])\Z')

def action_code_valid(code):
    return bool(ar.CODE.fullmatch(code) or _ACTION_EXTRA_CODE.fullmatch(code))

DATE_RE=r'\d{2,4}年\d{1,2}月\d{1,2}日|\d{2,4}[/\-]\d{1,2}[/\-]\d{1,2}'

def parse_report(raw,market,start,end,now,*,source_url=None):
    if market not in URLS or not isinstance(raw,dict) or now.tzinfo is None:raise ValueError('ACTION_BAD_REQUEST')
    if ar._day(start)!=start or ar._day(end)!=end or start>end or start[:7]!=end[:7] or end>now.astimezone(ar.TZ).date().isoformat():raise ValueError('ACTION_RANGE_INVALID')
    if str(raw.get('stat','')).strip().lower() not in ('','ok'):raise ValueError('ACTION_SOURCE_PENDING')
    tables=raw.get('tables') or [raw]; candidates=[]
    for t in tables:
        if not isinstance(t,dict):continue
        fields=[ar._field(x) for x in t.get('fields',t.get('headers',[]))]
        indexes={k:[i for i,x in enumerate(fields) if x in v] for k,v in ALIASES.items()}
        if all(len(v)==1 for v in indexes.values()):candidates.append((t,{k:v[0] for k,v in indexes.items()}))
    if len(candidates)!=1:raise ValueError('ACTION_FIELDS_UNPROVEN')
    t,i=candidates[0]
    titles=' '.join(str(o.get(k,'')) for o in (raw,t) for k in ('title','subtitle'))
    titled=('除權除息' in titles and '計算結果' in titles) or re.search(r'除權息\s*計算結果',titles)
    # R41: actual exDailyQ API uses a blank title, explicit compact range and
    # a distinctive 21-column schema. Only allow this on that exact source.
    if not titled:
        signature=('除權息日期','代號','名稱','除權息前收盤價','除權息參考價','權值','息值','權值+息值','權/息','漲停價','跌停價','開始交易基準價','減除股利參考價','現金股利','每仟股無償配股','現金增資股數','現金增資認購價','公開承銷股數','員工認購股數','原股東認購股數','按持股比例仟股認購')
        if not (market=='TPEX' and source_url==TPEX_ACTION_API and not titles.strip() and str(raw.get('stat','')).lower()=='ok' and tuple(ar._field(x) for x in t.get('fields',[]))==signature):raise ValueError('ACTION_REPORT_IDENTITY_UNPROVEN')
        if raw.get('date')!=start.replace('-','')+'~'+end.replace('-',''):raise ValueError('ACTION_RANGE_UNPROVEN')
        if not isinstance(t.get('data'),list) or type(t.get('totalCount')) is not int or t['totalCount']!=len(t['data']):raise ValueError('ACTION_ROWS_MISSING')
    else:
        dates={ar._day(x) for x in re.findall(DATE_RE,titles)}
        if dates!={start,end}:raise ValueError('ACTION_RANGE_UNPROVEN')
    data=t.get('data');seen=set();out=[]
    if not isinstance(data,list):raise ValueError('ACTION_ROWS_MISSING')
    for row in data:
        if not isinstance(row,(list,tuple)) or len(row)<=max(i.values()):raise ValueError('ACTION_SHORT_ROW')
        d=ar._day(row[i['day']]);c=str(row[i['code']]).strip();kind=str(row[i['kind']]).strip()
        if not start<=d<=end:raise ValueError('ACTION_ROW_DATE_OUTSIDE_RANGE')
        if not action_code_valid(c):raise ValueError('ACTION_ROW_CODE_UNSUPPORTED')
        if (d,c) in seen:raise ValueError('ACTION_ROW_DUPLICATE_KEY')
        seen.add((d,c));p=ar._num(row[i['before']]);q=ar._num(row[i['reference']])
        # Unrecognized/non-numeric reports stay pending; don't infer a ratio.
        if p is None or q is None or p<=0 or q<=0 or kind not in ('權','息','權息','權、息','除權','除息','除權息'):continue
        out.append({'day':d,'code':c,'kind':kind,'before':p,'reference':q})
    if not out:raise ValueError('ACTION_NO_POSITIVE_EVENT')
    return sorted(out,key=lambda x:(x['day'],x['code']))

def receipt(raw,market,start,end,now,*,source_url=None):
    source_url=source_url or URLS[market]
    if source_url not in ({URLS[market],TPEX_ACTION_API} if market=='TPEX' else {URLS[market]}):raise ValueError('ACTION_SOURCE_INVALID')
    return ar._seal({'version':VERSION,'market':market,'start':start,'end':end,'source_url':source_url,
        'observed_at':now.isoformat(),'raw':raw,'events':parse_report(raw,market,start,end,now,source_url=source_url)})

def verify_receipt(path,now):
    path=Path(path);v=ar._read(path);obs=datetime.fromisoformat(v['observed_at']);m=v['market']
    if obs.tzinfo is None or obs>now or v.get('version')!=VERSION or v.get('source_url') not in ({URLS.get(m),TPEX_ACTION_API} if m=='TPEX' else {URLS.get(m)}):raise ValueError('ACTION_RECEIPT_INVALID')
    if v['events']!=parse_report(v['raw'],m,v['start'],v['end'],obs,source_url=v['source_url']):raise ValueError('ACTION_RECEIPT_INVALID')
    if path.name!=ar._seal(v)['sha256']+'.json.gz' or path.parent.name!=v['start'][:7] or path.parent.parent.name!=m:raise ValueError('ACTION_PATH_MISMATCH')
    return v

def collect(rows,a,root,*,http=None,budget=12,live=False):
    """Bounded market/month report fetch. Read-only unless running in worker.
    Positive evidence only; missing/empty/changed reports do not prove absence.
    """
    from godpick_h250r2_nday import identity, months
    from godpick_h250r9_evidence import resolve
    from godpick_h250r7_tracking import adjusted_proof_valid
    from godpick_h258r19_market_scope import cross_transfer
    now=a.cal.now; wanted=set(); priority=Counter(); index=defaultdict(dict); stats=Counter(); ids=Counter(str(x.get('record_id') or '').strip() for x in rows)
    for row in rows:
        rid=str(row.get('record_id') or '').strip()
        if not rid or ids[rid]!=1:continue
        eff,_,state=resolve(row,a);ident=identity(eff,now)
        if not ident or state in ('AMBIGUOUS_OFFICIAL_MARKET','CLOSED_REFERENCE_PRICE_UNCORROBORATED','CLOSED_ANCHOR_QUOTE_PENDING','NOT_DUE') or adjusted_proof_valid(eff,a,ident):continue
        _,m,c,d=ident
        if m not in URLS or d>=a.latest or cross_transfer(ident,a.latest):continue
        windows={(m,month) for month in months(d,a.latest)}
        wanted.update(windows)
        # Prefer windows that can explain existing raw-price conflicts when
        # they are equally fresh. Preserve oldest-first rotation of attempts.
        from godpick_h250r10_recovery import prior_attempt
        previous=prior_attempt(row,ident,now)
        if previous and previous[1] in ('OFFICIAL_RAW_MISMATCH','ACTION_RECEIPT_UNVERIFIED'):
            priority.update(windows)
    deadline=time.monotonic()+65
    # A window that failed must not starve untried windows on the next click.
    def window_key(m,month):return (str(Path(root).resolve()),m,month,a.latest if month==a.latest[:7] else '')
    ordered=sorted(wanted,key=lambda x:(_WINDOW_ATTEMPTS.get(window_key(*x),('',0))[0],-priority[x],x[1],x[0]))
    limited=set()
    for m,month in ordered:
        start=month+'-01';y,mo=map(int,month.split('-'));end=min(a.latest,f'{month}-{calendar.monthrange(y,mo)[1]:02d}')
        base=Path(root)/'data/h190/actions_r28'/m/month;docs=[]
        for path in sorted(base.glob('*.json.gz')):
            try:docs.append(verify_receipt(path,now))
            except (OSError,ValueError,TypeError,KeyError):stats['ACTION_INVALID_RECEIPT']+=1
        # Successful receipts cache historical windows; no negative caching.
        covered=any(v['start']==start and v['end']==end for v in docs)
        stamp,wait=_WINDOW_ATTEMPTS.get(window_key(m,month),('',0))
        cooled=bool(stamp and (now-datetime.fromisoformat(stamp)).total_seconds()<wait)
        if not covered and cooled:stats['ACTION_WINDOWS_COOLDOWN']+=1
        if not covered and live and not cooled and m not in limited and stats['ACTION_REPORT_REQUESTS']<max(0,min(16,int(budget))) and time.monotonic()<deadline:
            stats['ACTION_REPORT_REQUESTS']+=1
            if priority[m,month]:stats['ACTION_CONFLICT_WINDOWS_QUERIED']+=1
            try:
                if http is None:
                    import requests
                    http=requests.Session()
                params={'startDate':start.replace('-',''),'endDate':end.replace('-',''),'response':'json'} if m=='TWSE' else {'startDate':start.replace('-','/'),'endDate':end.replace('-','/'),'response':'json'}
                source=TPEX_ACTION_API if m=='TPEX' else URLS[m]
                v=receipt(ar._get(http,source,params,8),m,start,end,now,source_url=source);path=base/(v['sha256']+'.json.gz')
                if not path.exists():ar._write(path,v)
                docs.append(verify_receipt(path,now));covered=True;stats['ACTION_REPORTS_VERIFIED']+=1
            except Exception as exc:
                stats['ACTION_SOURCE_PENDING']+=1
                reason=str(exc).replace('HTTP ','HTTP_')
                reason=reason if re.fullmatch(r'(?:ACTION_[A-Z_]+|HTTP_[0-9]{3})',reason) else type(exc).__name__.upper()
                if re.fullmatch(r'[A-Z0-9_]{1,70}',reason):
                    stats['ACTION_ERROR_'+reason]+=1
                    stats['ACTION_WINDOW_'+m+'_'+month.replace('-','_')+'_'+reason]+=1
                _WINDOW_ATTEMPTS[window_key(m,month)]=(now.isoformat(),21600 if reason=='HTTP_429' else 3600)
                if reason=='HTTP_429':limited.add(m)
        if not covered:stats['ACTION_WINDOWS_PENDING']+=1
        for v in docs:
            sha=ar._seal(v)['sha256']
            for event in v['events']:
                k=(m,event['code']);event_key=(event['day'],event['kind'],event['before'],event['reference']);index[k].setdefault(event_key,set()).add(sha)
    stats['ACTION_WINDOWS_REQUESTED']=len(wanted);stats['ACTION_EVENTS_INDEXED']=sum(len(v) for v in index.values())
    return index,dict(stats)

def review(a,ident,index):
    """Corroborate known official event with previous trading close. No return promotion."""
    from godpick_h250r7_tracking import _close_match
    from godpick_h258r19_market_scope import cross_transfer
    _,m,c,d=ident
    if cross_transfer(ident,a.latest):return {'status':'ACTION_CROSS_MARKET_REVIEW','events':[]}
    days=a.cal.days; q=a.quotes.get((m,c),{}); by=defaultdict(list)
    for (day,kind,before,ref),digests in index.get((m,c),{}).items():
        if d<day<=a.latest:by[day].append((kind,before,ref,digests))
    events=[]
    for day,values in sorted(by.items()):
        if len(values)!=1:events.append({'day':day,'status':'ACTION_REPORT_CONFLICT'});continue
        kind,before,ref,shas=values[0];i=days.index(day) if day in a.cal.dayset else 0
        prev=days[i-1] if i else '';p=q.get(prev);cur=q.get(day)
        ok=bool(i and p and cur and _close_match(before,p) and all(x in a.markets.get(k,{}) for x in (day,prev) for k in ('TWSE','TPEX')) and not any(x in a.quotes.get(('TPEX' if m=='TWSE' else 'TWSE',c),{}) for x in (day,prev)))
        events.append({'day':day,'kind':kind,'before':before,'reference':ref,'prior_day':prev,'prior_official_close':p,
            'event_official_close':cur,'reference_ratio':round(ref/before,10),'receipts':sorted(shas),'status':'ACTION_EVENT_CORROBORATED' if ok else 'ACTION_ANCHOR_PENDING'})
    return {'status':'ACTION_EVENT_CORROBORATED' if events and all(x['status']=='ACTION_EVENT_CORROBORATED' for x in events) else 'ACTION_REVIEW_PENDING',
            'events':events,'basis':'POSITIVE_REFERENCE_EVENT_ONLY_NOT_COMPLETE_COVERAGE_OR_TOTAL_RETURN'}

def _review_digest(value):
    # Legacy snapshots contain JSON NaN. Hash their exact parsed representation;
    # do not normalize missing data into invented values. This is not authority hash.
    return hashlib.sha256(json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=True).encode()).hexdigest()

def duplicate_review(rows):
    """Preserve every row. Propose deterministic IDs only for explicit distinct dates/code/mode.
    No repair is applied: external references/tombstones require separate approved migration.
    """
    ids=defaultdict(list);used=set();key_count=Counter();items=[]
    def key(row):
        c=str(row.get('股票代號') or '').strip();d=str(row.get('推薦日期') or '').strip();mode=str(row.get('推薦模式') or '').strip()
        try:valid=ar.CODE.fullmatch(c) and date.fromisoformat(d).isoformat()==d and mode and mode.lower() not in ('nan','none','null')
        except ValueError:valid=False
        return (c,d,mode) if valid else None
    for i,row in enumerate(rows):
        rid=str(row.get('record_id') or '').strip();ids[rid].append(i);used.add(rid);k=key(row)
        if k:key_count[k]+=1
    for rid,positions in ids.items():
        if rid and len(positions)==1:continue
        for i in positions:
            row=rows[i];k=key(row);digest=_review_digest(row);candidate=''
            if k and key_count[k]==1:
                candidate=hashlib.sha256(ar._bytes(['R28',rid,digest])).hexdigest()[:32]
                if candidate in used:candidate=''
                else:used.add(candidate)
            items.append({'row_index':i,'original_id':rid,'row_sha256':digest,'code':str(row.get('股票代號') or ''),'date':str(row.get('推薦日期') or ''),'proposed_id':candidate,'status':'REVIEW_PROPOSED' if candidate else 'IDENTITY_MANUAL_REVIEW'})
    return {'version':'H258R28_ID_REVIEW_V1','source_sha256':_review_digest(rows),'rows':len(rows),
            'duplicate_groups':sum(bool(k) and len(v)>1 for k,v in ids.items()),'affected_rows':len(items),'proposed':sum(bool(x['proposed_id']) for x in items),
            'manual_review':sum(not x['proposed_id'] for x in items),'items':items,'applied':False}
