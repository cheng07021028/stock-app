# -*- coding: utf-8 -*-
"""R23 official event evidence. Diagnostic only: no quote/denominator/trade edits.
Absence from a report is NOT proof of active trading or of no suspension.
The halt feed may describe intraday events; never synthesize a daily bar.
"""
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
import csv, hashlib, io, re
import godpick_h190_market_archive as ar
import godpick_h194_performance as perf
VERSION='H259-R23'
REL=Path('data/h212/r23_events')
ROOT=Path(__file__).resolve().parent
# Published resource URLs, not guessed API paths. Government datasets 11677,
# 48665 and 11543 respectively. TPEx delisting query remains manual/pending.
SOURCES={
 'TWSE_HALT':('TWSE','HALT','https://www.twse.com.tw/exchangeReport/TWTAWU?response=open_data'),
 'TPEX_HALT':('TPEX','HALT','https://www.tpex.org.tw/web/stock/aftertrading/spendi/sprc_result.php?l=zh-tw&o=data'),
 'TWSE_DELIST':('TWSE','DELIST','https://www.twse.com.tw/company/suspendListingCsvAndHtml?type=open_data'),
}
TPEX_DELIST_QUERY='https://www.tpex.org.tw/zh-tw/mainboard/listed/delisted.html'
LIMIT=2_000_000
CODE=re.compile(r'[1-9][0-9]{3}\Z')

def _norm(s):
    return re.sub(r'[\s\u3000\ufeff]+','',str(s or '')).strip()

def _day(s):
    return ar._day(_norm(s))

def parse_csv(text,source):
    """Only explicitly named headers. No guessing positional columns/date range."""
    if source not in SOURCES or not isinstance(text,str) or not text.strip() or len(text.encode('utf-8'))>LIMIT:raise ValueError('invalid source text')
    market,kind,_=SOURCES[source]
    if re.search(r'<(?:!DOCTYPE|html|script|body)\b',text,re.I):raise ValueError('HTML response is not CSV')
    data=list(csv.reader(io.StringIO(text),strict=True));headers=[]
    wanted={'code':('證券代號','股票代號') if kind=='HALT' else ('上市編號','公司代號','股票代號','證券代號'), 'name':('證券名稱','股票名稱') if kind=='HALT' else ('公司名稱','證券名稱','股票名稱'), 'start':('暫停交易日期','暫停交易日') if kind=='HALT' else ('終止上市日期','終止上市日')}
    if kind=='HALT':wanted.update({'end':('恢復交易日期','恢復交易日'),'start_time':('暫停交易時間',),'end_time':('恢復交易時間',)})
    for i,row in enumerate(data):
        f=[_norm(x) for x in row];indexes={k:[j for j,x in enumerate(f) if x in a] for k,a in wanted.items()}
        if all(len(v)==1 for v in indexes.values()):headers.append((i,{k:v[0] for k,v in indexes.items()}))
    if len(headers)!=1:raise ValueError('missing or ambiguous official CSV headers')
    i,idx=headers[0];out=[];seen=set();split_events=defaultdict(set)
    split_layout=source=='TPEX_HALT' and ('資料日期' in [_norm(x) for x in data[i]] or any(len(x)>max(idx.values()) and CODE.fullmatch(_norm(x[idx['code']])) and not _norm(x[idx['start']]) and _norm(x[idx['end']]) for x in data[i+1:]))
    for row in data[i+1:]:
        if not any(_norm(x) for x in row):continue
        if len(row)<=max(idx.values()):
            # A nonempty short footer is not data. A truncated security row is an error.
            if any(CODE.fullmatch(_norm(x)) for x in row):raise ValueError('truncated security record')
            continue
        c=_norm(row[idx['code']])
        if not CODE.fullmatch(c):continue
        name=row[idx['name']].strip()
        if not name:raise ValueError('missing security name')
        # TPEx publishes separate halt and resume rows (same security/name).
        # Keep combined rows compatible with R23. Never infer a missing date.
        if split_layout:
            a,b=_norm(row[idx['start']]),_norm(row[idx['end']])
            blank=('','--','---','-','尚未恢復','未恢復','N/A')
            if a in blank:
                if b in blank:raise ValueError('event has neither date')
                split_events[c,name].add(('resume',_day(b),row[idx['end_time']].strip()))
                continue
            if b in blank:
                split_events[c,name].add(('halt',_day(a),row[idx['start_time']].strip()))
                continue
        start=_day(row[idx['start']]);end=None
        if kind=='HALT':
            raw_end=_norm(row[idx['end']])
            if raw_end not in ('','--','---','-','尚未恢復','未恢復','N/A'):end=_day(raw_end)
            if end and end<start:raise ValueError('reversed event dates')
        rec={'market':market,'code':c,'name':name,'kind':kind,'start_day':start,'end_day':end,'start_time':row[idx['start_time']].strip() if kind=='HALT' else None,'end_time':row[idx['end_time']].strip() if kind=='HALT' else None}
        k=tuple(rec.values())
        if k not in seen:out.append(rec);seen.add(k)
    # Pair only an unambiguous chronological halt/resume sequence for the
    # same identity. Ambiguous rows cannot establish a suspension interval.
    for (c,name),items in sorted(split_events.items()):
        if any(r['code']==c for r in out):raise ValueError('mixed split and combined event encoding for security')
        pending=None
        for typ,day,clock in sorted(items,key=lambda x:(x[1],_event_clock(x[2]),0 if x[0]=='halt' else 1)):
            if typ=='halt':
                if pending:raise ValueError('overlapping halt notices')
                pending=(day,clock)
            else:
                if pending is None:raise ValueError('unmatched resume notice')
                if (day,_event_clock(clock))<=(pending[0],_event_clock(pending[1])):raise ValueError('nonpositive halt interval')
                out.append(dict(market=market,code=c,name=name,kind=kind,start_day=pending[0],end_day=day,start_time=pending[1],end_time=clock));pending=None
        if pending:
            out.append(dict(market=market,code=c,name=name,kind=kind,start_day=pending[0],end_day=None,start_time=pending[1],end_time=''))
    return out

def _event_clock(value):
    v=_norm(value).replace(':','')
    if re.fullmatch(r'\d{4}',v):v+='00'
    if not re.fullmatch(r'\d{6}',v) or int(v[:2])>23 or int(v[2:4])>59 or int(v[4:])>59:raise ValueError('invalid split event clock')
    return v

def _download(http,url):
    # bounded response, no redirects to an unverified host; do not use request date as event date
    with http.get(url,timeout=(5,12),stream=True,allow_redirects=False) as res:
        if res.status_code!=200:raise ValueError('HTTP '+str(res.status_code))
        data=bytearray()
        for chunk in res.iter_content(65536):
            data.extend(chunk)
            if len(data)>LIMIT:raise ValueError('source response too large')
        for enc in ('utf-8-sig','cp950'):
            try:return bytes(data).decode(enc)
            except UnicodeError:pass
        raise ValueError('unrecognized source encoding')

def collect(root=ROOT,now=None,http=None):
    """At most one attempt/source/Taipei day, independent 3-call event budget.
    Persist even an error. No repeated automatic requests on the same day.
    """
    import requests
    root=Path(root);live=now is None;now=perf.stamp(now or datetime.now(ar.TZ));http=http or requests.Session();out={};calls=0
    for key,(market,kind,url) in SOURCES.items():
        path=root/REL/key/(now.date().isoformat()+'.json.gz')
        if path.exists():
            try:
                v=read_snapshot(path,key,now if not live else perf.stamp(datetime.now(ar.TZ)));out[key]={'status':'DAILY_ATTEMPT_ALREADY_SAVED','prior_status':v['status'],'observed_at':v['observed_at']}
            except (OSError,ValueError,TypeError,KeyError) as e:out[key]={'status':'ARCHIVE_REVIEW_REQUIRED','reason':str(e)[:180]}
            continue
        calls+=1;raw=None;rows=[];reason=None
        try:raw=_download(http,url);rows=parse_csv(raw,key);status='PARSED_NOTICE_ROWS' if rows else 'PARSED_EMPTY_NOT_COVERAGE_PROOF'
        except Exception as e:status='SOURCE_OR_SCHEMA_PENDING';reason=str(e)[:180]
        obs=perf.stamp(datetime.now(ar.TZ)) if live else now
        # Path is keyed by attempt date; midnight rollover is explicitly recorded.
        v={'version':VERSION,'source_key':key,'source_url':url,'market':market,'kind':kind,'attempt_day':now.date().isoformat(),'observed_at':obs.isoformat(),'status':status,'reason':reason,'raw':raw,'raw_sha256':hashlib.sha256(raw.encode()).hexdigest() if raw is not None else None,'rows':rows}
        perf.immutable(path,v);out[key]={'status':status,'row_count':len(rows),'reason':reason,'observed_at':obs.isoformat()}
    return {'version':VERSION,'requests':calls,'sources':out,'scope':'NOTICE_EVIDENCE_ONLY','formal_acceptance_changed':False}

def read_snapshot(path,key,now):
    v=ar._read(path);market,kind,url=SOURCES[key];obs=perf.stamp(v['observed_at'])
    if v['version']!=VERSION or v['source_key']!=key or v['market']!=market or v['kind']!=kind or v['source_url']!=url or path.name!=v['attempt_day']+'.json.gz' or obs>now or obs.date().isoformat()<v['attempt_day']:raise ValueError('event snapshot provenance/time mismatch')
    raw=v.get('raw');digest=hashlib.sha256(raw.encode()).hexdigest() if isinstance(raw,str) else None
    if digest!=v.get('raw_sha256'):raise ValueError('event raw digest mismatch')
    if v['status'] in ('PARSED_NOTICE_ROWS','PARSED_EMPTY_NOT_COVERAGE_PROOF'):
        rows=parse_csv(raw,key)
        if rows!=v['rows'] or bool(rows)!=(v['status']=='PARSED_NOTICE_ROWS'):raise ValueError('event rows mismatch')
    elif v['status']!='SOURCE_OR_SCHEMA_PENDING' or v['rows']:raise ValueError('event snapshot status invalid')
    return v

def load(root,now):
    """Use latest successful dated report per source, disclose subsequent errors.
    Never use a later observation in a past analysis. No claims of feed completeness.
    """
    now=perf.stamp(now);root=Path(root);health={};events=defaultdict(list)
    for key in SOURCES:
        errors=[];latest=None;selected=None
        for p in sorted((root/REL/key).glob('*.json.gz'),reverse=True):
            if p.name[:10]>now.date().isoformat():continue
            try:v=read_snapshot(p,key,now)
            except (OSError,ValueError,KeyError,TypeError) as e:errors.append({'file':p.name,'reason':str(e)[:160]});continue
            if latest is None:latest=v
            if v['status'] not in ('PARSED_NOTICE_ROWS','PARSED_EMPTY_NOT_COVERAGE_PROOF'):
                if key!='TPEX_HALT' or not isinstance(v.get('raw'),str):continue
                try: recovered=parse_csv(v['raw'],key)
                except (ValueError,TypeError,csv.Error):continue
                if not recovered:continue
                selected={**v,'rows':recovered,'r24_reparsed_original':True};break
            selected=v;break
        health[key]={'latest_status':latest['status'] if latest else 'NO_VERIFIED_SNAPSHOT','latest_reason':latest.get('reason') if latest else None,'selected_observed_at':selected['observed_at'] if selected else None,'selected_rows':len(selected['rows']) if selected else None,'older_evidence_retained':bool(selected and latest and selected['observed_at']!=latest['observed_at']),'r24_reparsed_original':bool(selected and selected.get('r24_reparsed_original')),'errors':errors,'coverage':'UNKNOWN_NOT_A_COMPLETE_HISTORICAL_STATUS_LEDGER'}
        if selected:
            for row in selected['rows']:
                if row['start_day']<=now.date().isoformat():events[row['market'],row['code']].append({**row,'source_key':key,'source_url':selected['source_url'],'observed_at':selected['observed_at'],'raw_sha256':selected['raw_sha256']})
    health['TPEX_DELIST']={'latest_status':'MANUAL_OFFICIAL_QUERY_PENDING','source_url':TPEX_DELIST_QUERY,'coverage':'UNKNOWN'}
    return events,health

def build(root,gap,scope,now):
    now=perf.stamp(now);events,health=load(root,now);out=[];seen=set();counts={m:Counter() for m in ('TWSE','TPEX')};stocks={m:defaultdict(list) for m in counts}
    # Exact code and market matches only. Master name and report name are preserved
    # for review: a code may be reused. Do not conclude present eligibility.
    master={(r.get('市場'),r.get('股票代號')):r for r in gap.get('stock_gaps',[])}
    for row in scope.get('rows',[]):
        m,c,d=row.get('market'),row.get('code'),row.get('day');k=(m,c,d)
        if m not in counts or not isinstance(c,str) or not CODE.fullmatch(c) or k in seen:continue
        try:
            if _day(d)!=d or d>now.date().isoformat():continue
        except (ValueError,TypeError):continue
        seen.add(k);meta=master.get((m,c),{});matches=[]
        for e in events.get((m,c),[]):
            # A delisting event only links an exact effective day or later. Later
            # relisting/code reuse is never ruled out by this diagnostic.
            if e['kind']=='DELIST' and e['start_day']<=d:kind='DELIST_EVENT_ON_OR_BEFORE_GAP_REVIEW'
            elif e['kind']=='HALT' and e['start_day']==d:kind='HALT_NOTICE_START_DAY_REVIEW'
            elif e['kind']=='HALT' and e['end_day'] and e['start_day']<d<e['end_day']:kind='HALT_NOTICE_INTERIOR_DAY_REVIEW'
            elif e['kind']=='HALT' and e['end_day']==d:kind='HALT_NOTICE_RESUME_DAY_REVIEW'
            else:continue
            matches.append({**e,'match_kind':kind})
        if matches:status='OFFICIAL_EVENT_LINKED_REVIEW'
        elif row.get('pre_listing_review_only'):status='CURRENT_ROSTER_PRE_LISTING_REVIEW'
        elif row.get('roster_status')=='ABSENT_CURRENT_ROSTER_NOT_DELIST_PROOF':status='ROSTER_ABSENT_EVENT_PENDING'
        elif row.get('status')=='DUAL_REPORT_ZERO_ACTIVITY_ONLY':status='DUAL_REPORT_ZERO_NOT_HALT_PROOF'
        elif row.get('status')=='POSITIVE_OR_SCOPE_CONFLICT_REVIEW':status='POTENTIAL_PRICE_OR_SCOPE_CONFLICT'
        else:status='EVENT_NOT_ESTABLISHED'
        counts[m][status]+=1;stocks[m][c].append(status)
        if matches or status in ('CURRENT_ROSTER_PRE_LISTING_REVIEW','ROSTER_ABSENT_EVENT_PENDING'):
            out.append({'market':m,'code':c,'name':meta.get('股票名稱'),'day':d,'status':status,'matches':matches,'listing_day':meta.get('名冊上市日'),'roster_status':row.get('roster_status'),'gap_scope':row.get('status')})
    result={}
    for m in counts:
        official=scope.get('markets',{}).get(m,{})
        sc=Counter('HAS_EVENT_LINKED_GAP' if 'OFFICIAL_EVENT_LINKED_REVIEW' in a else 'HAS_ROSTER_REVIEW_GAP' if any(x in ('CURRENT_ROSTER_PRE_LISTING_REVIEW','ROSTER_ABSENT_EVENT_PENDING') for x in a) else 'EVENT_NOT_ESTABLISHED_FOR_STOCK' for a in stocks[m].values())
        result[m]={'official_coverage_unchanged':official.get('official_coverage_unchanged',{}),'original_universe':official.get('original_universe'),'technical_research_valid':official.get('technical_research_valid'),'missing_stock_days':sum(counts[m].values()),'event_review_counts':dict(counts[m]),'stock_review_counts':dict(sc),'excluded_from_formal_universe':0}
    return {'version':VERSION,'asof':now.isoformat(),'scope':'POSITIVE_NOTICE_LINKAGE_ONLY_NOT_FULL_SESSION_ELIGIBILITY','sources':health,'markets':result,'linked_and_roster_rows':out,'formal_acceptance_changed':False,'trade_authority_changed':False}

if __name__=='__main__':
    import argparse,json
    p=argparse.ArgumentParser();p.add_argument('--root',type=Path,default=ROOT);a=p.parse_args();print(json.dumps(collect(a.root),ensure_ascii=False));
