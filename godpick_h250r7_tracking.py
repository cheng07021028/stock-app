# -*- coding: utf-8 -*-
"""H250-R8 (R7 compatible): full archive backlog, bounded corroborated adjusted evidence.
Read-only archive evidence; exact-ID, metrics-only CAS. Raw and adjusted returns stay separate.
"""
from __future__ import annotations
from collections import Counter
from datetime import datetime, timedelta
from pathlib import Path
import copy, json, re, time, os, hashlib
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import timezone
from godpick_h250r2_nday import MARKETS
from godpick_h250r2_nday import (TZ, PERIODS, COLS, PROOF, text, number, positive,
    identity, base_price, load_calendar, months, compute, verified_value)
ROOT=Path(__file__).resolve().parent
VERSION='H250R7_HISTORY_TRACKING_V1'
TASKS=('recommend_list_performance','recommend_list_n_day','recommend_list_hits')
RAW_NOW='官方原價目前報酬%'
RAW_DATE='官方原價行情日期'
RAW_PRICE='官方原價收盤價'
RAW_PROOF='H250R7_原價即時證據'
NPROOF='H250R7_N日原價證據'
N_COLS=tuple('官方原價'+c for c in COLS)
HIT_PROOF='H250R7_觸價證據'
ADJ_VALUE='還原候選目前報酬%'
ADJ_PROOF='H250R8_還原候選證據'
ADJ_VERSION='H250R8_PROVIDER_ADJUSTED_ENDPOINTS_V1'
_ARCHIVE=None


def compact(v):return json.dumps(v,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)

def parse(v):
    try:
        x=json.loads(text(v));return x if isinstance(x,dict) else {}
    except (ValueError,TypeError):return {}

def valid_bar(r):
    # H190 row = date, open, high, low, close, ...
    try:
        o,h,l,c=[positive(v) for v in r[1:5]]
        return bool(all(v is not None for v in (o,h,l,c)) and l<=min(o,c)<=max(o,c)<=h)
    except (TypeError,ValueError):return False

class Archive:
    def __init__(self,cal,index,markets):
        self.cal=cal; self.latest=cal.days[-1] if cal.days else '';self.markets=markets
        self.bars={};self.rejected_bars={}
        for k,seq in index.items():
            counts=Counter(r[0] for r in seq)
            self.bars[k]={r[0]:(r[0],*(positive(v) for v in r[1:5])) for r in seq if counts[r[0]]==1 and valid_bar(r)}
            self.rejected_bars[k]=set(counts)-set(self.bars[k])
        self.quotes={k:{d:float(r[4]) for d,r in seq.items()} for k,seq in self.bars.items()}
    def base(self,r,ident):
        # No latest-price / update timestamp fallback for historical baseline.
        _,m,c,d=ident
        return base_price(r) or self.quotes.get((m,c),{}).get(d)
    def span(self,ident):
        _,m,c,d=ident
        if not self.latest:return None,'CALENDAR_GAP'
        if d not in self.cal.dayset:return None,self.cal.reason(d)
        if any(x not in self.cal.cal for x in months(d,self.latest)):return None,'CALENDAR_GAP'
        ds=[x for x in self.cal.days if d<x<=self.latest]
        if not ds:return [],'NOT_DUE'
        bars=self.bars.get((m,c),{})
        if any(x not in bars for x in [d,*ds]):return None,'QUOTE_PENDING'
        return [bars[x] for x in ds],'READY'


def load_archive(root=ROOT,now=None):
    """Share the verified H190 index within a Worker; detect any changed manifest."""
    global _ARCHIVE
    import godpick_h190_market_archive as ar
    root=Path(root).resolve();now=now or datetime.now(TZ);path=root/'data/h190'
    from godpick_h258_calendar import status
    calendar_state=status(path,now)
    if not calendar_state['ready']:raise ValueError(calendar_state['reason'])
    _,sig=ar._archive_manifest(path)
    cache_key=(str(root),now.date(),now.hour>=19,(now.hour,now.minute)>=(18,15),sig)
    if _ARCHIVE and _ARCHIVE[0]==cache_key and now>=_ARCHIVE[2].cal.now and time.monotonic()-_ARCHIVE[1]<1800:
        # Reuse immutable bars but never reuse the old retry clock.
        cached=copy.copy(_ARCHIVE[2]);cached.cal=copy.copy(cached.cal);cached.cal.now=now
        return cached
    cal,markets,index,errors=ar._index(path,asof=now)
    if errors:raise ValueError('H190_ARCHIVE_ERROR '+str(errors[:3]))
    c=load_calendar(root,now)
    if not c.days or {m:set(v) for m,v in cal.items()}!=c.cal:raise ValueError('H190_CALENDAR_PENDING')
    if ar._archive_manifest(path)[1]!=sig:raise ValueError('H190_ARCHIVE_CHANGED')
    a=Archive(c,index,markets);a.project_root=root;_ARCHIVE=(cache_key,time.monotonic(),a);return a


def current_delta(r,a,ident):
    from godpick_h258r19_market_scope import routed_archive, cross_transfer, TRANSFER
    a=routed_archive(a,ident)
    _,m,c,d=ident
    if d not in a.cal.dayset:return {},a.cal.reason(d),False
    if any(x not in a.cal.cal for x in months(d,a.latest)):return {},'CALENDAR_GAP',False
    q=a.quotes.get((m,c),{});base=a.base(r,ident);latest=q.get(a.latest)
    if not positive(base):return {},'BASE_PENDING',False
    if not positive(q.get(d)) or not positive(latest):return {},'QUOTE_PENDING',False
    # The adjusted candidate return belongs to Page08/v77. Verify its date and
    # evidence labels, do not relabel a raw-price return as an adjusted one.
    source=text(r.get('績效資料來源'));asof=text(r.get('績效行情日期'))[:10]
    existing=number(r.get('目前損益幅%'))
    reused=(asof==a.latest and existing is not None and text(r.get('績效更新狀態'))=='OK'
            and 'Yahoo adjusted OHLC' in source and positive(r.get('最新價')) is not None
            and abs(positive(r.get('最新價'))-latest)<=max(.011,latest*1e-5))
    value=round((latest/base-1)*100,2)
    proof=compact({'version':VERSION,'identity':ident,'base':base,'day':a.latest,'close':latest,'value':value,'basis':'H190_RAW_UNADJUSTED_PRICE_RETURN_NOT_NET',**({'market_route':TRANSFER} if cross_transfer(ident,a.latest) else {})})
    delta={RAW_NOW:value,RAW_DATE:a.latest,RAW_PRICE:latest,RAW_PROOF:proof}
    return ({k:v for k,v in delta.items() if r.get(k)!=v},'READY',reused)


def nday_delta(r,a,ident):
    from godpick_h258r19_market_scope import routed_archive, cross_transfer, TRANSFER
    a=routed_archive(a,ident)
    # Project the official-only metrics into R2's validated formula internally.
    # NEVER overwrite legacy adjusted returns or train AI with mixed price basis.
    src=dict(r)
    for raw,legacy in zip(N_COLS,COLS):src[legacy]=r.get(raw)
    src[PROOF]=r.get(NPROOF)
    mature=[n for n in PERIODS if a.cal.span(ident[3],n)]
    if not mature:return {},a.cal.reason(ident[3]),False
    if not a.base(r,ident):return {},'BASE_PENDING',False
    d,reason=compute(src,a.cal,a.quotes,force=True)
    out={raw:d[legacy] for raw,legacy in zip(N_COLS,COLS) if legacy in d}
    if PROOF in d:
        doc=parse(d[PROOF])
        if any(cross_transfer(ident,x['target']) for x in doc.get('periods',{}).values()):doc['market_route']=TRANSFER
        out[NPROOF]=compact(doc) if 'market_route' in doc else d[PROOF]
    elif cross_transfer(ident,a.latest):
        # A previously stored raw proof can be re-sealed only with all its
        # crossed sessions independently revalidated against the routed archive.
        from godpick_h250r2_nday import proof
        doc=proof(src,a.cal.now);q=a.quotes.get((ident[1],ident[2]),{})
        entries=[(n,x) for n,x in doc.get('periods',{}).items() if isinstance(x,dict) and isinstance(x.get('target'),str) and cross_transfer(ident,x['target'])]
        if entries and all(n.isdigit() and int(n) in PERIODS and (ds:=a.cal.span(ident[3],int(n))) and x['target']==ds[-1] and all(z in q for z in ds) and x.get('close')==q[ds[-1]] and verified_value(src,int(n),a.cal.now) is not None for n,x in entries):
            doc['market_route']=TRANSFER;out[NPROOF]=compact(doc)
    # All mature periods must have either previously verified or newly computed evidence.
    merged=dict(src,**d)
    q=a.quotes.get((ident[1],ident[2]),{})
    pending=any(verified_value(merged,n,a.cal.now) is None or any(x not in q for x in a.cal.span(ident[3],n)) for n in mature)
    calendar_gap=(a.cal.reason(ident[3])=='CALENDAR_GAP')
    if calendar_gap:reason='CALENDAR_GAP'
    elif pending:reason='QUOTE_PENDING'
    elif not mature:reason='NOT_DUE'
    else:reason='READY'
    return {k:v for k,v in out.items() if r.get(k)!=v},reason,pending or calendar_gap


_LEVEL_RE=re.compile(r'^\s*(?:約\s*)?(\d+(?:\.\d+)?)\s*(?:[-－—～~至]\s*(\d+(?:\.\d+)?))?\s*(?:元)?\s*$')
def level(r,keys):
    for key in keys:
        s=text(r.get(key)).replace(',','');m=_LEVEL_RE.fullmatch(s)
        if m:
            lo=positive(m[1]);hi=positive(m[2] or m[1]);
            if lo and hi:return min(lo,hi),max(lo,hi)
    return None


def hits_delta(r,a,ident):
    from godpick_h258r19_market_scope import routed_archive, cross_transfer, TRANSFER
    a=routed_archive(a,ident)
    bars,reason=a.span(ident)
    if not bars:return {},reason,False
    base=a.base(r,ident)
    if not positive(base):return {},'BASE_PENDING',False
    levels={
        '進場點命中':level(r,['預估進場點','股神進場區間','回測承接價','近端支撐','主要支撐','推薦價格','推薦日價格']),
        '突破價命中':level(r,['突破確認價_隔日','突破確認價','近端壓力']),
        '停損價觸發':level(r,['停損價_隔日','停損價','停損參考','失效價位']),
        '第一壓力命中':level(r,['第一壓力價','賣出目標1','近端壓力'])}
    out={}; dates={}
    for key,bound in levels.items():
        if bound is None:
            out[key]='未設定';out[key+'日期']='';dates[key]='';continue
        lo,hi=bound
        def hit(b):
            if key=='停損價觸發':return b[3]<=lo
            if key in ('突破價命中','第一壓力命中'):return b[2]>=hi
            return b[3]<=hi and b[2]>=lo
        d=next((b[0] for b in bars if hit(b)),'');dates[key]=d
        out[key]='是' if d else '否';out[key+'日期']=d
    for n,lab in ((1,'隔日'),(3,'3日'),(5,'5日'),(10,'10日')):
        if len(bars)>=n:
            out[lab+'最高漲幅%']=round((max(b[2] for b in bars[:n])/base-1)*100,2)
            out[lab+'最低回撤%']=round((min(b[3] for b in bars[:n])/base-1)*100,2)
    out['作戰追蹤狀態']=next((s for k,s in [('停損價觸發','已觸發停損'),('第一壓力命中','第一壓力命中'),('突破價命中','突破價命中'),('進場點命中','進場點命中')] if dates[k]),'追蹤中' if any(levels.values()) else '缺計畫價位')
    out['作戰追蹤資料源']='H190官方原價OHLC｜觸價非成交'
    same_day=bool(dates['進場點命中'] and dates['進場點命中']==dates['停損價觸發'])
    out['作戰命中摘要']='｜'.join(k+':'+out[k] for k in levels)+('｜同日進場/停損順序不明' if same_day else '')+'｜非實際成交'
    out[HIT_PROOF]=compact({'version':VERSION,'identity':ident,'base':base,'first':bars[0][0],'last':bars[-1][0],'sessions':len(bars),'levels':levels,'dates':dates,'basis':'H190_RAW_TOUCH_NOT_FILL','same_day_ambiguous':same_day,**({'market_route':TRANSFER} if cross_transfer(ident,a.latest) else {})})
    delta={k:v for k,v in out.items() if r.get(k)!=v}
    if delta:delta['作戰追蹤更新時間']=a.cal.now.isoformat(timespec='seconds')
    return delta,'READY' if any(levels.values()) else 'PLAN_PENDING',False


def build_plan(rows,a,kind,limit):
    stats=Counter();patch={};ids=Counter(text(r.get('record_id')) for r in rows)
    funcs={'recommend_list_performance':current_delta,'recommend_list_n_day':nday_delta,'recommend_list_hits':hits_delta}
    for r in rows:
        rid=text(r.get('record_id'));ident=identity(r,a.cal.now)
        if not ident or ids[rid]!=1:stats['IDENTITY_PENDING']+=1;continue
        delta,state,extra=funcs[kind](r,a,ident);stats[state]+=1
        if kind==TASKS[0]:
            if extra:stats['PAGE08_CURRENT_REUSED']+=1
            elif state=='READY':stats['ADJUSTED_PENDING']+=1
        if delta:
            if len(patch)<limit:patch[rid]=delta
            else:stats['DEFERRED']+=1
    return patch,dict(stats)



def archive_limit(cfg,kind):
    # R7's 300/6 row ceilings belonged to the old per-stock network updater.
    # Archive calculations are local and H241 already commits a full snapshot.
    # Explicit archive_max_rows has priority. Preserve non-default lower N-day
    # user caps, but migrate the historic 300-row default automatically.
    legacy=cfg.get('max_rows') if kind==TASKS[1] else None
    default=legacy if legacy is not None and 0<int(legacy)<300 else 5000
    return max(1,min(int(cfg.get('archive_max_rows',default) or default),5000))


def identity_reasons(r,now,ids):
    from datetime import date
    out=[];rid=text(r.get('record_id'));code=text(r.get('股票代號'));market=text(r.get('市場別'));raw=text(r.get('推薦日期'))
    if not rid:out.append('MISSING_RECORD_ID')
    elif ids[rid]!=1:out.append('DUPLICATE_RECORD_ID')
    if not re.fullmatch(r'\d{4,6}',code):out.append('INVALID_STOCK_CODE')
    if market not in MARKETS:out.append('UNKNOWN_MARKET')
    m=re.fullmatch(r'(\d{4})[-/](\d{1,2})[-/](\d{1,2})(?:[ T].*)?',raw)
    if not m:out.append('MISSING_OR_INVALID_RECOMMEND_DATE')
    else:
        try:
            d=date(*map(int,m.groups()))
            if not date(2000,1,1)<=d<=now.date():out.append('OUT_OF_RANGE_RECOMMEND_DATE')
        except ValueError:out.append('INVALID_RECOMMEND_DATE')
    return out or ['IDENTITY_CONTRACT_MISMATCH']


def gap_reason(a,ident,kind):
    from godpick_h258r19_market_scope import routed_archive, route_market
    a=routed_archive(a,ident)
    _,m,c,d=ident
    if d[:7] not in a.cal.cal:return 'MISSING_RECOMMEND_MONTH:'+d[:7]
    if d not in a.cal.dayset:return 'RECOMMEND_DATE_NOT_VERIFIED_SESSION'
    missing=next((x for x in months(d,a.latest) if x not in a.cal.cal),None)
    if missing:return 'MISSING_INTERVENING_MONTH:'+missing
    q=a.quotes.get((m,c),{});bars=a.bars.get((m,c),{})
    if d not in q:return 'MISSING_ANCHOR_QUOTE:'+m+':'+d[:7]
    if kind==TASKS[0]:ds=[a.latest]
    elif kind==TASKS[1]:
        ds=max((a.cal.span(d,n) or [] for n in PERIODS),key=len,default=[])
    else:ds=[x for x in a.cal.days if d<x<=a.latest]
    bad=next((x for x in ds if x not in bars),None)
    if bad:
        market=route_market(m,c,bad)
        return ('STOCK_QUOTE_MISSING:' if bad in a.markets.get(market,{}) else 'MARKET_PARTITION_MISSING:')+market+':'+bad[:7]
    return 'OTHER_EVIDENCE_GAP'


def _close_match(x,y):
    x=positive(x);y=positive(y)
    return x is not None and y is not None and abs(x-y)<=max(.011,y*1e-5)


def fetch_adjusted(m,c,start,end,timeout=6,*,host='query1.finance.yahoo.com'):
    """Market-specific Yahoo adjusted close; no raw-price fallback.
    Verify explicit symbol, explicit adjusted array and exact Taipei sessions.
    HTTP failure is a gap, never a performance observation.
    """
    import requests
    if m not in ('TWSE','TPEX') or not re.fullmatch(r'\d{4,6}',c):raise ValueError('BAD_SYMBOL')
    symbol=c+('.TW' if m=='TWSE' else '.TWO')
    begin=datetime.fromisoformat(start).replace(tzinfo=TZ)
    until=datetime.fromisoformat(end).replace(tzinfo=TZ)+timedelta(days=1)
    if host not in ('query1.finance.yahoo.com','query2.finance.yahoo.com'):raise ValueError('BAD_PROVIDER_HOST')
    response=requests.get('https://'+host+'/v8/finance/chart/'+symbol,
        params={'period1':int(begin.timestamp()),'period2':int(until.timestamp()),'interval':'1d','includeAdjustedClose':'true','events':'div,splits'},
        headers={'User-Agent':'Mozilla/5.0'},timeout=(3,timeout))
    if response.status_code!=200:raise ValueError('HTTP_'+str(response.status_code))
    if len(response.content)>4_000_000:raise ValueError('RESPONSE_TOO_LARGE')
    obj=response.json();chart=obj.get('chart',{});result=chart.get('result') or []
    if chart.get('error') or len(result)!=1:raise ValueError('CHART_UNAVAILABLE')
    x=result[0];meta=x.get('meta') or {}
    if meta.get('symbol')!=symbol or meta.get('currency')!='TWD':raise ValueError('SYMBOL_OR_CURRENCY_MISMATCH')
    i=x.get('indicators') or {};raw=(i.get('quote') or [{}])[0].get('close');adj=(i.get('adjclose') or [{}])[0].get('adjclose');ts=x.get('timestamp')
    if not all(isinstance(v,list) for v in (raw,adj,ts)) or not len(raw)==len(adj)==len(ts) or not ts:raise ValueError('EXPLICIT_ADJUSTED_ARRAY_MISSING')
    bars={};seen=set()
    for t,v,w in zip(ts,raw,adj):
        day=datetime.fromtimestamp(t,tz=timezone.utc).astimezone(TZ).date().isoformat()
        if not start<=day<=end:continue
        if day in seen:raise ValueError('DUPLICATE_PROVIDER_SESSION')
        seen.add(day)
        if positive(v) is not None and positive(w) is not None:bars[day]=(float(v),float(w))
    return {'symbol':symbol,'bars':bars,'sha256':hashlib.sha256(response.content).hexdigest()}


def adjusted_proof_valid(r,a,ident,*,asof=None):
    # An earlier proof remains historical evidence, not a current-day quote.
    day=asof or a.latest
    from godpick_h258r19_market_scope import cross_transfer
    if not isinstance(day,str) or day not in a.cal.dayset or day>a.latest:return False
    p=parse(r.get(ADJ_PROOF));_,m,c,d=ident;q=a.quotes.get((m,c),{});base=a.base(r,ident)
    from godpick_h258r27_evidence import NORMALIZED, scaled_valid
    if p.get('version')==NORMALIZED:return scaled_valid(r,a,ident,p,day)
    from godpick_h258r30_reconcile import VERSION as EVENT_SCALE, valid as event_valid
    if p.get('version')==EVENT_SCALE:return event_valid(r,a,ident,p,day)
    if cross_transfer(ident,day):return False
    try:
        if day<d or p.get('version')!=ADJ_VERSION or tuple(p['identity'])!=ident or p['day']!=day or p['base']!=base:return False
        if p['symbol']!=c+('.TW' if m=='TWSE' else '.TWO') or p['basis']!='PROVIDER_ADJUSTED_CANDIDATE_NOT_EXECUTED_OR_OFFICIAL_TOTAL_RETURN':return False
        if not re.fullmatch(r'[0-9a-f]{64}',p['source_sha256']):return False
        if not _close_match(p['raw_start'],q.get(d)) or not _close_match(p['raw_end'],q.get(day)):return False
        if not all(positive(p[k]) is not None for k in ('adj_start','adj_end','raw_start','base')):return False
        val=round((p['adj_end']/(base*p['adj_start']/p['raw_start'])-1)*100,2)
        return val==p['value']==number(r.get(ADJ_VALUE))
    except (KeyError,TypeError,ValueError,ZeroDivisionError,OverflowError):return False


def adjusted_delta(r,a,ident,provider):
    from godpick_h258r19_market_scope import cross_transfer
    if cross_transfer(ident,a.latest):return {},'CROSS_MARKET_ADJUSTMENT_REVIEW'
    _,m,c,d=ident;q=a.quotes.get((m,c),{});base=a.base(r,ident)
    try:
        if provider['symbol']!=c+('.TW' if m=='TWSE' else '.TWO') or not re.fullmatch(r'[0-9a-f]{64}',provider['sha256']):return {},'PROVIDER_IDENTITY_MISMATCH'
        x,y=provider['bars'][d],provider['bars'][a.latest]
        if not _close_match(x[0],q.get(d)) or not _close_match(y[0],q.get(a.latest)):return {},'OFFICIAL_RAW_MISMATCH'
        if not all(positive(v) is not None for v in (*x,*y,base)):return {},'INVALID_ADJUSTMENT'
        value=round((y[1]/(base*x[1]/x[0])-1)*100,2)
        proof=compact({'version':ADJ_VERSION,'identity':ident,'day':a.latest,'base':base,'symbol':provider['symbol'],'source_sha256':provider['sha256'],'raw_start':x[0],'adj_start':x[1],'raw_end':y[0],'adj_end':y[1],'value':value,'basis':'PROVIDER_ADJUSTED_CANDIDATE_NOT_EXECUTED_OR_OFFICIAL_TOTAL_RETURN'})
        return {ADJ_VALUE:value,ADJ_PROOF:proof},'ADJUSTED_CORROBORATED'
    except (KeyError,TypeError,ValueError,ZeroDivisionError,OverflowError):return {},'PROVIDER_ENDPOINT_MISSING'


def _build_extended_plan_r8(rows,a,kind,limit,cfg,fetch=None):
    """All-row local scan; optional bounded adjusted-source repair.
    One atomic save per task; no success from missing/corrupt provider data.
    """
    fetch=fetch or fetch_adjusted
    stats=Counter();gaps=Counter();changes={};ids=Counter(text(r.get('record_id')) for r in rows);groups={};pending=[]
    funcs={TASKS[0]:current_delta,TASKS[1]:nday_delta,TASKS[2]:hits_delta}
    for r in rows:
        rid=text(r.get('record_id'));ident=identity(r,a.cal.now)
        if not ident or ids[rid]!=1:
            stats['IDENTITY_PENDING']+=1;gaps.update(identity_reasons(r,a.cal.now,ids));continue
        delta,state,extra=funcs[kind](r,a,ident);stats[state]+=1
        if state in ('CALENDAR_GAP','QUOTE_PENDING'):gaps[gap_reason(a,ident,kind)]+=1
        if delta:changes[rid]=delta
        if kind==TASKS[0] and state=='READY':
            if adjusted_proof_valid(r,a,ident):stats['ADJUSTED_CORROBORATED']+=1
            elif extra:stats['PAGE08_CURRENT_REUSED']+=1
            else:
                pending.append((r,ident));groups.setdefault((ident[1],ident[2]),[]).append((r,ident))
    if kind==TASKS[0] and pending:
        # Bounded network repair; use run-specific rotating start, not a fixed
        # first-N list, so failed symbols do not permanently starve the rest.
        cap=max(0,min(int(cfg.get('adjusted_max_symbols',64)),128));keys=sorted(groups)
        seed=str(os.environ.get('GITHUB_RUN_ID') or a.cal.now.isoformat(timespec='minutes'))
        offset=int(hashlib.sha256(seed.encode()).hexdigest()[:12],16)%len(keys)
        chosen=(keys[offset:]+keys[:offset])[:cap];results={}
        if chosen:
            with ThreadPoolExecutor(max_workers=min(8,len(chosen))) as ex:
                futures={ex.submit(fetch,m,c,min(i[3] for _,i in groups[m,c]),a.latest):(m,c) for m,c in chosen}
                for f in as_completed(futures):
                    k=futures[f]
                    try:results[k]=f.result()
                    except Exception as exc:
                        results[k]=None
                        reason=str(exc) if isinstance(exc,ValueError) and re.fullmatch(r'[A-Z0-9_]{1,70}',str(exc)) else type(exc).__name__
                        gaps['ADJUSTED_FETCH_'+reason]+=1
        stats['ADJUSTED_SYMBOLS_ATTEMPTED']=len(chosen)
        for r,ident in pending:
            rid,m,c,_=ident;key=(m,c)
            if key not in results:stats['ADJUSTED_PROVIDER_DEFERRED']+=1;stats['ADJUSTED_PENDING']+=1;continue
            if results[key] is None:stats['ADJUSTED_PENDING']+=1;continue
            delta,state=adjusted_delta(r,a,ident,results[key]);stats[state]+=1
            if delta:changes.setdefault(rid,{}).update(delta)
            else:stats['ADJUSTED_PENDING']+=1
    patches=dict(list(changes.items())[:limit]);stats['DEFERRED']=len(changes)-len(patches)
    # Provider success is calculation only until H241 confirms the patch.
    return patches,dict(stats),dict(gaps)



def build_extended_plan(rows,a,kind,limit,cfg,fetch=None):
    # R9: preserve canonical ID/date/market; route only calculations to verified
    # official anchor/market. Keep all R8 proof and commit protections.
    from godpick_h250r9_evidence import resolve,MAP,encode
    projected=[];maps={};extra=Counter();gaps=Counter();ids=Counter(text(r.get('record_id')) for r in rows)
    for r in rows:
        rid=text(r.get('record_id'))
        if ids[rid]!=1 or not identity(r,a.cal.now):projected.append(r);continue
        effective,mapping,state=resolve(r,a)
        if state in ('AMBIGUOUS_OFFICIAL_MARKET','CLOSED_REFERENCE_PRICE_UNCORROBORATED','CLOSED_ANCHOR_QUOTE_PENDING','NOT_DUE'):
            extra['NOT_DUE' if state=='NOT_DUE' else 'QUOTE_PENDING']+=1
            if state!='NOT_DUE':gaps[state]+=1
            continue
        projected.append(effective)
        if mapping:
            maps[rid]=mapping
            if mapping['publication_closed']:extra['CLOSED_PUBLICATION_RESOLVED']+=1
            if mapping['original'][1]!=mapping['effective'][1]:extra['OFFICIAL_MARKET_RESOLVED']+=1
    patches,stats,g=_build_extended_plan_r8(projected,a,kind,limit,cfg,fetch)
    for rid,d in patches.items():
        if rid in maps:d[MAP]=encode(maps[rid])
    # If a previously mapped identity becomes canonical, a new verified patch
    # must explicitly retire the obsolete mapping. No authority identity changes.
    for r in rows:
        rid=text(r.get('record_id'))
        if rid in patches and rid not in maps and text(r.get(MAP)):patches[rid][MAP]=''
    extra.update(stats);gaps.update(g)
    return patches,dict(extra),dict(gaps)


def exact_commit(rows,patch,sig,h,p):
    if not patch:return None
    from godpick_h250r9_evidence import MAP
    from godpick_h250r10_recovery import FIELDS
    allowed={*FIELDS,MAP,RAW_NOW,RAW_DATE,RAW_PRICE,RAW_PROOF,NPROOF,*N_COLS,HIT_PROOF,ADJ_VALUE,ADJ_PROOF,'作戰追蹤狀態','作戰追蹤資料源','作戰命中摘要','作戰追蹤更新時間'}
    for name in ('進場點命中','突破價命中','停損價觸發','第一壓力命中'):
        allowed.update((name,name+'日期'))
    for lab in ('隔日','3日','5日','10日'):
        allowed.update((lab+'最高漲幅%',lab+'最低回撤%'))
    if any(not isinstance(d,dict) or not set(d)<=allowed for d in patch.values()):raise ValueError('R7_ILLEGAL_PATCH_FIELD')
    with p._RECORDS_LOCAL_LOCK,p._RECORDS_GITHUB_UPLOAD_LOCK:
        base,head,sha=h._base(sig)
        # Full record comparison in addition to CAS signature; never modify a different generation.
        if base!=rows:raise ValueError('H241_BASE_CHANGED')
        by={text(r.get('record_id')):r for r in base}
        if len(by)!=len(base) or not set(patch)<=set(by):raise ValueError('H241_ID_CHANGED')
        final=[dict(r,**patch[text(r.get('record_id'))]) if text(r.get('record_id')) in patch else r for r in base]
        return h._commit(base,head,sha,final,set(),'H250R10 history-only verified metrics and diagnostics' if any(set(d)&set(FIELDS) for d in patch.values()) else 'H250R9 history-only verified performance metrics')


# R15: bounded official gap recovery once per worker/session. No publication of
# recommendation identities, no mutation of existing H190 bars or references.
_R15_RECOVERY_DONE=set()
_R17_REVIEWS={}
def recover_live_gaps(rows,a,root,*,budget=4,extended=False,local_manual=False,kind=None,esb_endpoint=None):
    from godpick_h250r10_recovery import live_gap_items, GAP_FIELDS
    from tools.h250r10_gap_repair import recover,monthly_review
    key=(str(Path(root).resolve()),a.latest)
    if not local_manual:
        if key in _R15_RECOVERY_DONE:return a,{'status':'ALREADY_CHECKED','requests':0,'verified':0}
        _R15_RECOVERY_DONE.add(key)
    # Manual requests use the existing market/day/code/source observations,
    # not a process-wide cooldown. Unattempted targets remain eligible.
    try:
        items=live_gap_items(rows,a,kind=kind) if local_manual and kind else live_gap_items(rows,a)
        if not items:return a,{'status':'NO_QUOTE_GAPS','requests':0,'verified':0}
        prior={}
        if extended:
            for row in rows:
                for field in GAP_FIELDS:
                    for item in parse(row.get(field)).get('source_review',[]) or []:
                        if not isinstance(item,dict):continue
                        k=(item.get('market'),item.get('day'),item.get('code'))
                        v=prior.setdefault(k,{})
                        for prefix in ('daily','monthly','esb'):
                            if str(item.get(prefix+'_observed_at',''))>str(v.get(prefix+'_observed_at','')):
                                keys=(prefix+'_observed_at',prefix+'_status',prefix+'_activity',prefix+'_report_sha256')
                                for x in keys:v.pop(x,None)
                                v.update({x:item[x] for x in keys if x in item})
        kwargs={'prior_reviews':prior} if extended else {}
        if local_manual:kwargs['manual']=True
        result=recover(items,root,apply=True,durable=True,archive=a,budget=budget,max_seconds=120 if extended else 45,**kwargs)
        verified=sum(len(x.get('verified_codes',[])) for x in result['targets'])
        summary={'status':'RECHECKED','requests':result['requests'],'verified':verified,
                 'exact_gap_targets':len(items),'target_days':len(result['targets']),
                 'daily_cooled_quotes':sum(len(x.get('cooled_codes',[])) for x in result['targets']),
                 'daily_next_retry_epoch':min((x['next_retry_epoch'] for x in result['targets'] if x.get('next_retry_epoch')),default=0),'counts':dict(Counter(x['status'] for x in result['targets'])),
                 'scope_reviewed':len(result.get('scope_reviews',[])),
                 'source_reasons':dict(Counter(x.get('source_reason',x['status']) for x in result['targets'])),
                 'scope_reasons':dict(Counter(x.get('scope_status','UNKNOWN') for x in result.get('scope_reviews',[])))}
    except Exception as exc:
        return a,{'status':'SOURCE_PENDING','error_type':type(exc).__name__,'requests':0,'verified':0}
    # Reload even when requested rows were absent: a full daily report may
    # contain other new positive quotes. Do not swallow an archive integrity error.
    a=load_archive(root) if result['requests'] else a
    if extended:
        review={k:dict(market=k[0],day=k[1],code=k[2],**v) for k,v in prior.items()}
        for x in result.get('scope_reviews',[]):review.setdefault((x['market'],x['day'],x['code']),{}).update(x)
        for target in result['targets']:
            for c in target.get('codes',[]):
                m,d=target['market'],target['day']
                if d in a.bars.get((m,c),{}):continue
                k=(m,d,c)
                # Only real source requests renew cooldown. Deferred/cooldown
                # targets preserve the previous observation and its reason.
                if target['status'] not in ('COOLDOWN','BUDGET_DEFERRED','QUEUED','H190_PARTITION_MISSING'):
                    status=target.get('source_reason',target['status'])
                    if status=='TARGET_QUOTES_VERIFIED' and c not in target.get('verified_codes',[]):status='NO_TARGET_QUOTES_CONFIRMED'
                    review.setdefault(k,dict(market=m,day=d,code=c)).update(daily_status=status)
                    if target.get('observed_at'):review[k]['daily_observed_at']=target['observed_at']
                    for name in ('daily_activity','daily_report_sha256'):review[k].pop(name,None)
                    audit=target.get('daily_gap_audit') or {}
                    match=[x for x in audit.get('rows',[]) if x.get('code')==c]
                    if len(match)==1:review[k].update(daily_activity=match[0],daily_report_sha256=audit.get('report_sha256'))
        try:
            # Daily and monthly endpoints can share the same exchange limit.
            limited={t['market'] for t in result['targets'] if t.get('source_reason')=='HTTP_429'}
            monthly=monthly_review([i for i in items if i['market'] not in limited],a,budget=8,max_seconds=75,prior_reviews=prior,**({'manual':True} if local_manual else {}))
            summary['monthly_requests']=monthly['requests']
            summary['monthly_reviewed']=len(monthly['reviews'])
            summary['monthly_reasons']=dict(Counter(x.get('monthly_status','UNKNOWN') for x in monthly['reviews']))
            summary['monthly_remaining_groups']=monthly['remaining_groups']
            summary['monthly_cooldown_groups']=monthly.get('cooldown_groups',0)
            for field in ('target_groups','eligible_groups','next_retry_epoch'):summary['monthly_'+field]=monthly.get(field,0)
            for item in monthly['reviews']:
                k=(item['market'],item['day'],item['code'])
                v=review.setdefault(k,dict(market=k[0],day=k[1],code=k[2]))
                for name in ('monthly_activity','monthly_report_sha256'):v.pop(name,None)
                v.update(item)
        except Exception as exc:
            summary['monthly_error']=type(exc).__name__
        try:
            from godpick_h258r27_evidence import collect_esb
            esb,esb_stats=collect_esb(items,a,root,prior=prior,**({'manual':True, **({'endpoint_override':esb_endpoint} if esb_endpoint else {})} if local_manual else {}))
            for k,item in esb.items():review.setdefault(k,{}).update(item)
            summary.update(esb_stats)
        except Exception as exc:
            summary['esb_error']=type(exc).__name__
        _R17_REVIEWS[key]=review
    if not any(summary.get(k,0) for k in ('requests','monthly_requests','esb_requests')):
        summary['status']='SOURCE_DISCOVERY_ONLY' if summary.get('esb_discovery_requests') else 'NO_NETWORK_QUERY'
    return a,summary


def task(kind,cfg=None,*,root=ROOT,r10=False):
    """Return scheduler contract. No source list/snapshot writes, no Page07 rerun."""
    from godpick_auto_update_tasks import _report
    t=time.perf_counter();cfg=dict(cfg or {});title={TASKS[0]:'推薦後績效',TASKS[1]:'正式N日績效',TASKS[2]:'隔日命中追蹤'}[kind]
    local_manual = r10 and cfg.get('_h258r31_page_local') is True
    progress = cfg.get('_h258r31_progress') if local_manual else None
    last_phase=0
    def phase(n, label):
        nonlocal last_phase
        last_phase=n
        if callable(progress):
            try: progress(n, label)
            except Exception: pass
    try:
        phase(8, '讀取 GitHub 現行權威與完整分片')
        import godpick_h241_github_records as h
        import godpick_persistence_service as p
        gate=getattr(h,'write_gate',None)
        blocked=gate() if callable(gate) else ''
        if blocked:
            return _report(False,title+'｜'+blocked,details={'outcome':'REMOTE_PENDING','confirmed':0,'sync_messages':[blocked]},started=t)
        rows,msgs,_=h.ensure()
        if p.records_authority_verification_h240().get('status')!='VERIFIED' or not isinstance(rows,list) or not rows:
            safe='｜'.join(str(m)[:650] for m in msgs if 'H250R12' in str(m))
            diagnosis={}
            if cfg.get('h258r28_actions') and isinstance(rows,list) and all(isinstance(x,dict) for x in rows):
                from godpick_h258r28_actions import duplicate_review
                audit=duplicate_review(rows);diagnosis={k:audit[k] for k in ('duplicate_groups','affected_rows','proposed','manual_review')}
                if diagnosis['affected_rows']:safe+='｜H258R28 本機參考ID衝突組 '+str(diagnosis['duplicate_groups'])+'／涉及 '+str(diagnosis['affected_rows'])+'／人工核對 '+str(diagnosis['manual_review'])
            return _report(False,('R10 ' if r10 else 'R9 ')+title+'：08歷史權威未核實或無歷史；禁止回寫'+('｜'+safe if safe else ''),details={'outcome':'AUTHORITY_PENDING','sync_messages':msgs,'confirmed':0,'local_id_review':diagnosis},started=t)
        rows=copy.deepcopy(rows);sig=p.records_authority_signature()
        full_rows=rows
        period_stats={};period_details={}
        # Central workers use the same immutable period policy as Page10.
        # Explicit history/all repair remains available on Page10; never filter
        # the authority base used for CAS. Failure to read is not 'all'.
        central_period = r10 and not local_manual and cfg.get('_h259_central_period') is True
        if (local_manual and '_h259_scope' in cfg) or central_period:
            from godpick_h259_period import read_policy,split
            try:
                policy=read_policy(p)
                if local_manual and policy!=cfg.get('_h259_expected_policy'):raise ValueError('H259_POLICY_CHANGED')
                scope=('current' if policy is not None else 'all') if central_period else cfg['_h259_scope']
                rows,period_stats=split(full_rows,policy,scope)
            except Exception:
                return _report(False,title+'｜H259 週期設定未核實；禁止執行',details={'outcome':'AUTHORITY_PENDING','confirmed':0},started=t)
            period_details={'scope':scope,'start_date':policy['start_date'] if policy else '', 'counts':period_stats}
            if not rows:
                return _report(True,title+'｜H259 本範圍尚無推薦樣本；舊資料保留，非歷史已修復',details={'outcome':'NO_NEW_DUE','authority_count':len(full_rows),'confirmed':0,'diagnostics':{**period_stats,'WORK_VERIFIED':1},'period':period_details},started=t,warning=False)
        recovery=None
        public={};remote=None;before=None
        if local_manual and cfg.get('_h258r32_persist'):
            from godpick_h258r32_archive import Remote,restore,snapshot
            before=snapshot(root)
            try:
                remote=Remote(p.github_config())
                # Restore after calendar refresh so prior months can finalize.
            except Exception as exc:
                public['restore']={'status':'RESTORE_PENDING','error':type(exc).__name__}
                remote=None
        phase(25, '核對官方交易日與行情庫')
        if local_manual:
            from godpick_h258_calendar import refresh
            try:
                recovery=refresh(root, timeout=10, parallel_markets=True)
            except Exception as exc:
                recovery={'refresh':'SOURCE_PENDING','errors':{'refresh':type(exc).__name__}}
        if remote is not None:
            try:
                from godpick_h258r32_archive import snapshot
                pre_restore=snapshot(root)
                public['restore']=restore(root,remote)
                # Restored immutable receipts are already remote-confirmed;
                # do not consume publication budget re-uploading them.
                before.update({k:v for k,v in snapshot(root).items() if k not in pre_restore})
            except Exception as exc:
                public['restore']={'status':'RESTORE_PENDING','error':type(exc).__name__}
                remote=None
        try:
            a=load_archive(root)
        except ValueError as exc:
            reason=str(exc)
            if reason not in ('H190_CALENDAR_STALE','H190_CALENDAR_PENDING','H190_CALENDAR_MONTH_UNFINALIZED','H190_TODAY_CALENDAR_NOT_CONFIRMED') and not (reason.startswith('H190_ARCHIVE_ERROR') and 'past month not finalized' in reason):raise
            from godpick_h258_calendar import refresh
            try:
                recovery=refresh(root)
            except Exception as refresh_exc:
                # Do not hide source/preflight failure behind the legacy R10 message.
                recovery={'refresh':'SOURCE_PENDING','errors':{'refresh':type(refresh_exc).__name__}}
            try:
                a=load_archive(root)
            except ValueError as retry_exc:
                retry_reason=str(retry_exc)
                if retry_reason not in ('H190_CALENDAR_STALE','H190_CALENDAR_PENDING','H190_CALENDAR_MONTH_UNFINALIZED','H190_TODAY_CALENDAR_NOT_CONFIRMED') and not (retry_reason.startswith('H190_ARCHIVE_ERROR') and 'past month not finalized' in retry_reason and 'digest mismatch' not in retry_reason):raise
                return _report(False,title+'｜H258_CALENDAR_REFRESH_PENDING｜'+str(retry_exc)[:180]+'｜'+str(recovery.get('refresh',''))+'｜補證錯誤 '+str(recovery.get('errors',{}))[:240]+'；未確認不算成功',details={'outcome':'CALENDAR_PENDING','confirmed':0,'calendar_recovery':recovery},started=t)
        gap_recovery=None
        if r10 and (os.getenv('GITHUB_ACTIONS')=='true' or local_manual) and cfg.get('official_gap_preflight',True):
            phase(40, '依官方來源補證行情缺口（有時間與冷卻限制）')
            extended=cfg.get('h258r17_gap_review') is True
            gap_recovery_budget=max(1,min(int(cfg.get('official_gap_days',4)),12 if extended else 8))
            if extended:
                a,gap_recovery=recover_live_gaps(rows,a,root,budget=gap_recovery_budget,extended=True,**({'local_manual':True,'kind':kind, **({'esb_endpoint':cfg['_h258r36_esb_endpoint']} if cfg.get('_h258r36_esb_endpoint') else {})} if local_manual else {}))
                cfg['_h258r17_source_reviews']=_R17_REVIEWS.get((str(Path(root).resolve()),a.latest),{})
            else:
                a,gap_recovery=recover_live_gaps(rows,a,root,budget=gap_recovery_budget,**({'local_manual':True,'kind':kind, **({'esb_endpoint':cfg['_h258r36_esb_endpoint']} if cfg.get('_h258r36_esb_endpoint') else {})} if local_manual else {}))
        if r10 and kind==TASKS[0] and cfg.get('h258r28_actions'):
            phase(48, '核對除權息事件與官方原價')
            from godpick_h258r28_actions import collect
            cfg['_h258r28_index'],cfg['_h258r28_stats']=collect(rows,a,root,live=os.getenv('GITHUB_ACTIONS')=='true' or local_manual,budget=4 if local_manual else 12)
        if before is not None:
            from godpick_h258r32_archive import publish
            phase(53,'保存已核實的公開行情證據至 runtime-data')
            try:public['publish']=publish(root,remote,before)
            except Exception as exc:public['publish']={'status':'PUBLICATION_PENDING','error':type(exc).__name__}
        phase(60, '計算本項績效與逐筆證據；不重跑推薦')
        limit=archive_limit(cfg,kind)
        if r10:
            from godpick_h250r10_recovery import plan as plan_r10, FIELDS
            patches,stats,gaps=plan_r10(rows,a,kind,limit,cfg)
        else:
            patches,stats,gaps=build_extended_plan(rows,a,kind,limit,cfg)
        stats.update(period_stats)
        pending=sum(stats.get(k,0) for k in ('IDENTITY_PENDING','CALENDAR_GAP','QUOTE_PENDING','BASE_PENDING','PLAN_PENDING','ADJUSTED_PENDING','DEFERRED'))
        if public:
            stats['PUBLIC_EVIDENCE_PENDING']=sum(v.get('status')!='VERIFIED' for v in public.values())
            pending+=stats['PUBLIC_EVIDENCE_PENDING']
        phase(82, '核對權威版本、精確 ID 與 GitHub 永久保存')
        if period_details:
            if not set(patches)<=set(text(r.get('record_id')) for r in rows):raise ValueError('H259_SCOPE_PATCH_VIOLATION')
            if read_policy(p)!=policy:raise ValueError('H259_POLICY_CHANGED')
        report=exact_commit(full_rows,patches,sig,h,p)
        ok=not patches or bool(report and report.local_ok and report.github_ok and report.permanent_ok)
        confirmed=(stats.get('METRICS_PLANNED',0) if r10 else len(patches)) if ok else 0
        if r10:
            stats['DIAGNOSTICS_CONFIRMED']=stats.get('DIAGNOSTICS_PLANNED',0) if ok else 0
            stats['WRITE_CONFIRMED']=len(patches) if ok else 0
            stats['ADJUSTED_ATTEMPTS_CONFIRMED']=stats.get('ADJUSTED_ATTEMPTS_PLANNED',0) if ok else 0
            stats['WORK_VERIFIED']=int(ok)
        if kind==TASKS[0]:stats['ADJUSTED_NEW_CONFIRMED']=sum(ADJ_PROOF in d for d in patches.values()) if ok else 0
        outcome=('PARTIAL_SAVED' if pending else 'VERIFIED_SAVED') if ok and patches else 'NO_NEW_DUE' if ok and not pending else 'EVIDENCE_PENDING' if ok else 'REMOTE_PENDING'
        if ok and not pending and stats.get('R22_REVIEWED_NO_PRICE',0):outcome='REVIEWED_NO_PRICE'
        details={'outcome':outcome,'authority_count':len(full_rows),'latest_official_day':a.latest,'confirmed':confirmed,'diagnostics':stats,'gap_breakdown':gaps,'archive_limit':limit,'sync_messages':report.messages() if report else []}
        if public:details['public_evidence']=public
        if period_details:details['period']=period_details
        if r10:
            details.update(tracking_release='H258R17' if cfg.get('h258r17_gap_review') else 'H258R15',scope_release='H258R22' if cfg.get('h258r22_reprobe') else 'H258R19',execution_outcome='REMOTE_CONFIRMED' if ok and patches else 'NO_CHANGE' if ok else 'REMOTE_UNCONFIRMED', evidence_outcome='EVIDENCE_PENDING' if pending else 'REVIEWED_NO_PRICE' if stats.get('R22_REVIEWED_NO_PRICE',0) else 'ALL_DUE_VERIFIED', quality_gate_unchanged=True)
        msg=f'{"R10" if r10 else "R9"} {title}｜08權威 {len(rows)} 筆／官方至 {a.latest}／永久確認 {confirmed} 筆／'+('、'.join(f'{k} {v}' for k,v in stats.items()) or '無新資料')
        if r10 and ok and pending:
            # Keep evidence and permanent-write outcomes visible even in the
            # scheduler's bounded message. Complete detail remains in stats.
            blockers='、'.join(f'{k} {stats[k]}' for k in ('QUOTE_PENDING','BASE_PENDING','IDENTITY_PENDING','CALENDAR_GAP','PLAN_PENDING','ADJUSTED_PENDING','ADJUSTED_PROVIDER_DEFERRED','ADJUSTED_ATTEMPT_FAILED','DEFERRED') if stats.get(k))
            headline=f'R10 {title}｜08權威 {len(rows)} 筆／官方至 {a.latest}／永久確認 {confirmed} 筆／WORK_VERIFIED 1｜H258R7 運算已核實／證據待補：{blockers}'
            # Keep the actual missing-price category visible even in bounded
            # scheduled messages; a verified zero-activity day is not a price.
            for key in ('R19_DUAL_ZERO_NO_PRICE','R19_ZERO_ACTIVITY_REVIEW'):
                if stats.get(key):headline+='｜'+key+' '+str(stats[key])
            if stats.get('ADJUSTED_HISTORICAL_VERIFIED'):headline+='｜歷史還原已核實（非當日） '+str(stats['ADJUSTED_HISTORICAL_VERIFIED'])
            if gaps:headline+='｜主要缺口：'+'、'.join(f'{k} {v}' for k,v in sorted(gaps.items(),key=lambda kv:(-kv[1],kv[0]))[:4])
            msg=headline+'｜'+('、'.join(f'{k} {v}' for k,v in stats.items()))
        if r10:
            marker='｜H258R19｜H258R17' if cfg.get('h258r17_gap_review') else '｜H258R19｜H258R15'
            if cfg.get('h258r22_reprobe'):marker='｜H258R22'+marker
            if cfg.get('h258r27_evidence'):marker='｜H258R27'+marker
            if cfg.get('h258r28_actions'):marker='｜H258R28'+marker
            if cfg.get('h258r30_reconcile'):marker='｜H258R30'+marker
            if kind==TASKS[0]:marker+=f" 查詢上限 {stats.get('ADJUSTED_SYMBOL_CAP',0)}／實查 {stats.get('ADJUSTED_SYMBOLS_ATTEMPTED',0)}／待查股票 {stats.get('ADJUSTED_SYMBOLS_DEFERRED',0)}"
            if gap_recovery is not None:
                details['official_gap_recovery']=gap_recovery
                marker+=f"／興櫃查詢 {gap_recovery.get('esb_requests',0)}／興櫃獨立行情 {gap_recovery.get('esb_verified_targets',0)}／官方補證查詢 {gap_recovery.get('requests',0)}／核實行情 {gap_recovery.get('verified',0)}／個股月報查詢 {gap_recovery.get('monthly_requests',0)}／月報診斷 {gap_recovery.get('monthly_reviewed',0)}／市場範圍待核 {gap_recovery.get('scope_reviewed',0)}"
            if cfg.get('h258r22_reprobe'):marker+=f'／官方至 {a.latest}'
            msg=msg.replace('｜WORK_VERIFIED 1','｜WORK_VERIFIED 1'+marker,1) if '｜WORK_VERIFIED 1' in msg else msg+marker
        if not ok:
            msg+='｜遠端未確認，不計成功'
            if report:
                # The scheduler persists the message, not the transient details.
                diagnostic=getattr(report,'github_message','')
                if 'H250R12' in diagnostic: msg+='｜'+diagnostic[:650]
        elif not pending and stats.get('R22_REVIEWED_NO_PRICE',0):msg+='｜已核實歷史無價格，未計算報酬或命中；保留證據及原紀錄'
        elif not patches and not pending:msg+='｜無新到期工作，正常略過'
        elif pending:msg+='｜剩餘可寫 '+str(stats.get('DEFERRED',0))+' 筆；證據缺口仍保留，不冒充全數完成'
        if recovery is not None:
            details['calendar_recovery']=recovery
            msg+='｜H258 日曆重新核實；'+('行情仍有待證' if recovery.get('errors') else '官方查詢完成')
        if gaps:msg+='｜缺口明細：'+ '、'.join(f'{k} {v}' for k,v in sorted(gaps.items(),key=lambda kv:(-kv[1],kv[0]))[:4])
        if period_details:msg+=f"｜H259 範圍 {period_details['scope']}／本輪 {len(rows)}／全權威 {len(full_rows)}；範圍外保留"
        result=_report(ok,msg,details=details,changed_files=['godpick_records.json'] if ok and patches else [],started=t,warning=bool(ok and pending))
        # Continue only when a successful adjusted repair made measurable progress
        # and more symbols remain. Source failures alone do not trigger a loop.
        result['retry_pending']=bool(ok and (stats.get('DEFERRED',0) or
            (kind==TASKS[0] and (stats.get('ADJUSTED_SYMBOLS_ATTEMPTED',0)>0 if r10 else stats.get('ADJUSTED_NEW_CONFIRMED',0)>0) and stats.get('ADJUSTED_PROVIDER_DEFERRED',0)>0 and not stats.get('ADJUSTED_RATE_LIMITED',0))))
        return result
    except Exception as exc:
        return _report(False,'H258R2｜'+('R10 ' if r10 else 'R9 ')+title+'：'+type(exc).__name__+'｜'+str(exc)[:220]+'；未確認不算成功',details={'outcome':'EXECUTION_ERROR','failed_phase':last_phase,'error_type':type(exc).__name__,'confirmed':0},started=t)


def install_handlers(module):
    """Replace exactly three handlers in the existing central Worker process.
    No edits to the user's source files, scheduler settings or unrelated handlers.
    """
    mapping=module.TASK_HANDLERS
    if not all(callable(mapping.get(k)) for k in TASKS):raise RuntimeError('R7 central task contract mismatch')
    def bind(k):
        def call(cfg=None):
            opts=dict(cfg or {},h258r27_evidence=True,h258r28_actions=True,h258r30_reconcile=True,_h259_central_period=True)
            opts.setdefault('h258r17_gap_review',True)
            return task(k,opts,r10=True)
        call.__name__='h250r7_'+k
        return call
    mapping.update({k:bind(k) for k in TASKS})
