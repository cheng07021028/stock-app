# -*- coding: utf-8 -*-
"""R25 current official roster collection and identity reconciliation.
Current roster is not a historical universe; never edits master/quotes/authority.
"""
from collections import Counter
from datetime import datetime, date
from pathlib import Path
import hashlib, json, re, unicodedata
import godpick_h190_market_archive as ar
import godpick_h194_performance as perf

VERSION='H259-R25'
ROOT=Path(__file__).resolve().parent
ATTEMPTS=Path('data/h214/roster/_r25_attempts')
LIMIT=8_000_000 # legacy R25 cap; retained to identify old size failures
SIZE_RETRIES=Path('data/h214/roster/_r26_size_retries')
R26='H259-R26'
TPEX_DELIST_QUERY='https://www.tpex.org.tw/zh-tw/mainboard/listed/delisted.html'


def decode_roster(raw,market,now):
    from godpick_h214_universe import parse_roster,ROSTER_DOWNLOAD_LIMIT
    if market not in ROSTER_DOWNLOAD_LIMIT or not isinstance(raw,bytes) or not raw or len(raw)>ROSTER_DOWNLOAD_LIMIT[market]:raise ValueError('roster response size')
    valid=[];errors=[]
    for enc in ('utf-8-sig','cp950'):
        try:
            html=raw.decode(enc,errors='strict')
            rows=parse_roster(html,market,now)
            valid.append((html,rows,enc))
        except (UnicodeError,ValueError,ImportError) as exc:
            errors.append(enc+': '+str(exc)[:140])
    if not valid:raise ValueError('roster decode/schema pending: '+'; '.join(errors))
    if any(x[1]!=valid[0][1] for x in valid[1:]):raise ValueError('ambiguous roster encoding')
    return valid[0]


def _download(http,url,limit=LIMIT):
    with http.get(url,timeout=(5,15),stream=True,allow_redirects=False) as res:
        if res.status_code!=200:raise ValueError('roster HTTP '+str(res.status_code))
        data=bytearray()
        for chunk in res.iter_content(65536):
            data.extend(chunk)
            if len(data)>limit:raise ValueError('roster response too large')
        return bytes(data)


def _read_receipt(root,market,day,now,relative):
    from godpick_h214_universe import URLS
    p=Path(root)/relative/market/(day+'.json.gz')
    if not p.exists():return None
    v=ar._read(p);obs=perf.stamp(v['observed_at'])
    if v.get('version')!=VERSION or v.get('market')!=market or v.get('source')!=URLS[market] or v.get('attempt_day')!=day or obs>now or obs.date().isoformat()<day:
        raise ValueError('roster receipt provenance/time mismatch')
    if v.get('status') not in ('SAVED','PENDING'):raise ValueError('roster receipt invalid status')
    return v


def _old_size_failure(market,v):
    return bool(market=='TWSE' and v and v.get('status')=='PENDING' and v.get('reason')=='ValueError: roster response too large' and not v.get('r26_download_limit_bytes'))


def _receipt(root,market,day,now):
    first=_read_receipt(root,market,day,now,ATTEMPTS)
    retry=_read_receipt(root,market,day,now,SIZE_RETRIES)
    if retry is not None:
        if not _old_size_failure(market,first) or retry.get('r26_retry_of')!=first.get('observed_at') or retry.get('r26_version')!=R26 or perf.stamp(retry['observed_at'])<perf.stamp(first['observed_at']):
            raise ValueError('R26 retry receipt provenance mismatch')
        return retry
    return first


def collect(root=ROOT,now=None,http=None):
    """One attempt per market/day in sequential invocations; one R26 retry only for a legacy TWSE size rejection. Preserve prior good snapshots.
    No new data is accepted merely because an HTTP request succeeded.
    """
    import requests
    from godpick_h214_universe import URLS, REL, VERSION as H214, ROSTER_DOWNLOAD_LIMIT, read_roster_snapshot, write_roster_snapshot
    root=Path(root);live=now is None;now=perf.stamp(now or datetime.now(ar.TZ));day=now.date().isoformat();http=http or requests.Session();out={}
    for market,url in URLS.items():
        stamp=perf.stamp(datetime.now(ar.TZ)) if live else now
        try:old=_receipt(root,market,day,stamp)
        except (OSError,ValueError,KeyError,TypeError) as exc:
            out[market]={'status':'ARCHIVE_REVIEW_REQUIRED','reason':str(exc)[:200],'requests':0};continue
        retry=_old_size_failure(market,old)
        if old is not None and not retry:
            out[market]={**old,'status':'DAILY_ATTEMPT_ALREADY_SAVED','prior_status':old['status'],'requests':0};continue
        raw=None;rec={'version':VERSION,'market':market,'source':url,'attempt_day':day,'status':'PENDING','count':None,'encoding':None,'raw_sha256':None,'reason':None,'r26_version':R26,'r26_download_limit_bytes':ROSTER_DOWNLOAD_LIMIT[market]}
        if retry:rec['r26_retry_of']=old['observed_at']
        try:
            raw=_download(http,url,ROSTER_DOWNLOAD_LIMIT[market]);rec['raw_sha256']=hashlib.sha256(raw).hexdigest()
            obs=perf.stamp(datetime.now(ar.TZ)) if live else now
            html,rows,enc=decode_roster(raw,market,obs)
            p=root/REL/market/(obs.strftime('%Y%m%dT%H%M%S%f')+'.json.gz')
            # Preserve the H214 schema for existing readers and downstream tools.
            body={'version':H214,'market':market,'source':url,'observed_at':obs.isoformat(),'raw':html,'rows':rows}
            if p.exists():
                if read_roster_snapshot(p,market)!=body:raise ValueError('immutable roster snapshot conflict')
            else:write_roster_snapshot(p,body)
            rec.update(status='SAVED',count=len(rows),encoding=enc,snapshot=p.relative_to(root).as_posix())
        except Exception as exc:rec['reason']=type(exc).__name__+': '+str(exc)[:300]
        rec['observed_at']=(perf.stamp(datetime.now(ar.TZ)) if live else now).isoformat()
        # A concurrent invocation may have published a receipt; fail closed rather
        # than overwrite it. Existing immutable snapshots remain independently valid.
        p=root/(SIZE_RETRIES if retry else ATTEMPTS)/market/(day+'.json.gz')
        try:perf.immutable(p,rec)
        except ValueError:out[market]={'status':'ARCHIVE_REVIEW_REQUIRED','reason':'attempt receipt already exists or failed verification','requests':1};continue
        out[market]={**rec,'requests':1}
    return out


def _name(value):return re.sub(r'\s+','',unicodedata.normalize('NFKC',str(value or '')))


def _name_review(left,right):
    a,b=_name(left),_name(right)
    if not a or not b:return 'NAME_MISSING_REVIEW'
    if a==b:return 'EXACT_NORMALIZED_NAME'
    x,y=a.rstrip('*'),b.rstrip('*')
    if x==y:return 'NAME_MARKER_REVIEW'
    if min(len(x),len(y))>=2 and (x.startswith(y) or y.startswith(x)):return 'NAME_PREFIX_REVIEW'
    return 'NAME_DIVERGENCE_REVIEW'


def _day(x):
    try:return isinstance(x,str) and date.fromisoformat(x).isoformat()==x
    except ValueError:return False


def build(root,gap,session,events,now):
    """Compare the complete master against verified current rosters. Only an
    independent raw short-history review cohort, never formal exclusion.
    """
    from godpick_h214_universe import load_rosters,URLS
    from godpick_h191_opportunity_engine import master_map,read_json
    root=Path(root);now=perf.stamp(now);master=master_map(read_json(root/'stock_master_cache.json',[]));rosters,errors=load_rosters(root,now)
    sessions=gap.get('expected_sessions',[]);calendar_ok=(isinstance(sessions,list) and len(sessions)==60 and all(_day(d) for d in sessions) and sessions==sorted(set(sessions)) and sessions[-1]<=now.date().isoformat())
    meta={};duplicates=set()
    for r in gap.get('stock_gaps',[]):
        k=r.get('市場'),r.get('股票代號')
        if k in meta:duplicates.add(k)
        meta[k]=r
    reviews=[];summaries={};manual=[];health={}
    for m in URLS:
        try:health[m]=_receipt(root,m,now.date().isoformat(),now)
        except (OSError,ValueError,KeyError,TypeError) as exc:health[m]={'status':'ARCHIVE_REVIEW_REQUIRED','reason':str(exc)[:200]}
        current=rosters.get(m);other='TPEX' if m=='TWSE' else 'TWSE';opposite=rosters.get(other);counts=Counter();short=[];name_reviews=Counter()
        current_codes={c for c,r in master.items() if r['市場']==m};raw_coverage=gap.get('coverage',{}).get(m,{})
        for c in sorted(current_codes):
            r=master[c];name=_name(r['股票名稱']);same=(current or {}).get(c);opp=(opposite or {}).get(c);listing=same.get('listing_day') if same else None
            if current is None:status='CURRENT_ROSTER_UNAVAILABLE'
            elif same and (not name or _name(same.get('name'))!=name):status='CURRENT_CODE_NAME_CONFLICT'
            elif same and opp:status='DUAL_MARKET_CODE_REVIEW'
            elif same:status='CURRENT_IDENTITY_MATCH'
            elif opp and name and _name(opp.get('name'))==name:status='OTHER_MARKET_IDENTITY_REVIEW'
            elif opp:status='OTHER_MARKET_CODE_NAME_CONFLICT'
            elif opposite is None:status='ABSENT_CURRENT_OTHER_MARKET_PENDING'
            else:status='ABSENT_BOTH_ROSTERS_EVENT_PENDING'
            counts[status]+=1
            name_review=_name_review(r['股票名稱'],same.get('name')) if same else None
            if status=='CURRENT_CODE_NAME_CONFLICT':name_reviews[name_review]+=1
            g=meta.get((m,c),{});ds=g.get('缺日期','');missing=ds.split('、') if isinstance(ds,str) and ds else []
            # Only a complete raw post-listing window and exact matching current
            # identity qualifies for a short-history diagnostic, never a signal.
            ready=session.get('markets',{}).get(m,{}).get('status')=='DIAGNOSTIC_READY'
            valid_prefix=(calendar_ok and ready and (m,c) not in duplicates and status=='CURRENT_IDENTITY_MATCH' and opposite is not None and _day(listing) and listing in sessions[1:] and missing==[d for d in sessions if d<listing] and g.get('缺日數')==len(missing) and g.get('有效日數')==60-len(missing))
            if valid_prefix:short.append(c)
            if status!='CURRENT_IDENTITY_MATCH' or valid_prefix:
                reviews.append({'market':m,'code':c,'name':r['股票名稱'],'status':status,'listing_day':listing,'official_name':same.get('name') if same else None,'official_isin':same.get('isin') if same else None,'other_market':other if opp else None,'other_market_name':opp.get('name') if opp else None,'other_market_listing_day':opp.get('listing_day') if opp else None,'other_market_isin':opp.get('isin') if opp else None,'short_history_raw_review':valid_prefix,'formal_exclusion':False,'r26_name_review':name_review})
            if m=='TPEX' and current is not None and same is None:manual.append({'code':c,'name':r['股票名稱'],'source_url':TPEX_DELIST_QUERY,'status':'OFFICIAL_NOTICE_QUERY_REQUIRED','formal_exclusion':False})
        extra=sorted(set(current or {})-current_codes) if current is not None else None
        summaries[m]={'status':'DIAGNOSTIC_READY' if current is not None else 'ROSTER_PENDING','master_count':len(current_codes),'official_roster_count':len(current) if current is not None else None,'identity_counts':dict(counts),'r26_name_review_counts':dict(name_reviews),'official_only_codes':extra,'raw_short_history_review_count':len(short),'raw_short_history_review_codes':short,'official_coverage_unchanged':raw_coverage,'excluded_from_formal_universe':0}
    return {'version':VERSION,'r26_version':R26,'asof':now.isoformat(),'status':'REVIEW_ONLY','scope':'CURRENT_ROSTER_IDENTITY_NOT_HISTORICAL_MEMBERSHIP','markets':summaries,'roster_errors':errors,'latest_attempts':health,'identity_reviews':reviews,'tpex_delist_manual_review':manual,'formal_acceptance_changed':False,'trade_authority_changed':False,'research_signals_generated':False}


if __name__=='__main__':
    print(json.dumps({'version':VERSION,'r26_version':R26,'markets':collect()},ensure_ascii=False))
