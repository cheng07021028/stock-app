# -*- coding: utf-8 -*-
"""H258: official calendar observation receipts and bounded tracking preflight.
No synthetic sessions, recommendation writes, or guessed weekday holidays.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from datetime import datetime, timedelta, time as clock
from pathlib import Path
import threading
import re
import time
import godpick_h190_market_archive as ar

VERSION='V191-H258-CALENDAR-RECEIPT'
_LOCK=threading.RLock()
_ATTEMPTS={}
COOLDOWN=20*60

def cutoff(now):
    now=now.astimezone(ar.TZ)
    return now.date() if now.time()>=clock(18,15) else now.date()-timedelta(days=1)

def _time(v):
    t=datetime.fromisoformat(v)
    if t.tzinfo is None:raise ValueError('calendar observation timezone missing')
    return t.astimezone(ar.TZ)

def record(root,payload):
    """Only called on successfully parsed official responses. Bind to exact saved calendar."""
    p=ar._verify(payload);root=Path(root);m=p['month'];obs=_time(p['observed_at'])
    ar.save_calendar(root,payload)
    saved=ar._read(root/'calendar'/(m+'.json'))
    if saved['days']!=p['days'] or _time(saved['observed_at'])>obs:
        raise ValueError('calendar observation conflicts with saved archive')
    path=root/'calendar_checks'/(m+'.json')
    try:
        prior=ar._read(path)
        old=_time(prior['observed_at'])
        # One receipt per cutoff, except when the underlying calendar changes.
        if prior['calendar_sha256']==ar._seal(saved)['sha256'] and (old>=obs or cutoff(old)==cutoff(obs)):
            return False
    except (OSError,ValueError,KeyError,TypeError):pass
    ar._write(path,ar._seal({'version':VERSION,'month':m,'source_url':ar.CAL_URL,
        'observed_at':obs.isoformat(),'calendar_sha256':ar._seal(saved)['sha256'],'days':p['days']}))
    ar._invalidate(root)
    return True

def status(root,now):
    """Read-only cutoff validation. No weekday absence certified as a holiday."""
    now=now.astimezone(ar.TZ);root=Path(root);target=cutoff(now);m=previous_session(target).isoformat()[:7]
    out={'cutoff':target.isoformat(),'month':m,'latest':'','observed_at':'','reason':'H190_CALENDAR_PENDING','ready':False}
    try:
        v=ar._read(root/'calendar'/(m+'.json'));obs=_time(v['observed_at']);days=v['days']
        if v['version']!=ar.VERSION or v['month']!=m or v['source_url']!=ar.CAL_URL or obs>now or not days or len(days)!=len(set(days)) or any(ar._day(d)!=d or d[:7]!=m or d>obs.date().isoformat() for d in days):return out
        # If today belongs to a new month, the cutoff month must be finalized.
        expected=previous_session(target)
        holiday_span=has_announced_closure(expected,target)
        if m<now.date().isoformat()[:7] and obs.date().isoformat()[:7]<=m:
            return {**out,'reason':'H190_CALENDAR_MONTH_UNFINALIZED'}
        try:
            r=ar._read(root/'calendar_checks'/(m+'.json'));t=_time(r['observed_at'])
            if r['version']==VERSION and r['month']==m and r['source_url']==ar.CAL_URL and r['calendar_sha256']==ar._seal(v)['sha256'] and r['days']==days and obs<=t<=now:obs=t
        except (OSError,ValueError,KeyError,TypeError):pass
        latest=max((d for d in days if d<=target.isoformat()),default='')
        out.update(latest=latest,observed_at=obs.isoformat())
        if cutoff(obs)<(expected if holiday_span else target):return {**out,'reason':'H190_CALENDAR_STALE'}
        if not latest:return out
        if latest!=expected.isoformat():return {**out,'reason':'H190_TODAY_CALENDAR_NOT_CONFIRMED'}
        if any(is_announced_closed(d) for d in days):return {**out,'reason':'H190_CALENDAR_CLOSURE_CONFLICT'}
        if holiday_span:out['closure_basis']='H260R23_PUBLISHED_CLOSURE'
        return {**out,'ready':True,'reason':'VERIFIED'}
    except (OSError,ValueError,KeyError,TypeError):return out

def latest_quote_status(root, now):
    """Verify both local immutable partitions, not merely file existence."""
    state=status(root,now); markets={}
    for market in ar.URLS:
        if not state['ready']:
            markets[market]={'status':'CALENDAR_PENDING','rows':None}
            continue
        try:
            rows=ar.quote_rows(root,market,state['latest'],now)
            if not rows:raise ValueError('empty or future observation')
            markets[market]={'status':'VERIFIED','rows':len(rows)}
        except FileNotFoundError:
            markets[market]={'status':'QUOTE_MISSING','rows':None}
        except Exception as exc:
            markets[market]={'status':'QUOTE_INVALID_OR_PENDING','rows':None,'error_type':type(exc).__name__}
    return {**state,'markets':markets,'paired_ready':state['ready'] and all(v['status']=='VERIFIED' for v in markets.values())}


def _source_error(exc):
    # Only expose safe HTTP status or exception class, never arbitrary response bodies.
    match=re.fullmatch(r'HTTP ([1-5][0-9]{2})',str(exc))
    return 'HTTP_'+match.group(1) if match else type(exc).__name__


def refresh(project,*,http=None,now=None,timeout=10,parallel_markets=False):
    """One bounded recovery attempt per process/cutoff per 20 minutes.
    Refresh only the required month and its unfinished immediate predecessor.
    Collect missing latest official quotes independently; never replace existing bars.
    """
    live=now is None;now=(now or datetime.now(ar.TZ)).astimezone(ar.TZ)
    root=Path(project)/'data/h190';target=cutoff(now);m=previous_session(target).isoformat()[:7]
    with _LOCK:
        key=(str(root.resolve()),target.isoformat());tick=time.monotonic()
        if tick-_ATTEMPTS.get(key,-1e20)<COOLDOWN:return {**latest_quote_status(root,now),'refresh':'COOLDOWN','requests':0,'errors':{}}
        _ATTEMPTS.clear();_ATTEMPTS[key]=tick
        own_http = http is None
        if own_http:
            import requests as _requests
            http=_requests.Session()
        wanted=[m];prev=(now.date().replace(day=1)-timedelta(days=1)).isoformat()[:7]
        p=root/'calendar'/(prev+'.json')
        if prev!=m and p.exists():
            try:
                if _time(ar._read(p)['observed_at']).date().isoformat()[:7]<=prev:wanted.insert(0,prev)
            except (OSError,ValueError,KeyError,TypeError):pass
        requests=0;errors={}
        def stamp():
            t=datetime.now(ar.TZ) if live else now
            if cutoff(t)!=target:raise ValueError('calendar refresh window changed')
            return t
        for month in wanted:
            try:
                requests+=1;raw=ar._get(http,ar.CAL_URL,{'date':month.replace('-','')+'01','response':'json'},timeout)
                record(root,ar.parse_calendar(raw,month,observed_at=stamp().isoformat()))
            except Exception as ex:errors['calendar:'+month]=_source_error(ex)
        state=status(root,stamp())
        if state['ready'] and not errors:
            day=state['latest']
            def fetch_market(market,url):
                attempted=0;client=http
                try:
                    path=root/'daily'/market/(day+'.json.gz')
                    if path.exists():
                        if not ar.quote_rows(root,market,day,stamp()):raise ValueError('empty or future observation')
                        return market,attempted,None
                    # Each parallel request uses its own Session in production.
                    if parallel_markets and own_http:client=_requests.Session()
                    attempted=1
                    params={'date':day.replace('-',''),'type':'ALLBUT0999','response':'json'} if market=='TWSE' else {'date':day.replace('-','/'),'type':'EW','response':'json'}
                    raw=ar._get(client,url,params,timeout)
                    ar.save_day(root,ar.parse_daily(raw,market,day,observed_at=stamp().isoformat()))
                    return market,attempted,None
                except Exception as ex:return market,attempted,_source_error(ex)
                finally:
                    if client is not http:client.close()
            if parallel_markets:
                from concurrent.futures import ThreadPoolExecutor
                with ThreadPoolExecutor(max_workers=2) as pool:
                    results=list(pool.map(lambda pair:fetch_market(*pair),ar.URLS.items()))
            else:results=[fetch_market(m,u) for m,u in ar.URLS.items()]
            for market,n,error in results:
                requests+=n
                if error:errors[market]=error
        state=latest_quote_status(root,stamp())
        if own_http:http.close()
        return {**state,'refresh':'SOURCE_PENDING' if errors or not state['paired_ready'] else 'VERIFIED','requests':requests,'errors':errors}
