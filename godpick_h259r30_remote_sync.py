"""Explicit Page08 public-only remote synchronization. No runtime-data writes.
A dispatch acknowledgement is never proof of publication or a successful scan.
"""
from datetime import datetime, timedelta, time
from pathlib import Path
import re, tempfile, math
import godpick_h190_market_archive as ar
from godpick_h258_calendar import latest_quote_status

VERSION='H259-R30'
WORKFLOWS={'H190':'h190_market_archive.yml','H206':'h206_market_gap.yml'}
ACTIVE={'queued','in_progress','requested','waiting','pending'}


def _time(value):
    t=datetime.fromisoformat(str(value).replace('Z','+00:00'))
    if t.tzinfo is None: raise ValueError('timezone required')
    return t.astimezone(ar.TZ)


def _valid_day(day):
    return isinstance(day,str) and bool(re.fullmatch(r'20\d\d-\d\d-\d\d',day)) and ar._day(day)==day


class Remote:
    def __init__(self,config,http):
        owner,repo=config.get('owner',''),config.get('repo','')
        if not all(isinstance(x,str) and re.fullmatch(r'[A-Za-z0-9_.-]+',x) and x not in ('.','..') for x in (owner,repo)):
            raise ValueError('repository invalid')
        token=config.get('token')
        if not token: raise ValueError('credentials missing')
        self.base=f'https://api.github.com/repos/{owner}/{repo}'
        self.headers={'Authorization':'Bearer '+token,'Accept':'application/vnd.github+json','X-GitHub-Api-Version':'2022-11-28'}
        self.http=http
    def get(self,path,*,params=None,raw=False):
        headers=dict(self.headers)
        if raw: headers['Accept']='application/vnd.github.raw+json'
        r=self.http.get(self.base+path,headers=headers,params=params,timeout=(5,12),allow_redirects=False,stream=raw)
        try:
            if r.status_code!=200: raise ValueError('HTTP_'+str(r.status_code))
            if not raw: return r.json()
            data=bytearray()
            for chunk in r.iter_content(65536):
                data.extend(chunk)
                if len(data)>8_000_000: raise ValueError('remote file too large')
            return bytes(data)
        finally:
            r.close()
    def head(self):
        sha=self.get('/branches/main')['commit']['sha']
        if not re.fullmatch(r'[0-9a-f]{40}',sha):raise ValueError('invalid main head')
        return sha
    def file(self,path,sha):
        return self.get('/contents/'+path,params={'ref':sha},raw=True)
    def runs(self,workflow):
        r=self.get('/actions/workflows/'+WORKFLOWS[workflow]+'/runs',params={'branch':'main','per_page':30})
        rows=r['workflow_runs']
        if not isinstance(rows,list):raise ValueError('invalid runs')
        return [x for x in rows if x.get('head_branch')=='main' and x.get('path','').split('@')[0]=='.github/workflows/'+WORKFLOWS[workflow]]
    def dispatch(self,workflow):
        r=self.http.post(self.base+'/actions/workflows/'+WORKFLOWS[workflow]+'/dispatches',headers=self.headers,json={'ref':'main'},timeout=(5,12),allow_redirects=False)
        try:return r.status_code
        finally:r.close()


def snapshot_summary(body,day,now):
    from godpick_h206_market_gap import VERSION as H206
    if not isinstance(body,dict) or body.get('version')!=H206 or body.get('trade_authority_changed') is not False or _time(body['asof'])>now:
        raise ValueError('invalid H206 identity')
    coverage=body.get('coverage') or {}; reasons=[]; counts={}
    if body.get('day')!=day:reasons.append('SNAPSHOT_DAY_MISMATCH')
    if body.get('status')!='MARKET_READY':reasons.append('SNAPSHOT_STATUS_NOT_READY')
    if body.get('errors')!=[]:reasons.append('SNAPSHOT_SOURCE_ERRORS')
    if set(coverage)!={'TWSE','TPEX'}:reasons.append('MARKET_COVERAGE_INCOMPLETE')
    for market in ar.URLS:
        v=coverage.get(market,{})
        n=v.get('主檔一般股'); k=v.get('雙日有價'); x=v.get('雙日覆蓋率%')
        if type(n) is not int or type(k) is not int or not 0<=k<=n or n<=0 or type(x) not in (float,int) or not math.isfinite(x) or abs(x-round(100*k/n,2))>1e-8:
            reasons.append(market+'_COVERAGE_UNKNOWN');continue
        counts[market]={'master':n,'paired':k,'coverage_pct':x,'needed_for_95':max(0,(95*n+99)//100-k)}
        if 100*k<95*n: reasons.append(market+'_COVERAGE_BELOW_95')
    return {'snapshot_day':body.get('day'),'asof':body['asof'],'status':body.get('status'),'ready':not reasons,'coverage':counts,'reasons':reasons}


def synchronize(root,*,config=None,http=None,now=None,submit=False):
    """Manual call. Verify pinned main files, not the local cache or action colour.
    Dispatch at most one public workflow; refuse repeat same-session H206 failures.
    Explicit readback imports only an already qualified H206 snapshot, never quotes.
    """
    root=Path(root);now=(now or datetime.now(ar.TZ)).astimezone(ar.TZ)
    out={'version':VERSION,'status':'PENDING','trade_authority_changed':False,'scheduler_slots_changed':False,'dispatch':'NOT_ATTEMPTED','snapshot_import':'NOT_ATTEMPTED'}
    local=latest_quote_status(root/'data/h190',now);out['local_archive']=local
    day=local.get('latest')
    if local.get('paired_ready') is not True or not _valid_day(day):
        return {**out,'status':'LOCAL_ARCHIVE_PENDING'}
    out['expected_day']=day
    own=http is None
    try:
        if config is None:
            from godpick_persistence_service import github_config
            config=github_config()
        if own:
            import requests
            http=requests.Session()
        client=Remote(config,http);sha=client.head();out['main_commit']=sha
        with tempfile.TemporaryDirectory() as work:
            temp=Path(work); month=local['month']
            # Read the calendar, receipt and both original daily partitions at ONE main commit.
            # The existing reader rechecks hashes, sources, dates and quote validity.
            paths=[f'data/h190/calendar/{month}.json',f'data/h190/calendar_checks/{month}.json',*[f'data/h190/daily/{m}/{day}.json.gz' for m in ar.URLS]]
            missing=[]
            for rel in paths:
                try:
                    data=client.file(rel,sha);p=temp/rel;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data)
                except ValueError as exc:
                    if str(exc)!='HTTP_404':raise
                    missing.append(rel)
            remote=latest_quote_status(temp/'data/h190',now);out['remote_archive']={**remote,'scope':'PINNED_MAIN_BASE_PARTITIONS','missing_paths':missing}
            remote_ready=remote.get('paired_ready') is True and remote.get('latest')==day
            body=None
            try:
                rel='data/h206/latest.json.gz';p=temp/rel;p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(client.file(rel,sha));body=ar._read(p)
                snap=snapshot_summary(body,day,now)
            except (ValueError,OSError,KeyError,TypeError) as exc:
                # Invalid snapshot isn't ready. A transport/permission failure must not dispatch.
                if isinstance(exc,ValueError) and str(exc).startswith('HTTP_') and str(exc)!='HTTP_404':raise
                snap={'ready':False,'reasons':['SNAPSHOT_MISSING_OR_INVALID']}
            out['remote_market']=snap
            if remote_ready and snap['ready']:
                from godpick_h206_market_gap import load
                prior=load(root,now)
                if prior and _time(prior['asof'])>=_time(body['asof']):
                    if not snapshot_summary(prior,day,now)['ready']:
                        return {**out,'status':'LOCAL_SNAPSHOT_NEWER_PENDING','snapshot_import':'REFUSED_NEWER_LOCAL'}
                    out['snapshot_import']='ALREADY_CURRENT'
                elif submit:
                    # Never overwrite a newer snapshot; manual Page08 lock is held by caller.
                    dest=root/'data/h206/latest.json.gz'
                    if dest.is_symlink() or not dest.resolve().is_relative_to(root.resolve()):raise ValueError('unsafe local snapshot')
                    ar._write(dest,ar._seal(body))
                    if load(root,now)!=body:raise ValueError('snapshot readback mismatch')
                    out['snapshot_import']='VERIFIED_LOCAL_READBACK'
                else:
                    return {**out,'status':'REMOTE_READY_LOCAL_IMPORT_PENDING'}
                return {**out,'status':'READY'}
        if not submit:return {**out,'status':'REMOTE_ARCHIVE_PENDING' if not remote_ready else 'REMOTE_H206_PENDING'}
        # Avoid races and repeat requests. A completed same-session H206 run with
        # failed quality must be inspected, not dispatched again by this button.
        runs={k:client.runs(k) for k in WORKFLOWS}
        def summary(row):return {k:row.get(k) for k in ('id','run_number','status','conclusion','created_at','updated_at')}
        out['latest_runs']={k:summary(max(v,key=lambda x:_time(x['created_at']))) if v else None for k,v in runs.items()}
        if any(x.get('status') in ACTIVE for v in runs.values() for x in v):return {**out,'status':'REMOTE_WORKFLOW_ACTIVE','dispatch':'COALESCED_NO_NEW_REQUEST'}
        target='H190' if not remote_ready else 'H206'
        session_start=datetime.combine(datetime.fromisoformat(day).date(),time(18,15),tzinfo=ar.TZ)
        latest=out['latest_runs'].get(target)
        if latest and _time(latest['created_at'])>=session_start:
            if target=='H206':
                h190=out['latest_runs'].get('H190')
                if not h190 or _time(latest['created_at'])>=_time(h190['updated_at']):
                    return {**out,'status':'H206_QUALITY_OR_PUBLICATION_PENDING','dispatch':'SAME_SESSION_ALREADY_ATTEMPTED'}
            if now-_time(latest['updated_at'])<timedelta(minutes=20):return {**out,'status':'REMOTE_RETRY_COOLDOWN','dispatch':'COOLDOWN'}
        # Recheck head: a concurrent publication must be inspected before a new request.
        if client.head()!=sha:return {**out,'status':'REMOTE_HEAD_CHANGED','dispatch':'RECHECK_REQUIRED'}
        out['workflow']=target
        code=client.dispatch(target);out['http_status']=code
        return {**out,'status':'REMOTE_DISPATCH_ACCEPTED' if code in (200,204) else 'REMOTE_DISPATCH_NOT_CONFIRMED','dispatch':'ACCEPTED_NOT_COMPLETED' if code in (200,204) else 'HTTP_'+str(code)}
    except Exception as exc:
        return {**out,'status':'REMOTE_CHECK_PENDING','error_type':type(exc).__name__,'error_code':str(exc) if re.fullmatch(r'HTTP_[1-5]\d\d',str(exc)) else 'UNVERIFIED'}
    finally:
        if own and http is not None:http.close()
