"""R24 read-only list of exact active runs; never grants a claim or cancels one."""
from datetime import datetime, timezone
import re
from concurrent.futures import ThreadPoolExecutor
DIRECT='godpick_manual_force_v191.yml'
CENTRAL='godpick_auto_scheduler_v191.yml'
ACTIVE={'queued','pending','requested','waiting','in_progress'}
PREFIX='Direct | force_enabled_jobs | '
ID=re.compile(r'\d{8}-[0-9a-f]{32}\Z')


def parse_runs(doc, workflow):
    if not isinstance(doc,dict) or not isinstance(doc.get('workflow_runs'),list):
        raise ValueError('invalid Actions list')
    rows=[]
    for r in doc['workflow_runs']:
        if not isinstance(r,dict) or r.get('status') not in ACTIVE or r.get('head_branch')!='main' or str(r.get('path') or '').split('@')[0]!='.github/workflows/'+workflow:continue
        run=str(r.get('id') or '');attempt=str(r.get('run_attempt') or '')
        if not re.fullmatch(r'[1-9]\d{0,19}',run) or not re.fullmatch(r'[1-9]\d{0,4}',attempt):continue
        request_id=''
        if workflow==DIRECT:
            title=str(r.get('display_title') or '')
            if r.get('event')!='workflow_dispatch' or not title.startswith(PREFIX) or not ID.fullmatch(title[len(PREFIX):]):continue
            request_id=title[len(PREFIX):]
        created=''
        try:
            t=datetime.fromisoformat(str(r.get('created_at')).replace('Z','+00:00'))
            if t.tzinfo:created=t.isoformat()
        except (ValueError,TypeError):pass
        rows.append({'run':run,'attempt':attempt,'request_id':request_id,'status':r['status'],'created_at':created,'kind':'人工' if workflow==DIRECT else '中央'})
    return rows


def active_pending_ids(store):
    """All active exact direct runs may be pre-claim (including R24 preparation).
    Queue CAS independently restricts reuse to unclaimed full-scope rows.
    An unavailable list is not interpreted as cancellation.
    """
    try:
        r=store._request('get',store.base+'/actions/workflows/'+DIRECT+'/runs',params={'event':'workflow_dispatch','branch':'main','per_page':100})
        if r.status_code!=200:return ()
        return tuple(x['request_id'] for x in parse_runs(r.json(),DIRECT))
    except Exception:return ()


def overview(api, queue_rows):
    """Read both workflows in parallel; explicitly report partial lists.
    Counts are from durable journal only and match exact claimed identity.
    """
    def read(workflow):
        try:
            d,msg=api.get('/actions/workflows/'+workflow+'/runs',params={'branch':'main','per_page':100})
            return parse_runs(d,workflow),''
        except Exception as exc:return [],type(exc).__name__
    with ThreadPoolExecutor(max_workers=2) as pool:
        values=list(pool.map(read,(DIRECT,CENTRAL)))
    durable={r.get('id'):r for r in queue_rows if isinstance(r,dict)}
    rows=[]
    for group,_ in values:
        for x in group:
            row=durable.get(x['request_id'],{})
            owner=row.get('owner');claimed=owner==x['run']+'.'+x['attempt'] and row.get('route')=='direct_r13'
            jobs=row.get('jobs') if claimed else None
            returned=sum(isinstance(v,dict) and v.get('state')=='RETURNED' for v in jobs.values()) if isinstance(jobs,dict) else None
            running=[k for k,v in jobs.items() if isinstance(v,dict) and v.get('state')=='STARTED'] if isinstance(jobs,dict) else []
            rows.append({**x,'claimed':claimed,'returned':returned,'running':running})
    rows.sort(key=lambda x:(x['created_at'],x['run']))
    return {'rows':rows,'partial':any(error for _,error in values)}
