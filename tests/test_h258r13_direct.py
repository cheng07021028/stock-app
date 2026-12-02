import copy
from types import SimpleNamespace
import pytest
import godpick_h249_queue as q
import godpick_h258r13_direct as d
import godpick_h250r6_monitor as monitor
import godpick_auto_scheduler as s
from test_h249_queue import MemoryHTTP, NOW, IDENTITY

@pytest.fixture
def context(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW)
    store=q.Store('test','owner','repo',http=MemoryHTTP())
    req,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    assert q.claim(store,req['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    cfg=copy.deepcopy(s.DEFAULT_SETTINGS);cfg['enabled']=False;cfg['weekdays_only']=True
    return store,req['id'],cfg

def test_all_14_direct_without_scheduler(context,monkeypatch):
    store,rid,cfg=context;calls=[];events=[]
    for name in ('run_due_jobs','load_status','load_history','_checkpoint_runtime','_acquire_lock'):
        monkeypatch.setattr(s,name,lambda *a,**kw:pytest.fail('central invoked'))
    plan=s.DEFAULT_EXECUTION_ORDER
    def call(k,opts):calls.append((k,opts));return {'ok':True}
    doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{k:lambda opts,k=k:call(k,opts) for k in plan},emit=events.append)
    assert ok and [k for k,_ in calls]==plan and len(calls)==14
    assert dict(calls)['record_latest_price']['only_active'] is False
    assert dict(calls)['record_performance']['stale_minutes']==0
    assert q.request_view(store,rid)['state']=='VERIFIED'
    assert d.validate_result(doc,q.request_view(store,rid))
    assert len([x for x in events if x['event']=='job_complete'])==14
    assert events[0]['pending_jobs']==plan
    assert not q.claim(store,rid,d.MODE,'124.1',NOW,route=d.ROUTE)
    assert not any('scheduler_status' in p or 'scheduler_history' in p for p in store.http.files)

def test_missing_core_blocks_only_dependent_recommendation(context):
    store,rid,cfg=context;calls=[];plan=s.DEFAULT_EXECUTION_ORDER
    def call(k,opts):
        calls.append(k)
        if k=='macro_full':raise TimeoutError()
        return {'ok':True}
    doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{k:lambda opts,k=k:call(k,opts) for k in plan})
    assert not ok and calls==plan[:-1]
    assert doc['results'][1]['status']=='FAILED' and doc['results'][-1]['status']=='BLOCKED'
    row=q.request_view(store,rid);assert row['state']=='INCOMPLETE' and row['jobs'][plan[-1]]['invoked'] is False

def test_optional_warning_does_not_prevent_research_but_no_full_success(context):
    store,rid,cfg=context;plan=s.DEFAULT_EXECUTION_ORDER
    doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{k:lambda opts,k=k:{'ok':True,'warning':k=='recommend_list_hits'} for k in plan})
    assert not ok and doc['results'][-1]['status']=='WARNING'
    assert q.request_view(store,rid)['jobs'][plan[-1]]['status']=='WARNING'

def test_central_cannot_claim_direct(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP());r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1');monkeypatch.delenv('GODPICK_WAKEUP_SOURCE',raising=False)
    with pytest.raises(q.GuardError):q.claim(store,r['id'],d.MODE,IDENTITY,NOW)
    calls=[]
    q.worker_dispatch('',lambda m:(calls.append(m) or {'ok':True,'executed':[]}),store=store)
    assert calls==[''] and q.request_view(store,r['id'])['state']=='QUEUED'

def test_exact_dispatch_and_dedup(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP());r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    same,new=q.enqueue(store,d.MODE,NOW,route=d.ROUTE);assert not new and same['id']==r['id']
    calls=[]
    def post(url,**kw):calls.append((url,kw));return SimpleNamespace(status_code=204)
    assert d.submit(store,r['id'],post=post)[0]
    assert calls[0][0].endswith('/godpick_manual_force_v191.yml/dispatches')
    assert calls[0][1]['json']=={'ref':'main','inputs':{'request_id':r['id']}}
    assert q.claim(store,r['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    assert not d.submit(store,r['id'],post=post)[0] and len(calls)==1

def test_direct_monitor_exact_run(context):
    store,rid,cfg=context;plan=['stock_master'];doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{'stock_master':lambda opts:{'ok':True}})
    row={**q.request_view(store,rid),'_direct_verified':True,'_direct_result':doc};snap={'available':True,'run_id':'123','attempt':'1','status':'completed','conclusion':'success'}
    m=monitor.model(snap,{},plan,s.JOB_LABELS,queue_row=row,queue_owner=IDENTITY)
    assert m['all_ok'] and m['finished']==1
    assert not monitor.model({**snap,'run_id':'124'}, {},plan,s.JOB_LABELS,queue_row=row,queue_owner=IDENTITY)['all_ok']
    assert not monitor.model({'available':False},{},plan,s.JOB_LABELS,queue_row=row,queue_owner=IDENTITY)['all_ok']

def test_direct_title_requires_matching_workflow():
    v={'id':123,'run_attempt':1,'path':monitor.DIRECT_WORKFLOW,'event':'workflow_dispatch','display_title':'Direct | force_enabled_jobs | x'}
    assert monitor.matches_run(v,'123')
    assert not monitor.matches_run({**v,'path':monitor.WORKFLOW},'123')

def test_no_new_request_when_same_active(context):
    store,rid,_=context;r,new=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    assert r['id']==rid and not new

def test_changed_receipt_not_verified(context):
    store,rid,cfg=context;doc,ok=d.execute(store,rid,IDENTITY,cfg,['stock_master'],{'stock_master':lambda opts:{'ok':True}})
    doc['results'][0]['run_key']='incorrect';assert not d.validate_result(doc,q.request_view(store,rid))

def test_page17_button_dispatches_dedicated_entry(monkeypatch):
    calls=[]
    monkeypatch.setattr(d,'dispatch',lambda **kw:(calls.append(kw) or (True,'direct')))
    assert q.dispatch_page17(token='test',owner='owner',repo='repo',manual_job=d.MODE,wakeup_source='page17_h250r5_force_enabled')[0]
    assert len(calls)==1


def test_progress_publisher_accepts_actual_direct_events(context):
    store,rid,cfg=context;plan=['stock_master'];written=[]
    class Api:
        def write(self,path,value,sha):written.append(copy.deepcopy(value));return 'a'*40
    publisher=monitor.ProgressPublisher(Api(),'123','1',s.JOB_LABELS)
    doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{'stock_master':lambda opts:{'ok':True}},emit=publisher)
    assert ok and publisher.enabled and written[-1]['phase']=='BUSINESS_RETURNED'
    assert written[-1]['rows']['stock_master']['status']=='SUCCESS'


def test_readonly_acceptance_recognizes_exact_direct_result(context):
    from test_h250_acceptance import snapshot,gate,h
    store,rid,cfg=context;plan=s.DEFAULT_EXECUTION_ORDER
    doc,ok=d.execute(store,rid,IDENTITY,cfg,plan,{k:lambda opts:{'ok':True} for k in plan})
    r=q.request_view(store,rid)
    snap=snapshot(**{q.reqpath(rid):{'version':q.VERSION,'requests':{rid:r}},d.result_path(rid,IDENTITY):doc})
    run={'id':123,'run_attempt':1,'status':'completed','conclusion':'success','event':'workflow_dispatch','path':monitor.DIRECT_WORKFLOW,'display_title':'Direct | force_enabled_jobs | '+rid}
    gates,_=h.runtime_gates(snap,snap,[run],NOW)
    assert gate(gates,'MANUAL_FULL_14')['status']=='PASS'
    gates,_=h.runtime_gates(snap,snap,[{**run,'path':monitor.WORKFLOW}],NOW)
    assert gate(gates,'MANUAL_FULL_14')['status']=='PENDING'
