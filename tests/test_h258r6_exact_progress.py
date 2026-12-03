"""H258-R6 exact plan, safe blocked dispositions and independent progress."""
import copy
from unittest.mock import patch
import pytest
import godpick_h249_queue as q
import godpick_h250r6_monitor as m
from test_h249_queue import MemoryHTTP, NOW, IDENTITY
from test_h250_acceptance import snapshot, gate, h

@pytest.fixture
def claimed(monkeypatch):
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    monkeypatch.setattr(q,'clock',lambda:NOW)
    req,_=q.enqueue(store,'force_enabled_jobs',NOW)
    q.claim(store,req['id'],req['mode'],IDENTITY,NOW)
    return store,http,req['id']

def row(job,status,owner=IDENTITY):
    return {'job':job,'status':status,'run_key':job+'|FORCE|2026-11-27 20:00|'+owner}

def finish_partial(store,rid):
    plan=['stock_master','godpick_recommendation']
    q.note_force_plan(store,rid,IDENTITY,plan)
    q.note_job(store,rid,IDENTITY,plan[0],'STARTED')
    q.note_job(store,rid,IDENTITY,plan[0],'RETURNED',result={'ok':True})
    q.note_not_invoked(store,rid,IDENTITY,plan[1],'DEPENDENCY')
    rows=[row(plan[0],'SUCCESS'),row(plan[1],'BLOCKED')]
    q.record_execution(store,rid,IDENTITY,{'ok':False,'batch_id':IDENTITY,'executed':rows})
    return plan

def test_exact_plan_and_blocked_receipt(claimed):
    store,http,rid=claimed;plan=finish_partial(store,rid)
    r=q.request_view(store,rid)
    assert r['planned_jobs']==plan and r['plan_owner']==IDENTITY
    assert r['jobs'][plan[1]]['invoked'] is False
    assert r['jobs'][plan[1]]['status']=='BLOCKED' and r['execution_ok'] is False
    assert not q.close_exact_incomplete_force(store,rid)
    http.completed.add(IDENTITY)
    assert q.close_exact_incomplete_force(store,rid)
    assert q.request_view(store,rid)['state']=='INCOMPLETE'
    assert q.enqueue(store,'force_enabled_jobs',NOW)[1]

def test_reconcile_closes_without_business_replay(claimed):
    store,http,rid=claimed;finish_partial(store,rid);http.completed.add(IDENTITY)
    assert q.reconcile_orphans(store,lambda *a: pytest.fail('non-success does not need business verification'),NOW)==[rid]
    assert q.request_view(store,rid)['state']=='INCOMPLETE'

def test_started_never_replaced_by_skip(claimed):
    store,http,rid=claimed;q.note_force_plan(store,rid,IDENTITY,['stock_master'])
    q.note_job(store,rid,IDENTITY,'stock_master','STARTED')
    with pytest.raises(q.GuardError):q.note_not_invoked(store,rid,IDENTITY,'stock_master','DEPENDENCY')
    with pytest.raises(q.GuardError):q.note_force_plan(store,rid,IDENTITY,['macro_full'])
    with pytest.raises(q.GuardError):q.note_job(store,rid,IDENTITY,'macro_full','STARTED')
    http.completed.add(IDENTITY)
    q.record_execution(store,rid,IDENTITY,{'ok':False,'batch_id':IDENTITY,'executed':[row('stock_master','BLOCKED')]})
    assert not q.close_exact_incomplete_force(store,rid)
    assert q.enqueue(store,'force_enabled_jobs',NOW)[1] is False

def test_mismatching_result_cannot_auto_close(claimed):
    store,http,rid=claimed;finish_partial(store,rid);http.completed.add(IDENTITY)
    q.change_request(store,rid,lambda r:r['result'][1].update(run_key='wrong'))
    assert not q.close_exact_incomplete_force(store,rid)

@pytest.mark.parametrize('plan',[[],['stock_master','stock_master'],['godpick_recommendation','stock_master'],['force_enabled_jobs'],['unknown']])
def test_invalid_plan(claimed,plan):
    store,http,rid=claimed
    with pytest.raises(q.GuardError):q.note_force_plan(store,rid,IDENTITY,plan)

def test_progress_404_uses_exact_receipt_not_preview(claimed):
    store,http,rid=claimed;plan=finish_partial(store,rid);r=q.request_view(store,rid);labels={k:k for k in q.WORK_JOBS}
    v=m.model({'available':False},{},['macro_full'],labels,queue_row=r,queue_owner=IDENTITY)
    assert v['plan']==plan and v['finished']==2 and v['counts']['BLOCKED']==1
    assert v['origin']=='本輪永久計畫／回執' and not v['all_ok']
    v=m.model({'available':False},{},['macro_full'],labels,queue_row=r,queue_owner='999.1')
    assert v['finished']==0 and v['plan']==['macro_full']

def test_progress_never_replaces_terminal_warning(claimed):
    store,http,rid=claimed;plan=finish_partial(store,rid);r=q.request_view(store,rid);labels={k:k for k in q.WORK_JOBS}
    p={'version':'H250-R6','batch_id':IDENTITY,'mode':m.MODE,'plan':plan,'rows':{'stock_master':{'status':'WARNING'}}}
    snap={'available':True,'run_id':'123','attempt':'1','status':'in_progress','progress':p}
    v=m.model(snap,{},plan,labels,queue_row=r,queue_owner=IDENTITY)
    assert v['counts']['WARNING']==1 and v['counts']['BLOCKED']==1

def test_actual_scheduler_records_predecessor_block_without_invocation(claimed,monkeypatch):
    import godpick_auto_scheduler as s
    store,http,rid=claimed;cfg=copy.deepcopy(s.DEFAULT_SETTINGS)
    for k,j in cfg['jobs'].items():j['enabled']=k in ('stock_master','godpick_recommendation')
    cfg['enabled']=False;raw=copy.deepcopy(cfg);calls=[]
    def run(k,j,c):
        calls.append(k);return {'ok':True,'message':'fixture'}
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1');monkeypatch.setenv('GODPICK_H249_REQUEST',rid)
    monkeypatch.setattr(q.Store,'worker',lambda:store)
    monkeypatch.setattr('godpick_h250r5_manual.verify_restored_settings',lambda *a:True)
    with patch.multiple(s,load_settings=lambda:cfg,load_status=lambda:{},load_history=lambda:[],_read_local=lambda *a:raw,_acquire_lock=lambda:(True,''),_touch_lock=lambda *a:None,_release_lock=lambda:None,_checkpoint_runtime=lambda *a:None,_persist_runtime=lambda *a:None,_execute_one=run):
        res=s.run_due_jobs(now=NOW,force_all_enabled=True,manual_batch_mode='force_enabled_jobs')
    assert calls==['stock_master']
    assert [x['status'] for x in res['executed']]==['SUCCESS','BLOCKED']
    r=q.request_view(store,rid);assert r['planned_jobs']==['stock_master','godpick_recommendation']
    assert r['jobs']['godpick_recommendation']['invoked'] is False
    q.record_execution(store,rid,IDENTITY,res);assert q.request_view(store,rid)['execution_ok'] is False

def test_acceptance_actual_force_mode_requires_exact_plan_owner():
    plan=[j for j in h.JOBS if j!='godpick_recommendation']+['godpick_recommendation']
    rows=[row(j,'SUCCESS') for j in plan]
    req={'id':'x','owner':IDENTITY,'state':'VERIFIED','mode':'force_enabled_jobs','execution_ok':True,'verification':'REMOTE_VERIFIER_PASS','result':rows,'planned_jobs':plan,'plan_owner':IDENTITY,'jobs':{j:{'state':'RETURNED','status':'SUCCESS'} for j in plan}}
    def check():
        s=snapshot(**{'data/h249/queue/20261127.json':{'version':q.VERSION,'requests':{'x':req}},'godpick_auto_scheduler_history.json':{'records':[{**r,'batch_id':IDENTITY} for r in rows]}})
        g,_=h.runtime_gates(s,s,[{'id':123,'run_attempt':1,'status':'completed','conclusion':'success','event':'schedule'}],NOW)
        return gate(g,'MANUAL_FULL_14')['status']
    assert check()=='PASS';req['plan_owner']='124.1';assert check()=='PENDING'

def test_failed_plan_confirmation_releases_lock_without_invoking(claimed,monkeypatch):
    import godpick_auto_scheduler as s
    store,http,rid=claimed;cfg=copy.deepcopy(s.DEFAULT_SETTINGS);raw=copy.deepcopy(cfg);released=[]
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1');monkeypatch.setenv('GODPICK_H249_REQUEST',rid)
    monkeypatch.setattr(q.Store,'worker',lambda:store)
    monkeypatch.setattr('godpick_h250r5_manual.verify_restored_settings',lambda *a:True)
    http.deny=True
    with patch.multiple(s,load_settings=lambda:cfg,load_status=lambda:{},load_history=lambda:[],_read_local=lambda *a:raw,_acquire_lock=lambda:(True,''),_release_lock=lambda:released.append(True),_checkpoint_runtime=lambda *a:pytest.fail('no running checkpoint'),_execute_one=lambda *a:pytest.fail('no invocation')):
        res=s.run_due_jobs(now=NOW,force_all_enabled=True,manual_batch_mode='force_enabled_jobs')
    assert not res['ok'] and res['executed']==[] and released==[True]
