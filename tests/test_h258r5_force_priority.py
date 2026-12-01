"""H258-R5 manual all-enabled priority, independent schedule, truthful progress."""
import copy, json, os
from datetime import datetime, timedelta
from unittest.mock import patch
import pytest
import godpick_h249_queue as q
import godpick_h250r6_monitor as m
from test_h249_queue import MemoryHTTP, NOW, IDENTITY

@pytest.fixture
def setup(monkeypatch,tmp_path):
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    monkeypatch.setattr(q,'clock',lambda:NOW)
    monkeypatch.setattr(q.Store,'worker',lambda:store)
    monkeypatch.setattr(q,'MARKER',tmp_path/'receipt.json')
    for k,v in {'GITHUB_ACTIONS':'true','GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1','GODPICK_WAKEUP_SOURCE':'schedule'}.items():monkeypatch.setenv(k,v)
    monkeypatch.delenv('GODPICK_H249_REQUEST',raising=False)
    return store,http

def test_force_claimed_before_due_even_when_other_request_older(setup):
    store,http=setup
    old,_=q.enqueue(store,'stock_master',NOW-timedelta(minutes=5))
    force,_=q.enqueue(store,'force_enabled_jobs',NOW)
    calls=[]
    def direct(mode):
        calls.append(mode)
        assert os.environ['GODPICK_H249_REQUEST']==force['id']
        return {'ok':False,'executed':[]}
    q.worker_dispatch('',direct,store=store)
    assert calls==['force_enabled_jobs']
    assert q.request_view(store,force['id'])['state']=='EXECUTION_RECORDED'
    assert q.request_view(store,old['id'])['state']=='QUEUED'

def test_explicit_late_wake_does_not_repeat_reclaimed_request(setup,monkeypatch):
    store,http=setup;force,_=q.enqueue(store,'force_enabled_jobs',NOW)
    q.worker_dispatch('',lambda _: {'ok':False,'executed':[]},store=store)
    q.finalize(store,force['id'],IDENTITY,False)
    monkeypatch.setenv('GODPICK_WAKEUP_SOURCE','h249_'+force['id']);monkeypatch.setenv('GITHUB_RUN_ID','124')
    res=q.worker_dispatch('force_enabled_jobs',lambda _:pytest.fail('duplicate'),store=store)
    assert not res['ok'] and not res['executed']

def test_priority_claim_ambiguous_never_runs_routine(setup):
    store,http=setup;q.enqueue(store,'force_enabled_jobs',NOW);http.timeout=True
    r=q.worker_dispatch('',lambda _:pytest.fail('ambiguous claim must not invoke'),store=store)
    assert not r['ok'] and 'claim not confirmed' in r['message']

def test_terminal_returned_close_requires_exact_terminal_and_no_unreturned(setup):
    store,http=setup;force,_=q.enqueue(store,'force_enabled_jobs',NOW)
    q.claim(store,force['id'],force['mode'],IDENTITY,NOW)
    q.note_job(store,force['id'],IDENTITY,'stock_master','STARTED')
    assert not q.close_returned_force(store,force['id'])
    q.note_job(store,force['id'],IDENTITY,'stock_master','RETURNED',result={'ok':True,'duration_seconds':4.2,'message':'private'})
    assert not q.close_returned_force(store,force['id'])
    http.completed.add(IDENTITY)
    assert q.close_returned_force(store,force['id'])
    r=q.request_view(store,force['id']);assert r['state']=='INCOMPLETE' and r['jobs']['stock_master']['status']=='SUCCESS'
    assert r['jobs']['stock_master']['seconds']==4.2 and 'private' not in str(r)
    newer,new=q.enqueue(store,'force_enabled_jobs',NOW);assert new and newer['id']!=force['id']

def test_unreturned_work_never_released_even_if_run_terminal(setup):
    store,http=setup;force,_=q.enqueue(store,'force_enabled_jobs',NOW);q.claim(store,force['id'],force['mode'],IDENTITY,NOW)
    q.note_job(store,force['id'],IDENTITY,'stock_master','STARTED');http.completed.add(IDENTITY)
    assert not q.close_returned_force(store,force['id'])
    assert q.enqueue(store,'force_enabled_jobs',NOW)[1] is False

def test_force_real_scheduler_all_14_weekend_no_schedule_and_exact_options(monkeypatch):
    import godpick_auto_scheduler as s
    cfg=copy.deepcopy(s.DEFAULT_SETTINGS);cfg['enabled']=False;cfg['weekdays_only']=True
    for v in cfg['jobs'].values():v['enabled']=True;v['times']=['23:59']
    cfg['jobs']['record_latest_price']['options']['only_active']=True
    cfg['jobs']['record_performance']['options']['process_all']=False
    original=copy.deepcopy(cfg);state={'jobs':{k:{'last_status':'SUCCESS','last_success_at':'2026-11-28 10:00:00'} for k in s.JOB_LABELS},'completed_run_keys':[k+'|2026-11-28 23:59' for k in s.JOB_LABELS]};prior=copy.deepcopy(state)
    calls=[];events=[]
    def run(k,j,c):
        calls.append((k,copy.deepcopy(j['options']),c['_h248_single_attempt']));return {'ok':True,'message':'fixture'}
    with patch.dict(os.environ,{'GITHUB_ACTIONS':'false','GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1'}),patch.multiple(s,load_settings=lambda:cfg,load_status=lambda:state,load_history=lambda:[],_read_local=lambda *a:original,_acquire_lock=lambda:(True,''),_touch_lock=lambda *a:None,_release_lock=lambda:None,_checkpoint_runtime=lambda *a:None,_persist_runtime=lambda *a:None,_execute_one=run):
        result=s.run_due_jobs(now=datetime(2026,11,28,12,tzinfo=s.TZ),force_all_enabled=True,manual_batch_mode='force_enabled_jobs',progress_callback=events.append)
    assert result['ok'] and len(calls)==14 and calls[-1][0]=='godpick_recommendation'
    assert {k for k,_,_ in calls}==set(s.JOB_LABELS)
    opts={k:o for k,o,_ in calls};assert opts['record_latest_price']['only_active'] is False
    assert opts['record_performance']['process_all'] is True and opts['record_performance']['stale_minutes']==0
    assert opts['godpick_recommendation']['force_full_market'] is False
    assert all(single for _,_,single in calls)
    assert cfg==original and state['jobs']==prior['jobs'] and state['completed_run_keys']==prior['completed_run_keys']
    assert [e['event'] for e in events].count('job_complete')==14
    assert events[-1]['completed_jobs']==14

def test_actions_progress_keeps_logging_after_remote_telemetry_failure(capsys):
    class Fail:
        def write(self,*a):raise RuntimeError('secret')
    p=m.ProgressPublisher(Fail(),'123','1',{'stock_master':'09'})
    p({'event':'run_start','pending_jobs':['stock_master'],'total_jobs':1,'completed_jobs':0})
    p({'event':'job_start','job':'stock_master','total_jobs':1,'completed_jobs':0})
    p({'event':'job_complete','job':'stock_master','status':'SUCCESS','total_jobs':1,'completed_jobs':1,'message':'secret'})
    text=capsys.readouterr().out
    assert 'job_complete' in text and 'SUCCESS' in text and 'secret' not in text
