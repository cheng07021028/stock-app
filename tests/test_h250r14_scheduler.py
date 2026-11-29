"""R14 production integration, no real GitHub calls or data mutations."""
import copy, json, os
from unittest.mock import Mock, patch
import pytest
import godpick_auto_scheduler as s
import godpick_h248_retry_policy as policy
import godpick_h249_queue as queue
from test_h248_scheduler_contract import NOW, SLOT, TAG, saved
from test_h249_queue import MemoryHTTP

@pytest.fixture
def harness(monkeypatch):
    cfg=copy.deepcopy(s.DEFAULT_SETTINGS);cfg.update(enabled=True,weekdays_only=False)
    for k,v in cfg['jobs'].items():v.update(enabled=k in ('stock_master','macro_full'),times=['10:00'])
    status={'jobs':{'stock_master':saved()},'completed_run_keys':[]}; history=[]
    for name,fn in {'load_settings':lambda:cfg,'load_status':lambda:status,'load_history':lambda:history,'_acquire_lock':lambda:(True,''),'_release_lock':lambda:None,'_touch_lock':lambda *a:None,'_checkpoint_runtime':lambda *a:None,'_persist_runtime':lambda *a:(True,'mock')}.items():monkeypatch.setattr(s,name,fn)
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    handler=Mock(return_value={'ok':True,'message':'mock','finished_at':NOW.isoformat(),'attempt':1});monkeypatch.setattr(s,'_execute_one',handler)
    return cfg,status,history,handler

def test_explicit_empty_not_all(harness):
    _,_,_,handler=harness;r=s.run_due_jobs(now=NOW,force_all_enabled=True,selected_jobs=[]);assert not r['executed'] and handler.call_count==0

def test_simulation_read_only(harness,monkeypatch):
    cfg,status,history,handler=harness;old=copy.deepcopy((cfg,status,history));touch=Mock();monkeypatch.setattr(s,'_touch_lock',touch)
    s.run_due_jobs(now=NOW,simulate=True,retry_only=True);assert (cfg,status,history)==old and not handler.called and not touch.called

def test_persisted_budget_and_no_new_work(harness):
    cfg,status,history,handler=harness;r=s.run_due_jobs(now=NOW,retry_only=True)
    assert r['status']['jobs']['stock_master']['h248_scheduled']['attempts']==2
    assert r['status']['last_h248_retry_batch']['all_success']
    persisted=json.loads(json.dumps(r['status']));status.clear();status.update(persisted)
    s.run_due_jobs(now=NOW,retry_only=True);assert handler.call_count==1

def test_retry_success_does_not_repeat(harness):
    _,status,_,handler=harness;r=s.run_due_jobs(now=NOW,retry_only=True);before=handler.call_count
    s.run_due_jobs(now=NOW,retry_only=True);assert handler.call_count==before==1

def test_worker_remote_journal_blocks_interrupted_slot(harness,monkeypatch):
    _,status,_,handler=harness;http=MemoryHTTP();store=queue.Store('fake','owner','repo',http=http)
    monkeypatch.setattr(queue.Store,'worker',lambda:store);monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1')
    path=queue.journal_path('stock_master',SLOT,False,'122.1');queue.journal_begin(store,path,'122.1',None)
    result=s.run_due_jobs(now=NOW,retry_only=True);assert handler.call_count==0 and not result['ok']
    assert result['status']['jobs']['stock_master']['h248_diagnostic']['code']=='DURABILITY_ONLY'

def test_worker_remote_journal_success(harness,monkeypatch):
    _,status,_,handler=harness;http=MemoryHTTP();store=queue.Store('fake','owner','repo',http=http)
    monkeypatch.setattr(queue.Store,'worker',lambda:store);monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1')
    result=s.run_due_jobs(now=NOW,retry_only=True);assert result['ok'] and handler.call_count==1
    doc,_=store.read(queue.journal_path('stock_master',SLOT,False,'123.1'));assert doc['attempts'][-1]['status']=='SUCCESS' and doc['legacy_attempts']==1

def test_force_failure_cannot_remove_scheduled_key():
    key='stock_master|'+TAG;status={'completed_run_keys':[key],'jobs':{'stock_master':{'last_status':'FAILED','last_slot':TAG,'h248_diagnostic':{'force':True}}}}
    assert s._repair_failed_completed_keys(status)==0 and status['completed_run_keys']==[key]

def test_manual_receipt_exact_attempt(harness,monkeypatch):
    from tools.h159_manual_verdict import verify_manual_dispatch
    monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1');r=s.run_due_jobs(now=NOW,retry_only=True)
    assert verify_manual_dispatch(r['status'],'123','h248_retry_due')[0]
    monkeypatch.setenv('GITHUB_RUN_ATTEMPT','2');assert not verify_manual_dispatch(r['status'],'123','h248_retry_due')[0]

def test_worker_routes_retry_only(monkeypatch):
    import sys, types
    from tools import run_godpick_auto_scheduler_v191 as w
    monkeypatch.setitem(sys.modules,'godpick_auto_update_tasks',types.SimpleNamespace(TASK_HANDLERS={}))
    invoke=Mock(return_value={'ok':True});monkeypatch.setattr(w,'run_due_jobs',invoke)
    w.run_worker_dispatch('h248_retry_due');invoke.assert_called_once_with(retry_only=True)
