"""R15 integrated durable dispatch and read-only acceptance; no live HTTP."""
import json, os
from pathlib import Path
from datetime import timedelta
from unittest.mock import Mock
import pytest
import yaml
import godpick_h249_queue as q
from tools import run_godpick_auto_scheduler_v191 as worker
from tools import h250_acceptance as acceptance
from test_h249_queue import MemoryHTTP, NOW, IDENTITY

ROOT=Path(__file__).resolve().parents[1]

@pytest.fixture
def setup(monkeypatch,tmp_path):
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    monkeypatch.setattr(q.Store,'worker',lambda:store)
    monkeypatch.setattr(q,'MARKER',tmp_path/'receipt.json')
    monkeypatch.setattr(q,'clock',lambda:NOW)
    for k,v in {'GITHUB_ACTIONS':'true','GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1','GODPICK_WAKEUP_SOURCE':'schedule'}.items():monkeypatch.setenv(k,v)
    monkeypatch.delenv('GODPICK_H249_REQUEST',raising=False)
    return store,http

def read(store,r):return store.read(q.reqpath(r['id']))[0]['requests'][r['id']]

def payload(job='stock_master'):
    return {'ok':True,'batch_id':IDENTITY,'executed':[{'job':job,'run_key':'key','status':'SUCCESS'}],'status':{}}

def remote(p,default):
    return ({'last_wakeup_run_id':'123','last_wakeup_attempt':'1','last_wakeup_result':'COMPLETED','last_summary':{'executed':1,'success':1,'warning':0,'failed':0,'blocked':0,'in_progress':False}} if 'status' in p else {'records':[{'job':'stock_master','run_key':'key','status':'SUCCESS','batch_id':IDENTITY}]}),'ok'

def invoke_job(store,mode):
    return q.guarded_execute(mode,NOW,True,IDENTITY,{},lambda:{'ok':True})

def test_production_worker_entry_claim_and_finalize(setup,monkeypatch):
    store,_=setup;r,_=q.enqueue(store,'stock_master',NOW);monkeypatch.setenv('GODPICK_WAKEUP_SOURCE','h249_'+r['id'])
    def direct(mode):
        assert os.environ['GODPICK_H249_REQUEST']==r['id'];assert invoke_job(store,mode)['ok'];return payload(mode)
    run=Mock(side_effect=direct);monkeypatch.setattr(worker,'_run_worker_dispatch_original',run)
    result=worker.run_worker_dispatch('stock_master');assert result['ok'];run.assert_called_once_with('stock_master')
    assert read(store,r)['state']=='EXECUTION_RECORDED';assert q.verify_remote_execution(store,r['id'],IDENTITY,remote)
    import godpick_persistence_service as p
    monkeypatch.setattr(p,'read_github_json',remote);monkeypatch.setenv('H249_VERIFY','success')
    assert q.finalize_cli()==0 and read(store,r)['state']=='VERIFIED'

def test_failed_wake_reclaimed_from_idle_actual_entry(setup,monkeypatch):
    store,_=setup;r,_=q.enqueue(store,'stock_master',NOW-timedelta(minutes=5))
    def direct(mode):
        if not mode:return {'ok':True,'executed':[]}
        assert invoke_job(store,mode)['ok'];return payload(mode)
    run=Mock(side_effect=direct);monkeypatch.setattr(worker,'_run_worker_dispatch_original',run)
    assert worker.run_worker_dispatch('')['ok'];assert [c.args for c in run.call_args_list]==[('',),('stock_master',)]
    assert read(store,r)['state']=='EXECUTION_RECORDED'

def test_actual_entry_denied_never_invokes_explicit(setup,monkeypatch):
    store,http=setup;r,_=q.enqueue(store,'stock_master',NOW);http.deny=True
    monkeypatch.setenv('GODPICK_WAKEUP_SOURCE','h249_'+r['id']);run=Mock();monkeypatch.setattr(worker,'_run_worker_dispatch_original',run)
    assert not worker.run_worker_dispatch('stock_master')['ok'];run.assert_not_called()

def test_extra_started_job_rejects_result(setup):
    store,_=setup;r,_=q.enqueue(store,'stock_master',NOW);q.claim(store,r['id'],'stock_master',IDENTITY,NOW)
    for j,state in [('stock_master','STARTED'),('stock_master','RETURNED'),('macro_full','STARTED')]:q.note_job(store,r['id'],IDENTITY,j,state)
    q.record_execution(store,r['id'],IDENTITY,payload());assert read(store,r)['execution_ok'] is False
    assert not q.verify_remote_execution(store,r['id'],IDENTITY,remote)
    assert q.finalize(store,r['id'],IDENTITY,True)=='INCOMPLETE';assert read(store,r)['verification']=='REMOTE_VERIFIER_NOT_CONFIRMED'

def test_finalize_without_remote_verifier_not_pass(setup,monkeypatch):
    store,_=setup;r,_=q.enqueue(store,'stock_master',NOW);q.claim(store,r['id'],'stock_master',IDENTITY,NOW)
    for state in ('STARTED','RETURNED'):q.note_job(store,r['id'],IDENTITY,'stock_master',state)
    q.record_execution(store,r['id'],IDENTITY,payload());q.MARKER.write_text(json.dumps({'id':r['id'],'owner':IDENTITY}));monkeypatch.setenv('H249_VERIFY','failure')
    assert q.finalize_cli()==1 and read(store,r)['state']=='INCOMPLETE'

def test_local_explicit_durable_never_bypasses_queue(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','false');monkeypatch.setenv('GODPICK_WAKEUP_SOURCE','h249_20261127-'+'a'*32)
    run=Mock();assert not q.worker_dispatch('stock_master',run)['ok'];run.assert_not_called()

def test_worker_missing_identity_fails_closed(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.delenv('GITHUB_RUN_ID',raising=False);monkeypatch.setenv('GODPICK_WAKEUP_SOURCE','schedule')
    run=Mock();assert not q.worker_dispatch('',run)['ok'];run.assert_not_called()

def test_workflow_wires_permanent_finalizer():
    wf=yaml.safe_load((ROOT/'.github/workflows/godpick_auto_scheduler_v191.yml').read_text());steps=wf['jobs']['scheduler']['steps'];ids=[x.get('id') for x in steps]
    assert ids.index('verify')<ids.index('h249_finalize')<ids.index('wake_finish')
    assert wf['permissions']['actions']=='read' and wf['permissions']['contents']=='write'
    assert any('steps.h249_finalize.outcome' in str(x.get('if')) and 'exit 1' in str(x.get('run')) for x in steps)
    page=(ROOT/'pages/17_系統健康檢查.py').read_text();assert 'from godpick_h249_queue import dispatch_page17 as dispatch_auto_scheduler_wakeup' in page and 'queue_view(' in page

def test_acceptance_workflow_is_readonly_and_native_isolated():
    wf=yaml.safe_load((ROOT/'.github/workflows/h250_acceptance.yml').read_text());assert wf['permissions']=={'contents':'read','actions':'read'}
    steps=wf['jobs']['acceptance']['steps'];native=next(x for x in steps if x.get('id')=='native');assert '1.59.2' in native['run'] and 'native.xml' in native['run']
    assert any('--native-junit h250_output/native.xml' in str(x.get('run')) for x in steps)

@pytest.mark.parametrize('tag,expected',[('', 'PASS'),('<skipped/>','PENDING'),('<failure/>','PENDING')])
def test_native_gate_rejects_missing_or_unpassed(tmp_path,tag,expected):
    p=tmp_path/'native.xml';p.write_text('<testsuite><testcase classname="tests.test_h250r3_table_guard" name="test_real_streamlit_native">'+tag+'</testcase></testsuite>')
    assert acceptance.native_gate(p)['status']==expected
    assert acceptance.native_gate(tmp_path/'absent')['status']=='PENDING'

def test_queue_exact_owner_attempt_for_idle_wake(setup):
    from godpick_h250r6_monitor import snapshot,WORKFLOW
    class API:
        def get(self,path,**kw):
            assert path=='/actions/runs/123/attempts/1'
            return {'id':123,'run_attempt':1,'path':WORKFLOW,'event':'schedule','status':'queued'},''
    assert snapshot(API(),'123',queue_owner='123.1')['available']
    assert not snapshot(API(),'124',queue_owner='123.1')['available']
    assert not snapshot(API(),'123',queue_owner='123.2')['available']

def test_request_view_never_returns_another_request(setup):
    store,_=setup;r,_=q.enqueue(store,'stock_master',NOW)
    assert q.request_view(store,r['id'])==r
    with pytest.raises(q.GuardError):q.request_view(store,'20261127-'+'0'*32)
