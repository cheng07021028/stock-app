import ast
import sys
import threading
from pathlib import Path
from types import ModuleType
from godpick_h258r31_page10 import run, TASK_LABELS, options, _LOCK
from godpick_h258r8_credentials import resolve_token

TOKEN='github_pat_synthetic_test_only'
ROOT=Path(__file__).resolve().parents[1]
def auth(**kw):return {'token':TOKEN,'branch':'runtime-data','state':'SECRETS_OK'}

def test_all_five_buttons_use_direct_local_service():
    tree=ast.parse((ROOT/'pages/10_推薦清單.py').read_text())
    calls=[n for n in ast.walk(tree) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name)]
    assert not any(n.func.id=='dispatch_one' for n in calls)
    jobs=[n.args[1].value for n in calls if n.func.id=='render_run']
    assert len(jobs)==5 and set(jobs)==set(TASK_LABELS)
    assert jobs.count('recommend_list_n_day')==3

def test_each_kind_direct_no_scheduler_config():
    seen=[]
    def task(k,cfg,*,r10):
        seen.append(k);assert r10 and cfg['_h258r31_page_local'] and cfg['h258r30_reconcile']
        assert cfg['archive_max_rows']==5000 and cfg['adjusted_query_seconds']==90
        return {'ok':True,'warning':True,'message':'still pending','details':{'outcome':'PARTIAL_SAVED','authority_count':2225,'confirmed':2,'diagnostics':{'QUOTE_PENDING':8}}}
    for k in TASK_LABELS:
        r=run(k,task_fn=task,auth_fn=auth)
        assert r['status']=='WARNING' and r['confirmed']==2 and r['stats']=={'QUOTE_PENDING':8}
    assert seen==list(TASK_LABELS)

def test_missing_or_wrong_branch_never_calls_engine():
    def fail(*a,**kw):raise AssertionError('must not run')
    for a in ({'token':'','state':'MISSING','branch':'runtime-data'},{'token':TOKEN,'state':'SECRETS_OK','branch':'main'}):
        assert run(next(iter(TASK_LABELS)),task_fn=fail,auth_fn=lambda **kw:a)['status']=='BLOCKED'

def test_concurrent_click_is_rejected():
    assert _LOCK.acquire(False)
    try:assert run(next(iter(TASK_LABELS)),auth_fn=auth)['status']=='BUSY'
    finally:_LOCK.release()

def test_cas_rejection_not_success_and_token_redacted():
    r=run(next(iter(TASK_LABELS)),auth_fn=auth,task_fn=lambda *a,**kw:{'ok':False,'message':'conflict '+TOKEN,'details':{'outcome':'REMOTE_PENDING','confirmed':0}})
    assert r['status']=='BLOCKED' and TOKEN not in str(r) and r['confirmed']==0

def test_live_module_supersedes_stale_module(monkeypatch):
    old=ModuleType('streamlit');old.secrets={};old._stock_app_headless_shim=True
    live=ModuleType('streamlit');live.secrets={'GITHUB_TOKEN':TOKEN}
    monkeypatch.setitem(sys.modules,'streamlit',live)
    assert resolve_token(st=old,environ={})['token']==TOKEN
    live.secrets={'GITHUB_TOKEN':'***'}
    assert resolve_token(st=old,environ={'GITHUB_TOKEN':TOKEN})['state']=='SECRETS_INVALID'
    live.secrets={}
    assert resolve_token(st=old,environ={})['state']=='MISSING'

def test_real_engine_all_three_local_with_mock_authority_and_sources(monkeypatch,tmp_path):
    import copy
    from unittest.mock import patch
    import test_h250r7_tracking as t
    import godpick_h250r7_tracking as r
    import godpick_h258_calendar as cal
    import godpick_h258r28_actions as actions
    import godpick_auto_update_tasks as tasks
    obj=t.Authority();obj.setUp();obj.rows=[t.row('A'),t.row('B')]
    a=t.archive();a.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    monkeypatch.delenv('GITHUB_ACTIONS',raising=False)
    monkeypatch.setattr(cal,'refresh',lambda *a,**kw:{'refresh':'VERIFIED','errors':{}})
    monkeypatch.setattr(r,'load_archive',lambda *a,**kw:a0)
    a0=a
    monkeypatch.setattr(r,'recover_live_gaps',lambda *args,**kw:(a0,{'requests':1,'verified':1,'local_manual':kw['local_manual']}))
    monkeypatch.setattr(actions,'collect',lambda *args,**kw:({},{}))
    monkeypatch.setattr(r,'fetch_adjusted',lambda *a,**kw:None)
    def direct(kind,cfg,*,r10):
        # Actual R30/R31 planner, exact_commit and report; mock remote CAS and archive only.
        cfg['adjusted_max_symbols']=0
        return r.task(kind,cfg,root=tmp_path,r10=r10)
    with patch.dict(sys.modules,{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':tasks}):
        for kind in TASK_LABELS:
            obj.commit_calls.clear();phases=[]
            res=run(kind,task_fn=direct,auth_fn=auth,progress=lambda n,label:phases.append(n))
            assert res['status'] in ('SUCCESS','WARNING'),res
            assert len(obj.commit_calls)==1 and obj.commit_calls[0][4]==set()
            final=obj.commit_calls[0][3]
            assert [x['record_id'] for x in final]==['A','B']
            assert [x['推薦價格'] for x in final]==[100,100]
            assert phases==sorted(phases) and 82 in phases and phases[-1]==100
        obj.commit_calls.clear();obj.p.records_authority_verification_h240=lambda:{'status':'BLOCKED'}
        assert run(next(iter(TASK_LABELS)),task_fn=direct,auth_fn=auth)['status']=='BLOCKED'
        assert not obj.commit_calls
