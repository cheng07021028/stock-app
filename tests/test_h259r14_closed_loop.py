from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock
import sys
import pytest
import godpick_h259r14_closed_loop as c
from godpick_h259_r8_completion import sample_wait_only

DAY='2026-12-14'
NOW=datetime.fromisoformat(DAY+'T19:55:00+08:00')

@pytest.mark.parametrize('pair,due,unknown,market,expected',[(True,0,0,True,'READY'),(True,9,0,False,'PENDING'),(True,0,1,True,'PENDING'),(False,None,None,False,'PENDING'),(True,0,0,False,'PENDING')])
def test_dependency_truth(monkeypatch,tmp_path,pair,due,unknown,market,expected):
    import godpick_h259r12_research_audit as a
    monkeypatch.setattr(c,'archive_status',lambda *x:{'paired_ready':pair,'latest':DAY})
    monkeypatch.setattr(a,'current_audit',lambda *x,**kw:{'status':'AUDITED' if pair else 'ARCHIVE_PENDING','calendar':{'latest':DAY},'due_missing_periods':due,'unknown_periods':unknown})
    monkeypatch.setattr(a,'market_review',lambda *x,**kw:{'status':'SEALED_RESEARCH_ONLY' if market else 'STALE_OR_PENDING','snapshot_day':DAY if market else '2026-12-11'})
    r=c.audit_dependencies([{}],tmp_path,now=NOW)
    assert r['status']==expected and r['raw_ready']==(pair and due==0 and unknown==0)
    assert r['market_ready']==market and r['trade_authority_changed'] is False

@pytest.mark.parametrize('state,expected',[('PENDING',False),('READY',True)])
def test_no_sample_only_waiver_for_dependency_errors(state,expected):
    result={'ok':True,'warning':True,'details':{'feedback':{'ok':True,'cache_ok':True,'sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True},'learning':{'ok':True,'sample_readiness':'NO_ELIGIBLE_SAMPLES','persistence_status':'VERIFIED','warning':True}}}
    out=c.apply_audit(result,{'status':state,'issues':['H206_PENDING'] if state=='PENDING' else []})
    assert sample_wait_only(out)==expected and out['warning']
    assert 'h259r14_dependencies' not in result['details']
    assert c.apply_audit({'ok':False,'warning':False},{'status':'PENDING','issues':['H206_PENDING']})['ok'] is False

@pytest.fixture
def setup(monkeypatch,tmp_path):
    import godpick_h258r31_page10 as p10
    import godpick_h258_calendar as cal
    import godpick_h259_period as period
    import godpick_auto_update_tasks as t
    import godpick_h250r7_tracking as track
    p=SimpleNamespace(records_authority_verification_h240=Mock(return_value={'status':'VERIFIED'}))
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',p)
    state=Mock(return_value={'paired_ready':True,'latest':DAY});monkeypatch.setattr(c,'archive_status',state)
    refresh=Mock(return_value={'paired_ready':True,'latest':DAY});monkeypatch.setattr(cal,'refresh',refresh)
    authority=Mock(return_value=([{'record_id':'1'}],[],False));monkeypatch.setattr(t,'_ensure_records_authority_safe',authority)
    policy=Mock(return_value=None);monkeypatch.setattr(period,'read_policy',policy)
    tracker=Mock(return_value={'ok':True,'warning':False,'details':{'latest_official_day':DAY,'outcome':'VERIFIED_SAVED','confirmed':1}});monkeypatch.setattr(track,'task',tracker)
    audit=Mock(return_value={'status':'READY','archive':{'latest':DAY},'raw_ready':True,'market_ready':True,'current_audit':{},'market_review':{}});monkeypatch.setattr(c,'audit_dependencies',audit)
    learning=Mock(return_value={'ok':True,'warning':True,'details':{'learning':{'persistence_status':'VERIFIED'}}});monkeypatch.setattr(t,'task_feedback_learning',learning)
    return SimpleNamespace(**locals())

def test_chain_order_preserves_scope_and_warning(setup):
    r=c.run_local(setup.tmp_path)
    assert r['ok'] and r['warning'] and r['details']['scheduler_slots_changed'] is False
    assert [call.args[0] for call in setup.tracker.call_args_list]==list(c.TRACKERS)
    for call in setup.tracker.call_args_list:
        assert call.args[1]['_h259_scope']=='all' and call.args[1]['_h258r32_persist'] is True and call.kwargs['r10'] is True
    setup.learning.assert_called_once_with({'h258r21_full_scope':True,'h259r14_audit':True})
    setup.refresh.assert_not_called()
    assert not setup.p10._LOCK.locked()

@pytest.mark.parametrize('mode',['archive','authority','tracker','raw','clock','policy','busy'])
def test_chain_stops_safely(setup,mode):
    if mode=='archive':setup.state.return_value={'paired_ready':False};setup.refresh.return_value={'paired_ready':False}
    if mode=='authority':setup.p.records_authority_verification_h240.return_value={'status':'PENDING'}
    if mode=='tracker':setup.tracker.return_value={'ok':False,'details':{'outcome':'REMOTE_PENDING'}}
    if mode=='raw':setup.audit.return_value={'status':'PENDING','archive':{'latest':DAY},'raw_ready':False,'current_audit':{},'market_review':{}}
    if mode=='clock':setup.tracker.return_value={'ok':True,'details':{'latest_official_day':'2026-12-11'}}
    if mode=='policy':setup.policy.side_effect=[None,{'start_date':DAY}]
    if mode=='busy':assert setup.p10._LOCK.acquire(False)
    try:
        r=c.run_local(setup.tmp_path);assert not r['ok'];setup.learning.assert_not_called()
        if mode in ('archive','authority','policy','busy'):setup.tracker.assert_not_called()
        if mode in ('clock','tracker'):assert setup.tracker.call_count==1
    finally:
        if mode=='busy':setup.p10._LOCK.release()
    assert not setup.p10._LOCK.locked()

def test_pending_market_remains_warning(setup):
    setup.audit.return_value.update(status='PENDING',market_ready=False)
    setup.learning.return_value={'ok':True,'warning':False,'details':{}}
    r=c.run_local(setup.tmp_path);assert r['ok'] and r['warning'];setup.learning.assert_called_once()

def test_policy_scope(setup):
    setup.policy.return_value={'start_date':'2026-12-07'}
    assert c.run_local(setup.tmp_path)['ok']
    assert all(x.args[1]['_h259_scope']=='current' and x.args[1]['_h259_expected_policy']==setup.policy.return_value for x in setup.tracker.call_args_list)

@pytest.mark.parametrize('market,expected',[('2026-12-11',False),(DAY,True)])
def test_workflow_same_session_guard(monkeypatch,tmp_path,market,expected):
    import godpick_h259r12_research_audit as a
    monkeypatch.setattr(c,'archive_status',lambda *x:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(a,'market_review',lambda *x,**kw:{'status':'SEALED_RESEARCH_ONLY','snapshot_day':market})
    assert c.check_h206(tmp_path,require_snapshot=True)[0]==expected

def test_page08_action_uses_existing_lock(monkeypatch,tmp_path):
    import godpick_h259r9_learning_center as page
    import godpick_auto_scheduler as sched
    import godpick_auto_update_tasks as task
    run=Mock(return_value={'ok':True,'warning':True,'details':{}});monkeypatch.setattr(c,'run_local',run)
    monkeypatch.setattr(sched,'_acquire_lock',lambda:(True,''));monkeypatch.setattr(sched,'_touch_lock',lambda *x:None)
    release=Mock();monkeypatch.setattr(sched,'_release_lock',release);monkeypatch.setattr(task,'BASE_DIR',tmp_path)
    assert page.status(page.execute('closed_loop'))=='BLOCKED';run.assert_not_called()
    assert page.status(page.execute('closed_loop',maintenance_confirmed=True))=='WARNING';run.assert_called_once_with(tmp_path);release.assert_called_once()

def test_central_option_without_mutating_settings(monkeypatch):
    import godpick_auto_scheduler as sched
    import godpick_auto_update_tasks as t
    handler=Mock(return_value={'ok':True,'warning':True});monkeypatch.setitem(t.TASK_HANDLERS,'feedback_learning',handler)
    monkeypatch.setattr(sched,'_touch_lock',lambda *x:None)
    options={'custom':3};job={'options':options}
    result=sched._execute_one('feedback_learning',job,{'_h248_single_attempt':True})
    assert result['ok'];handler.assert_called_once_with({'custom':3,'h259r14_audit':True});assert options=={'custom':3}

def test_workflow_event_and_guard():
    import yaml
    from pathlib import Path
    p=Path(__file__).resolve().parents[1]/'.github/workflows/h206_market_gap.yml';w=yaml.safe_load(p.read_text())
    assert w[True]['workflow_run']['types']==['completed']
    j=w['jobs']['audit'];assert "conclusion == 'success'" in j['if'] and 'head_repository.full_name == github.repository' in j['if']
    names=[v.get('name','') for v in j['steps']]
    assert names.index('R14 verify same-session H206 before publication')<names.index('Publish only public market report')


def test_progress_summary_keeps_pending_reason():
    from godpick_h250r6_monitor import safe_tracking_message
    result=c.apply_audit({'ok':True,'warning':True,'message':'｜H259-R7 可信回饋 0 筆／經驗樣本 0 筆／GitHub保存 VERIFIED'},
        {'status':'PENDING','current_audit':{'due_missing_periods':9},'issues':['N_DAY_EVIDENCE_PENDING','H206_PENDING'],'market_ready':False})
    assert 'N日待補 9／H206 PENDING' in safe_tracking_message('feedback_learning',result['message'])


def test_central_audit_scope_and_compact_receipt(monkeypatch,tmp_path):
    import godpick_h259_period as period
    p=SimpleNamespace(records_authority_verification_h240=lambda:{'status':'VERIFIED','count':1},records_authority_signature=lambda:'sig')
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',p)
    monkeypatch.setattr(period,'read_policy',lambda p:None)
    audit=Mock(return_value={'status':'READY','current_audit':{'rows':[{'股票代號':'2330'}],'due_missing_periods':0}})
    monkeypatch.setattr(c,'audit_dependencies',audit)
    out=c.central_audit([{}],tmp_path)
    assert out['status']=='READY' and out['current_audit']=={'due_missing_periods':0}
    p.records_authority_signature=Mock(side_effect=['1','2'])
    assert c.central_audit([{}],tmp_path)['issues']==['AUTHORITY_CHANGED']


def test_r13_exact_diagnostic_counts(tmp_path,monkeypatch):
    """A locally captured acceptance shape: nine due gaps, 46 not due, 15 verified."""
    import godpick_h259r12_research_audit as a
    captured={'status':'AUDITED','calendar':{'latest':DAY},'due_missing_periods':9,'unknown_periods':0,'not_due_periods':46,'counts':{'1':{'VERIFIED':9,'PROOF_PENDING':3,'NOT_DUE':2},'3':{'VERIFIED':6,'PROOF_PENDING':2,'NOT_DUE':6},'5':{'PROOF_PENDING':4,'NOT_DUE':10},'10':{'NOT_DUE':14},'20':{'NOT_DUE':14}}}
    monkeypatch.setattr(c,'archive_status',lambda *x:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(a,'current_audit',lambda *x,**k:captured)
    monkeypatch.setattr(a,'market_review',lambda *x,**k:{'status':'STALE_OR_PENDING','snapshot_day':'2026-12-11'})
    r=c.audit_dependencies([{}]*14,tmp_path,now=NOW)
    assert r['issues']==['N_DAY_EVIDENCE_PENDING','H206_PENDING'] and not r['raw_ready']
    assert r['current_audit']['due_missing_periods']==9
