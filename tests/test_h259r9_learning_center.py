import sys
from types import SimpleNamespace
from unittest.mock import Mock
import pytest
import godpick_h259r9_learning_center as c

@pytest.fixture
def deps(monkeypatch):
    import godpick_auto_scheduler as s
    import godpick_auto_update_tasks as t
    import godpick_global_update_service as g
    import godpick_h258r21_full_scope as a
    rows=[{'record_id':'verified'}]
    lock=Mock(return_value=(True,''));release=Mock();touch=Mock()
    monkeypatch.setattr(s,'_acquire_lock',lock);monkeypatch.setattr(s,'_release_lock',release);monkeypatch.setattr(s,'_touch_lock',touch)
    authority=Mock(return_value=(rows,[],False));monkeypatch.setattr(t,'_ensure_records_authority_safe',authority)
    verify=Mock(return_value={'status':'VERIFIED'});monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(records_authority_verification_h240=verify))
    f=Mock(return_value={'ok':True,'warning':True});l=Mock(return_value={'ok':True,'warning':False})
    full=Mock(return_value={'ok':True,'warning':True,'details':{'x':1}});aux=Mock(return_value={'ok':True,'results':{}})
    monkeypatch.setattr(g,'step_feedback_profile',f);monkeypatch.setattr(g,'step_learning_profile',l);monkeypatch.setattr(t,'task_feedback_learning',full);monkeypatch.setattr(a,'refresh_auxiliary',aux)
    return SimpleNamespace(**locals())

def test_maintenance_and_busy_block(deps):
    assert c.status(c.execute('feedback'))=='BLOCKED';deps.lock.assert_not_called()
    deps.lock.return_value=False,'busy'
    assert c.status(c.execute('feedback',maintenance_confirmed=True))=='BLOCKED';deps.f.assert_not_called();deps.release.assert_not_called()

@pytest.mark.parametrize('action,fn',[('feedback','f'),('learning','l')])
def test_isolated(action,fn,deps):
    r=c.execute(action,maintenance_confirmed=True);assert r['source']=='PAGE08_MANUAL'
    getattr(deps,fn).assert_called_once_with(deps.t.BASE_DIR,records=deps.rows)
    getattr(deps,'l' if fn=='f' else 'f').assert_not_called();deps.full.assert_not_called();deps.release.assert_called_once()
    assert c.status(r)==('WARNING' if fn=='f' else 'SUCCESS')

@pytest.mark.parametrize('action',['feedback','learning','h82_adaptive_learning','h89_selection_execution'])
def test_unverified_never_writes(action,deps):
    deps.verify.return_value={'status':'PENDING'}
    assert c.status(c.execute(action,maintenance_confirmed=True))=='BLOCKED'
    deps.f.assert_not_called();deps.l.assert_not_called();deps.aux.assert_not_called();deps.release.assert_called_once()

def test_full_exact_adapter(deps):
    r=c.execute('full',maintenance_confirmed=True);deps.full.assert_called_once_with({'h258r21_full_scope':True});assert c.status(r)=='WARNING' and r['details']=={'x':1};deps.release.assert_called_once()

@pytest.mark.parametrize('action',['h83_news','h82_adaptive_learning','h89_selection_execution'])
def test_aux_independent(action,deps):
    r=c.execute(action,maintenance_confirmed=True);assert c.status(r)=='SUCCESS'
    deps.aux.assert_called_once_with([] if action=='h83_news' else deps.rows,selected=(action,));deps.release.assert_called_once()

def test_release_after_exception(deps):
    deps.f.side_effect=TimeoutError
    assert c.status(c.execute('feedback',maintenance_confirmed=True))=='FAILED';deps.release.assert_called_once()

@pytest.mark.parametrize('local,remote,hash_,expected',[({'x':1},{'x':1},'1','SUCCESS'),({'x':2},{'x':1},'1','WARNING'),({'x':1},{'x':1},'bad','WARNING'),(None,None,'1','WARNING')])
def test_readback(local,remote,hash_,expected,monkeypatch):
    p=SimpleNamespace(read_local_json=lambda *a:(local,'',None),read_github_json=lambda path,*a:({'payload_hash':hash_} if path.endswith('_state') else remote,''),_json_hash=lambda v:str(v['x']),_state_file_for=lambda p:p+'_state')
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',p)
    assert c.status(c.execute('verify'))==expected

def test_actual_sample_counts():
    import godpick_performance_feedback as f
    import godpick_learning_system as l
    rows=[{'推薦日期':'2026-11-01','股票代號':'1111'}, {'推薦日期':'2026-11-01','股票代號':'2222','推薦後1日%':5,'是否納入可執行績效':'否'}]
    q=f.build_godpick_performance_profile(rows)['data_quality']
    assert q['total_records']==sum(q[k] for k in ('excluded_stale_reference','excluded_no_return','excluded_ineligible','excluded_nonpositive_weight','trusted_records'))
    q=l.build_experience_profile(rows)['sample_diagnostics'];assert q['total_records']==sum(q[k] for k in ('invalid_rows','excluded_stale_reference','excluded_no_outcome','excluded_ineligible','eligible_samples'));assert q['eligible_samples']==0


def test_r11_sample_audit_no_model_writes(deps):
    r=c.execute('sample_audit',maintenance_confirmed=True)
    assert r['ok'] is True and r['details']['evidence_audit']['input_count']==1
    assert r['details']['evidence_audit']['rows'][0]['T+1']=='IDENTITY_PENDING'
    deps.f.assert_not_called();deps.l.assert_not_called();deps.aux.assert_not_called();deps.full.assert_not_called();deps.release.assert_called_once()
