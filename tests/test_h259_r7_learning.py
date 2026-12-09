"""H259-R7: verified snapshot, separate sample/readback/execution outcomes."""
import json
import sys
from types import SimpleNamespace
import pytest


def test_feedback_uses_authority_and_retains_research(monkeypatch,tmp_path):
    import godpick_performance_feedback as f
    monkeypatch.chdir(tmp_path)
    old={'推薦日期':'2026-12-01','股票代號':'1111','record_id':'old'}
    new={'推薦日期':'2026-12-08','股票代號':'2330','record_id':'new'}
    research={'推薦日期':'2026-12-08','股票代號':'2222','推薦模式':'股神校正研究','校正樣本類型':'C｜近門檻'}
    (tmp_path/f.DEFAULT_RECORD_PATH).write_text(json.dumps([old]))
    (tmp_path/f.DEFAULT_CALIBRATION_PATH).write_text(json.dumps([research]))
    seen=[]
    monkeypatch.setattr(f,'build_godpick_performance_profile',lambda rows:seen.extend(rows) or {'available':False})
    profile,result=f.refresh_godpick_performance_profile(records=[new])
    assert result[0] and seen==[research,new]
    cache=json.loads((tmp_path/f.DEFAULT_PROFILE_CACHE_PATH).read_text())
    assert cache['source_signature']=='H259_R7_AUTHORITY_SNAPSHOT_UNBOUND'
    (tmp_path/f.DEFAULT_RECORD_PATH).write_text(json.dumps([new]))
    _,result=f.refresh_godpick_performance_profile(records=[new]);assert result[0]
    cache=json.loads((tmp_path/f.DEFAULT_PROFILE_CACHE_PATH).read_text());assert cache['source_signature']==f._profile_source_signature(f.DEFAULT_RECORD_PATH)

@pytest.mark.parametrize('gh,permanent,expected',[(True,True,'成功'),(False,True,'待確認'),(True,False,'待確認')])
def test_learning_strict_github_receipt(monkeypatch,tmp_path,gh,permanent,expected):
    import godpick_learning_system as l
    seen=[];saves=[]
    monkeypatch.setattr(l,'build_experience_profile',lambda **kw:seen.append(kw['records']) or {'eligible_samples':0})
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(save_named_json_permanent=lambda *a,**kw:saves.append(kw) or SimpleNamespace(local_ok=True,github_ok=gh,permanent_ok=permanent)))
    rows=[{'record_id':'a'}]
    state,msg=l.refresh_learning_state_from_records(base_dir=tmp_path,records=rows,require_github=True)
    assert seen==[rows] and saves[0]['require_remote'] is True
    assert state['experience_profile']['eligible_samples']==0
    assert msg[-1]=='學習狀態永久保存：'+expected

@pytest.mark.parametrize('messages,samples,expected,warning',[
    (['學習狀態永久保存：成功','Hash確認完成'],6,'VERIFIED',False),
    (['學習狀態永久保存：待確認'],6,'PENDING',True),
    (['學習狀態永久保存例外：Timeout'],6,'PENDING',True),
    (['學習狀態永久保存：成功','學習狀態永久保存：待確認'],6,'PENDING',True),
    (['未提供回執'],6,'UNPROVEN',True),
    (['學習狀態永久保存：成功'],0,'VERIFIED',True),
])
def test_learning_step_status(monkeypatch,tmp_path,messages,samples,expected,warning):
    import godpick_global_update_service as g
    seen=[]
    monkeypatch.setitem(sys.modules,'godpick_learning_system',SimpleNamespace(refresh_learning_state_from_records=lambda **kw:seen.append(kw) or ({'experience_profile':{'eligible_samples':samples}},messages)))
    rows=[{'record_id':'a'}]
    r=g.step_learning_profile(tmp_path,records=rows)
    assert r['ok'] and r['warning']==warning and r['persistence_status']==expected
    assert seen[0]['records'] is rows and seen[0]['require_github'] is True

@pytest.mark.parametrize('full',[True,False])
@pytest.mark.parametrize('trusted,eligible,persistence,ok',[(0,0,'VERIFIED',True),(0,0,'PENDING',True),(6,6,'VERIFIED',True),(6,6,'PENDING',True),(0,0,'UNPROVEN',False)])
def test_task_distinguishes_readiness_from_error(monkeypatch,full,trusted,eligible,persistence,ok):
    import godpick_auto_update_tasks as t
    import godpick_global_update_service as g
    import godpick_h258r21_full_scope as aux
    from godpick_h250r6_monitor import safe_tracking_message
    rows=[{'record_id':str(i)} for i in range(6)];seen=[]
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:(rows,[],False))
    monkeypatch.setattr(g,'step_feedback_profile',lambda base,*,records:seen.append(records) or {'ok':ok,'available':bool(trusted),'warning':not trusted,'sample_readiness':'AVAILABLE' if trusted else 'NO_ELIGIBLE_SAMPLES','profile_summary':{'可信樣本':trusted}})
    monkeypatch.setattr(g,'step_learning_profile',lambda base,*,records:seen.append(records) or {'ok':ok,'warning':not eligible or persistence!='VERIFIED','persistence_status':persistence,'sample_readiness':'AVAILABLE' if eligible else 'NO_ELIGIBLE_SAMPLES','learning_summary':{'可驗證樣本':eligible}})
    monkeypatch.setattr(aux,'refresh_auxiliary',lambda records:seen.append(records) or {'ok':True,'results':{k:True for k in ('h83_news','h82_adaptive_learning','h89_selection_execution')}})
    r=t.task_feedback_learning({'h258r21_full_scope':full})
    assert all(v is rows for v in seen) and len(seen)==(3 if full else 2)
    assert r['ok']==ok and r['warning']==(ok and (not trusted or not eligible or persistence!='VERIFIED'))
    assert '可信績效樣本未達門檻' not in r['message']
    assert r['details']['h259r7_readiness']['feedback_samples']==trusted
    assert 'GitHub保存 '+persistence in safe_tracking_message('feedback_learning',r['message'])
    assert ('GitHub學習狀態永久保存待核' in r['message'])==(persistence!='VERIFIED')


def test_empty_authority_no_model_rebuild(monkeypatch):
    import godpick_auto_update_tasks as t
    import godpick_global_update_service as g
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:([],[],False))
    monkeypatch.setattr(g,'step_feedback_profile',lambda *a,**k:pytest.fail('empty authority'))
    monkeypatch.setattr(g,'step_learning_profile',lambda *a,**k:pytest.fail('empty authority'))
    assert not t.task_feedback_learning()['ok']


def test_feedback_zero_samples_not_zero_win_rate(monkeypatch,tmp_path):
    import godpick_global_update_service as g
    monkeypatch.setitem(sys.modules,'godpick_performance_feedback',SimpleNamespace(refresh_godpick_performance_profile=lambda *a,**k:({'available':False,'message':'沒有合格報酬','baseline':{'sample':0}},(True,'快取寫入成功'))))
    r=g.step_feedback_profile(tmp_path,records=[{'record_id':'a'}]);assert r['ok'] and r['warning'] and r['sample_readiness']=='NO_ELIGIBLE_SAMPLES'
    assert '尚不可計算' in r['message'] and r['profile_reason']=='沒有合格報酬'
