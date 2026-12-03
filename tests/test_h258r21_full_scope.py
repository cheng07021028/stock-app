"""R21 fixed manual scope, no central plan dependence, exact safe fresh requests."""
import copy
from types import SimpleNamespace
from unittest.mock import patch
from pathlib import Path
import pytest
import godpick_h249_queue as q
import godpick_h258r13_direct as d
import godpick_auto_scheduler as s
import godpick_h258r21_full_scope as f
import godpick_h250r6_monitor as m
from test_h249_queue import MemoryHTTP, NOW, IDENTITY
from test_h258r1_monitor import UI, RID, row


def test_full_plan_independent_of_disabled_and_invalid_settings(monkeypatch):
    for name in ('load_settings','load_status','load_history','run_due_jobs'):
        monkeypatch.setattr(s,name,lambda *a,**kw:pytest.fail('central read'))
    cfg=f.full_config();plan=f.full_plan()
    assert len(plan)==14 and set(plan)==set(s.JOB_LABELS) and plan[-1]=='godpick_recommendation'
    cfg['jobs']['macro_full']['enabled']=False
    assert f.full_config()['jobs']['macro_full']['enabled'] is True


def test_new_request_does_not_erase_old_claim(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW)
    store=q.Store('test','owner','repo',http=MemoryHTTP())
    old,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE)
    assert q.claim(store,old['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    q.note_force_plan(store,old['id'],IDENTITY,['stock_master'])
    q.note_job(store,old['id'],IDENTITY,'stock_master','STARTED')
    snapshot=copy.deepcopy(q.request_view(store,old['id']))
    fresh,new=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True)
    another,new2=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True)
    assert new and new2 and len({old['id'],fresh['id'],another['id']})==3
    assert fresh['full_scope'] is True and fresh['state']=='QUEUED'
    assert q.request_view(store,old['id'])==snapshot
    assert q.claim(store,fresh['id'],d.MODE,'124.1',NOW,route=d.ROUTE)
    assert not q.claim(store,fresh['id'],d.MODE,'124.1',NOW,route=d.ROUTE) is None  # same claim, no jobs yet
    q.note_force_plan(store,fresh['id'],'124.1',['stock_master'])
    q.note_job(store,fresh['id'],'124.1','stock_master','STARTED')
    assert not q.claim(store,fresh['id'],d.MODE,'124.1',NOW,route=d.ROUTE)


def test_full_scope_runs_14_even_with_disabled_jobs_and_custom_dependencies(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP())
    r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True)
    assert q.claim(store,r['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    cfg=f.full_config();plan=f.full_plan();calls=[]
    for job in cfg['jobs'].values():job.update(enabled=False,require_dependencies=True,dependencies=['nonexistent'])
    def handler(k,o):calls.append((k,o));return {'ok':True}
    doc,ok=d.execute(store,r['id'],IDENTITY,cfg,plan,{k:lambda o,k=k:handler(k,o) for k in plan},full_scope=True)
    assert ok and [k for k,_ in calls]==plan and len(calls)==14
    options=dict(calls)
    assert options['official_factors']['official_options']['limit']==0
    assert all(options['official_factors']['official_options'][k] for k in ('include_institutional','include_revenue','include_valuation'))
    assert options['super_ai_context']['fetch_etf'] is True
    assert options['record_performance']['stale_minutes']==0
    assert options['recommend_list_n_day']['archive_max_rows']==5000
    assert options['durability_retry']['max_sync_per_run']==12
    assert options['godpick_recommendation']['force_full_market'] is False
    assert d.validate_result(doc,q.request_view(store,r['id']))


def test_full_scope_core_failure_still_blocks_formal_and_other_jobs_continue(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP())
    r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True);q.claim(store,r['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    plan=f.full_plan();calls=[]
    def handler(k,o):calls.append(k);return {'ok':k!='macro_full'}
    doc,ok=d.execute(store,r['id'],IDENTITY,f.full_config(),plan,{k:lambda o,k=k:handler(k,o) for k in plan},full_scope=True)
    assert not ok and calls==plan[:-1] and doc['results'][-1]['status']=='BLOCKED'


def test_worker_main_ignores_central_saved_settings(monkeypatch):
    import godpick_auto_update_tasks as tasks
    import godpick_h250r7_tracking as tracking
    import godpick_h250r5_manual as old
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.setenv('GITHUB_RUN_ID','123');monkeypatch.setenv('GITHUB_RUN_ATTEMPT','1')
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP())
    r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True)
    monkeypatch.setenv('GODPICK_DIRECT_REQUEST',r['id']);monkeypatch.setattr(q.Store,'worker',classmethod(lambda cls:store))
    monkeypatch.setattr(old,'verify_restored_settings',lambda *a:pytest.fail('central config verified'))
    monkeypatch.setattr(old,'plan_enabled',lambda *a,**kw:pytest.fail('central plan'))
    monkeypatch.setattr(tracking,'install_handlers',lambda *a:None)
    monkeypatch.setattr(tasks,'TASK_HANDLERS',{k:lambda opts:{'ok':True} for k in f.full_plan()})
    monkeypatch.setattr(m.ProgressPublisher,'worker',classmethod(lambda cls,labels:None))
    assert d.main()==0 and q.request_view(store,r['id'])['planned_jobs']==f.full_plan()


def test_button_available_with_old_unverified_request_and_active_run():
    st=UI({'ok':True,'request_id':RID,'message':'舊派工'})
    r={**row(),'route':'direct_r13'}
    with patch.object(m,'get_queue_snapshot',return_value={'available':True,'row':r}),patch.object(m,'get_snapshot',return_value={'available':False}),patch.object(m,'recent_requests',return_value={'available':True,'rows':[r]}):
        m.render_panel(st,{},s.JOB_LABELS,lambda **kw:pytest.fail('unexpected dispatch'),lambda *a:pytest.fail('central plan'),lambda **kw:('123','active'),full_scope=True)
    assert not st.buttons['h250r5_force_enabled']['disabled']
    assert '安全排隊' in str(st.messages)


def test_full_scope_button_dispatch_when_activity_probe_unknown():
    class ClickUI(UI):
        def button(self,label,**kw):
            super().button(label,**kw);return kw.get('key')=='h250r5_force_enabled'
    st=ClickUI();calls=[]
    def dispatch(**kw):
        calls.append(kw);kw['receipt'].update(request_id=RID,full_scope=True);return True,'新派工'
    with patch.object(m,'recent_requests',return_value={'available':False,'rows':[]}):
        m.render_panel(st,{},s.JOB_LABELS,dispatch,lambda *a:pytest.fail('central plan'),lambda **kw:(None,'HTTP 404'),full_scope=True)
    assert len(calls)==1 and calls[0]['full_scope'] is True and st.session_state['_r5_receipt']['request_id']==RID


def test_auxiliary_force_and_remote_confirmation_independent(monkeypatch):
    import sys
    import godpick_h83_autofresh as h83
    p=SimpleNamespace(save_named_json_permanent=None)
    monkeypatch.setitem(sys.modules,"godpick_persistence_service",p)
    rows=[{'record_id':'verified'}];calls=[]
    monkeypatch.setattr(h83,'refresh_news_cache',lambda **kw:(calls.append(('news',kw)) or {'ok':False}))
    a=SimpleNamespace(STATE_FILE='h82.json',STATE_FIRESTORE_DOC='h82',records_source_signature=lambda:'sig',build_learning_state=lambda r,**kw:(calls.append(('h82',r,kw)) or {'version':'a'}))
    b=SimpleNamespace(STATE_FILE='h89.json',STATE_DOC='h89',build_learning_state=lambda r:(calls.append(('h89',r)) or {'version':'b'}))
    monkeypatch.setitem(sys.modules,'godpick_h82_adaptive_learning',a);monkeypatch.setitem(sys.modules,'godpick_h89_selection_execution_core',b)
    monkeypatch.setattr(p,'save_named_json_permanent',lambda path,*args,**kw:SimpleNamespace(local_ok=True,github_ok=path=='h82.json',permanent_ok=True))
    out=f.refresh_auxiliary(rows)
    assert out['results']=={'h83_news':False,'h82_adaptive_learning':True,'h89_selection_execution':False}
    assert calls[0]==('news',{'force':True,'strict_remote':True}) and calls[1][1] is rows and calls[2][1] is rows
    assert not out['ok']


def test_auxiliary_settings_disables_duplicate_core_and_keeps_quality():
    cfg={'refresh':{'macro_full':True,'performance_feedback':True},'quality':{'test':1},'auto_refresh_news':True,'auto_refresh_h82_learning':True}
    result=f.auxiliary_settings(cfg,refresh=False)
    assert not any(result['refresh'].values()) and not result['auto_refresh_news'] and not result['auto_refresh_h82_learning']
    assert cfg['refresh']['macro_full'] and result['quality']==cfg['quality']


def test_durability_excludes_scheduler_settings_but_reports_excluded(monkeypatch,tmp_path):
    import godpick_durability_service as ds
    excluded='data/config/godpick_auto_scheduler_settings.json'
    audit={'rows':[{'critical':True,'exists':True,'remote_confirmed':False,'file':excluded}], 'critical_total':1,'critical_remote_confirmed':0}
    monkeypatch.setattr(ds,'audit_core_durability',lambda **kw:audit)
    monkeypatch.setattr(ds,'_read_json',lambda *a,**kw:pytest.fail('must not read skipped config for write'))
    r=ds.sync_unconfirmed_critical_bounded(base_dir=tmp_path,skip_paths={excluded})
    assert r['attempted']==0 and r['remaining']==0 and r['excluded_pending']==1 and r['audit']==audit


def test_panel_is_rendered_before_central_settings():
    src=(Path(__file__).parents[1]/'pages/17_系統健康檢查.py').read_text()
    assert src.index('_r5_render_button(st,{},_r21_labels')<src.index('_auto_cfg = load_auto_scheduler_settings(refresh_remote=True)')


def test_full_scope_rejects_partial_plan_before_business(monkeypatch):
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP())
    r,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE,full_scope=True);q.claim(store,r['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    with pytest.raises(q.GuardError):d.execute(store,r['id'],IDENTITY,f.full_config(),['stock_master'],{'stock_master':lambda o:pytest.fail('partial invocation')},full_scope=True)
    assert q.request_view(store,r['id'])['jobs']=={}


def test_page17_direct_route_passes_full_scope(monkeypatch):
    calls=[]
    monkeypatch.setattr(d,'dispatch',lambda **kw:(calls.append(kw) or (True,'direct')))
    assert q.dispatch_page17(token='test',owner='owner',repo='repo',manual_job=d.MODE,wakeup_source='page17_h250r5_force_enabled',full_scope=True)[0]
    assert calls[0]['full_scope'] is True


def test_aux_substage_valid_and_safe_message():
    from godpick_h258r9_execution import valid_stage
    assert valid_stage('feedback_learning','R21 h83_news') and valid_stage('feedback_learning','R21 h89_selection_execution')
    assert not valid_stage('macro_full','R21 h83_news') and not valid_stage('feedback_learning',{})
    text='AI績效回饋｜H258R21新聞及H82/H89 待核｜H83新聞 SUCCESS｜H82學習 PENDING｜H89學習 SUCCESS'
    assert m.safe_tracking_message('feedback_learning',text)=='H258R21｜新聞及H82/H89 待核｜H83新聞 SUCCESS｜H82學習 PENDING｜H89學習 SUCCESS'


def test_news_runs_without_record_authority_but_no_models(monkeypatch):
    import sys
    import godpick_h83_autofresh as h83
    monkeypatch.setattr(h83,'refresh_news_cache',lambda **kw:{'ok':True})
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',None)
    result=f.refresh_auxiliary([])
    assert result['results']=={'h83_news':True,'h82_adaptive_learning':False,'h89_selection_execution':False}
    assert not result['ok']
