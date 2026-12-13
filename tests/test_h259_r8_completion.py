from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
from unittest.mock import Mock
import copy
import pytest
import godpick_auto_scheduler as sched
from godpick_h259_r8_completion import (sample_wait_only, sealed_decision, normal_empty_selection,
    add_advisory, record_scheduled_seal, saved_seal_day, final_slot_gaps, SAMPLE_ADVISORY)
from godpick_h248_retry_policy import classify, decision
from godpick_h166_operational_readiness import evaluate_operational_readiness
from test_h138_unattended import setup, NOW, CFG, MockGitHub, ok_eod
from godpick_h138_unattended_bridge import seal_scheduled_decision

TW=ZoneInfo('Asia/Taipei'); DAY=NOW.date().isoformat()


def wait_result():
    return {'ok':True,'warning':True,'details':{'feedback':{'ok':True,'cache_ok':True,'sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True},'learning':{'ok':True,'sample_readiness':'NO_ELIGIBLE_SAMPLES','persistence_status':'VERIFIED','warning':True}}}


def actual_sealed():
    d,ns=setup();d.update(record_integrity_failure=False,warning=True,display_count=0,record_added=0,candidate_count=2260,universe_count=2369)
    api=MockGitHub();d['h138_auto_seal']=seal_scheduled_decision(d,ns,now=NOW,transport=api,config=CFG,eod_checker=ok_eod)
    assert api.writes==1 and d['h138_auto_seal']['confirmed'] is True
    return d


def test_no_actionable_and_sample_wait_do_not_corrupt_success():
    d=actual_sealed();assert sealed_decision(d) and normal_empty_selection(d)
    assert sample_wait_only(wait_result())
    result=add_advisory({'ok':True,'warning':False,'details':d},SAMPLE_ADVISORY)
    assert not result['warning'] and SAMPLE_ADVISORY in result['message']
    assert add_advisory(result,'真實非核心保存失敗')['warning']
    d['h138_auto_seal']['confirmed']=False
    assert not sealed_decision(d) and not normal_empty_selection(d)
    assert add_advisory(result,SAMPLE_ADVISORY)['warning']


@pytest.mark.parametrize('key,value',[('persistence_status','PENDING'),('ok',False),('sample_readiness','UNKNOWN')])
def test_learning_errors_never_waived(key,value):
    r=wait_result();r['details']['learning'][key]=value
    assert not sample_wait_only(r)


def test_cache_and_auxiliary_require_success():
    r=wait_result();r['details']['feedback']['cache_ok']=False;assert not sample_wait_only(r)
    r=wait_result();r['details']['r21_auxiliary']={'ok':False};assert not sample_wait_only(r)


@pytest.mark.parametrize('key,value',[('confirmed',False),('run_id','OTHER'),('research_day','2026-10-19'),('remote_status','REMOTE_UNCONFIRMED'),('path','unknown'),('source_type','DIRECT_MANUAL_PAGE07_H126')])
def test_receipt_identity_required(key,value):
    d=actual_sealed();d['h138_auto_seal'][key]=value;assert not sealed_decision(d)


def row():
    return {'job':'godpick_recommendation','slot':DAY+' 20:55','finished_at':DAY+' 21:45:00','status':'SUCCESS','batch_id':'123.1'}


def test_record_scheduled_proof_never_manual_simulated_or_failed():
    d=actual_sealed();r={'ok':True,'details':d};state={}
    for kwargs in ({'force':True},{'simulate':True}):
        record_scheduled_seal(state,r,row(),**kwargs);assert not state
    record_scheduled_seal(state,{'ok':False,'details':d},row());assert not state.get('h259r8_last_scheduled_seal')
    record_scheduled_seal(state,r,row());assert saved_seal_day(state['h259r8_last_scheduled_seal'])==DAY
    record_scheduled_seal(state,{'ok':False,'details':d},row());assert saved_seal_day(state['h259r8_last_scheduled_seal'])==DAY
    assert not state['h259r8_last_scheduled_attempt']['confirmed']


def test_h166_seal_separate_from_batch_warning_and_missing_final_slots():
    d=actual_sealed();state={'last_status':'WARNING','last_success_at':'2026-10-19 22:38:08'}
    record_scheduled_seal(state,{'ok':True,'details':d},{**row(),'status':'WARNING'})
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS);cfg['enabled']=True
    status={'jobs':{'godpick_recommendation':state}}
    out=evaluate_operational_readiness(cfg,status,{},NOW)
    assert out['last_recommendation_success']==DAY and out['scheduled_seal_current']
    assert out['status']=='NOT_READY' # missing core and actual context remain blockers
    assert out['final_slot_gaps']
    weekend=datetime(2026,12,13,22,27,tzinfo=TW)
    gaps=final_slot_gaps(cfg,{'jobs':{},'completed_run_keys':[]},'2026-12-11',weekend)
    assert len(gaps)==14 and {'job':'godpick_recommendation','slot':'2026-12-11 20:55'} in gaps
    assert not final_slot_gaps({'enabled':False},{},'2026-12-11',weekend)


def test_final_gate_only_waives_structured_same_slot_learning_wait():
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS);cfg['enabled']=True
    for k,v in cfg['jobs'].items():v['enabled']=k in ('feedback_learning','godpick_recommendation');v['times']=['21:35']
    job={'last_status':'WARNING','last_slot':DAY+' 21:35','last_run_at':DAY+' 21:36:00','h259r8_warning_kind':'SAMPLE_WAIT_ONLY'}
    st={'jobs':{'feedback_learning':job},'completed_run_keys':['feedback_learning|'+DAY+' 21:35']}
    assert sched._recommendation_final_gate(cfg,st,NOW,'godpick_recommendation')==(True,SAMPLE_ADVISORY)
    job.pop('h259r8_warning_kind');assert 'H158' in sched._recommendation_final_gate(cfg,st,NOW,'godpick_recommendation')[1]
    st['completed_run_keys']=[];job['last_slot']=DAY+' 16:20';assert not sched._recommendation_final_gate(cfg,st,NOW,'godpick_recommendation')[0]


def test_preflight_retry_only_before_scan_and_bounded():
    r={'ok':False,'message':'H259R8_PRE_SCAN_EOD_PENDING｜PARTIAL_MARKET_DAY','details':{'h259r8_pre_scan_eod_pending':True,'scan_invoked':False}}
    assert classify('godpick_recommendation',r)['code']=='CONTINUATION'
    slot=NOW.replace(hour=20,minute=55)
    previous={'h248_scheduled':{'slot':slot.strftime('%Y-%m-%d %H:%M'),'code':'CONTINUATION','attempts':1,'at':(NOW-timedelta(minutes=21)).isoformat()}}
    assert decision('godpick_recommendation',previous,slot,NOW)['retry']
    previous['h248_scheduled']['attempts']=3;assert not decision('godpick_recommendation',previous,slot,NOW)['allow']
    r['details']['scan_invoked']=True;assert classify('godpick_recommendation',r)['code']!='CONTINUATION'
    assert classify('godpick_recommendation',{'ok':True,'warning':True,'message':'遠端封存尚未確認'})['code']=='DURABILITY_ONLY'


def test_preflight_actual_adapter_does_not_scan_or_write(monkeypatch):
    import godpick_auto_update_tasks as t
    import godpick_h138_unattended_bridge as h
    class Fixed(datetime):
        @classmethod
        def now(cls,tz=None):return NOW
    monkeypatch.setattr(t,'datetime',Fixed)
    monkeypatch.setattr(h,'verified_eod_with_recovery',lambda *a,**k:{'status':'EOD_RECOVERY_PENDING','recovery_status':'PARTIAL_MARKET_DAY'})
    authority=Mock(side_effect=AssertionError('authority must not run'))
    monkeypatch.setattr(t,'_ensure_records_authority_safe',authority)
    res=t.task_auto_recommendation({'h259r8_eod_slot_day':DAY})
    assert res['ok'] is False and classify('godpick_recommendation',res)['code']=='CONTINUATION'
    authority.assert_not_called()


def test_routine_journal_and_status_agree_in_full_run(monkeypatch):
    import godpick_h249_queue as q
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS);cfg['enabled']=True
    for k,v in cfg['jobs'].items():v['times']=['20:55']
    now=NOW;state={'jobs':{},'completed_run_keys':[]}; journal=[]
    monkeypatch.setattr(sched,'load_settings',lambda **_:copy.deepcopy(cfg))
    monkeypatch.setattr(sched,'load_status',lambda **_:state)
    monkeypatch.setattr(sched,'load_history',lambda **_:[])
    monkeypatch.setattr(sched,'_acquire_lock',lambda **_:(True,''))
    for k in ('_release_lock','_checkpoint_runtime','_touch_lock'):monkeypatch.setattr(sched,k,lambda *a,**kw:None)
    monkeypatch.setattr(sched,'now_text',lambda *a:NOW.strftime('%Y-%m-%d %H:%M:%S'))
    def execute(job,jc,gc):
        if job=='feedback_learning':r=wait_result()
        elif job=='godpick_recommendation':
            assert jc['options']['h259r8_eod_slot_day']==DAY
            r={'ok':True,'warning':False,'details':actual_sealed()}
        else:r={'ok':True}
        return {**r,'finished_at':DAY+' 21:45:00'}
    monkeypatch.setattr(sched,'_execute_one',execute)
    def guard(job,slot,force,batch,st,invoke):
        r=invoke();journal.append((job,r.get('warning',False)));return r
    monkeypatch.setattr(q,'guarded_execute',guard)
    out=sched.run_due_jobs(now=now)
    jobs={r['job']:r['status'] for r in out['executed']}
    assert jobs['godpick_recommendation']=='SUCCESS' and jobs['feedback_learning']=='WARNING'
    assert journal[-1]==('godpick_recommendation',False)
    assert saved_seal_day(out['status']['jobs']['godpick_recommendation']['h259r8_last_scheduled_seal'])==DAY


def test_real_journal_preflight_retry_then_confirmed_no_duplicate(monkeypatch):
    import godpick_h249_queue as q
    from test_h249_queue import MemoryHTTP
    from godpick_h248_retry_policy import record_result
    store=q.Store('offline','owner','repo',http=MemoryHTTP());slot=NOW.replace(hour=20,minute=55)
    time=[NOW];monkeypatch.setattr(q,'clock',lambda:time[0]);monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.delenv('GODPICK_H249_REQUEST',raising=False)
    monkeypatch.setattr(q.Store,'worker',classmethod(lambda cls:store))
    state={'jobs':{'godpick_recommendation':{}}};job=state['jobs']['godpick_recommendation'];calls=[]
    def pending():
        calls.append('preflight')
        return {'ok':False,'message':'H259R8_PRE_SCAN_EOD_PENDING','details':{'h259r8_pre_scan_eod_pending':True,'scan_invoked':False}}
    result=q.guarded_execute('godpick_recommendation',slot,False,'123.1',state,pending)
    record_result('godpick_recommendation',job,result,{'status':'FAILED','batch_id':'123.1','finished_at':NOW.isoformat()},slot)
    assert not result['ok'] and job['h248_scheduled']['code']=='CONTINUATION'
    time[0]=NOW+timedelta(minutes=20)
    def complete():
        calls.append('scan');return add_advisory({'ok':True,'warning':False,'details':actual_sealed()},SAMPLE_ADVISORY)
    result=q.guarded_execute('godpick_recommendation',slot,False,'124.1',state,complete)
    assert result['ok'] and not result['warning']
    path=q.journal_path('godpick_recommendation',slot,False,'124.1')
    assert [a['status'] for a in store.read(path)[0]['attempts']]==['FAILED','SUCCESS']
    assert not q.guarded_execute('godpick_recommendation',slot,False,'125.1',state,complete)['ok']
    assert calls==['preflight','scan']


def test_direct_manual_sample_wait_does_not_hide_batch_warning(monkeypatch):
    import godpick_h249_queue as q
    import godpick_h258r13_direct as d
    from test_h249_queue import MemoryHTTP, IDENTITY
    monkeypatch.setattr(q,'clock',lambda:NOW)
    store=q.Store('offline','owner','repo',http=MemoryHTTP())
    req,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE);assert q.claim(store,req['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS);plan=sched.DEFAULT_EXECUTION_ORDER
    def handler(job):
        if job=='feedback_learning':return wait_result()
        if job=='godpick_recommendation':return {'ok':True,'warning':False,'details':actual_sealed()}
        return {'ok':True}
    doc,ok=d.execute(store,req['id'],IDENTITY,cfg,plan,{k:lambda opts,k=k:handler(k) for k in plan})
    assert not ok and doc['results'][-1]['status']=='SUCCESS'
    assert q.request_view(store,req['id'])['state']=='INCOMPLETE'


@pytest.mark.parametrize('verified,warning',[(True,False),(False,True)])
def test_actual_adapter_distinguishes_valid_empty_and_unconfirmed(monkeypatch,verified,warning):
    import godpick_auto_update_tasks as t
    import godpick_h138_unattended_bridge as h
    import godpick_headless_page_loader as loader
    d=actual_sealed();seal=d.pop('h138_auto_seal');seal['confirmed']=verified
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:([{'record_id':'test'}],[],False))
    monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:{'_run_page07_automation_v191_h2':lambda cfg:d})
    monkeypatch.setattr(h,'seal_scheduled_decision',lambda *a,**k:seal)
    r=t.task_auto_recommendation({});assert r['ok'] is True and r['warning'] is warning
    assert ('已核實空榜' in r['message']) is verified


def test_h166_retains_seal_date_but_latest_failed_attempt_is_visible():
    d=actual_sealed();st={'last_status':'FAILED'}
    record_scheduled_seal(st,{'ok':True,'details':d},row())
    record_scheduled_seal(st,{'ok':False,'details':d},{**row(),'status':'FAILED'})
    r=evaluate_operational_readiness({'enabled':True},{'jobs':{'godpick_recommendation':st}}, {},NOW)
    assert r['last_scheduled_seal_day']==DAY
    assert any('較新的自動嘗試未核實' in x for x in r['blockers'])
