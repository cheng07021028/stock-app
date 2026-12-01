"""Cooperative worker budget; no external network or business writes."""
from datetime import date, datetime
from unittest.mock import Mock, patch
import copy
import threading
import time
import pytest
import godpick_h258r9_execution as r
from test_h258r9_execution import fn

@pytest.fixture
def worker(monkeypatch):
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    clock=[100.0]
    monkeypatch.setattr(r.time,'monotonic',lambda:clock[0])
    return clock


def test_budget_is_shared_and_clamps_network_timeout(worker):
    with r.observe_job('macro_full',lambda e:None):
        assert r.deadline(999)==340
        assert r.deadline(90)==190
        worker[0]=339.5
        assert r.request_timeout(6)==.5
        worker[0]=340
        assert not r.remaining() and r.budget_exhausted()
        with pytest.raises(r.BudgetExceeded):r.request_timeout(6)
    assert r.request_timeout(6)==6 and not r.budget_exhausted()


def test_parallel_context_inherited_and_queued_requests_skipped(worker):
    called=[]
    def fetch(x):
        called.append(x)
        assert r.active() and r.request_timeout(999)==240
        worker[0]=341
        return {'ok':True}
    with r.observe_job('macro_full',lambda e:None):
        results=r.read_map(fetch,[1,2,3],workers=1)
        assert called==[1]
        assert results==[{'ok':True},{'ok':False,'error':r.BUDGET_CODE},{'ok':False,'error':r.BUDGET_CODE}]
        assert r.read_map(fetch,[4])==[{'ok':False,'error':r.BUDGET_CODE}]


def test_no_budget_for_other_jobs(worker):
    with r.observe_job('official_factors',lambda e:None):
        worker[0]=999
        assert r.remaining() and r.request_timeout(5)==5


def test_read_waits_for_inflight_without_detaching(worker):
    started=threading.Event();returned=threading.Event()
    def fetch(x):
        started.set();time.sleep(.02);returned.set();return x
    with r.observe_job('macro_full',lambda e:None):
        assert r.read_map(fetch,[1,2],workers=2)==[1,2]
        assert started.is_set() and returned.is_set()


def test_macro_stops_before_next_stage_and_does_not_write_bridge(worker):
    fetch=Mock(side_effect=lambda *a,**kw:(worker.__setitem__(0,341) or {'ok':True,'close':100,'date':'2026-12-01'}))
    save=Mock();other=Mock();bridge=Mock();status=Mock()
    f=fn('_v70_run_one_click_update_and_write',{
        'datetime':datetime,'time':time,'_fetch_market_with_fallback':fetch,'_save_market_row':save,
        '_fetch_otc_with_fallback':other,'_write_market_snapshot_v30':bridge,
        '_v70_step_result':lambda name,ok,msg,*a:{'項目':name,'完成':ok,'訊息':msg},
        '_v70_check_written_files':lambda:{},'_v70_safe_write_json':status,'V70_ONE_CLICK_STATUS_FILE':'mock'})
    with r.observe_job('macro_full',lambda e:None):
        out=f(date(2026,12,1))
    assert not out['all_done'] and out['failed_count']==6
    assert save.call_count==1 and not other.called and not bridge.called
    assert status.call_count==1


def test_macro_preflight_budget_stops_real_task(worker):
    import godpick_auto_update_tasks as tasks
    import godpick_headless_page_loader as loader
    fn=Mock()
    monkey=lambda: (worker.__setitem__(0,341) or (True,'cached'))
    ns={'_v70_run_one_click_update_and_write':fn,'_v45_write_neutral_event_cache':monkey}
    with patch.object(loader,'load_page_namespace',return_value=ns),r.observe_job('macro_full',lambda e:None):
        result=tasks.task_macro_full()
    assert not result['ok'] and r.BUDGET_CODE in result['message'] and not fn.called


def test_monitor_budget_reason_is_safe():
    from godpick_h250r6_monitor import safe_tracking_message
    msg=safe_tracking_message('macro_full',r.BUDGET_CODE+'：some private provider text')
    assert '時間預算' in msg and 'private' not in msg


def test_actual_scheduler_independent_jobs_continue(monkeypatch):
    import godpick_auto_scheduler as s
    cfg=copy.deepcopy(s.DEFAULT_SETTINGS);cfg['enabled']=False
    for v in cfg['jobs'].values():v['enabled']=True;v['times']=['23:59']
    raw=copy.deepcopy(cfg);state={'jobs':{},'completed_run_keys':[]};calls=[];events=[]
    def run(k,j,c):
        calls.append(k)
        return {'ok':k!='macro_full','message':r.BUDGET_CODE+'：部分未完成' if k=='macro_full' else 'fixture'}
    with patch.dict('os.environ',{'GITHUB_ACTIONS':'false','GITHUB_RUN_ID':'123','GITHUB_RUN_ATTEMPT':'1'}),patch.multiple(s,load_settings=lambda:cfg,load_status=lambda:state,load_history=lambda:[],_read_local=lambda *a:raw,_acquire_lock=lambda:(True,''),_touch_lock=lambda *a:None,_release_lock=lambda:None,_checkpoint_runtime=lambda *a:None,_persist_runtime=lambda *a:None,_execute_one=run):
        result=s.run_due_jobs(now=datetime(2026,12,1,12,tzinfo=s.TZ),force_all_enabled=True,manual_batch_mode='force_enabled_jobs',progress_callback=events.append)
    assert not result['ok'] and len(result['executed'])==14
    assert 'official_factors' in calls and 'watchlist_runtime' in calls and 'godpick_recommendation' not in calls
    rows={x['job']:x for x in result['executed']}
    assert rows['macro_full']['status']=='FAILED' and rows['godpick_recommendation']['status']=='BLOCKED'
    assert rows['macro_full']['duration_seconds']>=0


def test_partial_overnight_does_not_replace_previous_snapshot(worker):
    row={'ok':True,'close':100,'date':'2026-12-01','tx_close':100,'tx_change':1,'total_100m':10}
    write=Mock();bridge=Mock()
    def overnight():
        worker[0]=341
        return {'items':{'partial':{'ok':True}},'overnight_factor':{'overnight_ok_count':1}}
    f=fn('_v70_run_one_click_update_and_write',{
        'datetime':datetime,'time':time,'_fetch_market_with_fallback':lambda *a,**k:row,
        '_save_market_row':Mock(),'_fetch_otc_with_fallback':lambda *a,**k:row,'_save_otc_row':Mock(),
        '_fetch_twse_institutional_manual':lambda *a,**k:row,'_save_inst_row':Mock(),
        '_fetch_us_market_manual':lambda *a:(6,[]),'_safe_float':lambda x,d:x if x is not None else d,
        '_fetch_taifex_futures_manual':lambda *a,**k:row,'_save_taifex_row':Mock(),
        '_v68_fetch_overnight_global_market':overnight,'_v68_write_json':write,'_write_market_snapshot_v30':bridge,
        '_v70_step_result':lambda name,ok,msg,*a:{'項目':name,'完成':ok,'訊息':msg},
        '_v70_check_written_files':lambda:{},'_v70_safe_write_json':Mock(),'V70_ONE_CLICK_STATUS_FILE':'mock','OVERNIGHT_CACHE_FILE':'mock'})
    with r.observe_job('macro_full',lambda e:None):
        out=f(date(2026,12,1))
    assert not out['all_done'] and out['failed_items']==['隔夜國際盤','寫入股神橋接檔']
    assert not write.called and not bridge.called


def test_no_fake_stage_progress_when_budget_expired(worker):
    events=[]
    def fetch(*a,**kw):
        worker[0]=341
        return {'ok':False,'error':'fixture'}
    f=fn('_v70_run_one_click_update_and_write',{'datetime':datetime,'time':time,'_fetch_market_with_fallback':fetch,
        '_v70_step_result':lambda name,ok,msg,*a:{'項目':name,'完成':ok,'訊息':msg},
        '_v70_check_written_files':lambda:{},'_v70_safe_write_json':Mock(),'V70_ONE_CLICK_STATUS_FILE':'mock'})
    with r.observe_job('macro_full',events.append):
        out=f(date(2026,12,1))
    assert not out['all_done'] and [e['stage'] for e in events]==['加權指數']


def test_budget_continuation_never_overrides_durability_or_permission():
    from godpick_h248_retry_policy import classify
    result={'ok':False,'message':r.BUDGET_CODE+'：部分未完成','details':{'h258r10_budget_exhausted':True}}
    assert classify('macro_full',result)['code']=='CONTINUATION'
    assert classify('official_factors',result)['code']=='UNKNOWN'
    assert classify('macro_full',{**result,'details':{}})['code']=='UNKNOWN'
    assert classify('macro_full',{**result,'message':result['message']+'｜永久同步失敗'})['code']=='DURABILITY_ONLY'
    assert classify('macro_full',{**result,'message':result['message']+'｜HTTP 403'})['code']=='PERMISSION'
