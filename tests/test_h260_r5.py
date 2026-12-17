"""R5 normal waiting must not impersonate a fresh quote or an EOD seal."""
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch
import sys
import pandas as pd
import pytest
from godpick_h260_r5_completion import quote_wait_only,research_wait,verified_quote_wait,TW
from godpick_h138_unattended_bridge import seal_scheduled_decision,DIRECT_TRIGGER
from godpick_h259_r8_completion import sealed_decision,record_scheduled_seal
from test_h138_unattended import setup,MockGitHub,CFG,ok_eod
from test_h258r26_quote_and_seal import row,refresh


def summary():
    return dict(target=19,success=16,fail=3,actual_failure=0,waiting_new_trade=3,
                verified_waiting_new_trade=3,preserved_old_price=3,stale_quote=0,
                unverified_date=0,stale_time=0,future_quote=0)

@pytest.mark.parametrize('key,value', [('actual_failure',1),('stale_quote',1),('unverified_date',1),('stale_time',1),('future_quote',1),('verified_waiting_new_trade',2),('preserved_old_price',2),('target',20),('success',15),('fail',True)])
def test_quote_counter_conflicts_never_waived(key,value):
    s=summary();s[key]=value;assert not quote_wait_only(s)


def test_legacy_report_not_enough():
    s=summary();s.pop('verified_waiting_new_trade');assert not quote_wait_only(s)

@pytest.mark.parametrize('save,verified,expected,warning',[(True,True,True,False),(True,False,True,True),(False,True,False,False)])
def test_real_task_price_adapter(monkeypatch,save,verified,expected,warning):
    import godpick_auto_update_tasks as t
    import godpick_headless_page_loader as loader
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(records_authority_signature=lambda:'test'))
    data=pd.DataFrame([{'股票代號':'2330'}]*19);updated=data.copy();s=summary()
    if not verified:s['verified_waiting_new_trade']=0
    updated.attrs['latest_refresh_summary']=s
    fake={'_refresh_latest_prices':lambda *a,**k:updated,'_save_records_dual':lambda *a,**k:save,'save_records_sync_fast':lambda:None,'__headless_st__':SimpleNamespace(session_state={})}
    monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:fake);monkeypatch.setattr(t,'_load_page8_records',lambda:(data,[]))
    r=t.task_record_latest_price({});assert r['ok'] is expected and r['warning'] is warning
    assert r['details']['h260r5_quote_wait_verified'] is (save and verified)


def test_real_page8_mixed_19_preserves_three_original_quotes():
    # test helper clock is Dec 3 12:30; previous official close is Dec 2.
    rows=[row(record_id=str(i),推薦日期='2026-12-02' if i>=16 else '2026-11-30') for i in range(19)]
    official=(108.,'上市','TWSE_OFFICIAL_DAILY_CLOSE_H190','2026-12-02','13:30:00')
    out,s,_=refresh(rows,(99.,'上市','OLD','2026-12-01','13:30:00'),{'2330':official})
    assert s['success']==16 and s['verified_waiting_new_trade']==3 and quote_wait_only(s)
    assert out.iloc[16:]['最新價'].tolist()==[105.]*3
    assert out.iloc[16:]['最新價資料日期'].tolist()==['2026-12-02']*3
    assert out.iloc[16:]['最新價來源'].tolist()==['TWSE_OFFICIAL_DAILY_CLOSE']*3

@pytest.mark.parametrize('verified,old,reason,expected',[('2026-12-16','2026-12-16','WAIT_NEW_TRADE',True),('','2026-12-16','WAIT_NEW_TRADE',False),('2026-12-15','2026-12-16','WAIT_NEW_TRADE',False),('2026-12-16','2026-12-17','WAIT_NEW_TRADE',False),('2026-12-16','2026-12-16','STALE_TIME',False)])
def test_price_wait_provenance(verified,old,reason,expected):
    assert verified_quote_wait(reason=reason,verified_day=verified,quote_day='2026-12-16',recommendation_day='2026-12-16',old_day=old,old_price=99,now=datetime(2026,12,17,9,30,tzinfo=TW)) is expected


def run_fixture(*,manual=True,start='09:00:00'):
    r,n=setup();r.update(warning=False,record_integrity_failure=False,universe_count=2379,candidate_count=2273,display_count=3,record_added=0)
    r['execution_context'].update(started_at='2026-10-20 '+start)
    if manual:r['execution_context']['trigger']=DIRECT_TRIGGER
    n['__headless_st__'].session_state['recommend_execution_context_v191']=dict(r['execution_context'])
    return r,n

@pytest.mark.parametrize('manual',[True,False])
def test_actual_bridge_research_then_adapter(monkeypatch,manual):
    import godpick_auto_update_tasks as t
    import godpick_headless_page_loader as loader
    import godpick_h138_unattended_bridge as bridge
    r,n=run_fixture(manual=manual);api=MockGitHub();clock=datetime(2026,10,20,9,4,tzinfo=TW)
    def seal(result,ns,**kw):
        return seal_scheduled_decision(result,ns,now=clock,config=CFG,transport=api,**{k:v for k,v in kw.items() if k not in ('root','eod_checker')},eod_checker=lambda *a,**k:pytest.fail('too early'))
    n['_run_page07_automation_v191_h2']=lambda cfg:r
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:([{'record_id':'x'}],[],False));monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:n);monkeypatch.setattr(bridge,'seal_scheduled_decision',seal)
    result=t.task_auto_recommendation({'h258r21_full_scope':True} if manual else {'h260r5_research_slot_day':'2026-10-20'})
    assert result['ok'] and not result['warning'],result
    d=result['details'];assert research_wait(d) and not sealed_decision(d) and api.writes==0
    assert d['h260r5_formal_seal_status']=='NOT_DUE'
    state={};record_scheduled_seal(state,result,{'job':'godpick_recommendation','slot':'2026-10-20 09:00','finished_at':'2026-10-20 09:04:00'})
    assert not state.get('h259r8_last_scheduled_seal')

@pytest.mark.parametrize('bad', ['record_integrity_failure','wrong_run','zero_candidate','real_warning','seal_confirmed','wrong_day'])
def test_research_wait_rejects_non_normal(bad):
    r,n=run_fixture();r['h138_auto_seal']=seal_scheduled_decision(r,n,now=datetime(2026,10,20,9,4,tzinfo=TW),allow_direct_manual=True)
    assert research_wait(r)
    if bad=='record_integrity_failure':r[bad]=True
    elif bad=='wrong_run':r['h138_auto_seal']['run_id']='other'
    elif bad=='zero_candidate':r['candidate_count']=0
    elif bad=='real_warning':r['warning']=True
    elif bad=='seal_confirmed':r['h138_auto_seal']['confirmed']=True
    elif bad=='wrong_day':r['h138_auto_seal']['research_day']='2026-10-19'
    assert not research_wait(r)

@pytest.mark.parametrize('clock,code,reason,expected', [('16:04:00','EOD_NOT_VERIFIED','WAIT_FOR_OFFICIAL_EOD_1815',True),('18:16:00','EOD_NOT_VERIFIED','WAIT_FOR_OFFICIAL_EOD_1815',False),('16:04:00','EOD_PROVENANCE_INVALID','WAIT_FOR_OFFICIAL_EOD_1815',False)])
def test_eod_publication_pending_only_before_cutoff(clock,code,reason,expected):
    r,n=run_fixture(start='16:00:00' if clock<'18:00' else '17:55:00');now=datetime.fromisoformat('2026-10-20T'+clock).replace(tzinfo=TW)
    r['h138_auto_seal']=seal_scheduled_decision(r,n,now=now,allow_direct_manual=True,eod_checker=lambda *a,**kw:{'status':code,'recovery_status':reason})
    assert research_wait(r) is expected


def test_full_manual_receipt_and_ui_separate_formal_wait(monkeypatch):
    import godpick_h249_queue as q, godpick_h258r13_direct as d, godpick_auto_scheduler as sched, godpick_h250r6_monitor as m
    from test_h249_queue import MemoryHTTP,NOW,IDENTITY
    import copy
    monkeypatch.setattr(q,'clock',lambda:NOW);store=q.Store('test','owner','repo',http=MemoryHTTP());req,_=q.enqueue(store,d.MODE,NOW,route=d.ROUTE);assert q.claim(store,req['id'],d.MODE,IDENTITY,NOW,route=d.ROUTE)
    plan=sched.DEFAULT_EXECUTION_ORDER
    def handler(k):
        if k=='record_latest_price':return {'ok':True,'details':{'h260r5_quote_wait_verified':True,'summary':summary()}}
        if k==d.REC:return {'ok':True,'details':{'h260r5_formal_seal_status':'NOT_DUE'}}
        return {'ok':True}
    doc,ok=d.execute(store,req['id'],IDENTITY,copy.deepcopy(sched.DEFAULT_SETTINGS),plan,{k:lambda opts,k=k:handler(k) for k in plan})
    assert ok and doc['results'][-1]['formal_seal_status']=='NOT_DUE'
    assert 'QUOTE_WAIT_VERIFIED' in next(x['message'] for x in doc['results'] if x['job']=='record_latest_price')
    row={**q.request_view(store,req['id']),'_direct_verified':True,'_direct_result':doc};snap={'available':True,'run_id':'123','attempt':'1','status':'completed','conclusion':'success'}
    ui=m.model(snap,{},plan,sched.JOB_LABELS,queue_row=row,queue_owner=IDENTITY)
    assert ui['all_ok'] and ui['formal_seal_status']=='NOT_DUE' and '正式盤後封存尚未到期' in ui['title']
