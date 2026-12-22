"""R18 regression: 12/22 intraday research and evidence-triggered AI recovery."""
from copy import deepcopy
from datetime import datetime,timedelta
from types import SimpleNamespace
import pytest
import godpick_h260_r18_evidence as e
import godpick_h248_retry_policy as retry
import godpick_h259_r8_completion as c
import godpick_h259r12_research_audit as audit
import godpick_h259r14_closed_loop as deps
import godpick_h213_quality_gate as quality
import godpick_auto_scheduler as sched
from test_h260_r5 import run_fixture,TW,seal_scheduled_decision
from test_h249_queue import MemoryHTTP
from test_h260_r17 import snapshot
NOW=datetime.fromisoformat('2026-12-22T15:40:00+08:00')
SLOT=NOW.replace(minute=0)
DAY='2026-12-21'

@pytest.mark.parametrize('manual',[True,False])
@pytest.mark.parametrize('bad',['none','run','warning','integrity','unstructured','due'])
def test_research_independent_only_with_proof(manual,bad):
    d,n=run_fixture(manual=manual)
    d['h138_auto_seal']=seal_scheduled_decision(d,n,now=datetime(2026,10,20,9,4,tzinfo=TW),allow_direct_manual=manual,scheduled_research_day=None if manual else "2026-10-20")
    d['h260r5_formal_seal_status']='NOT_DUE'
    r={'ok':True,'warning':False,'details':d}
    msg=c.independent_advisory({'feedback_learning':'WARNING'})
    if bad=='run':d['h138_auto_seal']['run_id']='wrong'
    elif bad=='warning':r['warning']=True
    elif bad=='integrity':d['record_integrity_failure']=True
    elif bad=='unstructured':msg='其他未核實警示'
    elif bad=='due':d['h260r5_formal_seal_status']='UNCONFIRMED'
    a=c.add_advisory(r,msg)
    assert a['warning'] is (bad!='none')
    assert bool(a['details'].get('h260r18_independent_research')) is (bad=='none')
    assert not c.sealed_decision(a['details'])

def learning():
    return {'ok':True,'warning':True,'message':'AI', 'details':{'authority_count':67,
       'feedback':{'ok':True,'cache_ok':True,'available':False,'sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True,'profile_summary':{'可信樣本':0}},
       'learning':{'ok':True,'persistence_status':'VERIFIED','sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True,'learning_summary':{'可驗證樣本':0}},
       'r21_auxiliary':{'ok':True,'results':dict.fromkeys(('h83_news','h82_adaptive_learning','h89_selection_execution'),True)},
       'h259r29_learning_tracks':{'status':'AVAILABLE','issues':[],'authority_count':67,'formal_feedback_samples':0,'formal_experience_samples':0,'formal_model_wait':True,'trade_authority_changed':False},
       'h259r14_dependencies':{'status':'PENDING','issues':['H206_PENDING'],'raw_ready':True,'market_ready':False,'trade_authority_changed':False,'archive':{'paired_ready':True,'latest':DAY},'market_review':{'expected_day':DAY,'snapshot_day':DAY,'snapshot_asof':'2026-12-22T07:13:00+08:00'}}}}

def test_learning_real_gap_not_waived():
    r=e.annotate_learning(learning());h=r['details']['h260r18_learning_health']
    assert r['warning'] and r['retry_pending'] and h['process']=='VERIFIED' and h['h206']=='PENDING' and h['model']=='WAIT'
    assert retry.classify('feedback_learning',r)['code']=='WAIT_H206_READY'
    from godpick_h250r6_monitor import safe_tracking_message
    assert 'H260R18 AI process VERIFIED H206 PENDING research AVAILABLE model WAIT recheck 1' in safe_tracking_message('feedback_learning',r['message'])

@pytest.mark.parametrize('bad',[lambda d:d['learning'].update(persistence_status='PENDING'),lambda d:d['feedback'].update(cache_ok=False),lambda d:d['h259r29_learning_tracks'].update(issues=['CONFLICT']),lambda d:d['h259r29_learning_tracks'].update(status='NO_EVIDENCE'),lambda d:d['h259r14_dependencies'].update(raw_ready=False),lambda d:d['h259r14_dependencies'].update(issues=['H206_PENDING','OTHER']),lambda d:d['h259r29_learning_tracks'].update(authority_count=68),lambda d:d['r21_auxiliary'].update(ok=False),lambda d:d['h259r14_dependencies']['market_review'].update(snapshot_asof='invalid')])
def test_retry_requires_all_other_proof(bad):
    r=learning();bad(r['details']);r=e.annotate_learning(r)
    assert r['warning'] and not r.get('retry_pending') and retry.classify('feedback_learning',r)['code']!='WAIT_H206_READY'

def waiting_row():
    r=e.annotate_learning(learning());js={}
    retry.record_result('feedback_learning',js,r,{'status':'WARNING','finished_at':'2026-12-22T15:10:00+08:00','batch_id':'123.1'},SLOT)
    js.update(last_status='WARNING',last_slot='2026-12-22 15:00',retry_pending=True)
    return js

@pytest.mark.parametrize('state',['ready','same','pending','future','wrongday','archive_missing','limit','wrong_slot'])
def test_evidence_ready_not_blind_retry(monkeypatch,tmp_path,state):
    js=waiting_row();m={'status':'SEALED_RESEARCH_ONLY','snapshot_day':DAY,'snapshot_asof':'2026-12-22T15:25:00+08:00'};a={'paired_ready':True,'latest':DAY}
    if state=='same':m['snapshot_asof']='2026-12-22T07:13:00+08:00'
    elif state=='pending':m['status']='COVERAGE_PENDING'
    elif state=='future':m['snapshot_asof']='2026-12-22T16:00:00+08:00'
    elif state=='wrongday':m['snapshot_day']='2026-12-18'
    elif state=='archive_missing':a['paired_ready']=False
    elif state=='limit':js['h248_scheduled']['attempts']=3
    elif state=='wrong_slot':js['last_slot']='2026-12-22 14:00'
    monkeypatch.setattr(deps,'archive_status',lambda *x:a);monkeypatch.setattr(audit,'market_review',lambda *x,**k:m)
    assert e.ready_for_recheck(tmp_path,js,SLOT,NOW) is (state=='ready')
    assert sched._h248_plan({'jobs':{'feedback_learning':js}},'feedback_learning',SLOT,NOW)['allow'] is (state=='ready')

def test_slot_and_cooldown():
    js=waiting_row();s={'jobs':{'feedback_learning':js},'completed_run_keys':['feedback_learning|2026-12-22 15:00','feedback_learning|2026-12-22 14:00']}
    assert not sched._already_done(s,'feedback_learning|2026-12-22 15:00')
    assert sched._already_done(s,'feedback_learning|2026-12-22 14:00')
    assert retry.decision('feedback_learning',js,SLOT,NOW.replace(minute=20),dependency_ready=True)['reason']=='COOLDOWN'
    assert not retry.decision('stock_master',js,SLOT,NOW,dependency_ready=True)['allow']

def test_durable_journal_retry_requires_new_proof_and_no_repeat(monkeypatch):
    import godpick_h249_queue as q
    monkeypatch.setenv('GITHUB_ACTIONS','true');monkeypatch.delenv('GODPICK_H249_REQUEST',raising=False)
    store=q.Store('test','owner','repo',http=MemoryHTTP());monkeypatch.setattr(q.Store,'worker',lambda:store)
    monkeypatch.setattr(q,'clock',lambda:NOW.replace(minute=10));r=e.annotate_learning(learning());calls=[]
    def invoke():calls.append(1);return r
    assert q.guarded_execute('feedback_learning',SLOT,False,'123.1',{},invoke)['warning']
    js=waiting_row();s={'jobs':{'feedback_learning':js}}
    monkeypatch.setattr(q,'clock',lambda:NOW);monkeypatch.setattr(e,'ready_for_recheck',lambda *a:False)
    assert q.guarded_execute('feedback_learning',SLOT,False,'124.1',s,invoke)['blocked'] and len(calls)==1
    monkeypatch.setattr(e,'ready_for_recheck',lambda *a:True)
    def success():calls.append(2);return {'ok':True,'warning':False}
    assert q.guarded_execute('feedback_learning',SLOT,False,'124.1',s,success)['ok'] and len(calls)==2
    assert q.guarded_execute('feedback_learning',SLOT,False,'125.1',s,success)['blocked'] and len(calls)==2

@pytest.mark.parametrize('n,k,percent,expected',[(883,837,95.,False),(883,839,95.02,True),(20000,18999,95.,False),(883,None,95.,False),(883,839,99.,False)])
def test_integer_coverage_not_rounded(monkeypatch,tmp_path,n,k,percent,expected):
    import godpick_h206_market_gap as h
    s=snapshot(status='MARKET_READY');s['coverage']['TWSE']['雙日覆蓋率%']=99.08;s['coverage']['TPEX'].update(主檔一般股=n,雙日有價=k,雙日覆蓋率=percent);s['coverage']['TPEX']['雙日覆蓋率%']=percent
    monkeypatch.setattr(h,'load',lambda *x:s)
    assert (audit.market_review(tmp_path,now=NOW,latest=DAY)['status']=='SEALED_RESEARCH_ONLY') is expected

@pytest.mark.parametrize('route',['H190','H206'])
@pytest.mark.parametrize('variant',['good','wrong_session','unverified','extra_route','old','errors'])
def test_prior_session_daytime_plan_and_dispatch(route,variant):
    from tools.h213_dispatch import dispatch
    p={'version':'H260-R18','day':DAY,'verified':True,'route':route}
    checks={'archive_ok':True,'calendar':True,'both_quotes':True,'H206_recovery':route,'h260r18_prior_pair':p}
    assert quality.recovery_plan(NOW,DAY,checks)==[route]
    r={'version':quality.VERSION,'asof':NOW.isoformat(),'trade_authority_changed':False,'session':DAY,'leader_session':DAY,'h260r18_prior_pair':p,'repair_plan':[route],'errors':[]}
    if variant=='wrong_session':r['session']='2026-12-22'
    elif variant=='unverified':p['verified']=False
    elif variant=='extra_route':r['repair_plan'].append('H194')
    elif variant=='old':r['asof']=(NOW-timedelta(minutes=11)).isoformat()
    elif variant=='errors':r['errors']=['source']
    calls=[]
    def invoke(*a,**k):calls.append(a);return SimpleNamespace(stdout='[]')
    out=dispatch(r,NOW,invoke=invoke)
    assert (out[0]['status']=='DISPATCH_REQUESTED_NOT_COMPLETED') is (variant=='good')
    assert len(calls)==(2 if variant=='good' else 0)

def test_gap_classification_retains_zero_observation_not_price(monkeypatch,tmp_path):
    from test_h259r16_gap_triage import snapshot as snap,OBS,DAY as gapday
    import godpick_h259r16_gap_triage as g, godpick_h190_market_archive as ar, godpick_h259r22_scope_governance as sg, godpick_h214_universe as roster, godpick_h212_data_recovery as rec
    monkeypatch.setattr(roster,'load_rosters',lambda *a:({},[]))
    row={'市場':'TPEX','股票代號':'1702','交易日':gapday,'補證狀態':'OFFICIAL_ZERO_VOLUME','月報證據分類':'ZERO_DISPLAY_ALL_ACTIVITY_FIELDS','月報顯示量':0,'月報顯示金額':0,'月報顯示筆數':0}
    da={'version':'H259-R21','market':'TPEX','day':gapday,'session_scope':sg.SCOPES['TPEX'],'report_sha256':'a'*64,'observed_at':OBS.isoformat(),'rows':[{'code':'1702','status':'DAILY_REPORT_ZERO_ACTIVITY','reported_shares':0,'reported_amount':0,'reported_trades':0}]}
    ar._write(tmp_path/quality.REL/'monthly_health.json',ar._seal({'version':quality.VERSION,'asof':OBS.isoformat(),'attempts':{'TPEX:1702:2026-11':{'at':OBS.isoformat(),'status':'ERROR','r22_dated_evidence':{gapday:{'at':OBS.isoformat(),'detail':row}}}}}))
    ar._write(tmp_path/rec.REL,ar._seal({'version':rec.VERSION,'asof':OBS.isoformat(),'attempts':{'TPEX:'+gapday:{'at':OBS.isoformat(),'status':'ERROR','daily_gap_audit':da}}}))
    v=g.audit(tmp_path,snap(),OBS);x=next(x for x in v['rows'] if x['股票代號']=='1702')
    assert x['跨來源缺口分類']=='DUAL_REPORT_ZERO_ACTIVITY_ONLY' and v['markets']['TPEX']['paired']==7 and v['markets']['TPEX']['universe']==10
