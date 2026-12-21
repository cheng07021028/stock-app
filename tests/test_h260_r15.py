from unittest.mock import patch
import copy
from datetime import datetime
import pandas as pd
import pytest
import godpick_auto_scheduler as sched
from godpick_h259_r8_completion import independently_verified_predecessors, independent_advisory, add_advisory
from godpick_h260_r9_quote_receipt import quote_issue_text
from test_h259_r8_completion import actual_sealed, NOW, DAY
from test_h258r26_quote_and_seal import row, ns
import godpick_h258r26_quote_truth as quote_truth


def predecessors():
    return [{'job':'record_latest_price','status':'WARNING','details':{'h260r9_quote_persistence':{'status':'VERIFIED','local_ok':True,'github_ok':True,'permanent_ok':True,'github_pending':False},'summary':{'target':54,'success':53,'fail':1}}},
            {'job':'feedback_learning','status':'WARNING','details':{'h259r14_dependencies':{'issues':['H206_PENDING'],'raw_ready':True},'learning':{'ok':True,'persistence_status':'VERIFIED','sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True},'feedback':{'ok':True,'cache_ok':True,'sample_readiness':'NO_ELIGIBLE_SAMPLES','warning':True}}}]


def test_two_warnings_sealed_independent():
    msg=independently_verified_predecessors(predecessors())
    assert msg
    out=add_advisory({'ok':True,'warning':False,'details':actual_sealed()},msg)
    assert out['warning'] is False and out['details']['h260r15_independent_seal'] is True
    assert '其他工作仍WARNING' in out['message']

@pytest.mark.parametrize('mutator',[lambda d:d[0].update(status='FAILED'),lambda d:d[0]['details']['h260r9_quote_persistence'].update(github_pending=True),lambda d:d[1]['details']['h259r14_dependencies'].update(issues=['H206_PENDING','N_DAY_EVIDENCE_PENDING']),lambda d:d[1]['details'].update(r21_auxiliary={'ok':False}),lambda d:d.append({'job':'durability_retry','status':'WARNING'})])
def test_unknown_or_real_predecessor_failure_stays_warning(mutator):
    d=predecessors();mutator(d);assert not independently_verified_predecessors(d)

@pytest.mark.parametrize('mutation',[lambda r:r.update(warning=True),lambda r:r['details']['h138_auto_seal'].update(confirmed=False),lambda r:r['details']['h138_auto_seal'].update(trading_authority=True)])
def test_no_false_seal_success(mutation):
    r={'ok':True,'warning':False,'details':actual_sealed()};mutation(r)
    assert add_advisory(r,independently_verified_predecessors(predecessors()))['warning'] is True


def test_scheduled_same_slot_structured_receipt():
    cfg=copy.deepcopy(sched.DEFAULT_SETTINGS)
    for k,v in cfg['jobs'].items():v['enabled']=k in ('feedback_learning','record_latest_price','godpick_recommendation');v['times']=['20:55']
    jobs={k:{'last_status':'WARNING','last_slot':DAY+' 20:55','last_run_at':DAY+' 21:00:00','h260r15_advisory_verified':True} for k in ('feedback_learning','record_latest_price')}
    st={'jobs':jobs,'completed_run_keys':[k+'|'+DAY+' 20:55' for k in jobs]}
    assert sched._recommendation_final_gate(cfg,st,NOW,'godpick_recommendation')==(True,independent_advisory({'feedback_learning':'WARNING','record_latest_price':'WARNING'}))
    jobs['feedback_learning']['h260r15_advisory_verified']=False
    assert 'H158' in sched._recommendation_final_gate(cfg,st,NOW,'godpick_recommendation')[1]

@pytest.mark.parametrize('mode',['valid','stale','market_mismatch','missing'])
def test_actual_page08_rejected_positive_quote_recovered_only_with_proof(mode):
    now=NOW.replace(year=2026,month=12,day=21,hour=21,minute=40)
    old=(100.,'上市','OLD','2026-12-17','13:30:00')
    fresh={'price':108.,'market':'上市','source':'TWSE_OFFICIAL_DAILY_CLOSE','date':'2026-12-21','time':'13:30:00'}
    if mode=='stale':fresh['date']='2026-12-18'
    if mode=='market_mismatch':fresh.update(market='上櫃',source='TPEX_OFFICIAL_DAILY_CLOSE')
    snap={} if mode=='missing' else {'2330':fresh}
    calls=[]
    def lookup(day):calls.append(day);return snap,{}
    orig=row(最新價資料日期='2026-12-18')
    ns['st'].session_state.clear()
    with patch.dict(ns,{'_tw_today':lambda:now.date(),'_tw_now':lambda:now,'_batch_latest_quotes':lambda _: {'2330':old},'_official_latest_market_snapshot_v179':lookup}),patch.object(quote_truth,'official_backup',return_value=({},'NO_ARCHIVE')):
        result=ns['_refresh_latest_prices'](pd.DataFrame([orig]*2),only_active=False)
    summary=result.attrs['latest_refresh_summary'];assert calls==['2026-12-21']
    if mode=='valid':assert summary['success']==2 and set(result['最新價'])=={108.}
    else:
        assert summary['fail']==2 and set(result['最新價'])=={105.}
        assert '2330:STALE_DATE:2026-12-17' in quote_issue_text(summary)


def test_gap_diagnostic_does_not_leak_provider_text():
    text=quote_issue_text({'fail':1,'issue_samples':[{'股票代號':'2330','reason_code':'secret-123','行情日期':'https://secret','來源':'token'}]})
    assert text=='H260R15 QUOTE_GAP 2330:UNKNOWN:UNKNOWN'

@pytest.mark.parametrize('manual',[False,True])
def test_actual_r12_empty_seal_with_display_and_12_records(manual):
    from test_h260_r12 import fixture,seal,MockGitHub
    r,ns,f,a,t=fixture(manual=manual,display=3,added=12)
    api=MockGitHub();r['h138_auto_seal']=seal(r,ns,api)
    assert r['h138_auto_seal']['confirmed'] and api.writes==1
    o=add_advisory({'ok':True,'warning':False,'details':r},independently_verified_predecessors(predecessors()))
    assert not o['warning'] and o['details']['h260r15_independent_seal'] and api.writes==1


def test_h206_evening_schedules_preserve_original_guards():
    from pathlib import Path
    import yaml
    w=yaml.safe_load((Path(__file__).resolve().parents[1]/'.github/workflows/h206_market_gap.yml').read_text())
    assert {'5 12 * * *','15 13 * * *'} <= {s['cron'] for s in w[True]['schedule']}
    j=w['jobs']['audit'];assert "conclusion == 'success'" in j['if']
    steps=j['steps'];a=next(s for s in steps if s.get('name')=='R14 verify same-session H206 before publication')
    assert '5 12 * * *' in a['if'] and '15 13 * * *' in a['if']
    assert '--snapshot --health' in a['run']


def test_h206_historical_coverage_distinguished_from_current_gap():
    from godpick_h259r14_closed_loop import apply_audit
    d={'status':'PENDING','issues':['H206_PENDING'],'current_audit':{'due_missing_periods':0},'market_ready':False,'market_review':{'snapshot_day':'2026-12-18','expected_day':'2026-12-21','coverage':{'TPEX':{'主檔一般股':883,'雙日有價':838}}}}
    r=apply_audit({'ok':True,'warning':True,'message':'AI'},d)
    assert r['warning'] and '舊快照，非本交易日' in r['message'] and '尚需 1 檔' in r['message']
