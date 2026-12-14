import json
from datetime import datetime
from zoneinfo import ZoneInfo
import pandas as pd
import pytest
import godpick_learning_system as l
import godpick_h259r10_sample_truth as t
import godpick_performance_feedback as f
import godpick_h82_adaptive_learning as h82
import godpick_h89_selection_execution_core as h89
import godpick_h103_decision_integrity as h103
import godpick_h250r2_nday as nday

NOW=datetime(2026,12,14,20,tzinfo=ZoneInfo('Asia/Taipei'))
def row(**kw):
    return {'record_id':'R1','股票代號':'2330','市場別':'上市','推薦日期':'2026-11-02','推薦價格':100,'績效行情日期':'2026-11-20',**kw}
def modern(**kw):
    return row(**{'是否納入可執行績效':True,'執行價可成交驗證':True,'成交回報識別碼':'FILL-1','進場觸發日期':'2026-11-03','可執行交易3日%':-2,'可執行交易5日%':4,**kw})
def sim(**kw):
    return row(**{'H103決策快照':'sealed','H103績效版本':h103.VERSION,'H103執行學習可用':True,'H103路徑歧義':False,'H99目標交易日':'2026-11-03','進場觸發日期':'2026-11-03','H103T1結果':'LOSS','H103T1成本後報酬%':-2,'是否納入可執行績效':False,**kw})
def raw(**kw):
    r=row(**{'是否納入可執行績效':False,**kw});r['H250R7_N日原價證據']=json.dumps({'version':nday.VERSION,'identity':['R1','TWSE','2330','2026-11-02'],'base':100,'basis':'H190_RAW_UNADJUSTED_PRICE_RETURN_NOT_NET','periods':{'1':{'target':'2026-11-03','close':103,'value':3.0}}});r['官方原價推薦後1日%']=3.;return r

@pytest.mark.parametrize('kwargs,reason',[({'是否納入可執行績效':False},'NOT_EXECUTABLE'),({'成交回報識別碼':''},'FILL_RECEIPT_MISSING'),({'執行價可成交驗證':False},'FILL_RECEIPT_MISSING'),({'績效行情日期':'2026-11-03'},'EXECUTION_HORIZON_PENDING'),({'績效行情日期':'2027-01-01'},'EXECUTION_HORIZON_PENDING'),({'績效資料來源':'proxy'},'EXECUTION_PROXY'),({'是否納入權重校正':'否'},'WEIGHT_EXCLUDED')])
def test_no_fallback(kwargs,reason):
    r=modern(**{'推薦後3日%':8,'推薦後5日%':8,**kwargs})
    assert t.outcome(r,now=NOW)==(None,reason,None)
    assert l.build_experience_profile([r])['eligible_samples']==0
    assert f.build_godpick_performance_profile([r])['data_quality']['trusted_records']==0
    assert h82._tracking_return(r,5)[0] is None and h89._horizon_return(r,5) is None

def test_real_receipt_and_realized():
    r=modern();assert t.outcome(r,now=NOW)==(-2,'RECEIPT_EXECUTION',3)
    assert l.build_experience_profile([r])['global_metrics']['mean']==-2
    assert f.build_godpick_performance_profile([r])['data_quality']['trusted_records']==1
    assert h82._tracking_return(r,5)[0]==4 and h89._horizon_return(r,5)==4 and h89._triggered(r) is True
    x=sim(**{'是否已實際買進':True,'實際買進價':100,'實際賣出價':101,'實際報酬%':1})
    assert t.outcome(x,now=NOW)==(1,'USER_RECORDED_REALIZED',None)
    assert t.outcome(dict(x,實際賣出價=None),now=NOW)[0] is None

def test_official_research_not_execution():
    r=raw();p=l.build_experience_profile([r]);assert p['eligible_samples']==0 and p['global_metrics']['count']==0
    q=p['research_profile']['official_raw_by_horizon']['1'];assert q['samples']==1 and q['mean_pct']==3
    assert f.build_godpick_performance_profile([r])['data_quality']['trusted_records']==0
    assert t.research_profile([dict(r,股票代號='9999')],now=NOW)['official_raw_by_horizon']['1']['samples']==0
    assert t.research_profile([r,r],now=NOW)['official_raw_by_horizon']['1']['samples']==0
    assert t.research_profile([dict(r,資料來源='最新推薦快照')],now=NOW)['official_raw_by_horizon']['1']['samples']==0

def test_h103_is_simulation_only():
    r=sim();p=l.build_experience_profile([r]);assert p['eligible_samples']==0 and p['research_profile']['stored_h103_t1']['samples']==1
    assert p['research_profile']['stored_h103_t1']['mean_pct']==-2
    for v in (True,None):assert t.research_profile([sim(H103路徑歧義=v)],now=NOW)['stored_h103_t1']['samples']==0
    assert t.research_profile([sim(H103T1結果='WIN')],now=NOW)['stored_h103_t1']['samples']==0
    assert t.research_profile([sim(H99目標交易日='2027-01-01')],now=NOW)['stored_h103_t1']['samples']==0

def test_legacy_maturity_and_duplicate():
    r=row(**{'推薦後3日%':3});assert t.outcome(r,now=NOW,legacy=True)==(3,'LEGACY_COMPATIBLE',3)
    assert l.build_experience_profile([r,r])['eligible_samples']==0
    assert t.outcome(dict(r,績效行情日期='2026-11-02'),now=NOW,legacy=True)[0] is None
    assert t.outcome(dict(r,績效資料來源='目前代理'),now=NOW,legacy=True)[0] is None

def test_display_new_profile_not_old_snapshot(monkeypatch,tmp_path):
    old={'last_run_summary':{'eligible_samples':0,'candidate_count':7},'experience_profile':{'eligible_samples':0}}
    monkeypatch.setattr(l,'load_learning_state',lambda **kw:old.copy())
    state,_=l.refresh_learning_state_from_records(base_dir=tmp_path,persist_remote=False,records=[modern()]);assert state['last_run_summary']['eligible_samples']==0
    assert l.learning_display_state(state)[0]['eligible_samples']==1
    assert l.learning_display_state({'experience_profile':{'eligible_samples':4},'last_run_summary':{'eligible_samples':0}})[0]['eligible_samples']==4
    assert l.learning_display_state({})[0]=={}
    assert l.learning_display_state({'daily_experience_profile':{'eligible_samples':0},'experience_profile':{'eligible_samples':4}})[0]['eligible_samples']==0

def test_probability_only_t1():
    x=modern(**{'模型隔日上漲機率%':70});assert l.build_experience_profile([x])['global_metrics']['probability_samples']==0
    x=modern(**{'可執行交易3日%':None,'可執行交易1日%':0,'模型隔日上漲機率%':70});p=l.build_experience_profile([x]);assert p['eligible_samples']==1 and p['global_metrics']['probability_samples']==1

def test_zero_proof_reason():
    p=t.research_profile([row()],now=NOW);assert p['official_raw_by_horizon']['1']['proof_row_status']=={'NO_SAVED_PROOF':1};assert p['official_raw_by_horizon']['1']['mean_pct'] is None

def test_wrapped_history_not_empty():
    assert l.build_experience_profile({'records':[modern()]})['eligible_samples']==1

def test_recommendation_snapshot_keeps_independent_rebuild(monkeypatch,tmp_path):
    prior={'daily_experience_profile':{'eligible_samples':8,'built_at':'2026-12-14 10:00:00'}}
    monkeypatch.setattr(l,'load_learning_state',lambda **kw:prior)
    ok,_,state=l.save_learning_run(pd.DataFrame(),pd.DataFrame(),base_dir=tmp_path,persist_remote=False)
    assert ok and state['last_run_summary']['eligible_samples']==0
    assert state['daily_experience_profile']==prior['daily_experience_profile']
    assert l.learning_display_state(state)[0]['eligible_samples']==8


def test_r12_research_day_study_persists_without_production_learning(monkeypatch,tmp_path):
    monkeypatch.setattr(l,'load_learning_state',lambda **kw:{'last_run_summary':{'eligible_samples':9}})
    state,_=l.refresh_learning_state_from_records(base_dir=tmp_path,persist_remote=False,records=[raw()])
    p=state['daily_experience_profile'];q=p['research_profile']['independent_day_study']['official_raw_by_horizon']['1']
    assert q['samples']==1 and q['distinct_anchor_days']==1 and q['equal_day_mean_pct']==3
    assert p['eligible_samples']==0 and p['global_metrics']['adjustment']==0
    assert state['last_run_summary']['eligible_samples']==9
    saved=json.loads((tmp_path/l.LEARNING_STATE_FILE).read_text())
    assert saved['daily_experience_profile']['research_profile']['independent_day_study']==p['research_profile']['independent_day_study']
