"""Reproduce duplicate-column/date loss using real H94/H105/H110/H126/H138 chain.
External sources and remote persistence are isolated; no real writes.
"""
from datetime import datetime
from unittest.mock import patch
import pandas as pd
import pytest
import godpick_h105_future_blackhorse_engine as h105
from godpick_h94_research_selection_intelligence import decorate_decision_tables
from godpick_h126_authority_report import attach_authority
from godpick_h260_frame_contract import normalize_frame, EvidenceColumnConflict
from godpick_h138_unattended_bridge import seal_scheduled_decision
from test_h138_unattended import setup, NOW, CFG, MockGitHub, ok_eod
DAY=NOW.date().isoformat()

def fixture():
    f=pd.DataFrame([{'股票代號':str(2300+i),'股票名稱':'test','市場別':'上市','類別':'電子','K線最後交易日':DAY,'今日漲幅%':1.0} for i in range(18)])
    return pd.concat([f,f[['K線最後交易日']]],axis=1),{'audit':f.copy(),'waiting':f.copy(),'research':f.copy()}

@pytest.fixture
def offline(monkeypatch):
    for k in ('h114_load_verified_evidence','h123_load_context','h109_official_snapshot','h109_official_announcements','h109_apply_quarantine_continuity'):
        monkeypatch.setattr(h105,k,lambda *a,**kw:{})
    for k in ('save_discovery_snapshot','save_sector_snapshot'):
        monkeypatch.setattr(h105,k,None)
    # Fixed historical clock only controls deterministic research-asof; real
    # H105 enrichment, H110 audit, H126 decision and H134 sealing still run.
    monkeypatch.setenv('GODPICK_H110_SCAN_MODE','SAFE')

def test_exact_duplicate_date_inference_and_missing_fill():
    f,_=fixture(); assert h105._infer_market_day(f)==DAY
    f.iloc[0,-1]=None
    g,n=normalize_frame(f)
    assert n==1 and g.columns.is_unique and g.iloc[0]['K線最後交易日']==DAY
    assert not f.columns.is_unique

def test_conflicting_date_fails_closed():
    f,_=fixture(); f.iloc[0,-1]='2026-10-19'
    with pytest.raises(EvidenceColumnConflict): normalize_frame(f)
    with pytest.raises(EvidenceColumnConflict): h105._infer_market_day(f)

def test_unknown_not_overwritten_with_old_positive():
    f=pd.DataFrame([['PASS','UNKNOWN']],columns=['risk','risk'])
    assert normalize_frame(f)[0].iloc[0,0]=='UNKNOWN'

def test_actual_h94_h105_h110_chain_with_duplicate_column(offline):
    f,t=fixture(); out=decorate_decision_tables(t,candidate_df=f)
    assert out['audit']['H110研究資訊截止日'].eq(DAY).all()
    health=dict(zip(out['health']['項目'],out['health']['數值']))
    assert health['H260R4 H105 status']=='COMPLETED'
    assert health['H260R4 candidate duplicate columns']==1
    a=attach_authority(out)['h126_authority']
    rows=a[a['股票代號'].astype(str).str.fullmatch(r'\d{4}')]
    assert len(rows)==18
    assert rows['H126研究資訊截止日'].eq(DAY).all()
    assert not rows['H126認證資格'].eq('PASS').any()

def test_real_chain_through_h138(offline):
    f,t=fixture(); r,ns=setup(); ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    ns['_h85_decode_h79_core_tables']=lambda x:t
    ns['decorate_h94_decision_tables']=decorate_decision_tables
    api=MockGitHub(); x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['status']=='REMOTE_CONFIRMED',x
    assert x['candidate_duplicate_columns']==1 and x['h105_status']=='COMPLETED' and api.writes==1
    assert not x['trading_authority']

def test_h138_blocks_conflicting_duplicate_before_archive():
    f,t=fixture(); f.iloc[0,-1]='2026-10-19'; r,ns=setup(); ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    api=MockGitHub(); x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['status']=='H138_EVIDENCE_COLUMN_CONFLICT' and api.writes==0

def test_h105_exception_visible_to_worker(monkeypatch,offline):
    f,t=fixture(); r,ns=setup(); ns['__headless_st__'].session_state['candidate_diagnosis_store']=f
    ns['_h85_decode_h79_core_tables']=lambda x:t
    ns['decorate_h94_decision_tables']=decorate_decision_tables
    def fail(*a,**kw): raise RuntimeError('not for public diagnostics')
    monkeypatch.setattr(h105,'decorate_decision_tables',fail)
    api=MockGitHub(); x=seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)
    assert x['status']=='H138_H105_RESEARCH_FAILED' and x['h105_error_type']=='RuntimeError' and api.writes==0
    assert 'not for public diagnostics' not in str(x)
