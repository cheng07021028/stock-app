"""H126 empty research shortlist is distinct from Page07 display/08 records.
Synthetic fixture, actual H97/H126/H134/H138/H135, mock remote only.
"""
import json
import copy
import pandas as pd
import pytest
from test_h138_unattended import setup,NOW,CFG,MockGitHub,ok_eod
from godpick_h97_audit_authority_guard import stamp_core,validate_core_for_scan
from godpick_h138_unattended_bridge import seal_scheduled_decision,DIRECT_TRIGGER
from godpick_h134_decision_vault import EMPTY_FRESHNESS,valid_empty_evidence
from godpick_h135_signal_governance import _archive_integrity
from godpick_h259_r8_completion import sealed_decision,normal_empty_selection
DAY=NOW.date().isoformat(); OLD='2026-10-19'

def fixture(*,manual=False,display=3,added=2):
    r,ns=setup(); ctx=r['execution_context']; ctx['trigger']=DIRECT_TRIGGER if manual else ctx['trigger']
    r.update(warning=display==0,record_integrity_failure=False,display_count=display,record_added=added,candidate_count=4,universe_count=5)
    f=pd.DataFrame({'股票代號':['2330','2317','2454','6666'],'K線最後交易日':[DAY,DAY,OLD,None]})
    audit=f.iloc[:3].copy(); audit['市場別']='上市'; audit['H110行情交易日']=audit['K線最後交易日']; audit['H110研究資訊截止日']=DAY; audit['H110研究模式']='LIVE_SAME_DAY'; audit['H113入榜資格']='BLOCKED'; audit['H109決策權威']='RESEARCH_ELIGIBLE'; audit['H105今日強勢排除']='是'
    tables={'audit':audit,'health':pd.DataFrame([{'項目':'H260R4 H105 status','數值':'COMPLETED'},{'項目':'H260R4 H105 error type','數值':'NONE'}])}
    ss=ns['__headless_st__'].session_state; ss['candidate_diagnosis_store']=f; ss['recommend_execution_context_v191']=dict(ctx)
    ss['h85_h79_core_tables']=stamp_core({'audit':audit},f,run_id=ctx['run_id'],run_date=DAY,source='test')
    ns['validate_h97_core_for_scan']=validate_core_for_scan
    ns['_h85_decode_h79_core_tables']=lambda raw:tables
    ns['decorate_h94_decision_tables']=lambda *a,**k:tables
    return r,ns,f,audit,tables

def seal(r,ns,api):
    return seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod,allow_direct_manual=True)

@pytest.mark.parametrize('manual',[False,True])
@pytest.mark.parametrize('display,added',[(3,2),(0,0),(0,2),(3,0)])
def test_empty_h126_independent_of_legacy_display_and_records(manual,display,added):
    r,ns,*_=fixture(manual=manual,display=display,added=added); api=MockGitHub()
    for _ in range(2):
        s=seal(r,ns,api); r['h138_auto_seal']=s
        assert s['status']=='REMOTE_CONFIRMED',s
        assert s['freshness']==EMPTY_FRESHNESS and s['research_count']==0
        assert s['empty_reason']=='H126_EMPTY_AUDIT_VERIFIED' and not s['trading_authority']
        assert sealed_decision(r) and normal_empty_selection(r)==(display==0)
        p=s['empty_scan_evidence']; assert p['schema']=='H260-EMPTY-2' and p['audit_current']==2 and p['audit_older']==1
        assert p['candidate_missing']==1 and s['display_count']==display and s['record_added']==added
    assert api.writes==1
    obj=json.loads(next(iter(api.blobs.values())))
    assert obj['rows']==[] and _archive_integrity(obj)[1]=='VALID_INTERNAL_HASH_NOT_INDEPENDENT_PIT'
    obj['empty_scan_evidence']['mode']='LIVE_EXPLICIT'
    assert _archive_integrity(obj)[1]=='FINGERPRINT_MISMATCH'

@pytest.mark.parametrize('col,value,reason',[
    ('H110行情交易日',DAY,'AUDIT_BAR_UNBOUND'),('H110研究資訊截止日',OLD,'AUDIT_RESEARCH_DAY_MISMATCH'),
    ('H110研究模式','HISTORICAL_SAFE','AUDIT_MODE_NOT_LIVE'),('股票代號','9999','AUDIT_CODE_UNBOUND'),
    ('H110行情交易日',None,'AUDIT_BAR_UNBOUND'),('H110研究資訊截止日','2026-10-21','AUDIT_RESEARCH_DAY_MISMATCH')])
def test_bad_audit_never_seals(col,value,reason):
    r,ns,f,a,t=fixture(); a.loc[2,col]=value; api=MockGitHub(); x=seal(r,ns,api)
    assert not x['confirmed'] and x['empty_reason']==reason and api.writes==0,x

@pytest.mark.parametrize('key,value,reason',[
    ('record_integrity_failure',True,'RECORD_INTEGRITY_UNPROVEN'),('display_count',-1,'RUN_COUNTS_INVALID'),
    ('record_added',-1,'RUN_COUNTS_INVALID'),('candidate_count',3,'CANDIDATE_COUNT_MISMATCH'),('universe_count',2,'CANDIDATE_COUNT_MISMATCH')])
def test_bad_result_never_seals(key,value,reason):
    r,ns,*_=fixture(); r[key]=value; api=MockGitHub(); x=seal(r,ns,api)
    assert not x['confirmed'] and x['empty_reason']==reason and api.writes==0,x

def test_remote_readback_and_receipt_binding():
    r,ns,*_=fixture(); api=MockGitHub();api.fail_readback=True
    x=seal(r,ns,api); assert not x['confirmed'] and x['status']=='REMOTE_UNCONFIRMED'
    api=MockGitHub();r['h138_auto_seal']=seal(r,ns,api);assert sealed_decision(r)
    r['record_added']+=1;assert not sealed_decision(r)

def test_proof_cannot_claim_wrong_counts():
    r,ns,*_=fixture(); p=seal(r,ns,MockGitHub())['empty_scan_evidence']; assert valid_empty_evidence(p,DAY)
    for k,v in [('audit_current',0),('authority_c',999),('candidate_missing',100),('schema','UNKNOWN')]:
        q={**p,k:v};assert not valid_empty_evidence(q,DAY)

def test_h105_failure_blocks():
    r,ns,f,a,t=fixture(); t['health'].loc[0,'數值']='FAILED'; api=MockGitHub(); x=seal(r,ns,api)
    assert x['status']=='H138_H105_RESEARCH_FAILED' and api.writes==0

def test_current_run_mismatch_blocks():
    r,ns,*_=fixture();ns['__headless_st__'].session_state['recommend_execution_context_v191']['run_id']='OLD'; api=MockGitHub();x=seal(r,ns,api)
    assert x['status']=='SESSION_SCAN_ID_MISMATCH' and api.writes==0

def test_real_h94_h105_empty_chain(monkeypatch):
    from godpick_h94_research_selection_intelligence import decorate_decision_tables
    import godpick_h105_future_blackhorse_engine as h105
    for k in ('h114_load_verified_evidence','h123_load_context','h109_official_snapshot','h109_official_announcements','h109_apply_quarantine_continuity'):
        monkeypatch.setattr(h105,k,lambda *a,**kw:{})
    for k in ('save_discovery_snapshot','save_sector_snapshot'):
        monkeypatch.setattr(h105,k,None)
    monkeypatch.setattr(h105,'h110_research_asof',lambda *a,**kw:(NOW.date(),'LIVE_SAME_DAY',True))
    r,ns,f,a,t=fixture(); f['市場別']='興櫃'; a['市場別']='興櫃'; f['股票名稱']='測試'; a['股票名稱']='測試'; f['類別']='電子'; a['類別']='電子'
    # No precomputed H110/H105 fields: let the real decorator calculate them.
    raw={'audit':a[['股票代號','股票名稱','市場別','類別','K線最後交易日']].copy()}
    ns['_h85_decode_h79_core_tables']=lambda x:raw
    ns['decorate_h94_decision_tables']=decorate_decision_tables
    api=MockGitHub(); x=seal(r,ns,api)
    assert x['status']=='REMOTE_CONFIRMED',x
    assert x['h105_status']=='COMPLETED' and x['empty_scan_evidence']['audit_older']==1 and not x['trading_authority']

def test_2267_same_day_bars_are_not_the_shortlist_count():
    r,ns,f,a,t=fixture(); new=pd.DataFrame({'股票代號':[str(i) for i in range(3000,5265)],'K線最後交易日':DAY})
    full=pd.concat([f,new],ignore_index=True);r['candidate_count']=len(full);r['universe_count']=2382
    ss=ns['__headless_st__'].session_state;ss['candidate_diagnosis_store']=full
    ss['h85_h79_core_tables']=stamp_core({'audit':a},full,run_id=r['execution_context']['run_id'],run_date=DAY,source='test')
    x=seal(r,ns,MockGitHub());assert x['confirmed'],x
    assert x['empty_scan_evidence']['candidate_current']==2267 and x['research_count']==0


def test_retry_record_side_effect_does_not_create_duplicate_archive():
    r,ns,*_=fixture(); api=MockGitHub(); r['h138_auto_seal']=seal(r,ns,api); assert sealed_decision(r)
    r['record_added']=0; r['h138_auto_seal']=seal(r,ns,api); assert sealed_decision(r) and api.writes==1
