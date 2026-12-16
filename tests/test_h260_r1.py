"""H260-R1: exact receipt recovery and empty shortlist evidence, offline only."""
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import json,copy
import pandas as pd
import pytest
import requests
from test_h138_unattended import setup,NOW,CFG,MockGitHub,ok_eod,sample
from godpick_h138_unattended_bridge import seal_scheduled_decision
from godpick_h134_decision_vault import EMPTY_FRESHNESS,stable_fields,_json_bytes,_sha,build_snapshot
from godpick_h135_signal_governance import _archive_integrity
from godpick_h259_r8_completion import sealed_decision,normal_empty_selection,add_advisory
from godpick_h248_retry_policy import classify,decision,slot_record
from godpick_h243_taifex_web import fallback

DAY=NOW.date().isoformat()

def empty_run():
    r,ns=setup()
    r.update(record_integrity_failure=False,warning=True,display_count=0,record_added=0,candidate_count=2,universe_count=3)
    a=sample();a['H113入榜資格']='';a['H110行情交易日']=DAY;a['H110研究模式']='LIVE_SAME_DAY'
    ns['_h85_decode_h79_core_tables']=lambda raw:{'audit':a}
    return r,ns,a

def seal(r,ns,api):return seal_scheduled_decision(r,ns,now=NOW,config=CFG,transport=api,eod_checker=ok_eod)

def test_empty_proof_and_remote_idempotence():
    r,ns,a=empty_run();api=MockGitHub()
    for _ in range(2):
        r['h138_auto_seal']=seal(r,ns,api)
        assert r['h138_auto_seal']['freshness']==EMPTY_FRESHNESS
        assert sealed_decision(r) and normal_empty_selection(r)
    assert api.writes==1
    v=json.loads(next(iter(api.blobs.values())))
    assert v['rows']==[] and v['summary']['研究股']==0
    assert _archive_integrity(v)[1]=='VALID_INTERNAL_HASH_NOT_INDEPENDENT_PIT'
    assert v['decision_fingerprint_sha256']==_sha(_json_bytes(stable_fields(v)))
    assert r['h138_auto_seal']['trading_authority'] is False
    assert add_advisory({'ok':True,'warning':False,'details':r},'H206_PENDING')['warning']
    v['empty_scan_evidence']['audit_count']=2
    assert _archive_integrity(v)[1]=='FINGERPRINT_MISMATCH'

@pytest.mark.parametrize('field,value',[('H110行情交易日','2026-10-19'),('H110研究資訊截止日','UNKNOWN'),('H110研究模式','SAFE_REPLAY'),('H110研究資訊截止日','2026-10-21'),('股票代號',''),('H110行情交易日',None)])
def test_empty_invalid_source_never_seals(field,value):
    r,ns,a=empty_run();a[field]=value;api=MockGitHub()
    x=seal(r,ns,api);assert not x['confirmed'] and api.writes==0

@pytest.mark.parametrize('field,value',[('display_count',1),('record_added',1),('record_integrity_failure',True),('candidate_count',0),('universe_count',0)])
def test_empty_bad_run_counts(field,value):
    r,ns,a=empty_run();r[field]=value;api=MockGitHub();x=seal(r,ns,api)
    assert not x['confirmed'] and api.writes==0

def test_empty_remote_readback_fails_closed():
    r,ns,a=empty_run();api=MockGitHub();api.fail_readback=True
    r['h138_auto_seal']=seal(r,ns,api)
    assert not sealed_decision(r) and not normal_empty_selection(r)

def test_old_empty_not_fabricated():
    a=pd.DataFrame([{'股票代號':'','H126權威層別':'無合格推薦','H126認證資格':'NO_QUALIFIED'}])
    b=build_snapshot(a,research_day=NOW.date(),source='SCHEDULED_PAGE07_H126',captured_at=NOW)
    assert b['payload']['freshness']=='NO_EVIDENCE_DATE'

MSG='SuperAI來源部分有效，但未通過同日或永久保存驗證：TAIFEX官方PCR／外資TX淨未平倉數值未完全核實；外資臺指期資料日 未知，預期至少 2026-12-15｜H258R4官方網頁備援未核實 TAIFEX期貨資料日期 目標2026-12-15｜futContractsDate:HTTPError,futContractsDateExcel:HTTPError'

def test_legacy_exact_receipt_retries_without_reset():
    now=datetime(2026,12,16,16,20,tzinfo=ZoneInfo('Asia/Taipei'));slot=now.replace(hour=15,minute=10);tag=slot.strftime('%Y-%m-%d %H:%M')
    r={'label':'17｜SuperAI 融資券/期貨/PCR/ETF情境','last_slot':tag,'last_status':'WARNING','last_message':MSG,'h248_diagnostic':{'force':False,'batch_id':'49746951170.1'},'h248_scheduled':{'slot':tag,'code':'DEGRADED','attempts':1,'at':'2026-12-16 15:52:15','batch_id':'49746951170.1'}}
    assert slot_record(r,slot)['code']=='TRANSIENT'
    assert decision('super_ai_context',r,slot,now)['retry']
    assert not decision('super_ai_context',r,slot,now-timedelta(minutes=15))['allow']
    r['h248_scheduled']['attempts']=3;assert not decision('super_ai_context',r,slot,now)['allow']
    r['h248_scheduled']['attempts']=1;r['h248_diagnostic']['batch_id']='OTHER';assert not decision('super_ai_context',r,slot,now)['allow']

@pytest.mark.parametrize('status,expected',[('HTTP_503','TRANSIENT'),('HTTP_429','TRANSIENT'),('HTTP_403','DEGRADED'),('HTTP_401','DEGRADED'),('ValueError','DEGRADED')])
def test_only_read_transient_is_retryable(status,expected):
    m=MSG.replace('HTTPError',status)
    assert classify('super_ai_context',{'ok':True,'warning':True,'message':m})['code']==expected
    assert classify('super_ai_context',{'ok':True,'warning':True,'message':m+'｜持久化=REMOTE_UNCONFIRMED'})['code']!='TRANSIENT'

def test_actual_http_codes_not_lost():
    def get(*a,**k):
        response=requests.Response();response.status_code=503
        raise requests.HTTPError('not published',response=response)
    r,d=fallback({},get=get,now=NOW)
    assert not r and all('HTTP_503' in x and 'not published' not in x for x in d)

def test_actual_h206_gap_explained_without_waiver():
    from godpick_h259r14_closed_loop import apply_audit
    audit={'status':'PENDING','issues':['H206_PENDING'],'market_review':{'snapshot_day':'2026-12-15','expected_day':'2026-12-15','coverage':{'TPEX':{'主檔一般股':883,'雙日有價':828},'TWSE':{'主檔一般股':1083,'雙日有價':1065}}}}
    r=apply_audit({'ok':True,'warning':False,'message':'AI'},audit)
    assert r['warning'] and '93.77%' in r['message'] and '尚需 11 檔' in r['message'] and '98.34%' in r['message']
