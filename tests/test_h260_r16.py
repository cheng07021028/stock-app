from datetime import datetime
from types import SimpleNamespace
from unittest.mock import Mock
import copy
import hashlib
import json
import sys
import pytest
import requests
import godpick_super_ai_market_context as m
import godpick_h259r15_shadow_baseline as shadow
from godpick_h259_r8_completion import research_tracks, apply_research_completion, sample_wait_only
from godpick_h248_retry_policy import classify
from godpick_h250r6_monitor import safe_tracking_message

NOW=datetime.fromisoformat('2026-12-21T22:31:00+08:00'); DAY='2026-12-21'

def context(day=DAY):
    stocks={str(i):{'市場別':'上市'} for i in range(1000,2068)}
    stocks.update({str(i):{'市場別':'上櫃','資料日期':day,'融資前日餘額張':100,'融資今日餘額張':120,'融券前日餘額張':4,'融券今日餘額張':2,'來源':'TPEX_OPENAPI_MARGIN'} for i in range(3000,3800)})
    return {'version':m.CONTEXT_VERSION,'updated_at':'2026-12-21 22:00:00','margin_by_stock':stocks,'market_margin':{'TWSE融資券資料日期':day,'TPEx融資券資料日期':day},'source_coverage':{'margin_schema':'H258R7_DATED_BOTH_MARKETS','TWSE融資券檔數':1068,'TPEx融資券檔數':800,'TPEx資料日':day},'taifex':{'TAIFEX_PCR資料日期':day,'TAIFEX期貨資料日期':day,'PCR成交量比%':100,'PCR未平倉量比%':100,'外資臺指期未平倉淨口數':-1000,'來源':'TAIFEX_OPENAPI_VERIFIED'},'etf':{}}

def set_sources(monkeypatch, good=False):
    ctx=context();s=ctx['margin_by_stock']; monkeypatch.setattr(m,'_today',lambda:NOW)
    monkeypatch.setattr(m,'fetch_twse_margin',lambda **kw:({k:v for k,v in s.items() if v['市場別']=='上市'}, {'TWSE融資券資料日期':DAY}, 'TWSE margin 1068'))
    monkeypatch.setattr(m,'fetch_tpex_margin',lambda **kw:({k:v for k,v in s.items() if v['市場別']=='上櫃'} if good else {}, 'TPEx margin 800' if good else 'TPEx margin failed: ConnectionError; Timeout'))
    monkeypatch.setattr(m,'fetch_taifex_context',lambda **kw:(ctx['taifex'],[])); return ctx

@pytest.mark.parametrize('unattended',[False,True])
def test_partial_never_overwrites(monkeypatch,unattended):
    set_sources(monkeypatch); monkeypatch.setattr(m,'_r16_remote_verified',lambda now:(None,None,'NO_CURRENT_PROOF'))
    import godpick_durability_service as dur
    write=Mock(side_effect=AssertionError('must not write partial'))
    monkeypatch.setattr(dur,'persist_json_permanent',write);monkeypatch.setattr(m,'persist_json_async',write)
    d,_=m.refresh_super_ai_market_context(unattended=unattended)
    assert d['h188_refresh']['status']=='PARTIAL_NOT_PUBLISHED' and d['h188_refresh']['persistence']=='NOT_SAVED' and not write.called

@pytest.mark.parametrize('kind',['CURRENT','HISTORY'])
def test_recovery_from_same_day_hash_verified_authority(monkeypatch,kind):
    ctx=set_sources(monkeypatch); state={'payload_hash':'test'}
    monkeypatch.setattr(m,'_r16_remote_verified',lambda now:(ctx,state,kind))
    import godpick_durability_service as dur
    write=Mock(return_value=(True,'verified'));monkeypatch.setattr(dur,'persist_json_permanent',write)
    local=Mock(return_value=(True,'ok'));monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(write_local_json_atomic=local,_state_file_for=lambda f:'state.json'))
    d,diag=m.refresh_super_ai_market_context(unattended=True)
    assert d['h188_refresh']['persistence']=='REMOTE_CONFIRMED' and d['source_coverage']['TPEx融資券檔數']==800
    assert ('H260R16 SUPERAI_RECOVERY '+kind) in diag
    assert write.call_count==(kind=='HISTORY') and local.call_count==(2 if kind=='CURRENT' else 0)
    if write.called:assert write.call_args.kwargs['require_remote'] and write.call_args.args[1]['updated_at']==ctx['updated_at']

@pytest.mark.parametrize('variant',['valid','stale','bad_hash','bad_count','missing_state','newer'])
def test_remote_history_real_validation(monkeypatch,variant):
    ctx=context('2026-12-18' if variant=='stale' else '2026-12-22' if variant=='newer' else DAY)
    if variant=='bad_count':ctx['margin_by_stock']={k:v for k,v in ctx['margin_by_stock'].items() if v['市場別']=='上市'}
    def digest(v):return hashlib.sha256(json.dumps(v,sort_keys=True).encode()).hexdigest()
    state={'payload_hash':digest(ctx) if variant!='bad_hash' else 'wrong'}
    fake=SimpleNamespace(github_config=lambda:{'token':'fake','branch':'runtime-data','owner':'test','repo':'repo'},_state_file_for=lambda f:'state.json',_github_headers=lambda t:{},_github_url=lambda p:p,_state_is_valid=lambda p,s:s.get('payload_hash')==digest(p))
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',fake)
    calls=[]
    def get(url,**kw):
        calls.append((url,kw)); ref=kw['params'].get('ref')
        if url.endswith('/commits'):return SimpleNamespace(status_code=200,json=lambda:[{'sha':'a'*40}])
        if ref=='runtime-data':return SimpleNamespace(status_code=404)
        if url=='state.json' and variant=='missing_state':return SimpleNamespace(status_code=404)
        return SimpleNamespace(status_code=200,json=lambda:state if url=='state.json' else ctx)
    monkeypatch.setattr(m.requests,'get',get)
    p,s,k=m._r16_remote_verified(NOW)
    assert (k=='HISTORY')==(variant=='valid'); assert (p is not None)==(variant=='valid');assert len(calls)<=4

def test_full_refresh_requires_remote_and_no_recovery(monkeypatch):
    set_sources(monkeypatch,good=True);monkeypatch.setattr(m,'_r16_remote_verified',Mock(side_effect=AssertionError('no recovery needed')))
    import godpick_durability_service as dur
    write=Mock(return_value=(False,'not confirmed'));monkeypatch.setattr(dur,'persist_json_permanent',write)
    d,_=m.refresh_super_ai_market_context(unattended=True);assert d['h188_refresh']['persistence']=='REMOTE_UNCONFIRMED' and write.call_args.kwargs['require_remote']

@pytest.mark.parametrize('error,retry',[(requests.exceptions.ConnectionError('network'),True),(requests.exceptions.SSLError('tls'),False)])
def test_openapi_connection_retry(monkeypatch,error,retry):
    ctx=context();rows=[dict(Date=DAY,SecuritiesCompanyCode=str(i),MarginPurchaseBalancePreviousDay='100',MarginPurchaseBalance='120',ShortSaleBalancePreviousDay='4',ShortSaleBalance='2') for i in range(3000,3035)]; calls=[]
    def get(url,**kw):
        calls.append(url)
        if len(calls)==1:raise error
        return SimpleNamespace(raise_for_status=lambda:None,json=lambda:rows,content=b'')
    monkeypatch.setattr(m.requests,'get',get);data,msg=m.fetch_tpex_margin(expected_day=DAY)
    assert (len(data)==35)==retry
    assert (calls.count(m.TPEX_MARGIN_URL)==2)==retry

MSG='｜H260R7 SUPERAI PENDING persist NOT_SAVED retained 0 stocks 1068 tpex 0 margin 2026-12-21 tpexday UNKNOWN expected 2026-12-21 pcr 2026-12-21 futures 2026-12-21 taiexpected 2026-12-21 reasons TPEX_COVERAGE,MARGIN_ALIGNMENT errors '
@pytest.mark.parametrize('errors,expected',[('ConnectionError,Timeout','TRANSIENT'),('HTTP_403','PERMISSION'),('TLS_ERROR','EVIDENCE_PENDING'),('PARSE','DEGRADED')])
def test_retry_whitelist(errors,expected):
    r={'ok':True,'warning':True,'message':MSG+errors}
    actual=classify('super_ai_context',r)['code']
    if errors=='ConnectionError,Timeout':assert actual=='TRANSIENT'
    else:assert actual!='TRANSIENT'

def test_safe_receipt_recovery_and_r29_issues():
    assert 'SUPERAI_RECOVERY HISTORY' in safe_tracking_message('super_ai_context',MSG+'Timeout｜H260R16 SUPERAI_RECOVERY HISTORY')
    a=apply_research_completion({'ok':True,'warning':True,'message':'AI','details':{}})
    assert 'RESEARCH_RECEIPT_UNVERIFIED' in safe_tracking_message('feedback_learning',a['message'])
    assert not sample_wait_only(a)
    assert 'SECRET' not in safe_tracking_message('feedback_learning','｜H259R29 RESULT WARNING／RESEARCH PENDING｜H260R16 R29_ISSUES SECRET')

# Synthetic reproduction of the observed 14 Friday/Saturday duplicate-anchor
# groups (same target and return); no actual production rows in the patch.
def test_14_weekend_duplicates_not_conflicts_or_extra_samples():
    gs={('TWSE',str(2000+i),'2026-12-18'):{('2026-12-18','2026-12-21','2026-12-21T21:43:04+08:00',float(i)),('2026-12-19','2026-12-21','2026-12-21T21:43:05+08:00',float(i))} for i in range(14)}
    gs.update({('TWSE',str(3000+i),'2026-12-17'):{('2026-12-17','2026-12-18','2026-12-18T21:00:00+08:00',1.)} for i in range(26)})
    before=copy.deepcopy(gs);r=shadow.evaluate(gs,now=NOW)
    assert r['valid_samples']==40 and r['conflicts']==0 and r['publication_days']==2 and r['state']=='WAIT_TRAINING_EVIDENCE' and gs==before
    assert r['positive_probability'] is None and not r['trade_authority_changed']

@pytest.mark.parametrize('change',[('2026-12-19','2026-12-21','2026-12-21T21:43:05+08:00',2.),('2026-12-19','2026-12-22','2026-12-22T21:43:05+08:00',1.),('2026-12-19','2026-12-21','2026-12-21T20:00:00',1.),('2026-12-21','2026-12-21','2026-12-21T21:43:05+08:00',1.)])
def test_real_conflicts_invalid_dates_still_rejected(change):
    g={('TWSE','2330','2026-12-18'):{('2026-12-18','2026-12-21','2026-12-21T21:43:04+08:00',1.),change}}
    r=shadow.evaluate(g,now=NOW);assert r['valid_samples']==0 and r['conflicts']+r['invalid_observation']==1
