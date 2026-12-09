"""Reproduce R7-H2 PARTIAL_MARKET_DAY using controlled official-format reports.
No live upstream response for the failing batch was saved.
"""
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
import pytest
import godpick_h117_official_market_closure as e
import godpick_h138_unattended_bridge as b
from h117_official_close_regression import day_batch
from test_h190_market_archive import raw as stock_raw
from tools.h259_r4_research_eod import verified_existing
from test_h138_unattended import setup, NOW as SEAL_NOW, MockGitHub, CFG

NOW=datetime(2026,12,9,22,55,tzinfo=e.TZ)
DAY=NOW.date().isoformat()
PREV='2026-12-08'

def batch(stale='TAIEX'):
    sources=day_batch('1151209'); sources[stale]=day_batch('1151208')[stale]
    return {'sources':sources,'errors':{}}

def index_raw(day=DAY):
    return {'stat':'OK','fields':['日期','開盤指數','最高指數','最低指數','收盤指數'],
            'data':[['115/12/08','30000','30100','29900','30010'],[day,'30100','30200','30000','30150']]}
class Resp:
    def __init__(self,obj,status=200):self.obj=obj;self.status_code=status
    def json(self):return self.obj
class HTTP:
    def __init__(self, source, payload=None, status=200):self.source=source;self.calls=[];self.payload=payload;self.status=status
    def get(self,url,params,**kw):
        self.calls.append((url,params))
        assert url==e.DATED_URLS[self.source]
        return Resp(self.payload if self.payload is not None else index_raw() if self.source=='TAIEX' else stock_raw(DAY,self.source),self.status)

@pytest.mark.parametrize('src',list(e.MARKET_URLS))
def test_partial_exact_dated_recovers_and_readback(tmp_path,src):
    h=HTTP(src); old=batch(src)
    assert e.resolve_freshness(old,now=NOW)['status']=='PARTIAL_MARKET_DAY'
    new=e.repair_partial_sources(old,now=NOW,http=h,clock=lambda:NOW)
    assert e.resolve_freshness(new,now=NOW)['status']=='READY_FOR_IMMUTABLE_PUBLISH'
    assert new['initial_days'][src]==PREV and new['dated_attempts']=={src:'DATED_VERIFIED'}
    assert len(h.calls)==1 and old['sources'][src]['day']==PREV
    base=tmp_path/'data/h117/daily';e.persist_official_daily(base,new['sources'],collected_at=NOW.isoformat(),require_day=DAY)
    assert b.verified_eod(tmp_path,NOW.date(),now=NOW)['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED'
    assert set(verified_existing(tmp_path,DAY))==set(e.MARKET_URLS)
    assert e.load_official_days(base)[src][DAY]['source_url']==e.DATED_URLS[src]

@pytest.mark.parametrize('kind',['wrong_day','no_day','future','duplicate','bad_ohlc','bad_fields'])
def test_dated_index_rejects_unproven(kind):
    r=index_raw()
    if kind=='wrong_day':r['data'][-1][0]='115/12/07'
    elif kind=='no_day':r['data'].pop()
    elif kind=='future':r['data'].append(['115/12/10','1','1','1','1'])
    elif kind=='duplicate':r['data'].append(r['data'][-1].copy())
    elif kind=='bad_ohlc':r['data'][-1][2]='1'
    else:r['fields'][4]='收盤價'
    new=e.repair_partial_sources(batch(),now=NOW,http=HTTP('TAIEX',r),clock=lambda:NOW)
    assert e.resolve_freshness(new,now=NOW)['status']=='PARTIAL_MARKET_DAY'
    assert new['sources']['TAIEX']['day']==PREV
    assert new['dated_attempts']['TAIEX'].startswith('DATED_REJECTED')

@pytest.mark.parametrize('src',['TWSE','TPEX'])
def test_dated_stock_report_rejects_stale_or_small(src):
    for r in [stock_raw(PREV,src),stock_raw(DAY,src,20)]:
        new=e.repair_partial_sources(batch(src),now=NOW,http=HTTP(src,r),clock=lambda:NOW)
        assert new['sources'][src]['day']==PREV
        assert new['dated_attempts'][src].startswith('DATED_REJECTED')

def test_source_missing_http_and_midnight():
    old=batch();old['sources'].pop('TAIEX');old['errors']['TAIEX']='timeout'
    new=e.repair_partial_sources(old,now=NOW,http=HTTP('TAIEX',status=429),clock=lambda:NOW)
    assert new['dated_attempts']=={'TAIEX':'HTTP_429'} and 'TAIEX' in new['errors']
    new=e.repair_partial_sources(old,now=NOW,http=HTTP('TAIEX'),clock=lambda:NOW+timedelta(days=1))
    assert new['dated_attempts']=={'TAIEX':'OBSERVATION_CLOCK_INVALID'} and 'TAIEX' not in new['sources']

def test_no_extra_network_for_ready_future_or_all_stale():
    ready={'sources':day_batch('1151209'),'errors':{}}
    future=batch();future['sources']['TAIEX']=day_batch('1151210')['TAIEX']
    stale={'sources':day_batch('1151208'),'errors':{}}
    for item in [ready,future,stale]:
        h=HTTP('TAIEX');assert e.repair_partial_sources(item,now=NOW,http=h,clock=lambda:NOW)==item
        assert not h.calls

def test_h138_recovery_uses_same_day_fallback_and_propagates_dates(tmp_path):
    old=batch();h=HTTP('TAIEX');new=e.repair_partial_sources(old,now=NOW,http=h,clock=lambda:NOW)
    with patch.object(e,'fetch_sources',return_value=old),patch.object(e,'repair_partial_sources',return_value=new):
        out=b.verified_eod_with_recovery(tmp_path,NOW.date(),now=NOW,clock=lambda:NOW)
    assert out['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED' and out['initial_days']['TAIEX']==PREV
    r,ns=setup();receipt=b.seal_scheduled_decision(r,ns,now=SEAL_NOW,config=CFG,transport=MockGitHub(),eod_checker=lambda *a,**k:{'status':'EOD_RECOVERY_PENDING','recovery_status':'PARTIAL_MARKET_DAY','source_days':{'TAIEX':PREV}})
    assert not receipt['confirmed'] and receipt['source_days']=={'TAIEX':PREV}

def test_manifest_wrong_url_never_saved(tmp_path):
    data=day_batch('1151209');data['TAIEX']['source_url']='https://example.com/fake'
    with pytest.raises(ValueError,match='OFFICIAL_SOURCE_IDENTITY_INVALID'):
        e.persist_official_daily(tmp_path,data,collected_at=NOW.isoformat(),require_day=DAY)
    assert not list(tmp_path.rglob('*.gz'))


def test_official_html_index_row_transcribed_to_json_contract():
    # TWSE dated monthly HTML report observed 2026-12-09; the JSON wrapper
    # is a contract fixture, not a claim that a live JSON request succeeded.
    raw={'stat':'OK','fields':['日期','開盤指數','最高指數','最低指數','收盤指數'],
         'data':[['115/12/09','38,756.66','38,967.33','38,323.20','38,633.29']]}
    item=e.normalize_dated_official('TAIEX',raw,DAY,observed_at=NOW.isoformat())
    assert item['rows'][0]['close']==38633.29 and item['day']==DAY


def test_recovery_to_current_run_h126_remote_seal(tmp_path):
    from test_h138_unattended import sample
    old=batch();new=e.repair_partial_sources(old,now=NOW,http=HTTP('TAIEX'),clock=lambda:NOW)
    result,ns=setup();ctx=result['execution_context'];ctx.update(run_date=DAY,started_at=DAY+' 22:50:00')
    state=ns['__headless_st__'].session_state
    state['recommend_execution_context_v191']=dict(ctx)
    state['candidate_diagnosis_store']=sample(NOW.date())
    ns['_h85_decode_h79_core_tables']=lambda _: {'audit':sample(NOW.date())}
    api=MockGitHub()
    with patch.object(e,'fetch_sources',return_value=old),patch.object(e,'repair_partial_sources',return_value=new):
        r=b.seal_scheduled_decision(result,ns,now=NOW,root=tmp_path,config=CFG,transport=api,
                  eod_checker=lambda root,day,now:b.verified_eod_with_recovery(root,day,now=now,clock=lambda:NOW))
    assert r['confirmed'] and r['status']=='REMOTE_CONFIRMED' and r['trading_authority'] is False
    assert r['initial_days']['TAIEX']==PREV and r['dated_attempts']['TAIEX']=='DATED_VERIFIED'
    assert api.writes==1
