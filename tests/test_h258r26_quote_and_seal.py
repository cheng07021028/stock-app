"""R26 regressions against actual Page08 AST and production H138/H134/H135 paths."""
from datetime import datetime,date,timedelta
from unittest.mock import patch
from types import SimpleNamespace
import json
import pandas as pd
import pytest
import godpick_h258r26_quote_truth as q
from godpick_h138_unattended_bridge import seal_scheduled_decision,DIRECT_TRIGGER,DIRECT_SOURCE
import test_h138_unattended as h
from page8_v176_latest_price_pnl_smoke import ns

NOW=datetime(2026,12,3,12,30,tzinfo=h.TW)

def row(**kw):
    return dict({'股票代號':'2330','股票名稱':'test','市場別':'上市','推薦日期':'2026-11-30','推薦價格':90.,'推薦日價格':90.,'最新價':105.,'最新價資料日期':'2026-12-02','最新價資料時間':'13:30:00','最新價來源':'TWSE_OFFICIAL_DAILY_CLOSE','最新價市場別':'上市','目前狀態':'觀察','最新更新時間':'2026-12-02 19:00:00','追蹤更新時間':'2026-12-02 19:00:00'},**kw)

def refresh(rows,quote,backup=None):
    calls=[]
    def fetch(payloads):
        calls.extend(payloads);return {r['股票代號']:quote for r in payloads}
    ns['st'].session_state.clear();ns['st'].session_state[ns['_k']('latest_price_batch_size')]=10
    with patch.dict(ns,{'_tw_today':lambda:NOW.date(),'_tw_now':lambda:NOW,'_batch_latest_quotes':fetch}),patch.object(q,'official_backup',return_value=(backup or {},'VERIFIED' if backup else 'NO_ARCHIVE')):
        result=ns['_refresh_latest_prices'](pd.DataFrame(rows),only_active=False)
    return result,result.attrs['latest_refresh_summary'],calls

@pytest.mark.parametrize('quote,key',[
 ((99.,'上櫃','STALE','2026-12-01','13:30:00'),'stale_quote'),
 ((99.,'上市','FUTURE','2026-12-04','13:30:00'),'future_quote'),
 ((99.,'上市','FUTURE','2026-12-03','13:30:00'),'future_quote'),
 ((99.,'上市','OLD_TIME','2026-12-02','09:00:00'),'stale_time'),
 ((99.,'上市','UNKNOWN_TIME','2026-12-02',''),'stale_time'),
 ((99.,'上市','NO_DATE','',''),'unverified_date'),
 ((None,'上櫃','NO_PRICE','2026-12-03',''),'fail'),
])
def test_rejected_quote_does_not_modify_original_tuple(quote,key):
    orig=row();out,s,_=refresh([orig],quote);r=out.iloc[0].to_dict()
    for k in ('最新價','最新價資料日期','最新價資料時間','最新價來源','最新價市場別','市場別','推薦價格','推薦日期','最新更新時間','追蹤更新時間'):
        assert r[k]==orig[k],k
    assert s['success']==0 and s['fail']==1 and s[key]==1
    assert r['最新價嘗試來源']==quote[2]


def test_official_archive_rescues_stale_quotes_and_reuses_unique_codes():
    # 25 distinct recommendation rows for one stock across three batches.
    rows=[row(record_id=str(i)) for i in range(25)]
    official=(108.,'上櫃','TPEX_OFFICIAL_DAILY_CLOSE_H190','2026-12-02','13:30:00')
    out,s,calls=refresh(rows,(99.,'上市','OLD','2026-12-01','13:30:00'),{'2330':official})
    assert len(calls)==1 and s['unique_quote_queries']==1 and s['archive_fallback']==25 and s['success']==25
    assert len(out)==25 and set(out['最新價'])=={108.} and set(out['市場別'])=={'上市'}
    assert set(out['最新價市場別'])=={'上櫃'} and set(out['最新價資料日期'])=={'2026-12-02'}


def test_newer_intraday_not_replaced_by_previous_close():
    out,s,_=refresh([row()],(110.,'上市','trade','2026-12-03','12:00:00'),{'2330':(108.,'上市','TWSE_OFFICIAL_DAILY_CLOSE_H190','2026-12-02','13:30:00')})
    assert s['success']==1 and s['archive_fallback']==0 and out.iloc[0]['最新價']==110.


def test_official_backup_rejects_duplicate_codes_and_bad_calendar(tmp_path):
    import godpick_h190_market_archive as ar
    import godpick_h258_calendar as cal
    def rows(root,market,day,now):
        return {'2330':(['2330',10,11,9,10,100,1000,1],now),'2331' if market=='TWSE' else '2332':(['x',10,11,9,10,100,1000,1],now)}
    with patch.object(cal,'status',return_value={'ready':True,'latest':'2026-12-02'}),patch.object(ar,'quote_rows',side_effect=rows):
        result,stat=q.official_backup(now=NOW,root=tmp_path)
    assert stat=='VERIFIED' and set(result)=={'2331','2332'}
    with patch.object(cal,'status',return_value={'ready':False,'reason':'H190_CALENDAR_STALE'}),patch.object(ar,'quote_rows',side_effect=AssertionError('must not read')):
        assert q.official_backup(now=NOW,root=tmp_path)==({},'H190_CALENDAR_STALE')


def manual(start='21:44:00'):
    result,n=h.setup();result['execution_context'].update(trigger=DIRECT_TRIGGER,started_at='2026-10-20 '+start)
    n['__headless_st__'].session_state['recommend_execution_context_v191']=dict(result['execution_context'])
    return result,n


def test_post_close_direct_same_run_seals_and_is_accepted_by_readers(tmp_path):
    r,n=manual();api=h.MockGitHub()
    for _ in range(2):
        z=seal_scheduled_decision(r,n,now=h.NOW,allow_direct_manual=True,transport=api,config=h.CFG,eod_checker=h.ok_eod)
        assert z['confirmed'] and z['source_type']==DIRECT_SOURCE and z['trading_authority'] is False
    assert api.writes==1
    path,blob=next(iter(api.blobs.items()));p=tmp_path/path;p.parent.mkdir(parents=True);p.write_bytes(blob)
    obj=json.loads(blob);assert obj['source_type']==DIRECT_SOURCE and 'NOT_INDEPENDENTLY' in obj['pit_status']
    from godpick_h138_daily_brief import build_brief
    from tools.h137_ops_audit import audit
    b=build_brief(root=tmp_path,asof=h.NOW.date(),audit={'status':'INTERNAL_CHECK_PASS_NOT_PIT','findings':[]})
    assert b['decision_source']==DIRECT_SOURCE and b['status'].startswith('READY')
    a=audit(root=tmp_path,asof=h.NOW.date());assert a['same_day_direct_manual_archives']==1 and 'H126_LIVE_REPORT_NOT_ARCHIVED_FOR_TODAY' not in a['findings']


def test_manual_rejects_untrusted_trigger_or_mismatched_session():
    r,n=manual();api=h.MockGitHub()
    assert seal_scheduled_decision(r,n,now=h.NOW,transport=api,config=h.CFG,eod_checker=h.ok_eod)['status']=='NOT_CANONICAL_SCHEDULED_RUN'
    n['__headless_st__'].session_state['recommend_execution_context_v191']['trigger']='other'
    assert seal_scheduled_decision(r,n,now=h.NOW,allow_direct_manual=True,transport=api,config=h.CFG,eod_checker=h.ok_eod)['status']=='SESSION_SCAN_ID_MISMATCH'
    assert api.writes==0

@pytest.mark.parametrize('start,end',[('11:00:00','11:05:00'),('14:58:00','15:05:00')])
def test_manual_intraday_never_claims_eod_even_after_close(start,end):
    r,n=manual(start);api=h.MockGitHub();now=datetime.fromisoformat('2026-10-20T'+end).replace(tzinfo=h.TW)
    z=seal_scheduled_decision(r,n,now=now,allow_direct_manual=True,transport=api,config=h.CFG,eod_checker=lambda *a,**k:pytest.fail('no EOD check'))
    assert z['status']=='MANUAL_RESEARCH_SCAN_EOD_NOT_DUE' and z['scan_ok'] and z['seal_required'] is False and z['confirmed'] is False and api.writes==0


def test_manual_eod_and_h97_still_required():
    r,n=manual();api=h.MockGitHub()
    assert seal_scheduled_decision(r,n,now=h.NOW,allow_direct_manual=True,transport=api,config=h.CFG,eod_checker=lambda *a,**k:{'status':'EOD_NOT_VERIFIED'})['status']=='MARKET_DAY_UNVERIFIED'
    n['validate_h97_core_for_scan']=lambda *a,**k:(False,'BAD')
    assert seal_scheduled_decision(r,n,now=h.NOW,allow_direct_manual=True,transport=api,config=h.CFG,eod_checker=h.ok_eod)['status']=='H97_CURRENT_CORE_REJECTED'
    assert api.writes==0


def test_partial_page08_is_warning_and_remote_save_failure_is_failed(monkeypatch):
    import godpick_auto_update_tasks as t
    import godpick_headless_page_loader as loader
    import sys
    monkeypatch.setitem(sys.modules,"godpick_persistence_service",SimpleNamespace(records_authority_signature=lambda:"test"))
    data=pd.DataFrame([row()]);updated=data.copy();updated.attrs['latest_refresh_summary']={'target':2225,'success':2041,'fail':184,'waiting_new_trade':1,'stale_quote':175}
    fake={'_refresh_latest_prices':lambda *a,**k:updated,'_save_records_dual':lambda *a,**k:True,'save_records_sync_fast':lambda:None,'__headless_st__':SimpleNamespace(session_state={})}
    monkeypatch.setattr(loader,'load_page_namespace',lambda *a,**k:fake)
    monkeypatch.setattr(t,'_load_page8_records',lambda:(data,[]))
    r=t.task_record_latest_price({});assert r['ok'] and r['warning'] and '未更新 184' in r['message']
    fake['_save_records_dual']=lambda *a,**k:False
    r=t.task_record_latest_price({});assert not r['ok'] and not r['warning']
