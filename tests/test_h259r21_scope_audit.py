from datetime import timedelta
from collections import Counter
import pytest
import godpick_h212_data_recovery as h
import godpick_h213_quality_gate as monthly
import godpick_h258_calendar as cal
from test_h212_data_recovery import seed, raw, DAY, LATER
from test_h190_market_archive import NOW
from test_h213_quality_gate import monthly_raw, seed as monthly_seed, OBS


def no_pair(monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False})


def test_daily_missing_codes_distinct_scope_and_no_mutation():
    r=raw(market='TPEX',n=505);data=r['tables'][0]['data']
    data[-4][2:9]=['0','0','--','--','--','--','0']
    data[-3][2:9]=['0','123','--','--','--','--','4']
    data[-2][4]='--';data[-1][2]='1'
    targets=['5500','5501','5502','5503','5504','9999','9999']
    before=h.ar._seal(r)['sha256'];a=h.daily_gap_audit(r,'TPEX',DAY,NOW,targets)
    assert a['counts']=={'DAILY_VALID_QUOTE':1,'DAILY_REPORT_ZERO_ACTIVITY':1,'DAILY_ZERO_SHARES_SCOPE_REVIEW':1,'DAILY_OHLC_UNAVAILABLE':1,'DAILY_INVALID_QUOTE_OR_UNITS':1,'DAILY_CODE_NOT_LISTED':1}
    assert a['session_scope']=='TPEX_ROUND_LOT_REPORT_EW' and a['report_sha256']==before
    assert h.ar._seal(r)['sha256']==before and next(x for x in a['rows'] if x['code']=='5502')['reported_trades']==4


def test_wrong_day_cannot_supply_audit():
    with pytest.raises(ValueError):h.daily_gap_audit(raw(), 'TWSE','2026-11-20',NOW,['1000'])


def test_legacy_high_value_retry_once_preserves_archive(tmp_path,monkeypatch):
    no_pair(monkeypatch);p=seed(tmp_path,'TPEX');q=[{'市場':'TPEX','交易日':DAY,'缺檔數':1,'缺價代號':['5500'],'補一日可完成原價視窗':1}]
    g={'day_queue':q,'coverage':{},'archive_errors':[],'stock_gaps':[{'市場':'TPEX','股票代號':'5500','缺日期':DAY,'名冊狀態':'PRESENT_CURRENT_ROSTER'}]}
    monkeypatch.setattr(h,'gaps',lambda *a:g);monkeypatch.setattr(h.ar,'_get',lambda *a:raw(market='TPEX'))
    h.ar._write(tmp_path/h.REL,h.ar._seal({'version':h.VERSION,'asof':LATER.isoformat(),'attempts':{'TPEX:'+DAY:{'status':'NO_NEW_VALID_ROWS','at':LATER.isoformat()}}}))
    old=(p/'daily/TPEX'/f'{DAY}.json.gz').read_bytes()
    x=h.repair(tmp_path,LATER+timedelta(hours=23),budget=1,http=object(),pause=0);assert x['requests']==0
    x=h.repair(tmp_path,LATER+timedelta(hours=24),budget=1,http=object(),pause=0);assert x['requests']==1 and x['new_valid_rows']==0
    assert x['tried'][0]['daily_gap_audit']['counts']=={'DAILY_CODE_NOT_LISTED':1}
    assert x['r21_gap_evidence']['markets']['TPEX']['daily_status_counts']=={'DAILY_CODE_NOT_LISTED':1}
    assert (p/'daily/TPEX'/f'{DAY}.json.gz').read_bytes()==old
    x=h.repair(tmp_path,LATER+timedelta(hours=48),budget=1,http=object(),pause=0);assert x['requests']==0 and x['history_cooldown_skips'][0]['cooldown_hours']==168


def test_legacy_not_near_complete_preserves_7d(tmp_path,monkeypatch):
    no_pair(monkeypatch);q=[{'市場':'TPEX','交易日':DAY,'缺檔數':1,'缺價代號':['5500'],'補一日可完成原價視窗':0}]
    monkeypatch.setattr(h,'gaps',lambda *a:{'day_queue':q,'coverage':{},'archive_errors':[]})
    h.ar._write(tmp_path/h.REL,h.ar._seal({'version':h.VERSION,'asof':LATER.isoformat(),'attempts':{'TPEX:'+DAY:{'status':'NO_NEW_VALID_ROWS','at':LATER.isoformat()}}}))
    x=h.repair(tmp_path,LATER+timedelta(hours=48),budget=1,http=object(),pause=0);assert x['requests']==0 and x['history_cooldown_skips'][0]['cooldown_hours']==168


def test_monthly_zero_lots_activity_diagnostic_not_quote():
    r=monthly_raw(market='TPEX');r['tables'][0]['data'][-1]=[DAY,'0','1','--','--','--','--','3'];audit={}
    rows,states=monthly.monthly(r,'TPEX','1700','2026-11',OBS,audit=audit)
    assert DAY not in rows and states[DAY]=='INVALID_OR_NO_QUOTE'
    assert audit[DAY]['月報證據分類']=='ZERO_DISPLAY_VOLUME_WITH_ACTIVITY' and audit[DAY]['月報欄位精度']=='DISPLAYED_LOTS_OR_THOUSANDS'


def test_monthly_compare_preserves_status_and_precision(tmp_path):
    monthly_seed(tmp_path);r=monthly_raw();r['tables'][0]['data'][-1]=[DAY,'0','0','--','--','--','--','0']
    d,_=monthly.compare(tmp_path,'TWSE','1700','2026-11',r,OBS,[DAY]);assert d[0]['補證狀態']=='OFFICIAL_ZERO_VOLUME' and d[0]['月報證據分類']=='ZERO_DISPLAY_ALL_ACTIVITY_FIELDS'


def test_scope_summary_only_exact_current_gaps():
    g={'stock_gaps':[{'市場':'TPEX','股票代號':'5500','缺日期':DAY+'、'+DAY,'名冊狀態':'PRESENT_CURRENT_ROSTER'}, {'市場':'TPEX','股票代號':'5501','缺日期':DAY}]}
    v={'TPEX:5500:2026-11':{'at':LATER.isoformat(),'detail':[{'市場':'TPEX','股票代號':'5500','交易日':DAY,'補證狀態':'OFFICIAL_ZERO_VOLUME'},{'市場':'TPEX','股票代號':'5500','交易日':'2026-11-20','補證狀態':'CROSS_REPORT_CANDIDATE'}]},'TPEX:5501:2026-11':{'at':(LATER+timedelta(days=1)).isoformat(),'status':'ERROR','requested_days':[DAY]}}
    a=h.evidence_gap_summary(g,{},v,LATER)['markets']['TPEX']
    assert a['missing_stock_days']==2 and a['monthly_status_counts']=={'OFFICIAL_ZERO_VOLUME':1,'NO_DATED_EVIDENCE':1}


def test_monthly_new_historical_gap_reopens_once(tmp_path,monkeypatch):
    no_pair(monkeypatch);q={'stock_gaps':[{'市場':'TPEX','股票代號':'5500','缺日期':DAY,'缺日數':1}],'calendar_days':60}
    monkeypatch.setattr(h,'gaps',lambda *a:q);monkeypatch.setattr(h.ar,'_get',lambda *a:{});monkeypatch.setattr(monthly,'compare',lambda *a:([],[]))
    old={'version':monthly.VERSION,'asof':LATER.isoformat(),'attempts':{'TPEX:5500:2026-11':{'at':LATER.isoformat(),'status':'EVIDENCE_ONLY','requested_days':['2026-11-20'],'detail':[]}}}
    h.ar._write(tmp_path/monthly.REL/'monthly_health.json',h.ar._seal(old))
    x=monthly.collect(tmp_path,LATER+timedelta(hours=1),budget=1,http=object(),pause=0);assert x['requests']==1 and x['promoted_rows']==0
    assert monthly.collect(tmp_path,LATER+timedelta(hours=2),budget=1,http=object(),pause=0)['requests']==0
