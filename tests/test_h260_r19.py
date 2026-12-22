from datetime import datetime
from copy import deepcopy
from unittest.mock import patch
import pytest
import pandas as pd
from godpick_h260_r19_evidence import source_state,missing_close_day
from godpick_h259r14_closed_loop import check_h206_publication
import godpick_h259r14_closed_loop as deps
import godpick_h206_market_gap as h206
from test_h258r26_quote_and_seal import row,ns
import godpick_h258r26_quote_truth as q
NOW=datetime.fromisoformat('2026-12-22T20:37:00+08:00')
DAY='2026-12-22'

def receipt():
    return dict(market='TWSE',code='8467',day=DAY,monthly_status='OFFICIAL_ZERO_VOLUME',daily_status='NO_TARGET_QUOTES_CONFIRMED',monthly_observed_at='2026-12-22T19:44:05+08:00',daily_observed_at='2026-12-22T19:44:03+08:00',monthly_report_sha256='a'*64,daily_report_sha256='b'*64,monthly_activity={'月報證據分類':'ZERO_DISPLAY_ALL_ACTIVITY_FIELDS','月報顯示量':0,'月報顯示金額':0,'月報顯示筆數':0},daily_activity={'code':'8467','status':'DAILY_REPORT_ZERO_ACTIVITY','reported_shares':0,'reported_amount':0,'reported_trades':0})

@pytest.mark.parametrize('mode,expected',[('full','DUAL_REPORT_ZERO_ACTIVITY_NO_PRICE'),('legacy','MONTHLY_ZERO_DAILY_UNPROVEN'),('absent','MONTHLY_ZERO_DAILY_UNPROVEN'),('positive','MONTHLY_ZERO_DAILY_UNPROVEN'),('wrong_code','MONTHLY_ZERO_DAILY_UNPROVEN'),('future','MONTHLY_ZERO_DAILY_UNPROVEN'),('wrong_market','SOURCE_UNPROVEN'),('error','SOURCE_UNPROVEN')])
def test_zero_scope_never_manufactures_price(mode,expected):
    x=receipt()
    if mode=='legacy':x.pop('daily_activity');x.pop('monthly_activity')
    elif mode=='absent':x['daily_activity']['status']='DAILY_CODE_NOT_LISTED'
    elif mode=='positive':x['daily_activity']['reported_trades']=1
    elif mode=='wrong_code':x['daily_activity']['code']='2330'
    elif mode=='future':x['daily_observed_at']='2026-12-23T20:00:00+08:00'
    elif mode=='wrong_market':x['market']='ESB'
    elif mode=='error':x['monthly_status']='HTTP_429'
    assert source_state(x,NOW)==expected
    assert 'price' not in x and 'return' not in x

@pytest.mark.parametrize('mode,expected',[('partial',True),('ready',True),('wrong_day',False),('health_mismatch',False),('stale',False),('forged_ready',False),('bad_counts',False),('source_error',False),('bad_archive',False)])
def test_publication_separate_from_quality(monkeypatch,tmp_path,mode,expected):
    b={'day':DAY,'expected_day':DAY,'asof':NOW.isoformat(),'trade_authority_changed':False,'status':'PARTIAL_OR_STALE','errors':[],'coverage':{'TWSE':{'主檔一般股':1083,'雙日有價':1073,'雙日覆蓋率%':99.08},'TPEX':{'主檔一般股':883,'雙日有價':837,'雙日覆蓋率%':94.79}}}
    if mode=='ready':b['status']='MARKET_READY';b['coverage']['TPEX'].update(雙日有價=839,**{'雙日覆蓋率%':95.02})
    elif mode=='forged_ready':b['status']='MARKET_READY'
    elif mode=='wrong_day':b['expected_day']='2026-12-21'
    elif mode=='stale':b['day']='2026-12-21'
    elif mode=='bad_counts':b['coverage']['TPEX']['雙日覆蓋率%']=95.02
    elif mode=='source_error':b['errors']=['SOURCE_PENDING']
    health=deepcopy(b)
    if mode=='health_mismatch':health['asof']='2026-12-22T19:00:00+08:00'
    monkeypatch.setattr(deps,'archive_status',lambda *a: {'paired_ready':mode!='bad_archive','latest':DAY})
    monkeypatch.setattr(h206,'load',lambda *a:b)
    ok,report=check_h206_publication(tmp_path,health,now=NOW)
    assert ok is expected and report['research_ready'] is (mode=='ready')

@pytest.mark.parametrize('archive_mode,reason',[('both','OFFICIAL_CLOSE_MISSING'),('old','STALE_TIME'),('one','STALE_TIME')])
def test_actual_page08_preserves_8467_quote(archive_mode,reason):
    old=row(股票代號='8467',推薦日期='2026-12-17',最新價=84.3,最新價資料日期='2026-12-21',最新價資料時間='13:30:00',最新價來源='TWSE_OFFICIAL_DAILY_CLOSE_H190')
    archive_day=DAY if archive_mode!='old' else '2026-12-21';archive={'2330':(100.,'上市','TWSE_OFFICIAL_DAILY_CLOSE_H190',archive_day,'13:30:00')}
    if archive_mode!='one':archive['3293']=(100.,'上櫃','TPEX_OFFICIAL_DAILY_CLOSE_H190',archive_day,'13:30:00')
    ns['st'].session_state.clear()
    with patch.dict(ns,{'_tw_today':lambda:NOW.date(),'_tw_now':lambda:NOW,'_batch_latest_quotes':lambda _: {'8467':(84.3,'上市','YAHOO_CHART:8467.TW','2026-12-21','')},'_official_latest_market_snapshot_v179':lambda _:({}, {})}),patch.object(q,'official_backup',return_value=(archive,'VERIFIED')):
        df=ns['_refresh_latest_prices'](pd.DataFrame([old]),only_active=False)
    s=df.attrs['latest_refresh_summary'];assert s['fail']==1 and s['success']==0 and s['issue_samples'][0]['reason_code']==reason
    for k in ('最新價','最新價資料日期','最新價資料時間','最新價來源'):assert df.iloc[0][k]==old[k]


def test_workflow_publication_gate_keeps_strict_after_check():
    import yaml
    from pathlib import Path
    w=yaml.safe_load(Path('.github/workflows/h206_market_gap.yml').read_text());steps=w['jobs']['audit']['steps']
    pre=next(x for x in steps if x.get('name')=='R14 verify same-session H206 before publication');post=next(x for x in steps if x.get('name')=='R15 verify published same-session H206')
    assert '--publication' in pre['run'] and '--publication' not in post['run'] and '--snapshot --health' in post['run']
