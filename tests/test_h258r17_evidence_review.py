"""R17: exact diagnostics, bounded manual scan, no synthetic performance."""
from datetime import timedelta
from unittest.mock import patch
import pandas as pd
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
from tools import h250r10_gap_repair as gap
from godpick_h250r6_monitor import safe_tracking_message
import test_h250r7_tracking as t
import test_h250r8_tracking as v8


def test_full_scan_exceeds_old_ceiling():
    a=t.archive(); rows=[]
    for i in range(590):
        c=str(3000+i); a.bars['TWSE',c]=a.bars['TWSE','2330'];a.quotes['TWSE',c]=a.quotes['TWSE','2330'];rows.append(t.row(str(i),股票代號=c))
    def fetch(m,c,*args):
        p=v8.provider();p['symbol']=c+'.TW';return p
    p,s,_=rec.plan(rows,a,r.TASKS[0],5000,{'h258r17_full_scan':True},fetch)
    assert s['ADJUSTED_SYMBOL_CAP']==768 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==590
    assert s['ADJUSTED_PENDING']==s['ADJUSTED_SYMBOLS_DEFERRED']==0
    assert len(p)==590


def test_monthly_positive_never_promoted():
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    item={'market':'TWSE','day':t.DAYS[5],'code':'2330','reason':'STOCK_QUOTE_MISSING'}
    with patch.object(gap.ar,'_get',return_value={}),patch('godpick_h213_quality_gate.monthly',return_value=({}, {t.DAYS[5]:'POSITIVE_QUOTE'})):
        res=gap.monthly_review([item],a,now=a.cal.now)
    assert res['reviews'][0]['monthly_status']=='MONTHLY_POSITIVE_SCOPE_REVIEW'
    assert t.DAYS[5] not in a.bars['TWSE','2330']
    p,s,_=rec.plan([t.row()],a,r.TASKS[2],5000,{'_h258r17_source_reviews':{('TWSE',t.DAYS[5],'2330'):res['reviews'][0]}})
    assert s['QUOTE_PENDING']==1 and r.HIT_PROOF not in p['A']
    details=rec.diagnostic_details(pd.DataFrame([dict(t.row(),**p['A'])]))
    assert 'MONTHLY_POSITIVE_SCOPE_REVIEW' in details.iloc[0]['官方補證結果']


def test_monthly_dedup_and_budget():
    a=t.archive(missing=t.DAYS[5]);item=dict(market='TWSE',day=t.DAYS[5],code='2330')
    with patch.object(gap.ar,'_get',return_value={}) as get,patch('godpick_h213_quality_gate.monthly',return_value=({}, {t.DAYS[5]:'OFFICIAL_ZERO_VOLUME'})):
        result=gap.monthly_review([item,item],a,now=a.cal.now,budget=1)
    assert get.call_count==result['requests']==1
    assert result['reviews'][0]['monthly_status']=='OFFICIAL_ZERO_VOLUME'


def test_closed_reference_export_preserves_price():
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')}
    row=t.row(推薦日期='2026-11-07',推薦價格=999)
    p,s,_=rec.plan([row],a,r.TASKS[2],5000,{})
    assert s['QUOTE_PENDING']==1 and '推薦價格' not in p['A']
    detail=rec.diagnostic_details(pd.DataFrame([dict(row,**p['A'])]))
    assert '2026-11-06' in detail.iloc[0]['休市參考核對']
    assert detail.iloc[0]['原推薦參考價']==999


def test_monthly_rate_limit_safe():
    a=t.archive(missing=t.DAYS[5]);item=dict(market='TWSE',day=t.DAYS[5],code='2330')
    with patch.object(gap.ar,'_get',side_effect=RuntimeError('HTTP 429')):
        result=gap.monthly_review([item],a,now=a.cal.now)
    assert result['reviews'][0]['monthly_status']=='HTTP_429'


def test_new_monitor_summary():
    msg='R10 推薦後績效｜08權威 2247 筆／永久確認 2 筆／WORK_VERIFIED 1｜H258R17／個股月報查詢 8／月報診斷 9｜ADJUSTED_SHARED_REUSED 4、ADJUSTED_SYMBOL_CAP 768'
    s=safe_tracking_message(r.TASKS[0],msg)
    assert 'H258R17' in s and '月報待核診斷 9' in s and '同股證據重用 4' in s


def test_reuse_same_symbol_cooldown_without_second_request():
    import json
    a=t.archive();r1=t.row('A');r2=t.row('B');eid=r.identity(r2,a.cal.now)
    r2[rec.ATTEMPT]=r.compact({'version':rec.VERSION,'identity':eid,'day':a.latest,'at':(a.cal.now-timedelta(minutes=1)).isoformat(),'status':'PROVIDER_ENDPOINT_MISSING'})
    with patch.object(r,'fetch_adjusted',return_value=v8.provider()) as f:
        p,s,_=rec.plan([r1,r2],a,r.TASKS[0],5000,{'h258r17_full_scan':True})
    assert f.call_count==1 and s['ADJUSTED_SHARED_REUSED']==1
    assert s['ADJUSTED_PENDING']==0 and r.ADJ_PROOF in p['B']
    assert json.loads(p['B'][rec.GAP_FIELDS[0]])['previous_attempt_reason']=='PROVIDER_ENDPOINT_MISSING'


def test_extended_recovery_carries_diagnostics_without_repeating(tmp_path,monkeypatch):
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS}}
    monkeypatch.setattr(r,'_R15_RECOVERY_DONE',set());monkeypatch.setattr(r,'_R17_REVIEWS',{})
    report={'requests':1,'targets':[{'market':'TWSE','day':t.DAYS[5],'codes':['2330'],'status':'NO_TARGET_QUOTES_CONFIRMED'}]}
    monthly={'requests':1,'reviews':[dict(market='TWSE',day=t.DAYS[5],code='2330',monthly_status='OFFICIAL_ZERO_VOLUME')],'remaining_groups':0}
    with patch.object(gap,'recover',return_value=report),patch.object(gap,'monthly_review',return_value=monthly) as mon,patch.object(r,'load_archive',return_value=a):
        _,info=r.recover_live_gaps([t.row()],a,tmp_path,budget=12,extended=True)
        assert info['monthly_reviewed']==1 and info['verified']==0
        r.recover_live_gaps([t.row()],a,tmp_path,budget=12,extended=True)
        assert mon.call_count==1
    v=r._R17_REVIEWS[(str(tmp_path.resolve()),a.latest)]['TWSE',t.DAYS[5],'2330']
    assert v['daily_status']=='NO_TARGET_QUOTES_CONFIRMED' and v['monthly_status']=='OFFICIAL_ZERO_VOLUME'
