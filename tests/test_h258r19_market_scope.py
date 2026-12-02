from datetime import datetime,timedelta
import json
import pandas as pd
from unittest.mock import patch
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h258r19_market_scope as scope
from godpick_h250r2_nday import Calendar,TZ
from tools.h250r10_gap_repair import routing_plan,recover,source_error
import test_h250r7_tracking as t
import test_h250r8_tracking as v8

D=['2026-07-13','2026-07-14','2026-07-15','2026-07-16','2026-07-17','2026-07-20']

def transfer_archive(conflict=False,missing=False):
    now=datetime(2026,7,20,21,tzinfo=TZ)
    cal=Calendar({'2026-07':set(D)},{'2026-07':now},now)
    old=[(d,100+i,102+i,98+i,100+i) for i,d in enumerate(D[:3])]
    new=[(d,103+i,105+i,101+i,103+i) for i,d in enumerate(D[3:]) if not (missing and d==D[-1])]
    if conflict:old.append((D[3],90,95,85,90))
    return r.Archive(cal,{('TPEX','5236'):old,('TWSE','5236'):new},{m:{d:1 for d in D} for m in ('TWSE','TPEX')})

def transfer_row():return t.row(股票代號='5236',市場別='上櫃',推薦日期=D[0])

def test_same_code_transfer_raw_metrics_and_identity():
    a=transfer_archive();row=transfer_row();i=r.identity(row,a.cal.now)
    delta,status,_=r.current_delta(row,a,i)
    assert status=='READY' and delta[r.RAW_NOW]==5
    assert json.loads(delta[r.RAW_PROOF])['market_route']==scope.TRANSFER
    delta,status,_=r.hits_delta(row,a,i)
    assert status=='READY' and json.loads(delta[r.HIT_PROOF])['market_route']==scope.TRANSFER
    delta,status,_=r.nday_delta(row,a,i)
    assert status=='READY' and delta[r.N_COLS[1]]==3
    assert json.loads(delta[r.NPROOF])['market_route']==scope.TRANSFER
    assert row['市場別']=='上櫃' and D[-1] not in a.bars['TPEX','5236']
    assert rec.gap_days(a,i,r.TASKS[2])==[]


def test_transfer_does_not_allow_conflicting_quotes_or_missing_partition():
    a=transfer_archive(conflict=True);i=r.identity(transfer_row(),a.cal.now)
    assert r.hits_delta(transfer_row(),a,i)[1]=='QUOTE_PENDING'
    a=transfer_archive();a.markets['TPEX'].pop(D[-1]);assert r.current_delta(transfer_row(),a,i)[1]=='QUOTE_PENDING'


def test_transfer_gap_retargets_and_adjusted_is_separate():
    a=transfer_archive(missing=True);row=transfer_row();i=r.identity(row,a.cal.now)
    assert rec.gap_days(a,i,r.TASKS[0])==[{'market':'TWSE','code':'5236','day':D[-1],'reason':'STOCK_QUOTE_MISSING'}]
    assert routing_plan([dict(market='TPEX',code='5236',day=D[-1])],a)[0]==[('TWSE',D[-1],['5236'])]
    a=transfer_archive()
    p,s,_=rec.plan([row],a,r.TASKS[0],100,{},lambda *args: (_ for _ in ()).throw(AssertionError('must not use old symbol')))
    assert s['ADJUSTED_PENDING']==1 and s['ADJUSTED_CROSS_MARKET_REVIEW']==1
    assert p['A'][r.RAW_NOW]==5 and r.ADJ_PROOF not in p['A']
    assert '市場別' not in p['A'] and '推薦日期' not in p['A']


def test_scope_review_not_performance_and_not_unbounded():
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')}
    item=dict(market='TPEX',day=t.DAYS[5],code='7853')
    queue,review=routing_plan([item],a)
    assert queue==[] and review[0]['scope_status']=='EMERGING_SCOPE_REVIEW'
    row=t.row(股票代號='7853',市場別='上櫃')
    p,s,_=rec.plan([row],a,r.TASKS[2],100,{})
    assert s['QUOTE_PENDING']==1 and r.HIT_PROOF not in p['A']
    assert 'EMERGING_SCOPE_REVIEW' in p['A'][rec.GAP_FIELDS[2]]
    assert scope.scope_review('TPEX','7853','2026-12-03') is None
    a.markets['TWSE'].pop(item['day']);assert routing_plan([item],a)[0]


def test_conversion_stop_no_successor_price_substitution():
    assert scope.scope_review('TPEX','5371','2026-08-24')['scope_status']=='OFFICIAL_TRADING_STOP'
    assert scope.scope_review('TPEX','5371','2026-09-03')['successor']=='3718'
    assert scope.scope_review('TPEX','5371','2026-08-21') is None
    assert scope.route_market('TPEX','5371','2026-12-02')=='TPEX'


def test_mismatch_diagnostics_survive_cooldown_without_price_write():
    a=t.archive();row=t.row();p,s,_=rec.plan([row],a,r.TASKS[0],100,{},lambda *args:v8.provider(raw_end=118))
    diag=json.loads(p['A'][rec.GAP_FIELDS[0]])
    assert diag['raw_endpoint_review']['end']['provider_raw']==118
    assert diag['raw_endpoint_review']['end']['official_close']==119
    assert diag['raw_endpoint_review']['end']['match'] is False
    assert r.ADJ_PROOF not in p['A'] and s['ADJUSTED_PENDING']==1
    row.update(p['A']);p,s,_=rec.plan([row],a,r.TASKS[0],100,{})
    row.update(p['A']);diag=json.loads(row[rec.GAP_FIELDS[0]])
    assert diag['adjusted']=='COOLDOWN' and diag['raw_endpoint_review']['end']['provider_raw']==118
    result=rec.diagnostic_details(pd.DataFrame([row]))
    assert 'provider_official_ratio' in result.iloc[0]['還原原價端點核對']


def test_monthly_reasons_specific_and_no_raw_text():
    assert source_error(ValueError('monthly fields absent/ambiguous'))=='MONTHLY_FIELDS_UNPROVEN'
    assert source_error(ValueError('TPEX amount unit not explicit'))=='MONTHLY_UNIT_UNPROVEN'
    assert source_error(ValueError('response stock identity not proven'))=='MONTHLY_IDENTITY_UNPROVEN'
    assert source_error(RuntimeError('secret'))=='SOURCE_UNAVAILABLE'


def test_monthly_rotation_does_not_repeat_largest_group():
    from tools import h250r10_gap_repair as gap
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS}}
    items=[dict(market='TWSE',day=t.DAYS[5],code=c) for c in ('2330','2331')]
    prior={('TWSE',t.DAYS[5],'2330'):{'monthly_status':'OFFICIAL_ZERO_VOLUME','monthly_observed_at':a.cal.now.isoformat()}}
    with patch.object(gap.ar,'_get',return_value={}) as get,patch('godpick_h213_quality_gate.monthly',return_value=({}, {t.DAYS[5]:'OFFICIAL_ZERO_VOLUME'})):
        result=gap.monthly_review(items,a,now=a.cal.now,budget=1,prior_reviews=prior)
    assert result['cooldown_groups']==1 and result['requests']==1
    assert result['reviews'][0]['code']=='2331' and get.call_count==1
    assert result['reviews'][0]['monthly_observed_at']==a.cal.now.isoformat()


def test_saved_audit_counts_are_subsets_not_success():
    a=t.archive();row=t.row();p,s,_=rec.plan([row],a,r.TASKS[0],100,{},lambda *args:v8.provider(raw_end=118))
    frame=rec.diagnostics_table(pd.DataFrame([dict(row,**p['A'])]))
    assert frame.iloc[0]['還原端點衝突(含於還原待證)']==1
    assert frame.iloc[0]['還原待證']==1
