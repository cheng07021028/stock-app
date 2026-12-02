"""Targeted recovery and actual budget reporting. No live network or record writes."""
from datetime import timedelta
from unittest.mock import patch
import pandas as pd
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
from tools import h250r10_gap_repair as gap
from godpick_h250r6_monitor import safe_tracking_message
import test_h250r7_tracking as t
import test_h250r8_tracking as v8


def test_live_queue_not_dependent_on_old_diagnostics():
    day=t.DAYS[5];a=t.archive(missing=day);a.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    row=t.row();row[rec.GAP_FIELDS[0]]='invalid prior diagnostic'
    assert rec.live_gap_items([row],a)==[dict(market='TWSE',day=day,code='2330',reason='STOCK_QUOTE_MISSING')]
    assert rec.live_gap_items([row,row],a)==[]


def test_closed_price_mismatch_not_queued_as_price_replacement():
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')}
    row=t.row(推薦日期='2026-11-07',推薦價格=999)
    assert rec.live_gap_items([row],a)==[]


def test_worker_reloads_once_and_reuses_official_recovery(tmp_path,monkeypatch):
    old=t.archive(missing=t.DAYS[5]);new=t.archive()
    old.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    monkeypatch.setattr(r,'_R15_RECOVERY_DONE',set())
    report={'requests':1,'targets':[{'status':'TARGET_QUOTES_VERIFIED','verified_codes':['2330']}]}
    with patch.object(gap,'recover',return_value=report) as call,patch.object(r,'load_archive',return_value=new) as reload:
        a,detail=r.recover_live_gaps([t.row()],old,tmp_path)
        assert a is new and detail['verified']==1 and detail['requests']==1
        assert call.call_args.kwargs['archive'] is old and call.call_args.kwargs['budget']==4
        assert call.call_args.kwargs['max_seconds']==45 and call.call_args.kwargs['durable']
        assert r.recover_live_gaps([t.row()],new,tmp_path)[1]['status']=='ALREADY_CHECKED'
        reload.assert_called_once_with(tmp_path)


def test_failed_source_leaves_original_archive(tmp_path,monkeypatch):
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS}}
    monkeypatch.setattr(r,'_R15_RECOVERY_DONE',set())
    with patch.object(gap,'recover',side_effect=RuntimeError('source unavailable')):
        out,detail=r.recover_live_gaps([t.row()],a,tmp_path)
    assert out is a and detail['status']=='SOURCE_PENDING'


def test_manual_provider_cap_and_actual_counts():
    a=t.archive();rows=[]
    for i in range(140):
        c=str(3000+i);a.bars['TWSE',c]=a.bars['TWSE','2330'];a.quotes['TWSE',c]=a.quotes['TWSE','2330'];rows.append(t.row(str(i),股票代號=c))
    def fetch(m,c,*args):
        p=v8.provider();p['symbol']=c+'.TW';return p
    p,s,_=rec.plan(rows,a,r.TASKS[0],5000,{'adjusted_max_symbols':256,'adjusted_query_seconds':150},fetch)
    assert s['ADJUSTED_SYMBOL_CAP']==256 and s['ADJUSTED_SYMBOLS_ATTEMPTED']==140
    assert s['ADJUSTED_PENDING']==0 and s['ADJUSTED_SYMBOLS_DEFERRED']==0 and s['ADJUSTED_CORROBORATED']==140
    assert len(p)==140


def test_monitor_version_and_real_counts_without_secret():
    msg='R10 推薦後績效｜08權威 2257 筆／永久確認 334 筆／WORK_VERIFIED 1｜H258R15 查詢上限 256／官方補證查詢 4／核實行情 2｜ADJUSTED_SYMBOL_CAP 256、ADJUSTED_SYMBOLS_ATTEMPTED 140、ADJUSTED_SYMBOLS_DEFERRED 20 https://secret'
    s=safe_tracking_message(r.TASKS[0],msg)
    assert 'H258R15' in s and '單輪股票查詢上限 256' in s and '實查股票 140' in s and '新增核實行情 2' in s and 'secret' not in s


def test_exact_dates_visible_in_gap_export():
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS}}
    p,_,_=rec.plan([t.row()],a,r.TASKS[2],5000,{})
    d=rec.diagnostic_details(pd.DataFrame([dict(t.row(),**p['A'])]))
    assert d.iloc[0]['精確缺漏行情']=='TWSE:2330:'+t.DAYS[5]


def test_task_preflight_recalculates_from_recovered_archive(monkeypatch,tmp_path):
    import sys
    obj=t.Authority();obj.setUp();obj.rows=[t.row()]
    old=t.archive(missing=t.DAYS[5]);new=t.archive()
    monkeypatch.setenv('GITHUB_ACTIONS','true')
    with patch.dict(sys.modules,{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(r,'load_archive',return_value=old),patch.object(r,'recover_live_gaps',return_value=(new,{'requests':1,'verified':1})):
        out=r.task(r.TASKS[2],{},root=tmp_path,r10=True)
    assert out['ok'] and not out['warning'] and out['details']['tracking_release']=='H258R15'
    assert out['details']['official_gap_recovery']['verified']==1 and len(obj.commit_calls)==1
    assert r.HIT_PROOF in obj.commit_calls[0][3][0]
