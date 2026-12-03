from datetime import datetime,timedelta
from unittest.mock import patch
import copy,json,pytest
import godpick_h258r30_reconcile as r30
import godpick_h258r30_quote as quote
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h258r28_actions as act
import godpick_h138_unattended_bridge as bridge
import test_h250r7_tracking as t
import test_h258r28_actions as a28
import test_h258r27_evidence as a27

CFG=dict(a27.CFG,h258r30_reconcile=True)
def data(tmp_path):
    a=a28.archive();a.project_root=tmp_path;row=t.row();i=r.identity(row,a.cal.now)
    ix,_=act.collect([row],a,tmp_path,http=a28.HTTP(a28.raw()),live=True)
    p=a27.provider(a,i,1);p['bars'][t.DAYS[0]]=(95.,95.)
    return a,row,i,ix,p

def test_real_receipt_supported_scale_and_revalidation(tmp_path):
    a,row,i,ix,p=data(tmp_path);patches,s,_=rec.plan([row],a,r.TASKS[0],100,dict(CFG,_h258r28_index=ix),lambda *_:p)
    assert s['ADJUSTED_EVENT_SCALE_VERIFIED']==1 and s['ADJUSTED_PENDING']==0
    updated=dict(row,**patches['A']);assert r.adjusted_proof_valid(updated,a,i)
    assert updated[r.ADJ_VALUE]==round((119/95-1)*100,2)
    assert updated['推薦價格']==100 and updated['目前損益幅%']==20
    next(tmp_path.glob('data/h190/actions_r28/*/*/*.gz')).unlink()
    assert not r.adjusted_proof_valid(updated,a,i)

@pytest.mark.parametrize('bad',['missing','wrong_ratio','missing_partition','other_market','no_event','wrong_symbol'])
def test_no_synthetic_corroboration(tmp_path,bad):
    a,row,i,ix,p=data(tmp_path)
    if bad=='missing':p['bars'].pop(t.DAYS[2])
    if bad=='wrong_ratio':p['bars'][t.DAYS[0]]=(96,95)
    if bad=='missing_partition':a.markets['TPEX'].pop(t.DAYS[3])
    if bad=='other_market':a.quotes['TPEX','2330']={t.DAYS[3]:103}
    if bad=='no_event':ix={}
    if bad=='wrong_symbol':p['symbol']='2317.TW'
    assert not r30.delta(row,a,i,p,ix)[0]

def test_r30_reprobe_once_for_new_event(tmp_path):
    a,row,i,ix,p=data(tmp_path);row['H250R10_還原查詢履歷']=r.compact({'version':rec.VERSION,'identity':i,'at':(a.cal.now-timedelta(minutes=5)).isoformat(),'day':a.latest,'status':'OFFICIAL_RAW_MISMATCH','probe_revision':'R27'})
    p['bars'][t.DAYS[0]]=(96,95)
    changes,s,_=rec.plan([row],a,r.TASKS[0],100,dict(CFG,_h258r28_index=ix),lambda *_:p)
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==1
    changed=dict(row,**changes['A']);assert json.loads(changed[rec.ATTEMPT])['probe_revision']=='R30'
    _,s,_=rec.plan([changed],a,r.TASKS[0],100,dict(CFG,_h258r28_index=ix),lambda *_:pytest.fail('repeat during cooldown'))
    assert s['ADJUSTED_SYMBOLS_ATTEMPTED']==0

def test_exact_source_error(tmp_path):
    a=a28.archive();_,s=act.collect([t.row()],a,tmp_path,http=a28.HTTP({'stat':'error'}),live=True)
    assert s['ACTION_ERROR_ACTION_SOURCE_PENDING']==1

def test_same_day_official_not_previous_or_cross_market():
    q={'price':38.05,'market':'上櫃','source':'TPEX_OFFICIAL_DAILY_CLOSE','date':'2026-12-03','time':'13:30:00'}
    assert quote.same_day_official(q,'2026-12-03','上櫃')[0]==38.05
    for k,v in [('market','上市'),('source','Yahoo'),('date','2026-12-02'),('price',-1),('time','10:00:00')]:
        assert quote.same_day_official(dict(q,**{k:v}),'2026-12-03','上櫃') is None

def test_before_cutoff_does_not_fetch_or_seal(tmp_path):
    now=datetime(2026,12,3,17,12,tzinfo=t.TZ)
    s=bridge.verified_eod_with_recovery(tmp_path,now.date(),now=now)
    assert s['status']=='EOD_NOT_VERIFIED' and s['recovery_status']=='WAIT_FOR_OFFICIAL_EOD_1815' and not s['confirmed']

def test_h195_snapshot_health_before_optional_workbook(tmp_path,monkeypatch):
    from tools import h195_daily_command as h
    import sys
    monkeypatch.setattr(h,'publish',lambda _: {'status':'RESEARCH_AVAILABLE','errors':[],'asof':'2026-12-03T21:00:00+08:00','counts':{}})
    monkeypatch.setattr(h,'workbook',lambda _:pytest.fail('snapshot-only must not export'))
    monkeypatch.setattr(sys,'argv',['h195_daily_command.py','--root',str(tmp_path),'--out',str(tmp_path/'out'),'--snapshot-only'])
    assert h.main()==0
    assert json.loads((tmp_path/'out/health.json').read_text())['status']=='RESEARCH_AVAILABLE'
    assert not (tmp_path/'out/H195_CommandCenter.xlsx').exists()
    monkeypatch.setattr(h,'publish',lambda _:pytest.fail('export-only must not publish'))
    monkeypatch.setattr(h,'workbook',lambda _:b'test workbook')
    monkeypatch.setattr(sys,'argv',['h195_daily_command.py','--root',str(tmp_path),'--out',str(tmp_path/'out'),'--export-only'])
    assert h.main()==0 and (tmp_path/'out/H195_CommandCenter.xlsx').read_bytes()==b'test workbook'


def test_page08_actual_refresh_recovers_stale_archive_quote():
    import pandas as pd
    from page8_v176_latest_price_pnl_smoke import ns
    import godpick_h258r26_quote_truth as q
    import test_h258r26_quote_and_seal as r26
    now=datetime(2026,12,3,17,12,tzinfo=t.TZ)
    row=r26.row(股票代號='8931',市場別='上櫃',最新價=38.05,最新價資料日期='2026-12-03',最新價市場別='上櫃',最新價來源='TPEX_OFFICIAL_DAILY_CLOSE')
    calls=[]
    def fresh(day):
        calls.append(day);return {'8931':{'price':38.05,'market':'上櫃','source':'TPEX_OFFICIAL_DAILY_CLOSE','date':'2026-12-03','time':'13:30:00'}},{}
    with patch.dict(ns,{'_tw_today':lambda:now.date(),'_tw_now':lambda:now,'_batch_latest_quotes':lambda _:{'8931':(37.95,'上櫃','TPEX_OFFICIAL_DAILY_CLOSE_H190','2026-12-02','13:30:00')},'_official_latest_market_snapshot_v179':fresh}),patch.object(q,'official_backup',return_value=({},'VERIFIED')):
        df=ns['_refresh_latest_prices'](pd.DataFrame([row]),only_active=False)
    s=df.attrs['latest_refresh_summary'];assert s['success']==1 and s['fail']==0 and s['r30_stale_recovered']==1
    assert calls==['2026-12-03'] and df.iloc[0]['最新價']==38.05 and df.iloc[0]['最新價資料日期']=='2026-12-03'
