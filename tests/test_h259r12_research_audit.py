import copy
from datetime import datetime
from pathlib import Path
from unittest.mock import Mock
import pytest
from godpick_h250r2_nday import TZ, Calendar, PERIODS
from godpick_h250r7_tracking import Archive
from godpick_h259r12_research_audit import current_audit, day_cohorts, market_review
NOW=datetime(2026,12,14,19,30,tzinfo=TZ)
DAYS=['2026-12-07','2026-12-08','2026-12-09','2026-12-10','2026-12-11','2026-12-14']
def arc(missing=()):
    cal=Calendar({'2026-12':set(DAYS)},{'2026-12':NOW},NOW)
    bars=[(d,100,104,98,100) for d in DAYS if d not in missing]
    return Archive(cal,{('TWSE','2330'):bars},{m:{d:True for d in DAYS} for m in ('TWSE','TPEX')})
def row(day='2026-12-07',**kwargs):
    return {'record_id':'a','股票代號':'2330','推薦日期':day,'市場別':'TWSE','推薦價格':100,**kwargs}
def test_today_maturity_and_weekend_anchor(tmp_path):
    rows=[row(),row('2026-12-13',record_id='b'),row('2026-12-14',record_id='c')];before=copy.deepcopy(rows)
    out=current_audit(rows,tmp_path,now=NOW,archive=arc())
    a,b,c=out['rows'];assert a['T+5']=='PROOF_PENDING' and a['T+5目標日']=='2026-12-14'
    assert b['行情基準日']=='2026-12-11' and b['T+1']=='PROOF_PENDING' and b['T+1目標日']=='2026-12-14'
    assert c['T+1']=='NOT_DUE' and c['T+1目標日']==''
    assert out['due_missing_periods']==4 and out['not_due_periods']==11 and rows==before
    assert not list(tmp_path.iterdir())
def test_quote_gap_and_uncorroborated_closed_day(tmp_path):
    rows=[row(),row('2026-12-13',record_id='b',推薦價格=110)]
    out=current_audit(rows,tmp_path,now=NOW,archive=arc(['2026-12-14']))
    assert out['rows'][0]['T+5']=='QUOTE_PENDING'
    assert out['rows'][1]['T+1']=='CLOSED_REFERENCE_PRICE_UNCORROBORATED'
def test_calendar_stale_not_zero(tmp_path,monkeypatch):
    import godpick_h258_calendar as c
    monkeypatch.setattr(c,'status',lambda *a:{'ready':False,'reason':'H190_CALENDAR_STALE'})
    out=current_audit([row()],tmp_path,now=NOW)
    assert out['status']=='ARCHIVE_PENDING' and out['due_missing_periods'] is None and out['not_due_periods'] is None
    assert not out['rows']
def test_duplicate_and_projection_exclusions(tmp_path):
    out=current_audit([row(),row(),row(record_id='b',資料來源='最新推薦快照')],tmp_path,now=NOW,archive=arc())
    assert out['counts']['1']=={'IDENTITY_PENDING':2,'PROJECTION_EXCLUDED':1}
def test_cohorts_equal_dates_and_conflicts():
    groups={('TWSE','2330','2026-12-07'):{2},('TWSE','2331','2026-12-07'):{4},('TWSE','2330','2026-12-08'):{-1},('TWSE','2332','2026-12-08'):{5,6}}
    x=day_cohorts(groups);assert x['samples']==3 and x['distinct_anchor_days']==2 and x['equal_day_mean_pct']==1 and x['max_day_share_pct']==66.67
    assert day_cohorts({})['equal_day_mean_pct'] is None
@pytest.mark.parametrize('latest,day,cover,expected',[('2026-12-14','2026-12-11',100,'STALE_OR_PENDING'),('2026-12-14','2026-12-14',94,'COVERAGE_PENDING'),('2026-12-14','2026-12-14',100,'SEALED_RESEARCH_ONLY'),(None,'2026-12-14',100,'STALE_OR_PENDING')])
def test_market_review(latest,day,cover,expected,tmp_path,monkeypatch):
    import godpick_h206_market_gap as h
    monkeypatch.setattr(h,'load',lambda *a:{'status':'MARKET_READY','day':day,'coverage':{m:{'雙日覆蓋率%':cover,'主檔一般股':100,'雙日有價':cover} for m in ('TWSE','TPEX')},'prior_research':{},'h251_summary':{'status':'BASELINE_ONLY'}})
    assert market_review(tmp_path,now=NOW,latest=latest)['status']==expected

def test_current_action_no_model_writes(monkeypatch):
    import godpick_h259r9_learning_center as c
    import godpick_auto_scheduler as s
    import godpick_auto_update_tasks as t
    import godpick_h259r12_research_audit as a
    import sys
    from types import SimpleNamespace
    monkeypatch.setattr(s,'_acquire_lock',lambda:(True,'')); release=Mock();monkeypatch.setattr(s,'_release_lock',release);monkeypatch.setattr(s,'_touch_lock',lambda *a:None)
    monkeypatch.setattr(t,'_ensure_records_authority_safe',lambda:([row()],[],False));full=Mock();monkeypatch.setattr(t,'task_feedback_learning',full)
    monkeypatch.setitem(sys.modules,'godpick_persistence_service',SimpleNamespace(records_authority_verification_h240=lambda:{'status':'VERIFIED'}))
    monkeypatch.setattr(a,'current_audit',lambda *a:{'status':'ARCHIVE_PENDING','calendar':{},'due_missing_periods':None});monkeypatch.setattr(a,'market_review',lambda *a,**k:{'status':'STALE_OR_PENDING'})
    x=c.execute('current_audit',maintenance_confirmed=True);assert x['ok'] and x['warning'] and x['details']['current_audit']['status']=='ARCHIVE_PENDING';full.assert_not_called();release.assert_called_once()
