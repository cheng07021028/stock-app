from datetime import date,timedelta
import io
from types import SimpleNamespace
import pytest
from openpyxl import load_workbook
import godpick_h251_shadow_learning as h
NOW=h.p.stamp('2026-11-29T22:00:00+08:00')

def row(src,code,d='2026-08-01',t='2026-08-02',n=1,v=.02,tier=h.p.TIERS[1]):
    return {'訊號來源':src,'市場':'TWSE','期間':n,'研究日':d,'股票代號':code,'研究分級':tier,'出場日':t,'決策時間':d+'T19:00:00+08:00','結果觀測時間':t+'T19:00:00+08:00','原始績效狀態':'VERIFIED_RAW' if src=='H194' else '不適用','淨績效狀態':'VALID_CASH_MODEL','淨報酬':v}

def cohort(d='2026-08-01',t='2026-08-02',n=1,edge=.02):
    return [row('H194',str(i),d,t,n,0.) for i in range(3)]+[row('H209',str(i+3),d,t,n,edge) for i in range(3)]

def select(w):return next(r for r in w if r['比較']==h.PAIRS[0][0] and r['市場']=='TWSE' and r['期間']==1)

def series(n=30,edge=.02):
    start=date(2026,7,1);out=[]
    for i in range(n):
        d=start+timedelta(days=i*2);t=d+timedelta(days=1);out.extend(cohort(d.isoformat(),t.isoformat(),edge=edge))
    return out

def test_complete_window():
    x=select(h.build_windows(cohort(),NOW));assert x['狀態']=='VERIFIED_WINDOW' and x['相對淨差']==pytest.approx(.02)

def test_shared_excluded_not_counted_twice():
    r=cohort()+[row('H209','0')];x=select(h.build_windows(r,NOW));assert x['共同股票排除']==1 and x['狀態']=='DATA_PENDING'

@pytest.mark.parametrize('field,value',[('原始績效狀態','待核'),('淨績效狀態','PENDING'),('淨報酬',float('nan')),('淨報酬',True),('結果觀測時間','2026-12-01T19:00:00+08:00'),('結果觀測時間','2026-08-01T19:01:00+08:00'),('決策時間','2026-08-01T10:00:00+08:00'),('出場日',None)])
def test_no_incomplete_or_bad_timestamps(field,value):
    r=cohort();r[0][field]=value;assert select(h.build_windows(r,NOW))['狀態']!='VERIFIED_WINDOW'

def test_duplicate_identity_blocks():
    r=cohort();r.append(dict(r[0]));assert select(h.build_windows(r,NOW))['狀態']=='IDENTITY_CONFLICT'

@pytest.mark.parametrize('n,edge,state,weight',[(30,.02,'SHADOW_REVIEW_ONLY',1.05),(30,-.02,'SHADOW_REVIEW_ONLY',.95),(30,.001,'NO_CONFIRMED_EDGE',1.),(29,.02,'BASELINE_ONLY',1.)])
def test_fixed_holdout(n,edge,state,weight):
    x=select(h.evaluate(h.build_windows(series(n,edge),NOW),NOW));assert x['狀態']==state and x['比較組影子倍率']==pytest.approx(weight) and x['正式權重倍率']==1.

def test_late_train_result_not_used():
    r=series();r[0]['結果觀測時間']='2026-10-01T19:00:00+08:00';x=select(h.evaluate(h.build_windows(r,NOW),NOW));assert x['訓練有效']==19 and x['比較組影子倍率']==1.

def test_invalid_mature_window_consumes_slot():
    r=series(31);r[-1]['淨績效狀態']='PENDING';x=select(h.evaluate(h.build_windows(r,NOW),NOW));assert x['留出有效']==9 and x['比較組影子倍率']==1.

def test_missing_calendar_day_blocks():
    w=h.build_windows(series(),NOW);dates=sorted({r['研究日'] for r in w}|{'2026-07-02'});cal=SimpleNamespace(days=dates,span=lambda d,n:dates[dates.index(d):dates.index(d)+n+1]);x=select(h.evaluate(w,NOW,calendar=cal));assert x['狀態']=='EVIDENCE_BLOCKED'

def test_upstream_errors_block():
    x=select(h.evaluate(h.build_windows(series(),NOW),NOW,blocked=True));assert x['狀態']=='EVIDENCE_BLOCKED' and x['正式權重倍率']==1.

def test_unknown_date_inside_window_blocks():
    r=series();r.extend([{**row('H194','88',d='2026-07-02'),'出場日':None}]);x=select(h.evaluate(h.build_windows(r,NOW),NOW));assert x['狀態']=='EVIDENCE_BLOCKED'

def test_overlap_not_counted():
    w=h.build_windows(series(),NOW);r=select(w).copy();r['研究日']='2026-07-02';r['出場日']='2026-07-03';w.append(r);x=select(h.evaluate(w,NOW));assert x['非重疊到期窗']==30

def test_excel_and_all_combinations():
    w=h.build_windows(cohort(),NOW);reviews=h.evaluate(w,NOW);assert len(reviews)==30
    r={'version':h.VERSION,'day':'2026-08-02','status':'BASELINE_ONLY','counts':{},'reviews':reviews,'windows':w,'errors':[]};wb=load_workbook(io.BytesIO(h.excel(r)));assert wb.sheetnames==['01_主管摘要','02_策略樣本外','03_逐日完整證據','04_異常']
