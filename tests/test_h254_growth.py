from datetime import datetime
from copy import deepcopy
from pathlib import Path
from io import BytesIO
import pytest
from openpyxl import Workbook,load_workbook
import godpick_h254_growth as h
from test_h206_market_gap import setup
import godpick_h206_market_gap as gap
NOW=datetime.fromisoformat('2026-11-29T23:05:00+08:00'); DAY='2026-11-27'; M=h.fin.month('202610')

def rev():return {i:{'revenue_twd':(i-M+20)*1000000,'available_at':NOW.isoformat(),'source_url':'official'} for i in range(M-17,M+1)}
def financial():return {'三率新鮮':True,'EPS新鮮':True,'三率季度':'2026Q3','EPS季度':'2026Q3','獲利率為正':True,'連兩季三率年增':True,'累計EPS':8,'累計EPS年增%':20,'EPS同比同源':True,'EPS可比性':h.eps.CONSISTENT,'EPS同分母TTM':10,'官方PE':10,'PE相對同業比':.7,'PE同交易日':True,'同市場同產業其他同業數':5}
def technical():return {'資料日期':DAY,'H198資料日期':DAY,'H198階段':h.stage.POOLS[1],'流動性通過':True,'H211技術證據':{'收盤':100,'MA20':95,'MA20前5日':94,'5日漲跌%':4,'20日漲跌%':10,'量比':1.6}}

def test_actual_history():
    a=h.actual_revenue(rev(),NOW,M);assert a['營收實績完整13月'] and a['近13月實績新高'] and a['連3月實績成長'] and a['營收年增實證%']==150 and a['極端年增待查']
@pytest.mark.parametrize('edit',[lambda r:r.pop(M-12),lambda r:r[M].update(available_at='2026-11-30T00:00:00+08:00'),lambda r:r[M].update(prior_year_month_twd=1),lambda r:r[M-12].update(revenue_twd=0)])
def test_missing_future_conflicting_zero_revenue(edit):
    r=rev();edit(r);a=h.actual_revenue(r,NOW,M);assert h.classify(financial(),a,'初期型態成立') is None

def test_13_month_missing_not_record():
    r=rev();r.pop(M-5);a=h.actual_revenue(r,NOW,M);assert a['近13月實績新高'] is None and a['連3月實績成長'] is True

def test_stale_revenue():assert h.actual_revenue(rev(),NOW,M+1)['營收年增實證%'] is None

@pytest.mark.parametrize('change,state',[({},'初期型態成立'),({'H198階段':h.stage.POOLS[3]},'反證排除'),({'資料日期':'2026-11-26'},'待核'),({'流動性通過':False},'未達初期型態')])
def test_tech(change,state):
    t=technical();t.update(change);assert h.technical(t,DAY,True)==state

def test_tech_coverage_and_overheat():
    t=technical();assert h.technical(t,DAY,False)=='待核';t['H211技術證據']['5日漲跌%']=16;assert h.technical(t,DAY,True)=='反證排除'

@pytest.mark.parametrize('change,state',[({},'低PE高EPS相對估值'),({'EPS可比性':h.eps.MISSING},'估值待核'),({'同市場同產業其他同業數':4},'估值待核'),({'PE同交易日':False},'估值待核'),({'官方PE':-1},'估值待核'),({'官方PE':25},'已核未達估值門檻'),({'EPS同比同源':False},'估值待核'),({'三率新鮮':False},'估值待核'),({'EPS季度':'2026Q2'},'估值待核')])
def test_valuation(change,state):
    r=financial();r.update(change);assert h.valuation(r)==state

@pytest.mark.parametrize('change,tech_state,tier',[({},'初期型態成立',0),({'EPS可比性':h.eps.MISSING},'初期型態成立',1),({},'反證排除',2),({'連兩季三率年增':None},'初期型態成立',3),({'EPS同比同源':False},'初期型態成立',3)])
def test_tiers(change,tech_state,tier):
    r=financial();r.update(change);assert h.classify(r,h.actual_revenue(rev(),NOW,M),tech_state)==h.TIERS[tier]

def test_scenario_separate():
    r=rev();sc,state=h.scenario.scenarios(r,NOW,M);assert state=='SCENARIO_AVAILABLE' and sc and all(x['用途'].startswith('情境推估') for x in sc)
    r.pop(M-17);assert not h.scenario.scenarios(r,NOW,M)[0]

def snap():
    r={'version':h.VERSION,'day':DAY,'asof':NOW.isoformat(),'status':'PARTIAL_EVIDENCE','trade_authority_changed':False,'weight_multiplier':1.,'coverage':{m:{'完整達標':False,'完整覆蓋率':0,'技術達標':m=='TWSE'} for m in h.ar.URLS},'rows':[{'股票代號':'1234','股票名稱':'=unsafe','市場':'TWSE','資料日':DAY,'研究分層':h.TIERS[0],'用途':'獨立研究／非正式買進','營收年增實證%':20,'連3月實績成長':True,'技術狀態':'初期型態成立','連兩季三率年增':True,'EPS同比同源':True,'EPS可比性':h.eps.CONSISTENT,'EPS同分母TTM':8}],'forecasts':[],'counts':{},'errors':[]};return {'day':DAY,'asof':NOW.isoformat(),'h254':r}
@pytest.mark.parametrize('edit',[lambda b:b['h254'].update(status='RESEARCH_READY'),lambda b:b['h254'].update(weight_multiplier=1.05),lambda b:b['h254']['rows'][0].update(EPS同分母TTM=None),lambda b:b['h254']['rows'].append(b['h254']['rows'][0]),lambda b:b['h254']['rows'][0].update(技術狀態='反證排除')])
def test_snapshot_reject(edit):
    b=snap();edit(b);assert h.from_snapshot(b,now=NOW)['status']=='DATA_PENDING'

def test_excel_and_stale():
    r=h.from_snapshot(snap(),now=NOW);assert r['rows'];assert not h.from_snapshot(snap(),'2026-11-26',NOW)['rows'];w=Workbook();w.active.title='H126';w.active['A1']='禁止買進';h.append(w,r,compact=True);assert w['H126']['A1'].value=='禁止買進' and w['H254_高成長起漲研究']['B2'].value=="'=unsafe";assert len(load_workbook(BytesIO(h.excel(r))).sheetnames)==4

def test_publish_missing(tmp_path):
    setup(tmp_path);now='2026-11-24T23:50:00+08:00';b=gap.publish(tmp_path,now);assert b['h254']['status']=='DATA_PENDING' and 'h253' in b and gap.load(tmp_path,now)==b

def test_entry_points():
    root=Path(__file__).resolve().parents[1];assert 'growth_render(b)' in (root/'godpick_h206_market_gap.py').read_text();assert 'test_h254_growth.py' in (root/'.github/workflows/h250_acceptance.yml').read_text()
