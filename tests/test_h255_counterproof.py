from datetime import datetime
from pathlib import Path
from copy import deepcopy
from io import BytesIO
from types import SimpleNamespace
import pytest
from openpyxl import Workbook,load_workbook
import godpick_h255_counterproof as h
import godpick_h206_market_gap as gap
from test_h206_market_gap import setup,inputs
NOW=datetime.fromisoformat('2026-11-30T08:51:00+08:00');D='2026-11-27';P='2026-11-25';A='2026-11-26'
DAYS=['2026-11-13','2026-11-16','2026-11-17','2026-11-18','2026-11-19','2026-11-20','2026-11-23','2026-11-24','2026-11-25','2026-11-26']

def t():return {'資料日期':D,'H198資料日期':D,'H198階段':h.stage.POOLS[1],'H198突破基準日':A,'H198失效參考':98.,'流動性通過':True,'H211技術證據':{'收盤':102.,'MA20':100.,'MA20前5日':99.,'5日漲跌%':3.,'20日漲跌%':5.,'量比':1.8,'60日區間位置%':70.}}
def c(trow=None,ready=True,sector=h.rotation.EMERGING,seen=None,prior=None,complete=False,positive=True):return h.classify(t() if trow is None else trow,D,ready,sector,{P} if seen is None else seen,prior or {},complete,positive)

def test_new_anchor():
    s,r,n,u=c();assert s==h.STATES[0] and n and u and not r
@pytest.mark.parametrize('anchor',[P,'2026-11-28','2026-11-99','invalid',''])
def test_no_new_anchor(anchor):
    x=t();x['H198突破基準日']=anchor;assert c(x)[0]==h.STATES[3]

def test_same_anchor_retest():
    x=t();x.update(H198階段=h.stage.POOLS[2],H198突破基準日=P);p={'H198階段':h.stage.POOLS[1],'H198突破基準日':P};s,r,n,u=c(x,prior=p);assert s==h.STATES[0] and '回測守穩' in n[0]

def test_repeat_no_new_and_complete():
    x=t();x['H198突破基準日']=P;p={'H198階段':h.stage.POOLS[1],'H198突破基準日':P};assert c(x,prior=p,complete=True)[0]==h.STATES[2];assert c(x,prior=p)[0]==h.STATES[3]
@pytest.mark.parametrize('ready,complete,positive,expected',[(True,True,True,1),(True,False,True,3),(False,True,True,3),(True,True,False,3)])
def test_not_seen(ready,complete,positive,expected):assert c(ready=ready,seen=set(),complete=complete,positive=positive)[0]==h.STATES[expected]

def test_fade_downgrade_even_if_new():assert c(sector=h.rotation.FADE)[0]==h.STATES[4]

def test_fade_not_stock_failure():
    s,r,n,u=c(ready=False,sector=h.rotation.FADE);assert s==h.STATES[4] and not r and not u
@pytest.mark.parametrize('change',[{'H198階段':h.stage.POOLS[3],'H198反證':'放量長上影'},{'流動性通過':False}])
def test_counterproof_overrides_new(change):
    x=t();x.update(change);s,r,n,u=c(x);assert s==h.STATES[5] and r
@pytest.mark.parametrize('feature,value',[('5日漲跌%',16),('20日漲跌%',31),('收盤',116)])
def test_overheat(feature,value):
    x=t();x['H211技術證據'][feature]=value;assert c(x)[0]==h.STATES[5]

def test_prior_frozen_stop():
    x=t();p={'H198階段':h.stage.POOLS[1],'H198失效參考':103};assert c(x,prior=p)[0]==h.STATES[5]

def test_weaken_and_high_position():
    x=t();x['H211技術證據'].update({'收盤':98,'MA20前5日':101,'5日漲跌%':-1});assert c(x)[0]==h.STATES[5]
    x=t();x['H211技術證據'].update({'60日區間位置%':95,'20日漲跌%':22,'5日漲跌%':-1});assert c(x)[0]==h.STATES[5]
@pytest.mark.parametrize('field,val',[('資料日期',P),('H198資料日期',P),('H211技術證據',{}),('H198階段','待補證')])
def test_missing_technical(field,val):
    x=t();x[field]=val;assert c(x)[0]==h.STATES[3]

def test_invalid_prior_raw_evidence():
    k=(P,'TWSE','1234');s={'created_at':P+'T20:00:00+08:00','tier':h.perf.TIERS[0],'base_close':100};o={'resolved_at':A+'T20:00:00+08:00','target_day':A,'target_close':98};m=SimpleNamespace(errors=[],span=lambda d,n:[P,A],quotes=lambda m,d:{'1234':100 if d==P else 98});r=h.prior_results({k:s},{(*k,1):o},m,[P],NOW);assert r[k[1:]][0]['T+1原價%']==-2
    for change in [{'target_close':99},{'resolved_at':'2026-12-01T20:00:00+08:00'},{'target_day':D}]:assert not h.prior_results({k:s},{(*k,1):{**o,**change}},m,[P],NOW)

def snap():
    r={'股票代號':'1234','股票名稱':'=unsafe','市場':'TWSE','資料日':D,'研究分流':h.STATES[0],'用途':h.PURPOSE,'產業輪動':h.rotation.EMERGING,'同日技術有效':True,'當前候選來源':['H198 初期'],'反證':[],'新增技術證據':['新突破'],'最近已見日':P}
    b={'version':h.VERSION,'day':D,'asof':NOW.isoformat(),'status':'PARTIAL_EVIDENCE','trade_authority_changed':False,'weight_multiplier':1.,'coverage':{'TWSE':{'技術達標':True,'覆蓋率':.96},'TPEX':{'技術達標':False,'覆蓋率':.9}},'history':{'預期日窗':DAYS,'完整日窗':False},'rows':[r],'counts':{},'errors':[]};return {'day':D,'asof':NOW.isoformat(),'h255':b}
@pytest.mark.parametrize('edit',[lambda b:b['h255'].update(weight_multiplier=1.1),lambda b:b['h255'].update(status='RESEARCH_READY'),lambda b:b['h255']['rows'].append(b['h255']['rows'][0]),lambda b:b['h255']['rows'][0].update(新增技術證據=[]),lambda b:b['h255']['rows'][0].update(同日技術有效=False),lambda b:b['h255']['rows'][0].update(產業輪動=h.rotation.FADE),lambda b:b['h255']['rows'][0].update(反證=['假突破']),lambda b:b['h255']['rows'][0].update(用途='買進'),lambda b:b['h255']['history'].update(完整日窗=True)])
def test_invalid_snapshot(edit):
    b=snap();edit(b);assert h.from_snapshot(b,now=NOW)['status']=='DATA_PENDING'

def test_export_no_trade_mutation():
    r=h.from_snapshot(snap(),now=NOW);assert r['rows'];assert not h.from_snapshot(snap(),day=P,now=NOW)['rows'];w=Workbook();w.active.title='H126';w.active['A1']='禁止買進';h.append(w,r,compact=True,comparison={'same_run_verified':False,'day':D,'rows':[{'市場':'TWSE','股票代號':'1234','本輪對帳':'買進'}]});assert w['H126']['A1'].value=='禁止買進';assert w[h.SHEET]['B2'].value=="'=unsafe";assert '未核實' in w[h.SHEET].cell(2,w[h.SHEET].max_column).value;assert len(load_workbook(BytesIO(h.excel(r))).sheetnames)==4

def test_partial_market_valid_near_window():
    b=snap();r=b['h255'];r['history'].update({'完整日窗':True,**{k:DAYS for k in ('H194有研究封存日','H209有研究封存日','H211技術封存日')}});r['rows'][0].update(研究分流=h.STATES[1],最近已見日='',新增技術證據=[]);assert h.from_snapshot(b,now=NOW)['rows']

def test_publish_and_old_preserved(tmp_path):
    setup(tmp_path);b=gap.publish(tmp_path,'2026-11-24T23:50:00+08:00');assert 'h255' in b and 'h254' in b and gap.load(tmp_path,'2026-11-24T23:50:00+08:00')==b;assert not (tmp_path/'godpick_records.json').exists()

def test_entrypoints():
    root=Path(__file__).resolve().parents[1];s=(root/'godpick_h206_market_gap.py').read_text();assert 'counterproof_render(b)' in s and 'counterproof_append(wb' in s and 'counterproof_build(root,b' in s;assert 'test_h255_counterproof.py' in (root/'.github/workflows/h250_acceptance.yml').read_text()

def test_same_run_comparison_preserves_authority(monkeypatch):
    # Inject only the observation clock, not the matching or authority result.
    original=h.from_snapshot
    monkeypatch.setattr(h,'from_snapshot',lambda body,day=None,now=None:original(body,day, NOW))
    b=snap();b['rows']=[]
    kwargs={'research_day':D,'parity':{'run_identity':'MATCHED','run_id':'r1','scan_run_id':'r1','h126_buyable':1},'bridge':{'same_run_proven':True,'candidate_complete':True,'audit_final_coverage':{'complete':True}},'authority':[{'股票代號':'1234','市場別':'上市','H126能否買進':'是'}],'trace':[]}
    c=gap.compare_export(b,**kwargs);assert c['h255_comparison']['same_run_verified'];assert c['h255_comparison']['rows'][0]['本輪對帳']=='H126原表有授權（仍依原表）'
    kwargs['parity']['scan_run_id']='different';c=gap.compare_export(b,**kwargs);assert not c['h255_comparison']['same_run_verified']
