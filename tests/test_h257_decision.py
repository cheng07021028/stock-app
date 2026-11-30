from datetime import datetime
from pathlib import Path
from io import BytesIO
import json
import pytest
from openpyxl import load_workbook
import godpick_h257_decision as h
NOW=datetime.fromisoformat('2026-11-27T20:00:00+08:00');D='2026-11-27';K=('TWSE','1234')
META={'市場':'TWSE','股票代號':'1234','股票名稱':'測試','產業':'測試產業'}
def row(**kw):return {**META,'資料日':D,**kw}
def fixtures():
    a=row(研究分層='量價活動共振')
    b=row(研究分層=h.chips.FULL)
    c=row(研究分層=h.growth.TIERS[0],技術狀態='初期型態成立')
    d=row(研究分流=h.cp.STATES[0],同日技術有效=True,產業輪動=h.rot.EMERGING,新增技術證據=['新突破'],反證=[],近窗封存完整=True,H256收盤參考=102.,H256箱頂參考=100.,失效參考=99.,H198階段=h.cp.stage.POOLS[1])
    g,status=h.risk.risk_geometry(102.,100.,99.,h.cp.stage.POOLS[1]);e=row(狀態=status,研究分流=h.cp.STATES[0],**g)
    return {n:{K:v} for n,v in zip(h.SOURCES,[a,b,c,d,e])}
def dec(ix=None,**kwargs):return h.decide(META,ix or fixtures(),D,NOW,**kwargs)
def test_independent_domains_and_plan():
    r=dec();assert r['決策分流']==h.STATES[0] and r['獨立正向領域數']==3 and r['隔日個股機率'] is None and r['2R所需原價']>102
@pytest.mark.parametrize('src',['h252','h253','h254'])
def test_single_domain_removed(src):
    ix=fixtures();ix[src]={};assert dec(ix)['獨立正向領域數']==2
@pytest.mark.parametrize('field,value,state',[('反證',['假突破'],5),('產業輪動',h.rot.FADE,4),('同日技術有效',False,3),('研究分流',h.cp.STATES[2],2),('研究分流',h.cp.STATES[3],3)])
def test_counterproof(field,value,state):
    ix=fixtures();ix['h255'][K][field]=value;r=dec(ix);assert r['決策分流']==h.STATES[state] and r['條件開盤下限'] is None
def test_no_double_count():
    ix=fixtures();ix['h252']={};ix['h253']={};ix['h254'][K]['研究分層']=h.growth.TIERS[-1];r=dec(ix);assert r['獨立正向領域數']==0 and r['決策分流']==h.STATES[3]
def test_growth_counterproof():
    ix=fixtures();ix['h254'][K]['技術狀態']='反證排除';assert dec(ix)['決策分流']==h.STATES[5]
def test_conflict():assert dec(conflict=True)['決策分流']==h.STATES[3]
@pytest.mark.parametrize('field,value',[('2R所需原價',999),('狀態','AFTER_OPEN_GEOMETRY'),('研究分流','x'),('條件開盤下限',0)])
def test_bad_plan(field,value):
    ix=fixtures();ix['h256'][K][field]=value;r=dec(ix);assert r['決策分流']==h.STATES[1] and r['2R所需原價'] is None
def test_after_open():
    r=h.decide(META,fixtures(),D,datetime.fromisoformat('2026-11-30T11:00:00+08:00'));assert r['決策分流']==h.STATES[1]
def test_unseen_not_rejected():
    r=dec({n:{} for n in h.SOURCES});assert r['決策分流']==h.STATES[6] and r['獨立正向領域數']==0

def test_duplicates_and_dates():
    ix,bad=h.index([row(),row(),row(股票代號='2345',資料日='2026-11-26'),row(股票代號='3456')],D);assert bad=={K} and set(ix)=={('TWSE','3456')}

def snapshot(tmp_path,monkeypatch):
    (tmp_path/'stock_master_cache.json').write_text(json.dumps([{'code':'1234','name':'測試','market':'上市','official_industry':'測試產業'},{'code':'2345','name':'未見','market':'上市'}]),'utf-8')
    ix=fixtures();body={'day':D,'asof':NOW.isoformat(),'h251_summary':{'version':h.shadow.VERSION,'day':D,'asof':NOW.isoformat(),'trade_authority_changed':False,'weight_multiplier':1.,'status':'BASELINE_ONLY'}}
    for n,rs in ix.items():
        r={'status':'RESEARCH_READY','plans' if n=='h256' else 'rows':list(rs.values())};body[n]=r;monkeypatch.setitem(h.SOURCES,n,lambda b,now=None,n=n:b[n])
    body['h257']=h.build(tmp_path,body,NOW);return body

def test_snapshot_and_excel(tmp_path,monkeypatch):
    b=snapshot(tmp_path,monkeypatch);r=h.from_snapshot(b,now=NOW);assert r['counts']['主檔母體']==2 and r['counts'][h.STATES[6]]==1 and r['strategy_learning']=='BASELINE_ONLY';w=load_workbook(BytesIO(h.excel(r)));assert w.sheetnames==['01_統一決策','02_全母體證據','03_資料缺口','04_主管摘要'];assert w.worksheets[0]['B2'].value=='股票名稱'
@pytest.mark.parametrize('mutate',[lambda b:b['h257']['rows'][0].update(隔日個股機率=.99),lambda b:b['h257']['rows'][0].update(決策分流='資料待核'),lambda b:b['h252'].update(status='bad'),lambda b:b['h257']['counts'].update(主檔母體=999)])
def test_snapshot_tamper(tmp_path,monkeypatch,mutate):
    b=snapshot(tmp_path,monkeypatch);mutate(b);assert h.from_snapshot(b,now=NOW)['status']=='DATA_PENDING'
def test_snapshot_stale(tmp_path,monkeypatch):
    b=snapshot(tmp_path,monkeypatch);assert h.from_snapshot(b,day='2026-11-26',now=NOW)['status']=='DATA_PENDING';assert h.from_snapshot(b,now=datetime.fromisoformat('2026-11-30T20:00:00+08:00'))['status']=='DATA_PENDING'
def test_h126_only_same_run(tmp_path,monkeypatch):
    b=snapshot(tmp_path,monkeypatch);r=b['h257'];c={'day':D,'same_run_verified':True,'rows':[row(股票代號='2345',本輪對帳='H126原表有授權（仍依原表）',H126原始狀態='原始授權')]};rr=h.compact_rows(r,c);assert rr[0]['股票代號']=='2345' and rr[0]['H126原始狀態']=='原始授權';c['same_run_verified']=False;rr=h.compact_rows(r,c);assert all(x['H126原始狀態']=='未核實／依原表' for x in rr) and not any(x['股票代號']=='2345' for x in rr)
def test_h126_wrong_day(tmp_path,monkeypatch):
    b=snapshot(tmp_path,monkeypatch);c={'day':'2026-11-26','same_run_verified':True,'rows':[row(本輪對帳='H126原表有授權（仍依原表）',H126原始狀態='原始授權')]};assert h.compact_rows(b['h257'],c)[0]['H126原始狀態']=='未核實／依原表'

def test_h206_same_run_and_original_sheet(tmp_path,monkeypatch):
    from openpyxl import Workbook
    import godpick_h206_market_gap as gap
    b=snapshot(tmp_path,monkeypatch);b['rows']=[];b['status']='MARKET_READY';b['coverage']={}
    real=h.from_snapshot;monkeypatch.setattr(h,'from_snapshot',lambda body,day=None,now=None:real(body,day=day,now=NOW))
    p={'run_identity':'MATCHED','run_id':'x','scan_run_id':'x','h126_buyable':1};g={'candidate_complete':True,'same_run_proven':True,'audit_final_coverage':{'complete':True}}
    a=[{'股票代號':'2345','市場別':'上市','H126能否買進':'是'}]
    c=gap.compare_export(b,research_day=D,parity=p,bridge=g,authority=a,trace=[]);assert c['h257_comparison']['same_run_verified'];assert c['h257_comparison']['h126_buyable']==1
    w=Workbook();w.active.title='00_H126主管決策';w.active['A1']='原授權不動';gap.append_sheet(w,b,c);s=w[h.SHEET];assert w['00_H126主管決策']['A1'].value=='原授權不動';assert s['A3'].value=='2345' and s['E3'].value=='是'
    p['scan_run_id']='other';c=gap.compare_export(b,research_day=D,parity=p,bridge=g,authority=a,trace=[]);assert not c['h257_comparison']['same_run_verified'] and c['h257_comparison']['h126_buyable'] is None

def test_post_open_snapshot_not_live(tmp_path,monkeypatch):
    b=snapshot(tmp_path,monkeypatch);r=h.from_snapshot(b,now=datetime.fromisoformat('2026-11-30T11:00:00+08:00'));assert r['rows'][0]['H256風險狀態']=='歷史條件幾何／非即時訊號'
