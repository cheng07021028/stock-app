"""H253 deterministic research gates, source visibility and additive integration."""
from copy import deepcopy
from pathlib import Path
from datetime import datetime
import io
import pytest
from openpyxl import Workbook,load_workbook
import godpick_h253_resonance as h
import godpick_h206_market_gap as gap
from test_h206_market_gap import setup
NOW=h.p.stamp('2026-11-29T21:30:00+08:00')
DAYS=['2026-11-20','2026-11-23','2026-11-24','2026-11-25','2026-11-26','2026-11-27']
ROOT=Path(__file__).resolve().parents[1]

def panel(weak=(4,),*,candidate_drop=False):
    m={str(1000+i):{'市場':'TWSE','股票名稱':'=test','產業':'測試'} for i in range(120)};qs=[{} for _ in DAYS]
    for c in m:
        price=100
        for i in range(6):
            if i:price*=((.98 if i-1 in weak else 1.002) if c!='1000' else (.98 if candidate_drop and i==5 else 1.005))
            qs[i][c]=(price,30_000_000)
    return m,qs

def test_same_day_resilience():
    m,q=panel();cov,daily,_,r=h.price_panel(m,'TWSE',q,DAYS);assert cov['達標'] and daily[-1]['普跌'] and len(r)==1 and r[0]['抗跌類型']=='當日普跌抗跌'

def test_two_weak_days():
    m,q=panel((0,2));_,_,_,r=h.price_panel(m,'TWSE',q,DAYS);assert r[0]['抗跌類型']=='多日普跌抗跌'

def test_single_prior_not_full():
    m,q=panel((2,));_,_,_,r=h.price_panel(m,'TWSE',q,DAYS);assert r[0]['抗跌類型']=='單次普跌後追蹤';assert h.grade('PROVEN_FLOW','VERIFIED_RISING',r[0]['抗跌類型'])==h.SINGLE

def test_no_weak_or_latest_drop():
    for weak,drop in [((),False),((0,2),True)]:
        m,q=panel(weak,candidate_drop=drop);assert not h.price_panel(m,'TWSE',q,DAYS)[3]

def test_low_coverage_no_rows():
    m,q=panel();q[0]={c:v for c,v in q[0].items() if int(c)<1100};cov,ds,_,r=h.price_panel(m,'TWSE',q,DAYS);assert not cov['達標'] and not ds and not r

def test_invalid_quotes_and_low_liquidity():
    m,q=panel();q[3]['1001']=(float('nan'),30_000_000);q[2]['1002']=(500,30_000_000);q[-1]['1000']=(q[-1]['1000'][0],1);cov,_,_,r=h.price_panel(m,'TWSE',q,DAYS);assert cov['格式異常']==1 and cov['異常價跳']==1 and not r

def weeks(pct=(40,40.1,40.2),tot=(100000,100000,100000),dates=('2026-11-06','2026-11-13','2026-11-20')):
    return [(d,{'source':'TDCC','trade_date':d,'first_observed_at':d+'T21:00:00+08:00','evidence_sha256':d,'stocks':{'1000':{'bracket15_pct':v,'total_custody_shares':n,'over_1000_lots_bracket_shares':int(n*v/100)}}}) for d,v,n in zip(dates,pct,tot)]

def test_three_weeks_real_increase():
    w=h.visible_weeks(dict(weeks()),DAYS[-1],NOW);assert h.holder_row('1000',w)['集中狀態']=='VERIFIED_RISING'

@pytest.mark.parametrize('pct,tot,expected', [((40,40.2,40.1),(100000,100000,100000),'VERIFIED_NOT_RISING'),((40,40.1,40.2),(100000,98000,97000),'PENDING_EVIDENCE'),((40,40.05,40.1),(100000,99800,99600),'VERIFIED_NOT_RISING')])
def test_holder_counterevidence(pct,tot,expected):assert h.holder_row('1000',weeks(pct,tot))['集中狀態']==expected

def test_week_visibility_and_missing():
    w=dict(weeks());w['2026-11-20']['first_observed_at']='2026-11-30T01:00:00+08:00';assert not h.visible_weeks(w,DAYS[-1],NOW)
    assert not h.visible_weeks(dict(weeks(dates=('2026-10-30','2026-11-13','2026-11-20'))),DAYS[-1],NOW)
    assert h.holder_row('9999',weeks())['集中狀態']=='PENDING_EVIDENCE'

def test_flow_market_and_time_gates():
    v={'source':'TPEX','trade_date':DAYS[-1],'first_observed_at':DAYS[-1]+'T20:00:00+08:00','stocks':{str(i):{} for i in range(400)},'schema_map':{'foreign':h.own.TPEX_FIELDS['foreign'][-1]}}
    assert not h.visible_flows({DAYS[-1]:v},'TPEX',DAYS[1:],NOW)
    v['schema_map']['foreign']=h.own.TPEX_FIELDS['foreign'][0];assert len(h.visible_flows({DAYS[-1]:v},'TPEX',DAYS[1:],NOW))==1
    assert not h.visible_flows({DAYS[-1]:v},'TWSE',DAYS[1:],NOW)
    v['first_observed_at']='2026-11-30T00:00:00+08:00';assert not h.visible_flows({DAYS[-1]:v},'TPEX',DAYS[1:],NOW)

def test_grading_unknown_not_negative():
    assert h.grade('PENDING_EVIDENCE','VERIFIED_NOT_RISING')==h.WATCH
    assert h.grade('PROVEN_FLOW','VERIFIED_RISING')==h.FULL
    assert h.grade('VERIFIED_BUT_NOT_BUYING','VERIFIED_RISING')==h.HOLDER
    assert h.grade('PROVEN_FLOW','PENDING_EVIDENCE')==h.TWO

def snap():
    m,q=panel();cov,daily,_,rows=h.price_panel(m,'TWSE',q,DAYS);cov.update(完整達標=False,共同籌碼覆蓋率=0)
    for r in rows:r.update(資料日=DAYS[-1],法人狀態='PROVEN_FLOW',集中狀態='VERIFIED_RISING',法人證據='proof',集保證據='proof',研究分層=h.FULL)
    return {'day':DAYS[-1],'asof':'2026-11-29T21:30:00+08:00','h253':{'version':h.VERSION,'day':DAYS[-1],'asof':'2026-11-29T21:30:00+08:00','status':'PARTIAL_EVIDENCE','weight_multiplier':1.,'trade_authority_changed':False,'coverage':{'TWSE':cov},'rows':rows,'daily':daily,'counts':{},'errors':[]}}

@pytest.mark.parametrize('edit',[lambda b:b['h253'].update(status='RESEARCH_READY'),lambda b:b['h253']['rows'][0].update(集保證據=None),lambda b:b['h253']['rows'][0].update(研究分層=h.SINGLE),lambda b:b['h253']['rows'][0].update(市場='TPEX'),lambda b:b['h253'].update(weight_multiplier=1.05),lambda b:b['h253'].update(asof='2026-11-30T00:00:00+08:00')])
def test_snapshot_fail_closed(edit):
    b=snap();edit(b);assert h.from_snapshot(b,now=NOW)['status']=='DATA_PENDING'

def test_excel_additive_safe_and_same_day():
    b=snap();r=h.from_snapshot(b,DAYS[-1],NOW);assert r['rows'];assert not h.from_snapshot(b,DAYS[-2],NOW)['rows']
    w=Workbook();w.active.title='H126';w.active['A1']='禁止買進';h.append(w,r,compact=True);f=io.BytesIO();w.save(f);f.seek(0);w=load_workbook(f);assert w['H126']['A1'].value=='禁止買進';assert w['H253_抗跌籌碼研究']['C2'].value=="'=test";assert len(load_workbook(io.BytesIO(h.excel(r))).sheetnames)==4

def test_publish_missing_evidence_keeps_previous_contract(tmp_path):
    setup(tmp_path);now='2026-11-24T23:50:00+08:00';b=gap.publish(tmp_path,now);assert b['h253']['status']=='DATA_PENDING' and 'h252' in b and gap.load(tmp_path,now)==b
    assert not (tmp_path/'godpick_records.json').exists()

def test_entry_points():
    s=(ROOT/'godpick_h206_market_gap.py').read_text();assert 'resonance_build(root,perf.stamp' in s and 'resonance_render(b)' in s
    assert 'H253 resilience and chip evidence acceptance' in (ROOT/'.github/workflows/h206_market_gap.yml').read_text();assert 'test_h253_resonance.py' in (ROOT/'.github/workflows/h250_acceptance.yml').read_text()
