"""H252 panel, freshness, sealed publication and original authority contracts."""
from pathlib import Path
from copy import deepcopy
from datetime import datetime
import io
import pytest
from openpyxl import Workbook,load_workbook
import godpick_h252_rotation as h
import godpick_h206_market_gap as gap
from test_h206_market_gap import setup
NOW='2026-11-29T21:30:00+08:00'
DAY='2026-11-27'
ROOT=Path(__file__).resolve().parents[1]

def data():
    master={str(1000+i):{'市場':'TWSE','股票名稱':'=test','產業':('新產業' if i<10 else '退潮產業' if i<20 else '一般')} for i in range(120)}
    q=[{} for _ in range(7)]
    for c in master:
        i=int(c)-1000
        for d in range(7):
            price=100+ (max(0,d-3)*2 if i<10 else min(3,d)*2-max(0,d-3)*2 if i<20 else 0)
            amount=30_000_000*(2 if i<10 and d>3 else 1)
            q[d][c]=(price,amount)
    return master,q

def test_emerging_fade_and_activity():
    m,q=data();c,s,r=h.panel(m,'TWSE',q);assert c['達標'] and c['有效']==120
    ix={x['產業']:x for x in s};assert ix['新產業']['輪動']==h.EMERGING and ix['新產業']['活動共振'];assert ix['退潮產業']['輪動']==h.FADE
    assert len(r)==10 and all(x['研究分層']=='量價活動共振' for x in r) and [x['市場研究序'] for x in r]==list(range(1,11))

def test_price_only_is_not_activity():
    m,q=data()
    for d in range(4,7):
        for c in list(m)[:10]:q[d][c]=(q[d][c][0],25_000_000)
    _,s,r=h.panel(m,'TWSE',q);assert len(r)==10 and all(x['研究分層']=='價格強勢／活動待確認' for x in r)
    assert not next(x for x in s if x['產業']=='新產業')['活動共振']

def test_common_denominator_no_imputation():
    m,q=data()
    for c in list(m)[:7]:del q[0][c]
    c,s,r=h.panel(m,'TWSE',q);assert not c['達標'] and c['有效']==113 and c['逐日缺行情'][0]==7 and not s and not r

def test_jump_and_bad_numeric_excluded():
    m,q=data();q[4]['1000']=(500,30_000_000);q[2]['1001']=(float('nan'),30_000_000)
    c,s,r=h.panel(m,'TWSE',q);assert c['價格跳動排除']==1 and c['格式異常']==1 and c['有效']==118
    assert next(x for x in s if x['產業']=='新產業')['輪動']==h.PENDING and not r

def test_market_scope_no_mixed_denominator():
    m,q=data();m['9000']={'市場':'TPEX','股票名稱':'X','產業':'新產業'}
    c,_,_=h.panel(m,'TWSE',q);assert c['主檔']==120
    c,s,r=h.panel(m,'TPEX',q);assert c['主檔']==1 and not c['達標'] and not r

def test_persist():
    m,q=data()
    for d in range(7):
        for c in list(m)[:10]:q[d][c]=(100+d*2,30_000_000*(1+(d>3)))
    _,s,r=h.panel(m,'TWSE',q);assert next(x for x in s if x['產業']=='新產業')['輪動']==h.PERSIST and r

def test_price_vs_turnover_not_conflated():
    m,q=data();_,s,_=h.panel(m,'TWSE',q)
    assert abs(sum(x.get('前窗成交額占比',0) for x in s)-1)<1e-12
    assert abs(sum(x.get('當窗成交額占比',0) for x in s)-1)<1e-12
    assert '非淨流入' in h.BASIS

def snapshot():
    m,q=data();c,s,r=h.panel(m,'TWSE',q)
    for x in r:x.update(資料日=DAY,覆蓋狀態='PARTIAL_MARKET')
    return {'day':DAY,'asof':'2026-11-28T02:00:00+08:00','h252':{'version':h.VERSION,'day':DAY,'asof':'2026-11-28T02:00:00+08:00','status':'PARTIAL_MARKET','trade_authority_changed':False,'rows':r,'sectors':s,'counts':{'候選':len(r)},'coverage':{'TWSE':c},'errors':['TPEX pending']}}

@pytest.mark.parametrize('modify',[lambda b:b.update(day='2026-11-26'),lambda b:b['h252'].update(trade_authority_changed=True),lambda b:b['h252'].update(asof='2026-11-30T02:00:00+08:00'),lambda b:b['h252'].update(status='RESEARCH_READY'),lambda b:b['h252']['rows'][0].update(市場='TPEX'),lambda b:b['h252']['rows'][0].update(資料日='2026-11-26')])
def test_snapshot_reject_invalid(modify):
    b=snapshot();modify(b);assert h.from_snapshot(b,DAY,NOW)['status']=='DATA_PENDING'

def test_partial_snapshot_exact_date():
    b=snapshot();assert h.from_snapshot(b,DAY,NOW)['status']=='PARTIAL_MARKET';assert not h.from_snapshot(b,'2026-11-26',NOW)['rows'];assert not h.from_snapshot(b,DAY,'2026-11-30T21:30:00+08:00')['rows']

def test_excel_preserves_original_and_safe_names():
    b=snapshot();r=h.from_snapshot(b,DAY,NOW);w=Workbook();w.active.title='H126';w.active['A1']='禁止買進';h.append(w,r,compact=True);f=io.BytesIO();w.save(f);f.seek(0);w=load_workbook(f)
    assert w['H126']['A1'].value=='禁止買進';s=w['H252_每日主流研究'];assert s.max_row==11 and s['C2'].value=="'=test" and s['C2'].data_type!='f'
    assert len(load_workbook(io.BytesIO(h.excel(r))).sheetnames)==4

def test_missing_calendar_does_not_publish_research(tmp_path):
    setup(tmp_path);r=h.build(tmp_path,'2026-11-24T23:50:00+08:00');assert r['status']=='DATA_PENDING' and not r['rows']

def test_daily_publication_preserves_h206_and_h208(tmp_path):
    setup(tmp_path);b=gap.publish(tmp_path,datetime.fromisoformat('2026-11-24T23:50:00+08:00'));assert b['status']=='MARKET_READY' and 'h208' in b and b['h252']['status']=='DATA_PENDING';assert gap.load(tmp_path,datetime.fromisoformat('2026-11-24T23:50:00+08:00'))==b
    assert not (tmp_path/'godpick_records.json').exists()

def test_build_market_and_prior_positive_only(monkeypatch,tmp_path):
    m,q=data();days=['2026-11-19','2026-11-20','2026-11-23','2026-11-24','2026-11-25','2026-11-26',DAY]
    (tmp_path/'stock_master_cache.json').write_text('[]');monkeypatch.setattr(h,'master_map',lambda x:m)
    class Market:
        errors=[]
        def __init__(self,*a):self.days=days
        def span(self,*a):return days
        def today_confirmed(self,*a):return False
    monkeypatch.setattr(h.p,'Market',Market);monkeypatch.setattr(h.p,'read_ledger',lambda root:({(days[1],'TWSE','1000'):{'created_at':days[1]+'T21:00:00+08:00','tier':h.p.TIERS[0]}},{}))
    def reader(root,mk,d,now):
        if mk=='TPEX':raise OSError('missing')
        return q[days.index(d)],d+'T21:00:00+08:00'
    r=h.build(tmp_path,NOW,reader=reader);assert r['status']=='PARTIAL_MARKET' and len(r['rows'])==10
    ix={x['股票代號']:x for x in r['rows']};assert ix['1000']['研究新鮮度']=='曾入研究';assert '不證明首次' in ix['1001']['研究新鮮度']
    def future(root,mk,d,now):return q[days.index(d)],'2026-11-30T00:00:00+08:00'
    assert h.build(tmp_path,NOW,reader=future)['status']=='PARTIAL_OR_STALE'

def test_existing_entry_points():
    assert 'rotation_build(root,perf.stamp' in (ROOT/'godpick_h206_market_gap.py').read_text()
    assert 'rotation_render(b)' in (ROOT/'godpick_h206_market_gap.py').read_text()
    assert 'H252 rotation coverage acceptance' in (ROOT/'.github/workflows/h206_market_gap.yml').read_text()
    assert 'test_h252_rotation.py' in (ROOT/'.github/workflows/h250_acceptance.yml').read_text()
    assert '_h206_append(wb, _h206_market, _h206_result)' in (ROOT/'pages/7_股神推薦.py').read_text()
