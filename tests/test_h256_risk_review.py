from datetime import datetime,timedelta
from types import SimpleNamespace
from io import BytesIO
import pytest
from openpyxl import load_workbook
import godpick_h256_risk_review as h
NOW=datetime.fromisoformat('2026-11-30T11:43:00+08:00')
D='2026-11-25';T='2026-11-26'
def ts(d,clock='20:00:00'):return d+'T'+clock+'+08:00'
def fixtures():
    s={'created_at':ts(D),'signal_day':D,'market':'TWSE','code':'1234','base_close':100.}
    o={'resolved_at':ts(T),'target_day':T,'target_close':102.,'raw_return':.02,'label':'上漲'}
    m=SimpleNamespace(errors=[],span=lambda d,n:[D,T]);e=SimpleNamespace(quote=lambda m,d,c:([c,100,105,95,100. if d==D else 102.,1000,100000],h.p.stamp(ts(d,'19:00:00'))))
    return s,o,m,e

def test_verified():
    assert h.verified(*fixtures(),NOW)[0]=='VERIFIED_RAW'
@pytest.mark.parametrize('changes',[{'target_day':'2026-11-27'},{'resolved_at':ts('2026-12-01')},{'resolved_at':ts(T,'12:00:00')},{'target_close':101.},{'raw_return':.03},{'label':'下跌'}])
def test_invalid_outcome(changes):
    s,o,m,e=fixtures();o.update(changes);assert h.verified(s,o,m,e,NOW)[1] is None

def test_late_base():
    s,o,m,e=fixtures();s['created_at']=ts(D,'18:30:00');assert h.verified(s,o,m,e,NOW)[1] is None

def test_unsettled():
    s,o,m,e=fixtures();assert h.verified(s,None,m,e,NOW)==('未結算',None)
@pytest.mark.parametrize('v',[None,[],[.3,.3,.3],[True,0,0],[float('nan'),0,1],[-.1,.5,.6]])
def test_probability_invalid(v):assert not h.probability(v)
def test_geometry():
    r,s=h.risk_geometry(102.,100.,99.,h.cp.stage.POOLS[1]);assert s=='CONDITIONAL_RESEARCH';assert r['條件開盤下限']<=r['條件開盤上限']<r['2R所需原價'];assert r['跳空低於失效2%模型損失%']>r['模型風險%'];assert r['模型風險%']<=6
    c=h.bt.COST;v=r['2R所需原價']*(1-c['slippage'])*c['shares'];assert v-h.bt.fee(v)-v*c['sell_tax']-r['最差上限進場模型成本']>=2*r['模型風險金額']-1e-6
@pytest.mark.parametrize('close,anchor,stop,phase',[(102,100,99,0),(110,100,99,1),(102,100,101,1),(102,100,80,1),(99,100,98,1),(102,100,99,3),(102,None,99,1)])
def test_reject(close,anchor,stop,phase):assert h.risk_geometry(close,anchor,stop,h.cp.stage.POOLS[phase])[0] is None

def samples():
    start=NOW.date()-timedelta(days=50);days=[(start+timedelta(days=i)).isoformat() for i in range(50) if (start+timedelta(days=i)).weekday()<5][-31:];rows=[]
    for i,d in enumerate(days[:-1]):
        for tier,labels in [(h.p.TIERS[0],['上漲']*6+['下跌','盤整']),(h.p.TIERS[1],['下跌']*8)]:
            for y in labels:rows.append({'市場':'TWSE','分級':tier,'研究日':d,'決策時間':ts(d,'22:00:00'),'結果時間':ts(days[i+1],'20:00:00'),'核實':'VERIFIED_RAW','方向':y})
    return rows,days

def test_shadow_and_gaps():
    r,d=samples();a=h.calibration(r,d,NOW)[0];assert a['狀態']=='SHADOW_REVIEW' and a['影子機率'] is not None
    assert h.calibration([x for x in r if x['研究日']!=d[5]],d,NOW)[0]['狀態']=='DATA_PENDING'
    r[0]['結果時間']=ts(d[20],'23:00:00');assert h.calibration(r,d,NOW)[0]['狀態']=='DATA_PENDING'

def test_no_fabrication():
    assert len(h.calibration([],[],NOW))==8;assert all(x['影子機率'] is None for x in h.calibration([],[],NOW))

def test_snapshot_and_excel():
    r=h.pending('2026-11-27',NOW.isoformat(),'待核');assert h.from_snapshot({'day':r['day'],'asof':r['asof'],'h256':r},NOW)==r
    assert h.from_snapshot({'day':'2026-11-26','asof':r['asof'],'h256':r},NOW)['day']==''
    w=load_workbook(BytesIO(h.excel(r)));assert w.sheetnames==['01_主管摘要','02_機率校準','03_條件風險','04_逐筆核實']

@pytest.mark.parametrize('trade_status,net,expected',[('VALID_CASH_MODEL',.015,1),('單一價格／成交待核',None,0),('VALID_CASH_MODEL',float('nan'),0)])
def test_build_net_evidence(monkeypatch,trade_status,net,expected):
    s,o,m,e=fixtures();s.update(tier=h.p.TIERS[0],name='研究股',forecast=None);m.days=[D,T,'2026-11-27'];m.span=lambda d,n:[D,T] if d==D and n==1 else []
    monkeypatch.setattr(h.p,'Market',lambda *a:m);monkeypatch.setattr(h.bt,'Evidence',lambda *a:e);monkeypatch.setattr(h.p,'read_ledger',lambda *a:({(D,'TWSE','1234'):s},{(D,'TWSE','1234',1):o}))
    monkeypatch.setattr(h.bt,'trade',lambda *a:{'status':trade_status,'net_return':net,'resolved_at':ts(T)})
    r=h.build('.',{'day':'2026-11-27','asof':NOW.isoformat()},NOW);assert r['counts']['含成本應核實']==1 and r['counts']['含成本已核實']==expected
    assert r['counts']['完整母體模型淨勝率']==(1.0 if expected else None) and r['counts']['有效原封存機率']==0

def test_build_no_late_entry_signal(monkeypatch):
    s,o,m,e=fixtures();m.days=[D,T,'2026-11-27'];m.span=lambda d,n:[]
    monkeypatch.setattr(h.p,'Market',lambda *a:m);monkeypatch.setattr(h.bt,'Evidence',lambda *a:e);monkeypatch.setattr(h.p,'read_ledger',lambda *a:({},{}))
    monkeypatch.setattr(h.cp,'from_snapshot',lambda *a,**k:{'rows':[{'市場':'TWSE','股票代號':'1234','股票名稱':'研究股','研究分流':h.cp.STATES[0],'同日技術有效':True,'H256收盤參考':102.,'H256箱頂參考':100.,'失效參考':99.,'H198階段':h.cp.stage.POOLS[1]}]})
    r=h.build('.',{'day':'2026-11-27','asof':NOW.isoformat()},NOW);assert r['plans'][0]['狀態']=='AFTER_OPEN_GEOMETRY';assert r['counts']['條件式情境']==0
