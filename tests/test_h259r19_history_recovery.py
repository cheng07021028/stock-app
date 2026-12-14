from datetime import timedelta, date
from pathlib import Path
import pytest
import godpick_h212_data_recovery as h
import godpick_h213_quality_gate as monthly
import godpick_h258_calendar as cal
import godpick_h214_universe as universe
from test_h212_data_recovery import seed, raw, DAY, LATER


def no_pair(monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False})


def test_historical_existing_supplement_append_and_no_overwrite(tmp_path,monkeypatch):
    no_pair(monkeypatch);p=seed(tmp_path,'TPEX');n=h.ar.MIN_ROWS['TPEX']
    assert h.ar.save_supplement(p,'TPEX',DAY,raw(market='TPEX',n=n+1),LATER.isoformat())==1
    base=p/'daily/TPEX'/f'{DAY}.json.gz';first=h.ar.supplemental_path(p,'TPEX',DAY)
    old=(base.read_bytes(),first.read_bytes())
    q=[{'市場':'TPEX','交易日':DAY,'缺檔數':1,'補一日可完成原價視窗':1}]
    monkeypatch.setattr(h,'gaps',lambda *a:{'day_queue':q,'coverage':{},'archive_errors':[]})
    monkeypatch.setattr(h.ar,'_get',lambda *a:raw(market='TPEX',n=n+2))
    now=LATER+timedelta(days=1);x=h.repair(tmp_path,now,budget=1,http=object(),pause=0)
    assert x['requests']==x['new_valid_rows']==1
    assert (base.read_bytes(),first.read_bytes())==old
    assert len(h.ar.quote_rows(p,'TPEX',DAY,now))==n+2
    assert len(h.ar.quote_rows(p,'TPEX',DAY,LATER))==n+1
    x=h.repair(tmp_path,now+timedelta(hours=1),budget=1,http=object(),pause=0)
    assert x['requests']==0 and x['history_cooldown_skips'][0]['cooldown_hours']==24


def test_history_priority_and_cooldown(tmp_path,monkeypatch):
    no_pair(monkeypatch);q=[{'市場':'TPEX','交易日':'2026-11-20','缺檔數':100,'補一日可完成原價視窗':0},{'市場':'TPEX','交易日':DAY,'缺檔數':5,'補一日可完成原價視窗':3}]
    monkeypatch.setattr(h,'gaps',lambda *a:{'day_queue':q,'coverage':{},'archive_errors':[]});calls=[]
    monkeypatch.setattr(h.ar,'_get',lambda *a:{})
    monkeypatch.setattr(h.ar,'save_supplement',lambda p,m,d,*a:calls.append(d) or 0)
    assert h.repair(tmp_path,LATER,budget=1,http=object(),pause=0)['requests']==1 and calls==[DAY]
    x=h.repair(tmp_path,LATER+timedelta(days=1),budget=2,http=object(),pause=0)
    assert calls==[DAY,'2026-11-20'] and x['history_cooldown_skips'][0]['cooldown_hours']==168


def test_bad_chain_does_not_fetch(tmp_path,monkeypatch):
    no_pair(monkeypatch);q=[{'市場':'TPEX','交易日':DAY,'缺檔數':1}]
    monkeypatch.setattr(h,'gaps',lambda *a:{'day_queue':q,'coverage':{},'archive_errors':[]})
    def bad(*a):raise ValueError('invalid chain')
    monkeypatch.setattr(h.ar,'_supplement_chain_paths',bad)
    x=h.repair(tmp_path,LATER,budget=1,http=object(),pause=0)
    assert x['requests']==0 and x['history_chain_skips'][0]['status']=='CHAIN_INVALID_AUDIT_REQUIRED'


def test_window_raw_vs_technical_and_roster_not_denominator(tmp_path,monkeypatch):
    days=[(date.fromisoformat(DAY)-timedelta(days=i)).isoformat() for i in reversed(range(60))];months={d[:7] for d in days};calendar={m:set(d for d in days if d[:7]==m) for m in months}
    u={str(c):{'市場':'TPEX','股票代號':str(c),'股票名稱':str(c)} for c in range(1001,1005)}
    monkeypatch.setattr(h.tech,'master_map',lambda *a:u)
    monkeypatch.setattr(h.ar,'_index',lambda *a,**kw:(calendar,{'TPEX':set(days),'TWSE':set(days)},{('TPEX','1001'):[(d,) for d in days],('TPEX','1002'):[(d,) for d in days[:-1]],('TPEX','1003'):[(d,) for d in days[2:]],('TPEX','1004'):[(d,) for d in days]},[]))
    monkeypatch.setattr(universe,'load_rosters',lambda *a:({'TPEX':{'1001':{},'1002':{},'1003':{'listing_day':days[2]}}},[]))
    t={'asof':DAY,'coverage':{'TPEX':{'valid':1,'total':4,'ratio':.25}},'diagnostic':[dict(v,缺口=('原始價格異常跳空待查' if c=='1004' else '個股歷史缺日或重複' if c!='1001' else '')) for c,v in u.items()],'status':'PARTIAL'}
    x=h.gaps(tmp_path,LATER,t);v=x['history_window']['markets']['TPEX'];assert (v['universe'],v['raw_complete'],v['technical_valid'],v['one_day_missing'],v['two_days_missing'],v['pre_listing_review'])==(4,2,1,1,1,1)
    assert v['technical_gap_to_95']==3 and v['raw_gap_to_95']==2
    assert x['day_queue'][0]['交易日']==DAY and x['day_queue'][0]['補一日可完成原價視窗']==1
    assert next(r for r in x['stock_gaps'] if r['股票代號']=='1004')['缺口類型']=='價格異常待權息核對'


def test_monthly_prioritizes_single_gap_not_many(tmp_path,monkeypatch):
    no_pair(monkeypatch);monkeypatch.setattr(h,'gaps',lambda *a:{'calendar_days':60,'stock_gaps':[{'市場':'TPEX','股票代號':'1001','缺日數':3,'缺日期':'2026-11-19、2026-11-20、'+DAY},{'市場':'TPEX','股票代號':'1002','缺日數':1,'缺日期':DAY}]})
    calls=[];monkeypatch.setattr(h.ar,'_get',lambda http,url,params,timeout:calls.append(params['code']) or {});monkeypatch.setattr(monthly,'compare',lambda *a:([],[]))
    x=monthly.collect(tmp_path,LATER,budget=1,http=object(),pause=0)
    assert calls==['1002'] and x['history_near_complete_requests']==1 and x['promoted_rows']==0
