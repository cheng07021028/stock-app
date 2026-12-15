from datetime import timedelta
import json
from pathlib import Path
import pytest
import godpick_h214_universe as h
import godpick_h259r25_roster_governance as r
import godpick_h212_data_recovery as d
import godpick_h213_quality_gate as m
import godpick_h258_calendar as cal
from test_h214_universe import html,NOW,D
from test_h212_data_recovery import DAY,LATER

class Response:
    status_code=200
    def __init__(self,raw):self.raw=raw
    def __enter__(self):return self
    def __exit__(self,*a):pass
    def iter_content(self,*a):yield self.raw
class Http:
    def __init__(self,fail=()):self.fail=fail;self.calls=[]
    def get(self,url,**kwargs):
        self.calls.append(url);market=next(k for k,v in h.URLS.items() if v==url)
        if market in self.fail:raise TimeoutError('timeout')
        raw=html(m='上市' if market=='TWSE' else '上櫃',code='1234' if market=='TWSE' else '5678').encode('cp950' if market=='TWSE' else 'utf-8')
        return Response(raw)
@pytest.fixture
def small(monkeypatch):
    for market in h.URLS:monkeypatch.setitem(h.ar.MIN_ROWS,market,1)

@pytest.mark.parametrize('enc',['utf-8','utf-8-sig','cp950'])
def test_encoding(small,enc):
    raw=html().encode(enc);assert r.decode_roster(raw,'TWSE',NOW)[1]['1234']['name']=='測試'

def test_wrong_market_rejected(small):
    with pytest.raises(ValueError):r.decode_roster(html(m='上櫃').encode(),'TWSE',NOW)

def test_collection_and_daily_cap(tmp_path,small):
    http=Http();a=r.collect(tmp_path,NOW,http);assert a['TWSE']['status']==a['TPEX']['status']=='SAVED';assert set(h.load_rosters(tmp_path,NOW)[0])=={'TWSE','TPEX'}
    before={p:p.read_bytes() for p in tmp_path.rglob('*.json.gz')};b=h.collect(tmp_path,NOW+timedelta(hours=1),http);assert sum(x['requests'] for x in b.values())==0 and len(http.calls)==2
    assert all(p.read_bytes()==v for p,v in before.items())

def test_failure_retains_prior_roster(tmp_path,small):
    r.collect(tmp_path,NOW,Http());a=r.collect(tmp_path,NOW+timedelta(days=1),Http(fail=['TWSE']));assert a['TWSE']['status']=='PENDING' and 'timeout' in a['TWSE']['reason'];assert 'TWSE' in h.load_rosters(tmp_path,NOW+timedelta(days=1))[0]

def test_future_receipt_blocks_retry(tmp_path,small):
    r.collect(tmp_path,NOW,Http());http=Http();a=r.collect(tmp_path,NOW-timedelta(minutes=1),http);assert a['TWSE']['status']=='ARCHIVE_REVIEW_REQUIRED' and not http.calls

def test_identity_review_and_short_history(tmp_path,small,monkeypatch):
    master=[{'code':'1234','market':'上市','name':'測試'},{'code':'2222','market':'上櫃','name':'轉換'},{'code':'3333','market':'上櫃','name':'待核'},{'code':'4444','market':'上市','name':'不同'}]
    (tmp_path/'stock_master_cache.json').write_text(json.dumps(master),encoding='utf-8')
    listing=D[20];rosters={'TWSE':{'1234':{'name':'測試','listing_day':listing},'2222':{'name':'轉換','listing_day':listing},'4444':{'name':'舊名','listing_day':listing}},'TPEX':{}}
    monkeypatch.setattr(h,'load_rosters',lambda *a:(rosters,[]))
    g={'expected_sessions':D,'stock_gaps':[{'市場':'TWSE','股票代號':'1234','缺日期':'、'.join(D[:20]),'缺日數':20,'有效日數':40}], 'coverage':{'TWSE':{'valid':1,'total':2,'ratio':.5},'TPEX':{'valid':0,'total':2,'ratio':0}}}
    s={'markets':{'TWSE':{'status':'DIAGNOSTIC_READY'},'TPEX':{'status':'DIAGNOSTIC_READY'}}};x=r.build(tmp_path,g,s,{},NOW)
    assert x['markets']['TWSE']['raw_short_history_review_codes']==['1234'];assert x['markets']['TPEX']['identity_counts']=={'OTHER_MARKET_IDENTITY_REVIEW':1,'ABSENT_BOTH_ROSTERS_EVENT_PENDING':1};assert x['markets']['TWSE']['official_coverage_unchanged']==g['coverage']['TWSE'];assert all(z['excluded_from_formal_universe']==0 for z in x['markets'].values());assert len(x['tpex_delist_manual_review'])==2
    g['stock_gaps'][0]['缺日期']='、'.join(D[:19]+[D[21]]);assert r.build(tmp_path,g,s,{},NOW)['markets']['TWSE']['raw_short_history_review_count']==0
    rosters.pop('TPEX');assert r.build(tmp_path,g,s,{},NOW)['markets']['TWSE']['raw_short_history_review_count']==0

def test_retry_front_with_many_queued(tmp_path,monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});g={'calendar_days':60,'stock_gaps':[{'市場':market,'股票代號':code,'缺日期':DAY,'缺日數':1} for market,codes in [('TPEX',['5500','5501','5502','5503','5504']),('TWSE',['1700','1701'])] for code in codes]};monkeypatch.setattr(d,'gaps',lambda *a:g);calls=[]
    def get(http,url,params,timeout):
        c=params.get('code',params.get('stockNo'));calls.append(c)
        if len(calls)==1:raise TimeoutError('timeout')
        return {}
    monkeypatch.setattr(m.ar,'_get',get);monkeypatch.setattr(m,'compare',lambda *a:([],[]));x=m.collect(tmp_path,LATER,budget=6,http=object(),pause=0);assert calls[:3]==['5500','1700','5500'];assert x['requests']==6 and x['r25_timeout_retry_attempted']==1 and not x['r22_unresolved_errors']
