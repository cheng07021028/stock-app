from datetime import date,timedelta
from pathlib import Path
import json
import pytest
import godpick_h259r23_market_events as events
import godpick_h259r24_session_review as r
import godpick_h190_market_archive as ar
import godpick_h194_performance as perf
from test_h259r23_market_events import HALT, Http
from test_h212_data_recovery import LATER

SPLIT='資料日期,編號,證券代號,證券名稱,暫停交易日期,暫停交易時間,恢復交易日期,恢復交易時間\n115,1,5500,測試公司,1151101,080000,,\n115,2,5500,測試公司,,,1151130,080000\n'

def test_split_and_reverse_rows():
    a=events.parse_csv(SPLIT,'TPEX_HALT');assert len(a)==1 and a[0]['start_day']=='2026-11-01' and a[0]['end_day']=='2026-11-30'
    x=SPLIT.splitlines();assert events.parse_csv('\n'.join([x[0],x[2],x[1]]),'TPEX_HALT')==a

@pytest.mark.parametrize('raw',[SPLIT.splitlines()[0]+'\n'+SPLIT.splitlines()[2],SPLIT.replace('1151130','1151030'),SPLIT.replace('1151130,080000','1151101,080000'),SPLIT.replace('1151130,080000','1151130,250000'),SPLIT.replace('115,2,5500,測試公司','115,2,5500,不同公司')])
def test_split_invalid(raw):
    with pytest.raises(ValueError):events.parse_csv(raw,'TPEX_HALT')

def test_prior_failed_snapshot_reused_without_write(tmp_path):
    import hashlib
    k='TPEX_HALT';m,kind,url=events.SOURCES[k];obs=perf.stamp(LATER);p=tmp_path/events.REL/k/(obs.date().isoformat()+'.json.gz')
    v={'version':events.VERSION,'source_key':k,'source_url':url,'market':m,'kind':kind,'attempt_day':obs.date().isoformat(),'observed_at':obs.isoformat(),'status':'SOURCE_OR_SCHEMA_PENDING','reason':'date missing or unrecognized','raw':SPLIT,'raw_sha256':hashlib.sha256(SPLIT.encode()).hexdigest(),'rows':[]}
    perf.immutable(p,v);before=p.read_bytes();e,h=events.load(tmp_path,obs);assert e[m,'5500'][0]['end_day']=='2026-11-30';assert h[k]['r24_reparsed_original'] and p.read_bytes()==before
    e,h=events.load(tmp_path,obs-timedelta(seconds=1));assert not e

def fixture():
    now=perf.stamp('2026-12-15T08:00:00+08:00');sessions=[(date(2026,12,14)-timedelta(days=i)).isoformat() for i in range(59,-1,-1)]
    m='TWSE';d=sessions[4];stock={'市場':m,'股票代號':'5500','股票名稱':'測試公司','缺日數':1,'缺日期':d,'名冊狀態':'ROSTER_UNAVAILABLE'}
    gap={'expected_sessions':sessions,'market_missing':[],'stock_gaps':[stock],'coverage':{m:{'valid':8,'total':10,'ratio':.8}},'history_window':{'markets':{m:{'universe':10,'raw_complete':9,'raw_missing':1,'missing_stock_days':1,'technical_valid':8}}}}
    scope={'rows':[{'market':m,'code':'5500','day':d,'status':'NO_VALID_DATED_EVIDENCE'}]}
    ev={'linked_and_roster_rows':[{'market':m,'code':'5500','day':d,'matches':[{'market':m,'code':'5500','name':'測試公司','kind':'HALT','start_day':sessions[3],'end_day':sessions[5],'observed_at':now.isoformat(),'raw_sha256':'a'*64}]}]}
    return gap,scope,ev,now

def test_fixed_window_and_link():
    g,s,e,n=fixture();x=r.build(g,s,e,n);m=x['markets']['TWSE'];assert m['raw_complete_by_fixed_window']=={'20':10,'40':10,'60':9};assert m['gap_review_counts']=={'HALT_INTERIOR_REVIEW':1};assert m['official_coverage_unchanged']==g['coverage']['TWSE'];assert m['excluded_from_formal_universe']==0;assert x['stock_reviews'][0]['raw_contiguous_tail_sessions']==55;assert not x['research_signals_generated']

@pytest.mark.parametrize('change,expected',[('name','EVENT_IDENTITY_OR_DATE_PENDING'),('future','EVENT_IDENTITY_OR_DATE_PENDING'),('boundary','HALT_BOUNDARY_REVIEW'),('conflict','PRICE_OR_SCOPE_CONFLICT_REVIEW')])
def test_no_unsafe_event_inference(change,expected):
    g,s,e,n=fixture();a=e['linked_and_roster_rows'][0]['matches'][0]
    if change=='name':a['name']='不同公司'
    if change=='future':a['observed_at']=(n+timedelta(days=1)).isoformat()
    if change=='boundary':a['start_day']=s['rows'][0]['day']
    if change=='conflict':s['rows'][0]['status']='POSITIVE_OR_SCOPE_CONFLICT_REVIEW'
    assert r.build(g,s,e,n)['markets']['TWSE']['gap_review_counts']=={expected:1}

@pytest.mark.parametrize('change',['calendar','missing_market','count_mismatch','duplicate','scope_missing'])
def test_fail_closed(change):
    g,s,e,n=fixture()
    if change=='calendar':g['expected_sessions'].pop()
    if change=='missing_market':g['market_missing']=[{'市場':'TWSE','交易日':g['expected_sessions'][0]}]
    if change=='count_mismatch':g['history_window']['markets']['TWSE']['missing_stock_days']=2
    if change=='duplicate':g['stock_gaps']*=2
    if change=='scope_missing':s['rows']=[]
    x=r.build(g,s,e,n)
    if change=='calendar':assert x['status']=='CALENDAR_PENDING'
    else:assert x['markets']['TWSE']['status']=='MARKET_SESSION_OR_EVIDENCE_PENDING'
