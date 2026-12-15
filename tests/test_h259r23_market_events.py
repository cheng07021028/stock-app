from datetime import timedelta
import json
import pytest
import godpick_h259r23_market_events as r
import godpick_h212_data_recovery as h
import godpick_h258_calendar as cal
from test_h259r22_scope_governance import gap
from test_h212_data_recovery import DAY,LATER,seed

HALT='編號,證券代號,證券名稱,暫停交易日期,暫停交易時間,恢復交易日期,恢復交易時間\n1,5500,測試公司,115/11/01,09:00,115/11/30,13:30\n'
DELIST='終止上市日期,公司名稱,上市編號\n115/11/01,測試公司,5500\n'
EMPTY=HALT.splitlines()[0]+'\n'
class Response:
    status_code=200
    def __init__(self,text):self.text=text
    def __enter__(self):return self
    def __exit__(self,*a):return False
    def iter_content(self,n):yield self.text.encode('utf-8-sig')
class Http:
    def __init__(self,fail=(),empty=()):self.calls=[];self.fail=fail;self.empty=empty
    def get(self,url,**kw):
        self.calls.append(url);assert kw['allow_redirects'] is False and kw['stream'] is True
        if url in self.fail:raise TimeoutError('timeout')
        if url in self.empty:return Response(EMPTY)
        return Response(DELIST if url==r.SOURCES['TWSE_DELIST'][2] else HALT)

def scope(m='TPEX',d=DAY):
    return {'rows':[{'market':m,'code':'5500','day':d,'status':'DUAL_REPORT_ZERO_ACTIVITY_ONLY'}], 'markets':{m:{'official_coverage_unchanged':{'valid':824,'total':883,'ratio':824/883},'original_universe':883,'technical_research_valid':824}}}

@pytest.mark.parametrize('source',['TWSE_HALT','TPEX_HALT'])
def test_halt_schema(source):
    x=r.parse_csv(HALT,source)[0];assert x['start_day']=='2026-11-01' and x['end_day']=='2026-11-30' and x['code']=='5500'

def test_delist_schema():assert r.parse_csv(DELIST,'TWSE_DELIST')[0]['kind']=='DELIST'

@pytest.mark.parametrize('raw',['<html>error</html>','code,date\n5500,115/11/01','',HALT.replace('115/11/30','115/10/31'),HALT.replace('115/11/01','bad-date'),HALT+'1,5500\n'])
def test_bad_payload_fail_closed(raw):
    with pytest.raises(ValueError):r.parse_csv(raw,'TPEX_HALT')

def test_bounded_daily_collection(tmp_path):
    http=Http();x=r.collect(tmp_path,LATER,http);assert x['requests']==3
    assert r.collect(tmp_path,LATER,http)['requests']==0 and len(http.calls)==3
    assert r.collect(tmp_path,LATER+timedelta(days=1),http)['requests']==3

def test_error_does_not_replace_prior_notice(tmp_path):
    r.collect(tmp_path,LATER,Http());x=r.collect(tmp_path,LATER+timedelta(days=1),Http(fail=[r.SOURCES['TPEX_HALT'][2]]));assert x['sources']['TPEX_HALT']['status']=='SOURCE_OR_SCHEMA_PENDING'
    ev,health=r.load(tmp_path,LATER+timedelta(days=1));assert ev['TPEX','5500'] and health['TPEX_HALT']['older_evidence_retained']

def test_future_snapshot_not_used(tmp_path):
    r.collect(tmp_path,LATER+timedelta(days=1),Http());ev,_=r.load(tmp_path,LATER);assert not ev

def test_event_link_not_universe_change(tmp_path):
    r.collect(tmp_path,LATER,Http());s=scope();x=r.build(tmp_path,gap(),s,LATER);m=x['markets']['TPEX'];assert m['official_coverage_unchanged']==s['markets']['TPEX']['official_coverage_unchanged'] and m['excluded_from_formal_universe']==0
    assert x['linked_and_roster_rows'][0]['matches'][0]['match_kind']=='HALT_NOTICE_INTERIOR_DAY_REVIEW';assert not x['formal_acceptance_changed']

def test_zero_or_empty_is_not_suspension(tmp_path):
    r.collect(tmp_path,LATER,Http(empty=[r.SOURCES['TPEX_HALT'][2]]));x=r.build(tmp_path,gap(),scope(),LATER);assert x['markets']['TPEX']['event_review_counts']=={'DUAL_REPORT_ZERO_NOT_HALT_PROOF':1};assert not x['linked_and_roster_rows'];assert x['sources']['TPEX_HALT']['coverage'].startswith('UNKNOWN')

def test_unknown_resume_not_open_ended_halt(tmp_path):
    class Open(Http):
        def get(self,url,**kw):return Response(DELIST if url==r.SOURCES['TWSE_DELIST'][2] else HALT.replace('115/11/30,13:30','--,--'))
    r.collect(tmp_path,LATER,Open());x=r.build(tmp_path,gap(),scope(),LATER);assert not x['linked_and_roster_rows']

def test_market_mismatch_and_delist_review(tmp_path):
    r.collect(tmp_path,LATER,Http(empty=[r.SOURCES['TPEX_HALT'][2]]));assert not r.build(tmp_path,gap(),scope(),LATER)['linked_and_roster_rows']
    x=r.build(tmp_path,gap(market='TWSE'),scope('TWSE'),LATER);assert any(e['kind']=='DELIST' for e in x['linked_and_roster_rows'][0]['matches'])

def test_no_sources_still_keeps_coverage(tmp_path):
    x=r.build(tmp_path,gap(),scope(),LATER);assert x['sources']['TPEX_DELIST']['latest_status']=='MANUAL_OFFICIAL_QUERY_PENDING';assert x['markets']['TPEX']['original_universe']==883

def test_repair_integration(tmp_path,monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});monkeypatch.setattr(h,'gaps',lambda *a:gap());seed(tmp_path,'TPEX')
    r.collect(tmp_path,LATER,Http())
    def fail(*a):raise TimeoutError('timeout')
    monkeypatch.setattr(h.ar,'_get',fail);x=h.repair(tmp_path,LATER,budget=1,http=object(),pause=0)
    assert x['r23_event_governance']['version']=='H259-R23';assert x['r23_event_governance']['markets']['TPEX']['excluded_from_formal_universe']==0;assert h.ar._read(tmp_path/h.REL)['r23_event_governance']==x['r23_event_governance']

def test_workflow_keeps_original_quality_gate():
    from pathlib import Path
    p=Path(__file__).resolve().parents[1]/'.github/workflows/h190_market_archive.yml';s=p.read_text();assert s.index('python godpick_h259r23_market_events.py')<s.index('python tools/h212_data_recovery.py repair --budget 8');assert 'git add -f -- data/h212/r23_events/' in s and 'python tools/h190_market_archive.py check-session' in s
