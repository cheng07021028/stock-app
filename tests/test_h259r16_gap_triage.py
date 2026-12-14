from datetime import datetime
import json
import godpick_h259r16_gap_triage as g
import godpick_h213_quality_gate as h
import godpick_h212_data_recovery as r
import godpick_h258_calendar as cal
import godpick_h206_market_gap as market
import godpick_h214_universe as roster
from test_h213_quality_gate import monthly_raw,OBS,DAY


def snapshot():
    return {'day':DAY,'previous_day':'2026-11-20','coverage':{'TPEX':{'主檔一般股':10,'雙日有價':7,'缺價代號':{'前日缺價':['1700','1701'],'當日缺價':['1700','1702']}}}}


def test_single_day_first_and_no_denominator_change():
    s=snapshot(); original=json.dumps(s); p=g.pair_targets(s)
    assert p['TPEX','1700','2026-11']['priority']==2
    assert p['TPEX','1702','2026-11']['priority']==1
    assert len(p)==3 and json.dumps(s)==original
    s['coverage']['TPEX']['雙日有價']=8;assert g.pair_targets(s)=={}


def test_cross_month():
    s=snapshot();s.update(day='2026-12-01',previous_day='2026-11-30');p=g.pair_targets(s)
    assert p['TPEX','1700','2026-12']['priority']==2 and p['TPEX','1700','2026-11']['priority']==2


def test_roster_absence_is_not_exclusion(tmp_path,monkeypatch):
    monkeypatch.setattr(roster,'load_rosters',lambda *a:({'TPEX':{'1701':{'listing_day':'2020-01-01'}}},[]))
    v=g.audit(tmp_path,snapshot(),OBS)
    assert v['markets']['TPEX']=={'universe':10,'paired':7,'minimum':10,'additional_pairs_needed':3,'single_day_gaps':2,'both_day_gaps':1,'roster_absent':2}
    assert len(v['rows'])==4 and any(x['名冊狀態']=='ABSENT_CURRENT_ROSTER_NOT_DELIST_PROOF' for x in v['rows'])
    assert not (tmp_path/'data').exists()


def test_monthly_priority_uses_existing_budget(tmp_path,monkeypatch):
    monkeypatch.setattr(r,'gaps',lambda *a:{'stock_gaps':[{'市場':'TPEX','股票代號':'1999','缺日期':'2026-11-01、2026-11-02、2026-11-03'}]})
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(market,'build',lambda *a:snapshot())
    calls=[]
    def get(http,url,params,timeout):calls.append(params['code']);return {}
    monkeypatch.setattr(h.ar,'_get',get);monkeypatch.setattr(h,'compare',lambda *a:([],[]))
    v=h.collect(tmp_path,OBS,budget=1,http=object(),pause=0)
    assert calls==['1701'] and v['requests']==1 and v['h206_priority_requests']==1 and v['promoted_rows']==0


def test_new_target_day_bypasses_only_successful_old_monthly_cooldown(tmp_path,monkeypatch):
    from datetime import timedelta
    import godpick_h190_market_archive as ar
    old=OBS-timedelta(days=2)
    path=tmp_path/h.REL/'monthly_health.json'
    ar._write(path,ar._seal({'version':h.VERSION,'asof':old.isoformat(),'attempts':{'TPEX:1702:2026-11':{'at':old.isoformat(),'status':'EVIDENCE_ONLY','detail':[]},'TPEX:1701:2026-11':{'at':old.isoformat(),'status':'EVIDENCE_ONLY','detail':[]}}}))
    monkeypatch.setattr(r,'gaps',lambda *a:{'stock_gaps':[]})
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(market,'build',lambda *a:snapshot())
    calls=[]
    def get(http,url,params,timeout):calls.append(params['code']);return {}
    monkeypatch.setattr(h.ar,'_get',get);monkeypatch.setattr(h,'compare',lambda *a:([],[]))
    v=h.collect(tmp_path,OBS,budget=1,http=object(),pause=0)
    assert calls==['1702'] and v['requests']==1
    h.collect(tmp_path,OBS,budget=1,http=object(),pause=0)
    assert calls.count('1702')==1


def test_no_date_evidence_is_not_valid_quote(tmp_path,monkeypatch):
    from datetime import timedelta
    import godpick_h190_market_archive as ar
    monkeypatch.setattr(roster,'load_rosters',lambda *a:({},[]))
    path=tmp_path/h.REL/'monthly_health.json'
    ar._write(path,ar._seal({'version':h.VERSION,'asof':OBS.isoformat(),'attempts':{'TPEX:1702:2026-11':{'at':OBS.isoformat(),'status':'EVIDENCE_ONLY','detail':[{'市場':'TPEX','股票代號':'1702','交易日':DAY,'補證狀態':'OFFICIAL_ZERO_VOLUME'}]}}}))
    v=g.audit(tmp_path,snapshot(),OBS)
    row=next(x for x in v['rows'] if x['股票代號']=='1702')
    assert row['H213狀態']=='OFFICIAL_ZERO_VOLUME' and v['markets']['TPEX']['paired']==7
    assert not (tmp_path/'data/h190').exists()


def test_workflow_evidence_before_repair():
    from pathlib import Path
    s=(Path(__file__).resolve().parents[1]/'.github/workflows/h190_market_archive.yml').read_text()
    assert s.index('id: monthly')<s.index('id: repair')
    assert 'collect --budget 6' in s and 'repair --budget 8' in s
