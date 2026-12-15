from datetime import timedelta
import pytest
import godpick_h259r22_scope_governance as r
import godpick_h212_data_recovery as h
import godpick_h213_quality_gate as m
import godpick_h258_calendar as cal
from test_h212_data_recovery import seed, raw, DAY, LATER
from test_h190_market_archive import NOW
from test_h213_quality_gate import monthly_raw, seed as monthly_seed, OBS


def gap(code='5500',market='TPEX'):
    return {'calendar_days':60,'stock_gaps':[{'市場':market,'股票代號':code,'缺日期':DAY,'缺日數':1,'名冊狀態':'PRESENT_CURRENT_ROSTER'}], 'day_queue':[{'市場':market,'交易日':DAY,'缺檔數':1,'缺價代號':[code]}], 'coverage':{market:{'valid':824,'total':883,'ratio':824/883}},'archive_errors':[]}


def audit(code='5500'):
    return {'version':'H259-R21','market':'TPEX','day':DAY,'observed_at':LATER.isoformat(),'session_scope':'TPEX_ROUND_LOT_REPORT_EW','report_sha256':'a'*64,'rows':[{'code':code,'status':'DAILY_REPORT_ZERO_ACTIVITY','reported_shares':0,'reported_amount':0,'reported_trades':0}]}


def detail(code='5500'):
    return {'市場':'TPEX','股票代號':code,'交易日':DAY,'補證狀態':'OFFICIAL_ZERO_VOLUME','月報證據分類':'ZERO_DISPLAY_ALL_ACTIVITY_FIELDS','月報顯示量':0,'月報顯示金額':0,'月報顯示筆數':0}


def test_double_zero_not_universe_exclusion():
    g=gap();a=r.build(g,{'TPEX:'+DAY:{'daily_gap_audit':audit()}},{'TPEX:5500:2026-11':{'status':'EVIDENCE_ONLY','at':LATER.isoformat(),'detail':[detail()]}},LATER)
    x=a['markets']['TPEX'];assert x['gap_status_counts']=={'DUAL_REPORT_ZERO_ACTIVITY_ONLY':1};assert x['excluded_from_formal_universe']==0 and x['official_coverage_unchanged']==g['coverage']['TPEX'];assert a['formal_acceptance_changed'] is False


def test_scope_conflict_takes_precedence():
    d=detail();d['補證狀態']='CROSS_REPORT_CANDIDATE';assert r.classify(audit()['rows'][0],d)=='POSITIVE_OR_SCOPE_CONFLICT_REVIEW'
    d=detail();d['月報證據分類']='ZERO_DISPLAY_VOLUME_WITH_ACTIVITY';assert r.classify(audit()['rows'][0],d)=='DISPLAY_PRECISION_OR_SCOPE_REVIEW'


def test_unverified_zero_or_future_or_wrong_identity():
    a=audit();a['observed_at']=(LATER+timedelta(hours=1)).isoformat();d=detail('5501')
    x=r.build(gap(),{'TPEX:'+DAY:{'daily_gap_audit':a}},{'TPEX:5500:2026-11':{'at':LATER.isoformat(),'status':'EVIDENCE_ONLY','detail':[d]}},LATER)
    assert x['rows'][0]['status']=='NO_VALID_DATED_EVIDENCE'
    assert r.classify({'status':'DAILY_REPORT_ZERO_ACTIVITY'},detail())=='ONE_REPORT_ZERO_ACTIVITY_ONLY'


def test_previous_monthly_preserved_on_timeout(tmp_path,monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});monkeypatch.setattr(h,'gaps',lambda *a:gap())
    key='TPEX:5500:2026-11';old={'status':'EVIDENCE_ONLY','at':LATER.isoformat(),'requested_days':[DAY],'detail':[detail()]}
    h.ar._write(tmp_path/m.REL/'monthly_health.json',h.ar._seal({'version':m.VERSION,'asof':LATER.isoformat(),'attempts':{key:old}}))
    def fail(*a):raise TimeoutError('read timeout')
    monkeypatch.setattr(h.ar,'_get',fail)
    now=LATER+timedelta(days=8);x=m.collect(tmp_path,now,budget=2,http=object(),pause=0)
    assert x['requests']==2 and x['r22_timeout_requeues']==1 and len(x['tried'])==2
    saved=x['attempts'][key];assert saved['status']=='ERROR' and saved['r22_dated_evidence'][DAY]['at']==LATER.isoformat()
    review=r.build(gap(),{},x['attempts'],now)['rows'][0];assert review['monthly_status']=='OFFICIAL_ZERO_VOLUME' and review['latest_monthly_error']=='read timeout'


def test_timeout_retry_stays_in_budget(tmp_path,monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});monkeypatch.setattr(h,'gaps',lambda *a:gap())
    def fail(*a):raise TimeoutError('read timeout')
    monkeypatch.setattr(h.ar,'_get',fail);x=m.collect(tmp_path,LATER,budget=1,http=object(),pause=0);assert x['requests']==1 and x['r22_timeout_requeues']==0


def test_timeout_then_success(tmp_path,monkeypatch):
    monthly_seed(tmp_path);monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});monkeypatch.setattr(h,'gaps',lambda *a:gap('1700','TWSE'));calls=[]
    def get(*a):
        calls.append(1)
        if len(calls)==1:raise TimeoutError('timeout')
        return monthly_raw()
    monkeypatch.setattr(h.ar,'_get',get);x=m.collect(tmp_path,OBS,budget=2,http=object(),pause=0)
    assert x['requests']==2 and x['attempts']['TWSE:1700:2026-11']['status']=='EVIDENCE_ONLY';assert x['promoted_rows']==0


def test_daily_failure_retains_old_observation(tmp_path,monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False});monkeypatch.setattr(h,'gaps',lambda *a:gap());p=seed(tmp_path,'TPEX');old=(p/'daily/TPEX'/f'{DAY}.json.gz').read_bytes()
    h.ar._write(tmp_path/h.REL,h.ar._seal({'version':h.VERSION,'asof':LATER.isoformat(),'attempts':{'TPEX:'+DAY:{'status':'NO_NEW_VALID_ROWS','at':LATER.isoformat(),'r21_audit_attempted':True,'daily_gap_audit':audit()}}}))
    def fail(*a):raise TimeoutError('timeout')
    monkeypatch.setattr(h.ar,'_get',fail);x=h.repair(tmp_path,LATER+timedelta(days=8),budget=1,http=object(),pause=0);assert x['tried'][0]['r22_prior_audit_retained'];assert x['r22_scope_governance']['rows'][0]['daily_observed_at']==LATER.isoformat();assert (p/'daily/TPEX'/f'{DAY}.json.gz').read_bytes()==old

@pytest.mark.parametrize('errors,expected',[([],0),([{'reason':'timeout'}],2)])
def test_cli_reports_only_unresolved_retries(monkeypatch,errors,expected,capsys):
    import sys
    from tools import h213_quality as cli
    monkeypatch.setattr(sys,'argv',['h213_quality.py','collect'])
    monkeypatch.setattr(cli,'collect',lambda *a,**k:{'tried':[{'status':'ERROR'},{'status':'EVIDENCE_ONLY'}],'r22_unresolved_errors':errors})
    assert cli.main()==expected and 'r22_unresolved_errors' in capsys.readouterr().out
