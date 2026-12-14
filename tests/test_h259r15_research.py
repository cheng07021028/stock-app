from datetime import date, datetime, timedelta
from unittest.mock import Mock
from pathlib import Path
import copy
import pytest
import godpick_h259r15_shadow_baseline as model
from godpick_h259r12_research_audit import market_review
import godpick_h206_market_gap as h206
import godpick_h212_data_recovery as h212
from test_h212_data_recovery import seed, raw, DAY, LATER
NOW=datetime.fromisoformat('2026-12-14T20:14:20+08:00')

def test_same_day_partial_reports_specific_coverage(monkeypatch,tmp_path):
    b={'day':'2026-12-14','status':'PARTIAL_OR_STALE','coverage':{'TWSE':{'雙日覆蓋率%':99.08},'TPEX':{'雙日覆蓋率%':93.32}},'errors':[]}
    monkeypatch.setattr(h206,'load',lambda *a:b)
    x=market_review(tmp_path,now=NOW,latest=b['day'])
    assert x['status']=='STALE_OR_PENDING' and x['snapshot_day']==x['expected_day'] and 'TPEX_COVERAGE_BELOW_95' in x['reasons']
    assert x['coverage']==b['coverage'] and 'SNAPSHOT_DAY_MISMATCH' not in x['reasons']

@pytest.mark.parametrize('value',[None,True,float('nan'),101,-1,'95'])
def test_malformed_coverage_never_passes(monkeypatch,tmp_path,value):
    monkeypatch.setattr(h206,'load',lambda *a:{'day':'2026-12-14','status':'MARKET_READY','coverage':{'TWSE':{'雙日覆蓋率%':99},'TPEX':{'雙日覆蓋率%':value}}})
    assert market_review(tmp_path,now=NOW,latest='2026-12-14')['status']=='COVERAGE_PENDING'

def test_missing_symbol_detail_and_original_denominator():
    master={str(i):{'市場':'TPEX','股票名稱':str(i),'產業':'X'} for i in range(1000,1004)}
    _,v=h206.leaders(master,{'1000':(100,30_000_000),'1001':(100,30_000_000)},{'1000':(100,30_000_000),'1002':(100,30_000_000)},'TPEX','2026-12-14','2026-12-11')
    assert v['雙日覆蓋率%']==25 and v['缺雙日行情']==3
    assert v['缺價代號']=={'當日缺價':['1002','1003'],'前日缺價':['1001','1003'],'雙日皆缺':['1003']}

def test_h212_revisits_existing_latest_chain(monkeypatch,tmp_path):
    import godpick_h258_calendar as cal
    ar=h212.ar; p=seed(tmp_path,'TPEX'); n=ar.MIN_ROWS['TPEX']; old=raw(market='TPEX',n=n+1)
    assert ar.save_supplement(p,'TPEX',DAY,old,LATER.isoformat())==1
    base=(p/'daily'/'TPEX'/(DAY+'.json.gz')).read_bytes(); initial=ar.supplemental_path(p,'TPEX',DAY).read_bytes()
    q=[{'市場':'TPEX','交易日':DAY,'缺檔數':1}]
    monkeypatch.setattr(h212,'gaps',lambda *a,**kw:{'day_queue':q,'coverage':{},'archive_errors':[]})
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(h206,'build',lambda *a:{'day':DAY,'previous_day':'2026-11-23','coverage':{'TPEX':{'雙日覆蓋率%':93,'缺價代號':{'當日缺價':['1999'],'前日缺價':[]}}}})
    mock=Mock(return_value=raw(market='TPEX',n=n+2));monkeypatch.setattr(ar,'_get',mock)
    later=LATER+timedelta(days=2); r=h212.repair(tmp_path,later,budget=1,http=object(),pause=0)
    assert r['new_valid_rows']==1 and r['requests']==1 and r['h206_priority_days'][0]['priority']=='H206_LATEST_PAIR'
    assert (p/'daily'/'TPEX'/(DAY+'.json.gz')).read_bytes()==base
    assert ar.supplemental_path(p,'TPEX',DAY).read_bytes()==initial
    r=h212.repair(tmp_path,later+timedelta(hours=1),budget=1,http=object(),pause=0)
    assert r['requests']==0 and mock.call_count==1

def groups(n=40, late=False):
    out={}; start=date(2026,8,1)
    for i in range(n):
        d=start+timedelta(days=i*2); t=d+timedelta(days=1); o=(date(2026,12,13) if late else t)
        for j in range(2):out[('TWSE',str(1000+j),d.isoformat())]={(d.isoformat(),t.isoformat(),o.isoformat()+'T20:00:00+08:00',1.0)}
    return out

def test_shadow_small_sample_frozen():
    g=groups(5); x=model.evaluate(g,now=NOW);assert x['valid_samples']==10 and x['publication_days']==5 and x['state']=='WAIT_TRAINING_EVIDENCE' and x['positive_probability'] is None

def test_shadow_chronological_validation_and_no_future_data():
    g=groups(); a=copy.deepcopy(g); x=model.evaluate(g,now=NOW)
    assert g==a and x['state']=='SHADOW_BEATS_BASELINE' and x['walk_forward_days']==20 and x['walk_forward_brier']<.25 and not x['trade_authority_changed']
    y=model.evaluate(groups(late=True),now=NOW)
    assert y['walk_forward_days']==0 and y['state']=='WAIT_WALK_FORWARD_EVIDENCE'

def test_shadow_duplicates_conflict_and_future_timestamp():
    g=groups(1);key=next(iter(g));p,t,o,r=next(iter(g[key]));g[key].add((p,t,o,-1.0))
    other=next(k for k in g if k!=key);g[other]={(p,t,'2027-01-01T20:00:00+08:00',1.0)}
    x=model.evaluate(g,now=NOW);assert x['valid_samples']==0 and x['conflicts']==1 and x['invalid_observation']==1
