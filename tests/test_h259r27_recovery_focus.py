from datetime import timedelta
import pytest
import godpick_h212_data_recovery as h
import godpick_h213_quality_gate as m
import godpick_h190_market_archive as ar
from test_h212_data_recovery import seed,raw,DAY,LATER,OBS


def queue(code='1700'):
    return {('TWSE',DAY):{'市場':'TWSE','交易日':DAY,'缺檔數':1,'缺價代號':[code]}}


def detail(**kw):
    return {'市場':'TWSE','股票代號':'1700','交易日':DAY,'補證狀態':'CROSS_REPORT_CANDIDATE','來源':m.URLS['TWSE'],'一致重疊日':3,'衝突日數':0,**kw}


def state(row=None,at=LATER,**kw):
    return {'TWSE:1700:2026-11':{'status':'EVIDENCE_ONLY','at':at.isoformat(),'detail':[row or detail()],**kw}}


@pytest.mark.parametrize('row',[
    detail(股票代號='1701'),detail(市場='TPEX'),detail(來源='wrong'),
    detail(一致重疊日=2),detail(衝突日數=1),detail(補證狀態='SCOPE_REVIEW'),
    detail(交易日='2026-11-01')])
def test_no_false_candidate(row):
    assert h.targeted_monthly_candidates(queue(),state(row),LATER)=={}


def test_exact_target_and_time():
    assert h.targeted_monthly_candidates(queue(),state(),LATER)=={('TWSE',DAY):{'1700':LATER}}
    assert h.targeted_monthly_candidates(queue('1701'),state(),LATER)=={}
    assert h.targeted_monthly_candidates(queue(),state(at=LATER+timedelta(hours=1)),LATER)=={}


def test_retained_evidence_keeps_original_time():
    st=state(status='ERROR',at=LATER,r22_dated_evidence={DAY:{'at':OBS.isoformat(),'detail':detail()}})
    assert h.targeted_monthly_candidates(queue(),st,LATER)=={('TWSE',DAY):{'1700':OBS}}


@pytest.mark.parametrize('kind,expected',[('fresh',1),('unrelated',0),('old',0),('retained_fresh',1)])
def test_cooldown_bypass_exact(tmp_path,monkeypatch,kind,expected):
    seed(tmp_path); key='TWSE:'+DAY; last=OBS+timedelta(minutes=5)
    ar._write(tmp_path/h.REL,ar._seal({'version':h.VERSION,'asof':last.isoformat(),'attempts':{key:{'status':'NO_NEW_VALID_ROWS','at':last.isoformat(),'r21_audit_attempted':True}}}))
    st=state(at=OBS if kind=='old' else LATER)
    if kind=='retained_fresh':st=state(status='ERROR',r22_dated_evidence={DAY:{'at':LATER.isoformat(),'detail':detail()}})
    ar._write(tmp_path/m.REL/'monthly_health.json',ar._seal({'version':m.VERSION,'asof':LATER.isoformat(),'attempts':st}))
    q=queue('1701' if kind=='unrelated' else '1700')
    monkeypatch.setattr(h,'gaps',lambda *a,**kw:{'day_queue':list(q.values()),'coverage':{},'archive_errors':[]})
    monkeypatch.setattr(ar,'_get',lambda *a,**kw:raw(n=701))
    r=h.repair(tmp_path,LATER,budget=1,http=object(),pause=0)
    assert r['requests']==expected
    assert r['r27_recovery_focus']['fresh_evidence_bypasses']==expected
    if expected:
        assert r['new_valid_rows']==1
        assert h.repair(tmp_path,LATER+timedelta(minutes=1),budget=1,http=object(),pause=0)['requests']==0


def test_other_market_review_no_exclusion():
    roster={'TPEX':{},'TWSE':{'1700':{'name':'測試','isin':'TW0001700000','listing_day':DAY}}}
    v=h.other_market_review(roster,'TPEX','1700','測試',['2026-11-01',DAY],LATER)
    assert v['days']==[DAY] and v['market']=='TWSE'
    assert h.other_market_review(roster,'TPEX','1700','不同',[DAY],LATER) is None
    assert h.other_market_review({'TWSE':roster['TWSE']},'TPEX','1700','測試',[DAY],LATER) is None
    assert h.other_market_review(roster,'TPEX','1700','測試',['2026-11-01'],LATER) is None
    roster['TPEX']['1700']={}
    assert h.other_market_review(roster,'TPEX','1700','測試',[DAY],LATER) is None


def test_monthly_prioritizes_same_market(tmp_path,monkeypatch):
    import godpick_h258_calendar as cal
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':False})
    g={'calendar_days':60,'stock_gaps':[{'市場':'TPEX','股票代號':'5500','缺日期':DAY,'缺日數':1,'r27_other_market_review':{'days':[DAY]}},{'市場':'TPEX','股票代號':'5501','缺日期':DAY,'缺日數':1}]}
    monkeypatch.setattr(h,'gaps',lambda *a:g)
    calls=[]
    def get(http,url,params,timeout):calls.append(params['code']);return {}
    monkeypatch.setattr(ar,'_get',get);monkeypatch.setattr(m,'compare',lambda *a:([],[]))
    r=m.collect(tmp_path,LATER,budget=2,http=object(),pause=0)
    assert r['requests']==2 and calls==['5501','5500'] # still eligible, just later
