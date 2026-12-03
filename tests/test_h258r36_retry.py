from datetime import timedelta
import pytest
import godpick_h258r34_retry as retry
import godpick_h258r27_evidence as esb
import test_h250r7_tracking as t
import test_h258r34_retry as old

@pytest.mark.parametrize('source,status',[('daily','NO_TARGET_QUOTES_CONFIRMED'),('monthly','NOT_LISTED_IN_REPORT'),('monthly','MONTHLY_POSITIVE_SCOPE_REVIEW'),('monthly','MONTHLY_FIELDS_UNPROVEN')])
def test_manual_bounded_negative_recheck(source,status):
    n=t.NOW
    assert not retry.eligible(source,status,n-timedelta(minutes=59),n,manual=True)
    assert retry.eligible(source,status,n-timedelta(hours=1),n,manual=True)
    assert not retry.eligible(source,status,n-timedelta(hours=1),n)

@pytest.mark.parametrize('source,status',[('daily','HTTP_429'),('monthly','HTTP_403'),('daily','ARCHIVE_CONFLICT'),('adjusted','OFFICIAL_RAW_MISMATCH')])
def test_protection_unchanged(source,status):
    assert retry.wait_seconds(source,status,manual=True)==retry.wait_seconds(source,status)

def test_form_discovery_attributes():
    class HTTP:
        def get(self,*a,**kw):
            return type('Response',(),{'status_code':200,'text':'<form id="tables-form" action="#" data-url="/www/zh-tw/esb/trading/example"><input name="code"><input name="date"></form>'})()
    assert esb.discover_esb_endpoint(HTTP())=='https://www.tpex.org.tw/www/zh-tw/esb/trading/example'

@pytest.mark.parametrize('attr',['https://evil.example/www/zh-tw/esb/foo','/www/zh-tw/esb/other'])
def test_form_unsafe_or_conflicting(attr):
    class HTTP:
        def get(self,*a,**kw):
            return type('Response',(),{'status_code':200,'text':f'<form id="tables-form" action="/www/zh-tw/esb/foo" data-url="{attr}"><input name="code"><input name="date"></form>'})()
    with pytest.raises(ValueError):esb.discover_esb_endpoint(HTTP())

def test_override_separate_scope(tmp_path):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};d=t.DAYS[0]
    h=old.HTTP();reviews,s=esb.collect_esb([dict(market='TPEX',code='7853',day=d)],a,tmp_path,http=h,manual=True,endpoint_override='https://www.tpex.org.tw/www/zh-tw/esb/trading/example')
    assert s['esb_requests']==s['esb_verified_targets']==1 and s['esb_discovery_requests']==0
    assert s['esb_endpoint_override_used'] and ('TPEX','7853') not in a.bars
    assert len(h.calls)==1

def test_esb_discovery_retry_interval():
    n=t.NOW
    assert not retry.eligible('esb','ESB_FORM_ACTION_UNPROVEN',n-timedelta(minutes=29),n,manual=True)
    assert retry.eligible('esb','ESB_FORM_ACTION_UNPROVEN',n-timedelta(minutes=30),n,manual=True)

def test_recover_old_negative_reaches_source(tmp_path,monkeypatch):
    from tools import h250r10_gap_repair as gap
    a=t.archive(missing=t.DAYS[5]);d=t.DAYS[5];k=('TWSE',d,'2330');now=a.cal.now
    prior={k:{'daily_status':'NO_TARGET_QUOTES_CONFIRMED','daily_observed_at':(now-timedelta(hours=2)).isoformat()}}
    calls=[]
    def get(*args):calls.append(args);raise RuntimeError('HTTP 503')
    monkeypatch.setattr(gap.ar,'_get',get)
    result=gap.recover([dict(market=k[0],day=d,code=k[2])],tmp_path,apply=True,durable=True,archive=a,now=now,prior_reviews=prior,manual=True,pause=0)
    assert result['requests']==len(calls)==1
    assert result['targets'][0]['source_reason']=='HTTP_503'
    assert d not in a.bars.get(('TWSE','2330'),{})

def test_monthly_old_negative_reaches_source(monkeypatch):
    from tools import h250r10_gap_repair as gap
    a=t.archive(missing=t.DAYS[5]);d=t.DAYS[5];k=('TWSE',d,'2330');now=a.cal.now
    prior={k:{'monthly_status':'NOT_LISTED_IN_REPORT','monthly_observed_at':(now-timedelta(hours=2)).isoformat()}}
    calls=[]
    def get(*args):calls.append(args);raise RuntimeError('HTTP 503')
    monkeypatch.setattr(gap.ar,'_get',get)
    result=gap.monthly_review([dict(market=k[0],day=d,code=k[2])],a,now=now,prior_reviews=prior,manual=True)
    assert result['requests']==len(calls)==1 and result['reviews'][0]['monthly_status']=='HTTP_503'
