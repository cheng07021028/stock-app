from datetime import timedelta
from unittest.mock import patch
import json
import pytest
import godpick_h258r34_retry as retry
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h258r27_evidence as esb
from tools import h250r10_gap_repair as gap
import test_h250r7_tracking as t
import test_h258r27_evidence as f

@pytest.mark.parametrize('source,status',[('daily','SOURCE_UNAVAILABLE'),('monthly','HTTP_503'),('adjusted','PROVIDER_ERROR'),('esb','ESB_SOURCE_PENDING'),('esb','ESB_HTTP_503')])
def test_manual_transient_recheck_only_after_half_hour(source,status):
    n=t.NOW
    assert not retry.eligible(source,status,n-timedelta(minutes=29),n,manual=True)
    assert retry.eligible(source,status,n-timedelta(minutes=30),n,manual=True)
    assert not retry.eligible(source,status,n-timedelta(minutes=30),n)

@pytest.mark.parametrize('source,status',[('daily','NO_TARGET_QUOTES_CONFIRMED'),('monthly','MONTHLY_FIELDS_UNPROVEN'),('esb','ESB_HTTP_429'),('adjusted','OFFICIAL_RAW_MISMATCH'),('daily','HTTP_403')])
def test_evidence_and_rate_limit_cooldown_unchanged(source,status):
    assert not retry.eligible(source,status,t.NOW-timedelta(minutes=31),t.NOW,manual=True)
    if status in ('NO_TARGET_QUOTES_CONFIRMED','MONTHLY_FIELDS_UNPROVEN'):
        assert retry.wait_seconds(source,status,manual=True)==3600
    else:
        assert retry.wait_seconds(source,status,manual=True)==retry.wait_seconds(source,status)

def test_deferred_not_a_real_observation():
    assert retry.eligible('daily','BUDGET_DEFERRED',t.NOW,t.NOW,manual=True)

def test_daily_manual_rechecks_transport_failure_but_not_negative_quote(tmp_path):
    a=t.archive(missing=t.DAYS[5]);d=t.DAYS[5];item=dict(market='TWSE',code='2330',day=d)
    prior={('TWSE',d,'2330'):{'daily_status':'SOURCE_UNAVAILABLE','daily_observed_at':(a.cal.now-timedelta(hours=1)).isoformat()}}
    with patch.object(gap.ar,'_get',side_effect=RuntimeError('HTTP 503')) as fget:
        res=gap.recover([item],tmp_path,apply=True,durable=True,archive=a,now=a.cal.now,prior_reviews=prior,manual=True,pause=0)
        assert res['requests']==fget.call_count==1
        prior['TWSE',d,'2330']['daily_status']='NO_TARGET_QUOTES_CONFIRMED'
        prior['TWSE',d,'2330']['daily_observed_at']=(a.cal.now-timedelta(minutes=59)).isoformat()
        res=gap.recover([item],tmp_path,apply=True,durable=True,archive=a,now=a.cal.now,prior_reviews=prior,manual=True,pause=0)
        assert res['requests']==0 and res['targets'][0]['status']=='COOLDOWN'
        assert res['targets'][0]['next_retry_epoch']>a.cal.now.timestamp()

def test_monthly_manual_retries_transient_not_schema():
    a=t.archive(missing=t.DAYS[5]);d=t.DAYS[5];item=dict(market='TWSE',code='2330',day=d)
    prior={('TWSE',d,'2330'):{'monthly_status':'HTTP_503','monthly_observed_at':(a.cal.now-timedelta(hours=1)).isoformat()}}
    with patch.object(gap.ar,'_get',side_effect=RuntimeError('HTTP 503')) as fget:
        res=gap.monthly_review([item],a,now=a.cal.now,prior_reviews=prior,manual=True)
        assert res['requests']==fget.call_count==1
        prior['TWSE',d,'2330']['monthly_status']='MONTHLY_FIELDS_UNPROVEN'
        prior['TWSE',d,'2330']['monthly_observed_at']=(a.cal.now-timedelta(minutes=59)).isoformat()
        res=gap.monthly_review([item],a,now=a.cal.now,prior_reviews=prior,manual=True)
        assert res['requests']==0 and res['cooldown_groups']==1 and res['next_retry_epoch']>a.cal.now.timestamp()

class HTTP:
    def __init__(self,action='esb/trading/example',raw=None):self.action=action;self.calls=[];self.raw=raw or f.esb_raw()
    def get(self,url,**kw):
        self.calls.append((url,kw));assert not kw.get('allow_redirects',True)
        if url==esb.ESB_URL:
            return type('Response',(),{'status_code':200,'text':f'<form id="tables-form" action="{self.action}"><input name="code"><input name="date"></form>'})()
        return type('Response',(),{'status_code':200,'json':lambda _:self.raw})()

def test_manual_esb_official_form_route_and_proof(tmp_path):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};d=t.DAYS[0];item=dict(market='TPEX',code='7853',day=d)
    h=HTTP();prior={('TPEX',d,'7853'):{'esb_status':'ESB_SOURCE_PENDING','esb_observed_at':(a.cal.now-timedelta(hours=1)).isoformat()}}
    reviews,s=esb.collect_esb([item],a,tmp_path,prior=prior,http=h,manual=True)
    assert s['esb_discovery_requests']==s['esb_requests']==s['esb_verified_targets']==1
    assert h.calls[1][0]=='https://www.tpex.org.tw/www/zh-tw/esb/trading/example'
    p=next(tmp_path.glob('data/h190/esb_r27/*/*/*.gz'))
    assert esb.verify_receipt(p,a.cal.now)['data_source_url']==h.calls[1][0]
    assert reviews['TPEX',d,'7853']['esb_last']==42 and ('TPEX','7853') not in a.bars
    _,s=esb.collect_esb([item],a,tmp_path,prior=prior,http=h,manual=True)
    assert s['esb_requests']==s['esb_discovery_requests']==0 and s['esb_cached_groups']==1

@pytest.mark.parametrize('action',['https://evil.example/www/zh-tw/esb/foo','//evil.example/x','/www/zh-tw/esb/../foo','https://www.tpex.org.tw/www/zh-tw/esb/foo?x=1'])
def test_untrusted_form_rejected_before_data_request(tmp_path,action):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};d=t.DAYS[0];item=dict(market='TPEX',code='7853',day=d)
    h=HTTP(action);reviews,s=esb.collect_esb([item],a,tmp_path,http=h,manual=True)
    assert len(h.calls)==1 and s['esb_requests']==0 and s['esb_discovery_error']=='ESB_FORM_ACTION_UNPROVEN'
    assert not list(tmp_path.rglob('*.gz'))

def test_missing_esb_target_records_real_negative_observation(tmp_path):
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')};d=t.DAYS[1];item=dict(market='TPEX',code='7853',day=d)
    h=HTTP();reviews,s=esb.collect_esb([item],a,tmp_path,http=h,manual=True)
    assert reviews['TPEX',d,'7853']['esb_status']=='ESB_NO_TARGET_LAST_TRADE'
    _,s=esb.collect_esb([item],a,tmp_path,prior=reviews,http=h,manual=True)
    assert s['esb_requests']==0 and s['esb_cooldown_groups']==1

def test_cached_archive_refreshes_clock_without_mutating_original(tmp_path,monkeypatch):
    a=t.archive();n=a.cal.now+timedelta(minutes=5)
    import godpick_h190_market_archive as ar
    import godpick_h258_calendar as cal
    import time
    key=(str(tmp_path.resolve()),n.date(),n.hour>=19,(n.hour,n.minute)>=(18,15),'signature')
    monkeypatch.setattr(r,'_ARCHIVE',(key,time.monotonic(),a))
    monkeypatch.setattr(cal,'status',lambda *args:{'ready':True})
    monkeypatch.setattr(ar,'_archive_manifest',lambda *args:(None,'signature'))
    b=r.load_archive(tmp_path,n)
    assert b.cal.now==n and a.cal.now==t.NOW and b.bars is a.bars

def test_reference_conflict_stays_pending_and_separate():
    a=t.archive();a.markets={m:{d:1 for d in t.DAYS} for m in ('TWSE','TPEX')}
    row=t.row(推薦日期='2026-11-07',推薦價格=999)
    p,s,_=rec.plan([row],a,r.TASKS[2],5000,{})
    assert s['QUOTE_PENDING']==s['QUOTE_REFERENCE_CONFLICT']==1
    assert r.HIT_PROOF not in p['A'] and '推薦價格' not in p['A']
