from datetime import datetime,timedelta
import sys
from unittest.mock import Mock,patch
import pytest
import godpick_h190_market_archive as ar
import godpick_h258_calendar as h
import godpick_h250r7_tracking as r
import godpick_h248_retry_policy as policy
from test_h190_market_archive import raw,Reply
import test_h250r7_tracking as fixtures

FRI='2026-11-27';MON='2026-11-30'
def dt(s):return datetime.fromisoformat(s+'+08:00')
def payload(days,obs):
    return ar.parse_calendar({'stat':'OK','fields':['日期','收盤指數'],'data':[[d,30000] for d in days]},days[0][:7],observed_at=obs.isoformat())
@pytest.fixture(autouse=True)
def clear():
    h._ATTEMPTS.clear();r._ARCHIVE=None
    yield
    h._ATTEMPTS.clear();r._ARCHIVE=None

class HTTP:
    def __init__(self,days,fail=None):self.days=days;self.calls=[];self.fail=fail
    def get(self,url,params,**kwargs):
        self.calls.append(url)
        if url==self.fail:raise RuntimeError('not available')
        if url==ar.CAL_URL:return Reply({'stat':'OK','fields':['日期','收盤指數'],'data':[[d,30000] for d in self.days]})
        return Reply(raw(ar._day(params['date']),next(m for m,u in ar.URLS.items() if u==url)))

def test_unchanged_weekend_receipt_preserves_original(tmp_path):
    old=dt('2026-11-28T01:39:31');now=dt('2026-11-29T21:00:00');p=payload([FRI],old)
    ar.save_calendar(tmp_path,p);path=tmp_path/'calendar/2026-11.json';before=path.read_bytes()
    assert h.status(tmp_path,now)['reason']=='H190_CALENDAR_STALE'
    assert h.record(tmp_path,payload([FRI],now));assert path.read_bytes()==before
    assert h.status(tmp_path,dt('2026-11-30T08:00:00'))['ready']
    assert not h.status(tmp_path,old+timedelta(hours=19))['ready']
    assert not h.record(tmp_path,payload([FRI],now+timedelta(minutes=10)))

def test_weekday_no_session_not_certified(tmp_path):
    now=dt('2026-11-30T19:00:00');h.record(tmp_path,payload([FRI],now))
    assert h.status(tmp_path,now)['reason']=='H190_TODAY_CALENDAR_NOT_CONFIRMED'

def test_intraday_not_eod(tmp_path):
    before=dt('2026-11-30T16:00:00');after=dt('2026-11-30T18:16:00')
    h.record(tmp_path,payload([FRI,MON],before));assert h.status(tmp_path,after)['reason']=='H190_CALENDAR_STALE'
    h.record(tmp_path,payload([FRI,MON],after));assert h.status(tmp_path,after)['ready']

def test_receipt_conflict_or_tamper(tmp_path):
    old=dt('2026-11-28T01:00:00');now=dt('2026-11-29T21:00:00');ar.save_calendar(tmp_path,payload([FRI],old));h.record(tmp_path,payload([FRI],now));path=tmp_path/'calendar_checks/2026-11.json';v=ar._read(path);v['calendar_sha256']='wrong';ar._write(path,ar._seal(v));assert not h.status(tmp_path,now)['ready']
    path.write_text('{}');assert not h.status(tmp_path,now)['ready']

def test_calendar_no_backward_revision(tmp_path):
    ar.save_calendar(tmp_path,payload([FRI],dt('2026-11-30T18:00:00')))
    with pytest.raises(ValueError):ar.save_calendar(tmp_path,payload([FRI,MON],dt('2026-11-30T16:00:00')))

def test_cross_month_before_close(tmp_path):
    old=dt('2026-11-30T19:00:00');now=dt('2026-12-01T09:00:00');ar.save_calendar(tmp_path,payload([FRI,MON],old))
    assert h.status(tmp_path,now)['reason']=='H190_CALENDAR_MONTH_UNFINALIZED'
    h.record(tmp_path,payload([FRI,MON],now));assert h.status(tmp_path,now)['ready']
    assert not ar._index(tmp_path,asof=now)[3]

def test_bounded_recovery_downloads_new_session(tmp_path):
    root=tmp_path/'data/h190';ar.save_calendar(root,payload([FRI],dt('2026-11-28T01:00:00')));now=dt('2026-11-30T19:00:00');http=HTTP([FRI,MON]);v=h.refresh(tmp_path,http=http,now=now)
    assert v['ready'] and v['requests']==3 and v['refresh']=='VERIFIED'
    a=r.load_archive(tmp_path,now);assert a.latest==MON and all(MON in a.markets[m] for m in ar.URLS)
    assert h.refresh(tmp_path,http=http,now=now)['refresh']=='COOLDOWN';assert len(http.calls)==3

def test_source_failure_does_not_advance(tmp_path):
    root=tmp_path/'data/h190';ar.save_calendar(root,payload([FRI],dt('2026-11-28T01:00:00')));now=dt('2026-11-30T19:00:00');http=HTTP([FRI,MON],ar.CAL_URL);before=(root/'calendar/2026-11.json').read_bytes();v=h.refresh(tmp_path,http=http,now=now)
    assert not v['ready'] and v['requests']==1 and (root/'calendar/2026-11.json').read_bytes()==before
    assert not (root/'calendar_checks').exists()

def test_independent_market_recovery(tmp_path):
    now=dt('2026-11-30T19:00:00');v=h.refresh(tmp_path,http=HTTP([FRI,MON],ar.URLS['TPEX']),now=now)
    assert v['ready'] and v['refresh']=='SOURCE_PENDING' and 'TPEX' in v['errors'];a=r.load_archive(tmp_path,now);assert MON in a.markets['TWSE'] and MON not in a.markets['TPEX']

@pytest.mark.parametrize('kind',r.TASKS)
def test_tasks_recover_before_commit(kind):
    o=fixtures.Authority();o.setUp();repair=Mock(return_value={'refresh':'VERIFIED','errors':{}})
    with patch.dict(sys.modules,{'godpick_h241_github_records':o.h,'godpick_persistence_service':o.p,'godpick_auto_update_tasks':o.tasks}),patch.object(r,'load_archive',side_effect=[ValueError('H190_CALENDAR_STALE'),fixtures.archive()]),patch.object(h,'refresh',repair):
        out=r.task(kind,{'adjusted_max_symbols':0},r10=True)
    assert out['ok'] and 'H258' in out['message'] and repair.call_count==1 and len(o.commit_calls)==1

@pytest.mark.parametrize('kind',r.TASKS)
def test_tasks_failed_recovery_no_commit(kind):
    o=fixtures.Authority();o.setUp();repair=Mock(return_value={'refresh':'SOURCE_PENDING'})
    with patch.dict(sys.modules,{'godpick_h241_github_records':o.h,'godpick_persistence_service':o.p,'godpick_auto_update_tasks':o.tasks}),patch.object(r,'load_archive',side_effect=ValueError('H190_CALENDAR_STALE')),patch.object(h,'refresh',repair):
        out=r.task(kind,{},r10=True)
    assert not out['ok'] and not o.commit_calls and out['details']['confirmed']==0
    assert policy.classify(kind,out)['code']=='TRANSIENT'

def test_corrupt_archive_not_blind_repair():
    o=fixtures.Authority();o.setUp();repair=Mock()
    with patch.dict(sys.modules,{'godpick_h241_github_records':o.h,'godpick_persistence_service':o.p,'godpick_auto_update_tasks':o.tasks}),patch.object(r,'load_archive',side_effect=ValueError('H190_ARCHIVE_ERROR digest mismatch')),patch.object(h,'refresh',repair):
        out=r.task(r.TASKS[0],{},r10=True)
    assert not out['ok'] and not o.commit_calls and not repair.called

def test_cutoff_crossmonth_not_due(tmp_path):
    root=tmp_path/'data/h190';now=dt('2026-12-01T09:00:00');h.record(root,payload([FRI,MON],now));a=r.load_archive(tmp_path,now);assert a.latest==MON and a.cal.reason(MON)=='NOT_DUE'
