"""H258-R2: bounded receipt contention and precise preflight failure reporting."""
from unittest.mock import patch, Mock
import sys
import pytest
import godpick_h249_queue as q
import godpick_h250r7_tracking as r
import godpick_h258_calendar as calendar
from test_h249_queue import MemoryHTTP,Response,NOW
import test_h250r7_tracking as fixtures


def test_conflict_backoff_then_success():
    http=MemoryHTTP();http.conflicts=2;store=q.Store('fake','owner','repo',http=http)
    with patch.object(q.time,'sleep') as sleep:
        item,new=q.enqueue(store,'official_factors',NOW)
    assert new and item['state']=='QUEUED' and http.puts==3
    assert sleep.call_count==2 and sleep.call_args_list[0].args[0]>0


def test_422_without_changed_sha_is_not_cas():
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    with patch.object(http,'put',return_value=Response(422)) as put,patch.object(q.time,'sleep') as sleep:
        with pytest.raises(q.GuardError,match='HTTP 422'):
            q.enqueue(store,'official_factors',NOW)
    assert put.call_count==1 and not sleep.called


def test_422_changed_sha_is_conflict():
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    path=q.qpath(q.daytag(NOW));store.put(path,{'old':1},None)
    with patch.object(http,'put',return_value=Response(422)):
        with pytest.raises(q.Conflict):store.put(path,{'new':2},None)


@pytest.mark.parametrize('kind',r.TASKS)
def test_refresh_exception_preserves_explicit_pending(kind):
    o=fixtures.Authority();o.setUp()
    with patch.dict(sys.modules,{'godpick_h241_github_records':o.h,'godpick_persistence_service':o.p,'godpick_auto_update_tasks':o.tasks}),patch.object(r,'load_archive',side_effect=ValueError('H190_CALENDAR_STALE')),patch.object(calendar,'refresh',side_effect=RuntimeError('private detail')):
        result=r.task(kind,{},r10=True)
    assert not result['ok'] and not o.commit_calls
    assert 'H258_CALENDAR_REFRESH_PENDING' in result['message'] and 'RuntimeError' in result['message'] and 'private detail' not in result['message']
    assert result['details']['confirmed']==0


def test_uncertain_old_invocation_remains_blocked():
    http=MemoryHTTP();store=q.Store('fake','owner','repo',http=http)
    path=q.journal_path('super_ai_context',NOW,True,'123.1');q.journal_begin(store,path,'123.1',None,force=True)
    with pytest.raises(q.GuardError,match='prior invocation uncertain'):
        q.journal_begin(store,path,'123.2',None,force=True)
