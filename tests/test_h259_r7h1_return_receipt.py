"""Reproduce H249 returned business result with branch CAS contention."""
import os
from unittest.mock import patch
import pytest
import godpick_h249_queue as h
from test_h249_queue import MemoryHTTP,NOW,IDENTITY


def execute(http, invoke):
    store=h.Store('fake-token','owner','repo',http=http)
    with patch.dict(os.environ,{'GITHUB_ACTIONS':'true','GODPICK_H249_REQUEST':''}),patch.object(h.Store,'worker',return_value=store),patch.object(h.time,'sleep'):
        result=h.guarded_execute('macro_full',NOW,False,IDENTITY,{},invoke)
    return result,store.read(h.journal_path('macro_full',NOW,False,IDENTITY))[0]


def test_four_conflicts_then_finish_without_reinvocation():
    http=MemoryHTTP();calls=[]
    def invoke():
        calls.append(1);http.conflicts=4;return {'ok':True,'message':'done'}
    result,doc=execute(http,invoke)
    assert result['ok'] and calls==[1]
    assert len(doc['attempts'])==1 and doc['attempts'][0]['status']=='SUCCESS'


def test_put_commit_then_timeout_readback_no_repeat():
    http=MemoryHTTP();calls=[]
    def invoke():
        calls.append(1);http.timeout=True;return {'ok':True}
    result,doc=execute(http,invoke)
    assert result['ok'] and calls==[1] and doc['attempts'][0]['state']=='RETURNED'


def test_exhaustion_preserves_uncertainty():
    http=MemoryHTTP();calls=[]
    def invoke():
        calls.append(1);http.conflicts=99;return {'ok':True}
    result,doc=execute(http,invoke)
    assert not result['ok'] and calls==[1] and doc['attempts'][0]['state']=='STARTED'
    assert '永久回執未確認' in result['message']


def test_old_return_cannot_be_reused():
    http=MemoryHTTP();store=h.Store('fake-token','owner','repo',http=http)
    path=h.journal_path('macro_full',NOW,False,IDENTITY)
    h.journal_begin(store,path,IDENTITY,None);h.journal_finish(store,path,IDENTITY,{'ok':True})
    with pytest.raises(h.GuardError):h.journal_finish(store,path,IDENTITY,{'ok':True})
    with pytest.raises(h.GuardError):h.journal_begin(store,path,'124.1',None)


def test_permission_error_not_retried():
    calls=[]
    def fail():
        calls.append(1);raise h.GuardError('H249 write HTTP 403')
    with pytest.raises(h.GuardError):h._return_receipt_retry(fail)
    assert calls==[1]
