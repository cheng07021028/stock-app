"""H258-R11: delayed readback, no blind mutation, exact deletion & reload."""
import copy
from unittest.mock import Mock
import pytest
from test_h241_github_records import env, remove
import godpick_h127_sharded_records as sh
import godpick_h241_github_records as h
import godpick_persistence_service as p

@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    monkeypatch.setattr(sh.time, 'sleep', lambda _: None)

@pytest.mark.parametrize('n',[10,113])
def test_delayed_second_shard_delete_and_reboot(env,monkeypatch,n):
    rows,head,store,calls,_=env
    monkeypatch.setattr(sh,'PART_RAW_BYTES',1200)
    original=p.read_github_json
    seen={}
    def get(path,default):
        if path.endswith('part-00001.json') and head['payload_hash'] not in path and path in store:
            seen[path]=seen.get(path,0)+1
            if seen[path]<=2:return None,'GitHub 尚未建立：'+path
        return original(path,default)
    monkeypatch.setattr(p,'read_github_json',get)
    ids={r['record_id'] for r in rows[-n:]}
    rep=remove(rows,ids)
    assert rep.permanent_ok and rep.local_ok,rep.github_message
    assert seen and min(seen.values())>=3
    for path in seen: assert sum(op=='PUT' and k==path for op,k in calls)==1
    expected=[r for r in rows if r['record_id'] not in ids]
    assert store[p.RECORDS_STATE_FILE]['count']==len(expected)
    assert len(store[p.RECORDS_STATE_FILE]['h241_deleted_id_hashes'])==n
    p.write_local_json_atomic(p.RECORDS_FILE,rows[:1796]);got,_,restored=h.ensure()
    assert restored and got==expected

@pytest.mark.parametrize('failure',['missing','denied','conflict'])
def test_missing_or_wrong_shard_never_commits_head(env,monkeypatch,failure):
    rows,head,store,calls,_=env
    monkeypatch.setattr(sh,'PART_RAW_BYTES',1200)
    original=p.read_github_json
    def get(path,default):
        if path.endswith('part-00001.json') and head['payload_hash'] not in path and path in store:
            if failure=='missing':return None,'GitHub 尚未建立：'+path
            if failure=='denied':return None,'HTTP 403 PERMISSION_DENIED'
            return {'wrong':True},'ok'
        return original(path,default)
    monkeypatch.setattr(p,'read_github_json',get)
    rep=remove(rows,{r['record_id'] for r in rows[-10:]})
    assert not rep.permanent_ok and not rep.local_ok
    assert store[p.RECORDS_STATE_FILE]==head
    assert p.read_local_json(p.RECORDS_FILE,[])[0]==rows
    assert not any(op=='PUT' and path==p.RECORDS_STATE_FILE for op,path in calls)
    assert 'H258R11' in rep.github_message


def test_manifest_full_recheck_blocks_incomplete_snapshot(env,monkeypatch):
    rows,head,store,calls,_=env
    original=p.read_github_json
    def get(path,default):
        if '/part-' in path and head['payload_hash'] not in path and path.rsplit('/',1)[0]+'/manifest.json' in store:
            return None,'GitHub 尚未建立：'+path
        return original(path,default)
    monkeypatch.setattr(p,'read_github_json',get)
    rep=remove(rows,{rows[-1]['record_id']})
    assert not rep.permanent_ok and '完整快照回讀' in rep.github_message
    assert store[p.RECORDS_STATE_FILE]==head


def test_preexisting_denial_does_not_put():
    put=Mock()
    ok,msg=sh._put_verified('p',{},lambda *a:(None,'HTTP 403'),put)
    assert not ok and put.call_count==0 and '403' in msg


def test_cas_stale_parent_readback_no_duplicate_put(env,monkeypatch):
    rows,head,store,calls,_=env
    original=h._head;count=0
    def read():
        nonlocal count
        if store[p.RECORDS_STATE_FILE]!=head:
            count+=1
            if count<=2:return copy.deepcopy(head),'old'
        return original()
    monkeypatch.setattr(h,'_head',read)
    rep=remove(rows,{rows[-1]['record_id']})
    assert rep.permanent_ok and count==3
    assert sum(op=='PUT' and path==p.RECORDS_STATE_FILE for op,path in calls)==1


def test_fresh_reads_send_no_cache(monkeypatch):
    from test_h241_github_records import Resp
    monkeypatch.setattr(p,'github_config',lambda:{'token':'test','branch':'runtime-data','owner':'owner','repo':'repo'})
    get=Mock(return_value=Resp(404));monkeypatch.setattr(p.requests,'get',get)
    path='data/godpick_records_h127/ab/example/part-00001.json'
    p.read_github_json(path,None)
    assert get.call_args.kwargs['params']['ref']=='runtime-data'
    assert '_' in get.call_args.kwargs['params']
    assert 'no-cache' in get.call_args.kwargs['headers']['Cache-Control']


def test_rechecked_partial_snapshot_reuses_exact_shards(env,monkeypatch):
    rows,head,store,calls,_=env
    monkeypatch.setattr(sh,'PART_RAW_BYTES',1200)
    original=p.read_github_json
    fail=True
    def get(path,default):
        if fail and path.endswith('part-00001.json') and head['payload_hash'] not in path and path in store:
            return None,'GitHub 尚未建立：'+path
        return original(path,default)
    monkeypatch.setattr(p,'read_github_json',get)
    ids={r['record_id'] for r in rows[-10:]}
    assert not remove(rows,ids).permanent_ok
    prior_parts={k for op,k in calls if op=='PUT' and '/part-' in k}
    assert len(prior_parts)==2 and store[p.RECORDS_STATE_FILE]==head
    fail=False
    got,_,_=h.ensure();assert got==rows
    assert remove(got,ids).permanent_ok
    for path in prior_parts:assert sum(op=='PUT' and k==path for op,k in calls)==1
