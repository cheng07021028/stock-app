import base64, copy, hashlib, json
from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch
import pytest
import godpick_h259_period as m
from godpick_h127_sharded_records import MODE,manifest_path
from test_h250r7_tracking import Authority,row,archive
import godpick_h250r7_tracking as tracking

HASH='a'*64
HEAD={'storage_mode':MODE,'payload_hash':HASH,'shard_manifest_path':manifest_path(HASH),'shard_manifest_sha256':'b'*64,'count':3,'revision':1,'latest_recommendation_date':'2026-11-03'}
POLICY={'version':m.VERSION,'start_date':'2026-11-03','created_at':'2026-11-02T19:00:00+08:00','archive_head':HEAD}
ROWS=[row('old'),row('new',推薦日期='2026/11/3 12:00'),row('unknown',推薦日期='12:00')]

@pytest.mark.parametrize('scope,ids',[('current',['new']),('history',['old','unknown']),('all',['old','new','unknown'])])
def test_partition(scope,ids):
    selected,c=m.split(ROWS,POLICY,scope)
    assert [r['record_id'] for r in selected]==ids
    assert c['PERIOD_CURRENT']==c['PERIOD_HISTORY']==c['PERIOD_UNDATED']==1
    assert c['PERIOD_TOTAL']==c['PERIOD_SELECTED']+c['PERIOD_OUTSIDE_SCOPE']==3

def test_invalid_date_not_assigned_today():
    assert m.publication({'推薦日期':'2026-02-30','更新時間':'2026-12-07'}) is None
    assert m.publication({'推薦日期':'12:30','更新時間':'2026-12-07'}) is None
    with pytest.raises(ValueError):m.split(ROWS,None,'current')

def test_validate_rejects_path_and_hash():
    d=copy.deepcopy(POLICY);d['archive_head']['shard_manifest_path']='wrong'
    with pytest.raises(ValueError):m.validate(d)

def test_verified_remote_read_and_no_permission_fallback():
    raw=json.dumps(POLICY).encode();meta={'content':base64.b64encode(raw).decode(),'sha':hashlib.sha1(f'blob {len(raw)}\0'.encode()+raw).hexdigest()}
    res=SimpleNamespace(status_code=200,json=lambda:meta)
    p=SimpleNamespace(github_config=lambda:{'token':'synthetic','branch':'runtime-data'},_github_headers=lambda token:{},_github_url=lambda path:'https://example.invalid/'+path,requests=SimpleNamespace(get=lambda *a,**kw:res))
    assert m.read_policy(p)==POLICY
    meta['sha']='bad'
    with pytest.raises(ValueError):m.read_policy(p)
    res.status_code=403
    with pytest.raises(ValueError):m.read_policy(p)
    res.status_code=404
    assert m.read_policy(p) is None

def test_activate_verified_backup_create_only(monkeypatch):
    obj=Authority();obj.setUp();obj.rows=copy.deepcopy(ROWS)
    obj.p._json_hash=lambda rows:json.dumps(rows,sort_keys=True)
    obj.h._base=lambda sig:(copy.deepcopy(obj.rows),HEAD,'sha')
    obj.h._head=lambda:(HEAD,'sha')
    seen=[];obj.h._put_immutable=lambda path,doc:(seen.append((path,doc)) or True,'ok')
    monkeypatch.setattr(m,'archive_rows',lambda p,doc:copy.deepcopy(ROWS))
    monkeypatch.setattr(m,'read_policy',lambda p:seen[0][1] if seen else None)
    doc=m.activate(obj.p,obj.h,'2026-11-03',now=datetime.fromisoformat('2026-11-02T19:00:00+08:00'))
    assert doc==POLICY and len(seen)==1 and seen[0][0]==m.PATH and not obj.commit_calls and obj.rows==ROWS
    with pytest.raises(ValueError,match='ALREADY_ACTIVE'):m.activate(obj.p,obj.h,'2026-11-03')

def test_activation_no_write_if_archive_mismatch(monkeypatch):
    obj=Authority();obj.setUp();obj.rows=copy.deepcopy(ROWS)
    obj.p._json_hash=lambda rows:json.dumps(rows,sort_keys=True)
    obj.h._base=lambda sig:(copy.deepcopy(obj.rows),HEAD,'sha')
    monkeypatch.setattr(m,'read_policy',lambda p:None)
    monkeypatch.setattr(m,'archive_rows',lambda p,doc:[])
    with pytest.raises(ValueError,match='ARCHIVE_MISMATCH'):m.activate(obj.p,obj.h,'2026-11-03')

@pytest.mark.parametrize('kind',tracking.TASKS)
def test_real_task_scope_only_commit_full_base(monkeypatch,kind):
    obj=Authority();obj.setUp();obj.rows=[row('old'),row('new',推薦日期='2026-11-03')]
    monkeypatch.setattr(m,'read_policy',lambda p:POLICY)
    import godpick_h258_calendar as cal
    monkeypatch.setattr(cal,'refresh',lambda *a,**kw:{})
    cfg={'_h258r31_page_local':True,'_h259_scope':'current','_h259_expected_policy':POLICY,'official_gap_preflight':False,'adjusted_max_symbols':0}
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',return_value=archive()):
        out=tracking.task(kind,cfg,r10=True)
    assert out['ok'],out
    assert out['details']['authority_count']==2 and out['details']['diagnostics']['PERIOD_SELECTED']==1
    assert len(obj.commit_calls)==1
    base,_,_,final,removed,_=obj.commit_calls[0]
    assert base==obj.rows and final[0]==base[0] and final[1]!=base[1] and removed==set()

def test_empty_period_no_archive_or_write(monkeypatch):
    obj=Authority();obj.setUp();monkeypatch.setattr(m,'read_policy',lambda p:POLICY)
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',side_effect=AssertionError('no need')):
        out=tracking.task(tracking.TASKS[0],{'_h258r31_page_local':True,'_h259_scope':'current','_h259_expected_policy':POLICY},r10=True)
    assert out['ok'] and out['details']['diagnostics']['PERIOD_SELECTED']==0 and not obj.commit_calls and out['details']['confirmed']==0

def test_policy_changed_blocks_before_computation(monkeypatch):
    obj=Authority();obj.setUp();monkeypatch.setattr(m,'read_policy',lambda p:None)
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',side_effect=AssertionError('must block')):
        out=tracking.task(tracking.TASKS[0],{'_h258r31_page_local':True,'_h259_scope':'current','_h259_expected_policy':POLICY},r10=True)
    assert not out['ok'] and not obj.commit_calls and out['details']['outcome']=='AUTHORITY_PENDING'

def test_real_shard_archive_roundtrip_after_new_head():
    from godpick_h127_sharded_records import write_snapshot
    def hash_rows(rows):return hashlib.sha256(json.dumps(rows,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    store={}
    def get(path,default):return copy.deepcopy(store.get(path,default)),('verified' if path in store else '404')
    def put(path,body):
        assert path not in store
        store[path]=copy.deepcopy(body);return True,'ok'
    head={'payload_hash':hash_rows(ROWS),'count':len(ROWS),'revision':7,'latest_recommendation_date':'2026-11-03'}
    additions,msg=write_snapshot(ROWS,head,get_json=get,put_json=put,json_safe=lambda x:x,record_hash_func=hash_rows)
    assert additions,msg
    head.update(additions)
    policy={**POLICY,'archive_head':{k:head[k] for k in m.HEAD_KEYS}}
    p=SimpleNamespace(read_github_json=get,_json_hash=hash_rows)
    assert m.archive_rows(p,policy)==ROWS
    store['current_head']={'revision':8,'count':4}
    assert m.archive_rows(p,policy)==ROWS
    del store[head['shard_manifest_path']]
    with pytest.raises(ValueError,match='ARCHIVE_READBACK_FAILED'):m.archive_rows(p,policy)
