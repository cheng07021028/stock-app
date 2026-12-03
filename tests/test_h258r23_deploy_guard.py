from pathlib import Path
from unittest.mock import patch
import json
import shutil
from types import SimpleNamespace
import godpick_h258r23_deploy_guard as g
import godpick_h258r13_direct as d
import godpick_h249_queue as q
from test_h249_queue import MemoryHTTP,NOW


def test_release_matches_and_legacy_signature_is_detected():
    assert g.check_release(enqueue=q.enqueue)==[]
    def old_enqueue(store,mode,now=None,*,route=''):pass
    assert any('執行中模組介面' in x for x in g.check_release(enqueue=old_enqueue))


def test_mixed_release_detected(tmp_path):
    for name in [*g.REQUIRED,'h250_release_manifest.json']:
        dest=tmp_path/name;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(g.ROOT/name,dest)
    assert g.check_release(tmp_path)==[]
    bad='godpick_h249_queue.py';(tmp_path/bad).write_text('old')
    assert g.check_release(tmp_path)==[bad]
    (tmp_path/'h250_release_manifest.json').unlink()
    assert g.check_release(tmp_path)==['h250_release_manifest.json']


def test_old_queue_signature_no_side_effect(monkeypatch):
    def old_enqueue(store,mode,now=None,*,route=''):raise AssertionError('must not execute')
    monkeypatch.setattr(q,'enqueue',old_enqueue)
    monkeypatch.setattr(q,'Store',lambda *a:(_ for _ in ()).throw(AssertionError('must not create store')))
    receipt={};ok,msg=d.dispatch(token='test',owner='o',repo='r',receipt=receipt,full_scope=True)
    assert not ok and '版本不一致' in msg and 'godpick_h249_queue.py' in msg
    assert receipt=={'not_started':True,'release_mismatch':True}


def test_fixed_direct_dispatch_creates_fresh_exact_full_scope(monkeypatch):
    store=q.Store('test','owner','repo',http=MemoryHTTP())
    monkeypatch.setattr(q,'clock',lambda:NOW)
    monkeypatch.setattr(q,'Store',lambda *a:store)
    calls=[]
    monkeypatch.setattr(d.requests,'post',lambda url,**kw:(calls.append((url,kw)) or SimpleNamespace(status_code=204)))
    a={};b={}
    for receipt in (a,b):
        assert d.dispatch(token='test',owner='owner',repo='repo',receipt=receipt,full_scope=True)[0]
        r=q.request_view(store,receipt['request_id']);assert r['full_scope'] and r['state']=='QUEUED'
    assert a['request_id']!=b['request_id']
    assert len(calls)==2 and all(x[0].endswith('/godpick_manual_force_v191.yml/dispatches') for x in calls)
    assert calls[0][1]['json']['inputs']['request_id']==a['request_id']


def test_page17_entry_is_direct_and_worker_checks_before_restore():
    page=(g.ROOT/'pages/17_系統健康檢查.py').read_text()
    assert '_r5_render_button(st,{},_r21_labels,_r23_direct_dispatch)' in page
    workflow=(g.ROOT/'.github/workflows/godpick_manual_force_v191.yml').read_text()
    assert workflow.index('python godpick_h258r23_deploy_guard.py')<workflow.index('python tools/restore_runtime_data_v191.py')<workflow.index('run: python godpick_h258r13_direct.py')
