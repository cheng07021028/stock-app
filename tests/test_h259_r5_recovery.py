"""Regression for H137 independent bounded official recovery and truthful receipts."""
import json
from pathlib import Path
from unittest.mock import Mock
from datetime import timedelta
import pytest
from test_h259_r4_research import DAY, NOW, _batch
from tools.h259_r4_research_eod import collect, verified_existing
from tools.h139_ops import recovery_once


def test_reuse_verified_same_day_without_second_http(tmp_path):
    first = collect(tmp_path, clock=lambda: NOW, fetch=lambda **kw: _batch())
    assert first['status'] == 'H117_LOCAL_VERIFIED_READY_TO_PUBLISH'
    before = {f: (tmp_path/f).read_bytes() for f in first['publish_files']}
    fetch = Mock(side_effect=AssertionError('must not requery'))
    r = collect(tmp_path, clock=lambda: NOW + timedelta(minutes=1), fetch=fetch, reuse_existing=True)
    assert r['reused_existing'] and r['new_files'] == 0
    assert set(r['publish_files']) == set(before)
    assert before == {f: (tmp_path/f).read_bytes() for f in before}
    fetch.assert_not_called()


def test_corrupt_cohort_not_reused_or_overwritten(tmp_path):
    first = collect(tmp_path, clock=lambda: NOW, fetch=lambda **kw: _batch())
    p = tmp_path/first['publish_files'][0]
    p.write_bytes(b'corrupt')
    assert not verified_existing(tmp_path, str(DAY))
    fetch = Mock(return_value=_batch())
    r = collect(tmp_path, clock=lambda: NOW, fetch=fetch, reuse_existing=True)
    assert r['status'] == 'H117_COLLECTION_OR_READBACK_FAILED'
    assert not r['publish_files'] and p.read_bytes() == b'corrupt'
    fetch.assert_called_once()


def test_reuse_does_not_bypass_eod_cutoff(tmp_path):
    collect(tmp_path, clock=lambda: NOW, fetch=lambda **kw: _batch())
    fetch = Mock()
    r = collect(tmp_path, clock=lambda: NOW.replace(hour=12), fetch=fetch, reuse_existing=True)
    assert r['status'] == 'NOT_EOD_YET' and not r['publish_files']
    fetch.assert_not_called()


def test_recovery_preserves_latest_quality_on_rejection(tmp_path):
    folder = tmp_path/'data/h136';folder.mkdir(parents=True)
    old = folder/'H136_health.json'; old.write_text('{"status":"previous"}')
    receipt = {'schema':'H259-R4-H117-RESEARCH-1','day':str(DAY),'status':'INCOMPLETE_OFFICIAL_SOURCES', 'failed_sources':['TPEX']}
    (folder/'H117_collection_receipt.json').write_text(json.dumps(receipt))
    fn = Mock(return_value={'reason':{'status':'INCOMPLETE_NO_VALID_BACKTEST','signal_days':0,'stock_rows':100,'benchmark_rows':1,'aligned_signal_days':0}})
    r = recovery_once(source_root=tmp_path,runtime_root=tmp_path,asof=DAY,sync_fn=fn)
    assert r['status']=='RETRY_FAILED_STILL_NOT_READY'
    assert r['rebuild_quality']['stock_rows']==100 and r['rebuild_quality']['aligned_signal_days']==0
    assert r['official_collection']['failed_sources']==['TPEX']
    assert old.read_text()=='{"status":"previous"}'
    fn.assert_called_once()


def test_stale_collection_not_attached(tmp_path):
    folder = tmp_path/'data/h136';folder.mkdir(parents=True)
    (folder/'H117_collection_receipt.json').write_text(json.dumps({'schema':'H259-R4-H117-RESEARCH-1','day':str(DAY-timedelta(days=1)),'status':'H117_LOCAL_VERIFIED_READY_TO_PUBLISH'}))
    r = recovery_once(source_root=tmp_path,runtime_root=tmp_path,asof=DAY,sync_fn=Mock(return_value={}))
    assert 'official_collection' not in r


def test_workflow_recovery_before_audit_and_remote_readback():
    root=Path(__file__).resolve().parents[1]
    w=(root/'.github/workflows/h137_post_sync_audit.yml').read_text()
    assert w.index('--reuse-existing') < w.index('--stage recovery') < w.index('h137_ops_audit.py')
    assert 'git show "FETCH_HEAD:$file"' in w and '[[ "$local_hash" == "$remote_hash" ]]' in w
    assert 'if: steps.official_eod.outcome == \'success\'' in w
    assert 'git add -f data/h136/H117_collection_receipt.json' in w
    assert 'git push --force' not in w
