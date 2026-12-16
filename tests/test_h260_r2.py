from datetime import datetime,timedelta
import gzip,json
from unittest.mock import patch
import pytest
import godpick_h117_official_market_closure as e
import godpick_h138_unattended_bridge as b
import godpick_h190_market_archive as h
from h117_official_close_regression import day_batch
from test_h190_market_archive import raw
NOW=datetime.fromisoformat('2026-12-16T22:03:00+08:00'); DAY=NOW.date().isoformat()
OBS=NOW-timedelta(hours=2)

def archive(root,src='TWSE',**kw):
    data=h.parse_daily(raw(DAY,src),src,DAY,observed_at=OBS.isoformat())
    data.pop('sha256');data.update(kw);data=h._seal(data)
    path=root/'data/h190/daily'/src/(DAY+'.json.gz');h._write(path,data);return path

def missing(*src):
    batch=day_batch('1151216');return {'sources':{k:v for k,v in batch.items() if k not in src},'errors':{k:'RuntimeError: HTTP 503' for k in src}}

def test_archive_fixture_and_original_observation(tmp_path):
    archive(tmp_path);f=e.h260_reuse_archive(missing('TWSE'),archive_root=tmp_path/'data/h190',now=NOW)
    assert e.resolve_freshness(f,now=NOW)['status']=='READY_FOR_IMMUTABLE_PUBLISH'
    assert f['archive_attempts']['TWSE']=='H190_ARCHIVE_VERIFIED'
    e.persist_official_daily(tmp_path/'data/h117/daily',f['sources'],collected_at=NOW.isoformat(),require_day=DAY)
    p=tmp_path/'data/h117/daily/TWSE'/f'{DAY}.json.gz';item=json.load(gzip.open(p))
    assert item['collected_at']==OBS.isoformat() and item['h190_archive_sha256'] and e.verify_manifest(item)
    assert b.verified_eod(tmp_path,NOW.date(),now=NOW)['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED'

@pytest.mark.parametrize('kw',[{'day':'2026-12-15'},{'market':'TPEX'},{'basis':'ADJUSTED'},{'observed_at':'2026-12-16T22:04:00+08:00'},{'observed_at':'2026-12-16T17:00:00+08:00'},{'session_scope':'UNKNOWN'},{'eligible_rows':100000},{'invalid_rows':-1}])
def test_invalid_archive_not_accepted(tmp_path,kw):
    archive(tmp_path,**kw);f=e.h260_reuse_archive(missing('TWSE'),archive_root=tmp_path/'data/h190',now=NOW)
    assert f['archive_attempts']['TWSE']=='H190_ARCHIVE_REJECTED' and 'TWSE' not in f['sources']

def test_corrupt_archive_and_missing_index_fail_closed(tmp_path):
    p=archive(tmp_path);item=json.load(gzip.open(p));item['rows'][0][1]=0;h._write(p,item)
    f=e.h260_reuse_archive(missing('TWSE','TAIEX'),archive_root=tmp_path/'data/h190',now=NOW)
    assert f['archive_attempts']['TWSE']=='H190_ARCHIVE_REJECTED'
    archive(tmp_path);f=e.h260_reuse_archive(missing('TWSE','TAIEX'),archive_root=tmp_path/'data/h190',now=NOW)
    assert 'TWSE' in f['sources'] and 'TAIEX' not in f['sources']
    assert e.resolve_freshness(f,now=NOW)['status']=='INCOMPLETE_OFFICIAL_SOURCES'

def test_bridge_reports_actual_missing_market_and_recovers(tmp_path):
    archive(tmp_path);f=missing('TWSE','TAIEX')
    with patch.object(e,'fetch_sources',return_value=f),patch.object(e,'repair_partial_sources',return_value=f):
        result=b.verified_eod_with_recovery(tmp_path,NOW.date(),now=NOW,clock=lambda:NOW)
    assert result['missing']=='TAIEX' and result['source_diagnostics']['TWSE']['archive']=='H190_ARCHIVE_VERIFIED'
    assert result['source_diagnostics']['TAIEX']['status']=='HTTP_503'
    assert not list((tmp_path/'data/h117').rglob('*.gz'))
    f=missing('TWSE')
    with patch.object(e,'fetch_sources',return_value=f),patch.object(e,'repair_partial_sources',return_value=f):
        result=b.verified_eod_with_recovery(tmp_path,NOW.date(),now=NOW,clock=lambda:NOW)
    assert result['status']=='EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED'

def test_no_reuse_before_eod_or_for_future_response(tmp_path):
    archive(tmp_path);f=missing('TWSE');assert e.h260_reuse_archive(f,archive_root=tmp_path/'data/h190',now=NOW.replace(hour=17))==f
    f['sources']['TAIEX']=day_batch('1151217')['TAIEX'];assert e.h260_reuse_archive(f,archive_root=tmp_path/'data/h190',now=NOW)==f

def test_preflight_text_only_safe_codes():
    from godpick_auto_update_tasks import _h260_eod_diagnostic_text
    x=_h260_eod_diagnostic_text({'source_diagnostics':{'TWSE':{'status':'HTTP_503','day':'MISSING','archive':'H190_ARCHIVE_MISSING','dated':'https://private.example/token','rows':0}}})
    assert 'TWSE HTTP_503/MISSING/H190_ARCHIVE_MISSING rows=0' in x and 'https' not in x

def test_full_release_and_direct_guard():
    import godpick_h258r23_deploy_guard as g
    import godpick_h249_queue as q
    from tools.h250_acceptance import local_manifest
    assert not g.check_release(enqueue=q.enqueue)
    m=local_manifest(g.ROOT)
    assert m['status']=='PASS',m
