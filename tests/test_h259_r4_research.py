"""H259-R4 regression: wrapped GitHub contents, honest remote health and bounded EOD."""
from datetime import datetime, date, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo
from unittest.mock import Mock
import base64
import textwrap
import json

import pandas as pd
import pytest
import requests

from godpick_h134_decision_vault import _json_bytes, build_snapshot
from godpick_h136_auto_hub import (remote_cache, decode_github_content, create_bundle,
    make_artifacts, research_github_config)
from godpick_h137_auto_seal import read_remote_audit
from godpick_h138_daily_brief import read_remote_brief
from godpick_h139_settlement import read_remote_recovery, read_remote_settlement
from godpick_h140_observability import read_remote_monitor, STAGES
from godpick_h117_official_market_closure import MARKET_URLS, MIN_COUNTS
from tools.h136_nightly_sync import sync
from tools.h259_r4_research_eod import collect

DAY = date(2026, 12, 8)
TW = ZoneInfo('Asia/Taipei')
NOW = datetime(2026,12,8,22,30,tzinfo=TW)
CFG = {'owner':'demo','repo':'stock','branch':'runtime-data','token':'offline-test'}

class API:
    def __init__(self, files):
        self.files = files
        self.calls = []
    def get(self, url, **kwargs):
        assert kwargs['params']['ref'] == 'runtime-data'
        assert kwargs['allow_redirects'] is False
        name = url.rsplit('/',1)[-1]
        self.calls.append(name)
        r = Mock(); r.status_code = 200 if name in self.files else 404
        if name in self.files:
            # Actual GitHub responses observed in production: 60-character LF lines.
            r.json.return_value = {'encoding':'base64','content':'\n'.join(textwrap.wrap(base64.b64encode(self.files[name]).decode(),60))+'\n'}
        return r


def health(status='NOT_READY_OLD_DATA_PRESERVED'):
    return {'schema':'H136-health-1','run_day_tw':str(DAY),'status':status,
            'reason':{'stock_rows':0,'benchmark_rows':0,'signal_rows':0}}


def test_wrap_crlf_only():
    raw=b'abc'*100
    encoded='\r\n'.join(textwrap.wrap(base64.b64encode(raw).decode(),60))+'\n'
    assert decode_github_content(encoded)==raw
    with pytest.raises(ValueError): decode_github_content(encoded+'!')
    with pytest.raises(ValueError): decode_github_content(encoded+' ')
    with pytest.raises(ValueError): decode_github_content(None)


def test_real_shape_unready_health_before_missing_manifest():
    api=API({'H136_health.json':_json_bytes(health())})
    frames, meta=remote_cache(config=CFG, transport=api, asof=DAY)
    assert not frames and meta['status']=='LAST_SYNC_NOT_READY'
    assert meta['reason']['stock_rows']==0 and api.calls==['H136_health.json']


def test_ready_health_missing_manifest_not_green():
    api=API({'H136_health.json':_json_bytes(health('UPDATED_VERIFIED_INTERNAL_SHA_RESEARCH_ONLY'))})
    frames,meta=remote_cache(config=CFG, transport=api, asof=DAY)
    assert not frames and meta['missing_file']=='H136_manifest.json'


def test_network_failure_not_sha_failure():
    api=Mock(); api.get.side_effect=requests.Timeout()
    _,meta=remote_cache(config=CFG,transport=api,asof=DAY)
    assert meta['status']=='REMOTE_NETWORK_FAILED' and meta['file']=='H136_health.json'


def test_audit_blocked_valid_wrapped_content():
    data={'schema':'H137-audit-1','asof_tw':str(DAY),'status':'BLOCKED_REQUIRES_ATTENTION',
          'same_day_live_h126_archives':0,'findings':['H126_LIVE_REPORT_NOT_ARCHIVED_FOR_TODAY','H136_LATEST_RUN_NOT_READY']}
    result=read_remote_audit(config=CFG,transport=API({'H137_audit.json':_json_bytes(data)}),asof=DAY)
    assert result['status']==data['status'] and result['findings']==data['findings']


def test_other_research_readers_wrapped_receipts():
    for reader,name,payload in [
        (read_remote_brief,'H138_manager_brief.json',{'schema':'H138-manager-brief-1','asof_tw':str(DAY),'status':'REVIEW_REQUIRED','findings':[]}),
        (read_remote_settlement,'H139_settlement.json',{'schema':'H139-research-settlement-1','asof_tw':str(DAY),'status':'BLOCKED_NO_VERIFIED_RESEARCH_DATA'}),
        (read_remote_recovery,'H139_recovery.json',{'schema':'H139-recovery-1','asof_tw':str(DAY),'status':'RETRY_FAILED_STILL_NOT_READY','attempts':1}),
        (read_remote_monitor,'H140_monitor.json',{'schema':'H140-ops-monitor-1','asof_tw':str(DAY),'status':'BLOCKED_NEEDS_OPERATOR','stages':{k:{} for k in STAGES}}),
    ]:
        assert reader(config=CFG,transport=API({name:_json_bytes(payload)}),asof=DAY)['status']==payload['status']


def _archives(root):
    folder=root/'godpick_h134_decision_vault';folder.mkdir(parents=True)
    snaps=[]
    for d in [date(2026,12,3),date(2026,12,4)]:
        b=build_snapshot(pd.DataFrame([{'股票代號':'2330','H126權威層別':'B｜觀察','H126研究資訊截止日':str(d),'H126最後研究分':60}]),research_day=d,source='LIVE_SESSION_H126',captured_at=datetime(d.year,d.month,d.day,19,tzinfo=TW))
        (folder/Path(b['path']).name).write_bytes(_json_bytes(b['payload']))
        snaps.append(b['payload'])
    return snaps


def test_alternate_root_selected_on_actual_data(tmp_path):
    source=tmp_path/'source';runtime=tmp_path/'runtime'
    _archives(runtime)
    data=source/'data'/'h116'; data.mkdir(parents=True)
    pd.DataFrame([{'code':'2330','date':d,'close':100} for d in ['2026-12-03','2026-12-04']]).to_csv(data/'verified_ohlc.csv',index=False)
    pd.DataFrame([{'date':d,'close':10000} for d in ['2026-12-03','2026-12-04']]).to_csv(data/'benchmark_ohlc.csv',index=False)
    result=sync(vault_root=runtime,market_root=runtime,alternate_market_root=source,output_root=runtime,asof=DAY)
    assert result['status']=='UPDATED_VERIFIED_INTERNAL_SHA_RESEARCH_ONLY'
    assert result['reason']['market_checkout']=='alternate'
    api=API({p.name:p.read_bytes() for p in (runtime/'data'/'h136').glob('*')})
    frames,meta=remote_cache(config=CFG,transport=api,asof=DAY)
    assert frames and meta['remote_readback']=='SHA256_VERIFIED_NOT_PIT'
    api.files['H136_stock.csv']+=b'corruption'
    frames,meta=remote_cache(config=CFG,transport=api,asof=DAY)
    assert not frames and meta['phase']=='VALIDATE'


def _batch(day=DAY):
    result={}
    for src in MARKET_URLS:
        rows=[{'code':'BENCHMARK' if src=='TAIEX' else str((2000 if src=='TWSE' else 3000)+i),'date':str(day),'close':100,'open':100,'high':100,'low':100,'exchange':src} for i in range(MIN_COUNTS[src])]
        result[src]={'source':src,'source_url':MARKET_URLS[src],'day':str(day),'rows':rows}
    return {'sources':result,'errors':{}}


def test_collect_same_day_and_no_rewrite(tmp_path):
    fn=lambda **kwargs:_batch()
    result=collect(tmp_path,clock=lambda:NOW,fetch=fn)
    assert result['status']=='H117_LOCAL_VERIFIED_READY_TO_PUBLISH' and len(result['publish_files'])==3
    before={n:(tmp_path/n).read_bytes() for n in result['publish_files']}
    assert collect(tmp_path,clock=lambda:NOW+timedelta(minutes=1),fetch=fn)['new_files']==0
    assert before=={n:(tmp_path/n).read_bytes() for n in before}
    def conflict(**kwargs):
        b=_batch();b['sources']['TWSE']['rows'][0]['close']=90;return b
    blocked=collect(tmp_path,clock=lambda:NOW,fetch=conflict)
    assert blocked['status']=='H117_COLLECTION_OR_READBACK_FAILED' and not blocked['publish_files']
    assert before=={n:(tmp_path/n).read_bytes() for n in before}


@pytest.mark.parametrize('kind',['before_eod','old','future','missing','midnight','duplicate'])
def test_collection_fails_closed(tmp_path,kind):
    current=NOW
    b=_batch()
    if kind=='before_eod':current=NOW.replace(hour=13)
    if kind=='old':b=_batch(DAY-timedelta(days=1))
    if kind=='future':b=_batch(DAY+timedelta(days=1))
    if kind=='missing':b['sources'].pop('TPEX');b['errors']['TPEX']='timeout'
    if kind=='duplicate':b['sources']['TWSE']['rows'][1]=b['sources']['TWSE']['rows'][0].copy()
    clock=Mock(side_effect=[current,NOW+timedelta(days=1)]) if kind=='midnight' else lambda:current
    fetch=Mock(return_value=b)
    r=collect(tmp_path,clock=clock,fetch=fetch)
    assert not r['publish_files'] and not list(tmp_path.rglob('*.json.gz'))
    if kind=='before_eod': fetch.assert_not_called()


def test_shared_credentials_nested_and_invalid_secret(monkeypatch):
    import godpick_h258r8_credentials as credentials
    monkeypatch.setattr(credentials, '_secrets', lambda st=None: ({'github':{'GITHUB_TOKEN':'nested-test','GITHUB_REPO_OWNER':'nested-owner','GITHUB_REPO_NAME':'nested-repo'}},False))
    for key in ('GITHUB_TOKEN','GITHUB_REPO_OWNER','GITHUB_REPO_NAME','GITHUB_RUNTIME_DATA_BRANCH','GITHUB_REPO_BRANCH'):
        monkeypatch.delenv(key, raising=False)
    cfg=research_github_config()
    assert cfg=={'owner':'nested-owner','repo':'nested-repo','branch':'runtime-data','token':'nested-test'}
    monkeypatch.setenv('GITHUB_TOKEN','old-env')
    monkeypatch.setattr(credentials, '_secrets', lambda st=None: ({'GITHUB_TOKEN':'placeholder'},False))
    assert research_github_config()['token']==''


def test_workflow_publication_guard():
    workflow=(Path(__file__).resolve().parents[1]/'.github/workflows/h136_research_data_hub.yml').read_text()
    assert "if: steps.official_eod.outcome == 'success'" in workflow
    assert 'git show "FETCH_HEAD:$file"' in workflow and '[[ "$local_hash" == "$remote_hash" ]]' in workflow
    assert '--alternate-market-root' in workflow and 'git add -f "data/h117/daily/TWSE/' in workflow
    assert 'git push --force' not in workflow
