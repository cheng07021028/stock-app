"""R18 regression: runtime guard, local loader failures, stale diagnostic truth."""
from __future__ import annotations
import ast
import json
import os
import sys
from collections.abc import Mapping
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import pytest
from godpick_h258r8_credentials import resolve_token, resolve_token_for_probe
from godpick_h162_github_auth_diagnostic import (
    current_public_config, old_local_failure_recovered, run_write_probe,
)

ROOT = Path(__file__).resolve().parents[1]
A = 'github_pat_synthetic_alpha_for_test_only'
B = 'github_pat_synthetic_beta_for_test_only'

class Loader(Mapping):
    def __init__(self, data=None, broken=False):
        self.data = data or {}
        self.broken = broken
    def __getitem__(self, key):
        if self.broken:
            raise RuntimeError('sensitive exception text must not be shown ' + A)
        return self.data[key]
    def __iter__(self):
        return iter(self.data)
    def __len__(self):
        return len(self.data)


def test_actual_bootstrap_guard_does_not_swallow_credential_failure(monkeypatch):
    # Execute the production installer in isolation, without importing UI,
    # pandas, utilities, or triggering its unrelated global installers.
    source = ast.parse((ROOT/'runtime_branch_bootstrap.py').read_text())
    install = next(n for n in source.body if isinstance(n, ast.FunctionDef)
                   and n.name == 'install_runtime_branch_guard')
    import typing
    ns = {'os': os, 'Any': typing.Any, '_BRANCH_KEYS': {'GITHUB_REPO_BRANCH','GITHUB_RUNTIME_DATA_BRANCH'},
          'RUNTIME_DATA_BRANCH': 'runtime-data'}
    exec(compile(ast.Module(body=[install],type_ignores=[]), '<bootstrap>', 'exec'), ns)
    class Secrets(Loader):
        pass
    fake = ModuleType('streamlit.runtime.secrets')
    fake.Secrets = Secrets
    monkeypatch.setitem(sys.modules,'streamlit.runtime.secrets',fake)
    with patch.dict(os.environ, {}):
        assert ns['install_runtime_branch_guard']()
        assert ns['install_runtime_branch_guard']()
        secret = Secrets(broken=True)
        with pytest.raises(RuntimeError):
            secret.get('GITHUB_TOKEN')
        assert secret.get('OPTIONAL_UI_SETTING', 'default') == 'default'
        assert secret.get('GITHUB_REPO_BRANCH') == 'runtime-data'
        assert secret['GITHUB_RUNTIME_DATA_BRANCH'] == 'runtime-data'
        assert resolve_token(secrets=secret,environ={})['state'] == 'SECRETS_UNAVAILABLE'
        secret.broken = False
        secret.data['GITHUB_TOKEN'] = A
        assert resolve_token(secrets=secret,environ={})['token'] == A


def test_old_swallowing_get_cannot_hide_loader_error():
    class LegacySecrets(Loader):
        def get(self,key,default=None):
            try:
                return super().get(key,default)
            except Exception:
                return default
    s = LegacySecrets(broken=True)
    assert s.get('GITHUB_TOKEN') is None
    assert resolve_token(secrets=s,environ={})['state'] == 'SECRETS_UNAVAILABLE'
    assert resolve_token(secrets=s,environ={'GITHUB_TOKEN':B})['token'] == B
    safe = current_public_config(secrets=s,environ={})
    assert safe['Secrets讀取異常'] is True
    assert A not in json.dumps(safe,ensure_ascii=False)


def test_probe_recovers_after_transient_loader_error():
    s=Loader(broken=True)
    delays=[]
    def recover(delay):
        delays.append(delay)
        s.broken=False
        s.data['GITHUB_TOKEN']=A
    result=resolve_token_for_probe(secrets=s,environ={},sleep=recover)
    assert result['token']==A and result['read_attempts']==2
    assert delays==[0.2]


def test_missing_key_is_not_loader_error_and_can_recover():
    s=Loader()
    assert resolve_token(secrets=s,environ={})['state']=='MISSING'
    delays=[]
    def recover(delay):
        delays.append(delay)
        if len(delays)==2:
            s.data['GITHUB_TOKEN']=A
    result=resolve_token_for_probe(secrets=s,environ={},sleep=recover)
    assert result['state']=='SECRETS_OK' and result['read_attempts']==3
    assert delays==[0.2,0.5]


def test_retry_exhaustion_is_honest_and_bounded():
    delays=[]
    result=resolve_token_for_probe(secrets=Loader(broken=True),environ={},sleep=delays.append)
    assert result['state']=='SECRETS_UNAVAILABLE' and not result['token']
    assert result['read_attempts']==3 and delays==[0.2,0.5]


def test_invalid_explicit_secret_never_uses_old_environment_or_retries():
    result=resolve_token_for_probe(secrets=Loader({'GITHUB_TOKEN':'******'}),
                                  environ={'GITHUB_TOKEN':B}, sleep=lambda _: pytest.fail('no retry'))
    assert result['state']=='SECRETS_INVALID' and result['read_attempts']==1 and not result['token']


def test_historical_local_error_only_retired_after_live_recovery():
    old={'ok':False,'config':{'憑證解析狀態':'MISSING'},'steps':[]}
    current=current_public_config(secrets=Loader({'GITHUB_TOKEN':A}),environ={})
    assert old_local_failure_recovered(old,current)
    assert not old_local_failure_recovered(old,current_public_config(secrets=Loader(),environ={}))
    assert not old_local_failure_recovered({**old,'steps':[{'HTTP':'401'}]},current)
    assert not old_local_failure_recovered({**old,'probe_path':'data/probe.json'},current)
    assert not old_local_failure_recovered({**old,'ok':True},current)
    assert 'token' not in json.dumps(current,ensure_ascii=False).lower()


def test_probe_read_and_write_share_one_credential_snapshot():
    # Existing diagnostic transport fixture validates the full disposable
    # create/read/delete protocol; a rotating source must not switch credentials.
    from test_h162_github_auth_diagnostic import FakeGitHub
    class Rotating(Loader):
        def __init__(self):
            super().__init__({'GITHUB_RUNTIME_DATA_BRANCH':'runtime-data'})
            self.token_reads=0
        def __getitem__(self,key):
            if key=='GITHUB_TOKEN':
                self.token_reads+=1
                return A if self.token_reads==1 else B
            return super().__getitem__(key)
    source=Rotating()
    transport=FakeGitHub()
    result=run_write_probe(secrets=source,environ={},transport=transport)
    assert result['ok'] and source.token_reads==1
    assert all(h['Authorization']=='Bearer '+A for h in transport.headers)
    assert A not in json.dumps(result,ensure_ascii=False)
    assert B not in json.dumps(result,ensure_ascii=False)


def test_page_live_diagnostic_keeps_admin_gate_and_labels_previous_probe():
    source=(ROOT/'pages/17_系統健康檢查.py').read_text()
    ast.parse(source)
    assert 'H258-R18｜目前本機憑證讀取狀態' in source
    assert '上次人工授權測試' in source
    assert '_h162_old_local_failure_recovered(_h162_report, _h162_live)' in source
    assert '!= "admin"' in source
