"""R20: preserve live Secrets across headless imports; safe structure diagnostics."""
import sys
import json
from types import ModuleType
from pathlib import Path

import pytest
from godpick_headless_page_loader import HeadlessStreamlit, load_page_namespace
from godpick_h258r8_credentials import resolve_token, inspect_secret_structure
from godpick_h162_github_auth_diagnostic import current_public_config

A = 'github_pat_synthetic_a_only_for_tests'
B = 'github_pat_synthetic_b_only_for_tests'

@pytest.fixture
def live_module(monkeypatch):
    module = ModuleType('streamlit')
    module.secrets = {'github': {'GITHUB_TOKEN': A}}
    monkeypatch.setitem(sys.modules, 'streamlit', module)
    monkeypatch.delitem(sys.modules, 'streamlit.runtime.secrets', raising=False)
    return module


def test_headless_proxy_reads_live_and_rotates(live_module):
    shim = HeadlessStreamlit()
    assert resolve_token(st=shim, environ={})['token'] == A
    live_module.secrets = {'GITHUB_TOKEN': B}
    assert resolve_token(st=shim, environ={})['token'] == B
    live_module.secrets = {}
    assert resolve_token(st=shim, environ={})['state'] == 'MISSING'


def test_import_during_swap_still_has_live_secret_after_restore(live_module, tmp_path):
    page = tmp_path / 'test_page.py'
    page.write_text('import importlib\nheld = importlib.import_module("streamlit")\ninside = held.secrets["github"]["GITHUB_TOKEN"]\n')
    ns = load_page_namespace(page)
    assert ns['inside'] == A
    assert sys.modules['streamlit'] is live_module
    assert resolve_token(st=ns['held'], environ={})['token'] == A
    live_module.secrets = {'GITHUB_TOKEN': B}
    assert resolve_token(st=ns['held'], environ={})['token'] == B


def test_restores_after_page_failure(live_module, tmp_path):
    page = tmp_path / 'test_page.py'
    page.write_text('raise RuntimeError("synthetic")\n')
    with pytest.raises(RuntimeError):
        load_page_namespace(page)
    assert sys.modules['streamlit'] is live_module


def test_ci_environment_only(monkeypatch):
    monkeypatch.delitem(sys.modules, 'streamlit', raising=False)
    monkeypatch.delitem(sys.modules, 'streamlit.runtime.secrets', raising=False)
    shim = HeadlessStreamlit()
    assert resolve_token(st=shim, environ={'GITHUB_TOKEN': B})['state'] == 'ENV_FALLBACK'
    assert resolve_token(st=shim, environ={})['state'] == 'MISSING'


def test_singleton_delegates_while_shim_is_active(live_module, monkeypatch):
    runtime = ModuleType('streamlit.runtime.secrets')
    runtime.secrets_singleton = {'GITHUB_TOKEN': B}
    monkeypatch.setitem(sys.modules, 'streamlit.runtime.secrets', runtime)
    shim = HeadlessStreamlit()
    assert resolve_token(st=shim, environ={})['token'] == B


def test_structure_empty_vs_known_keys():
    empty = current_public_config(secrets={}, environ={})
    partial = current_public_config(secrets={'GITHUB_REPO_NAME': 'stock-app'}, environ={})
    assert empty['Secrets最上層鍵數'] == 0
    assert empty['已識別非機密GitHub設定鍵數'] == 0
    assert partial['Secrets最上層鍵數'] == 1
    assert partial['已識別非機密GitHub設定鍵數'] == 1
    assert partial['憑證解析狀態'] == 'MISSING'


def test_unrelated_nested_keys_only_diagnosed_not_used():
    data = {'another_private_section': {'GITHUB_TOKEN': A}, 'GITHUB_token': B}
    report = current_public_config(secrets=data, environ={})
    assert report['其他區段疑似Token鍵數'] == 1
    assert report['大小寫或空白差異鍵數'] == 1
    assert report['憑證解析狀態'] == 'MISSING'
    text = json.dumps(report, ensure_ascii=False)
    assert all(value not in text for value in (A, B, 'another_private_section'))


def test_explicit_invalid_still_never_uses_old_environment():
    assert resolve_token(secrets={'github': {'GITHUB_TOKEN': '***'}}, environ={'GITHUB_TOKEN': B})['state'] == 'SECRETS_INVALID'


def test_key_enumeration_error_never_leaks():
    class Broken(dict):
        def keys(self):
            raise RuntimeError(A)
    report = current_public_config(secrets=Broken(), environ={})
    assert report['Secrets結構檢查異常'] is True
    assert A not in json.dumps(report, ensure_ascii=False)
