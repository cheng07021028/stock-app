from types import ModuleType, SimpleNamespace
import sys, json
import pytest
from godpick_h258r8_credentials import resolve_token, setting
from godpick_h258r31_page10 import run, TASK_LABELS, render_auth_check
from godpick_h162_github_auth_diagnostic import run_readonly_probe

TOKEN='github_pat_synthetic_r37_test_only'
OLD='github_pat_synthetic_r37_old_only'
class Secrets(dict): pass

def install(monkeypatch, data):
    runtime=ModuleType('streamlit.runtime.secrets')
    runtime.Secrets=Secrets
    runtime.secrets_singleton=Secrets(data)
    live=ModuleType('streamlit');live.secrets={};live._stock_app_headless_shim=True
    monkeypatch.setitem(sys.modules,'streamlit.runtime.secrets',runtime)
    monkeypatch.setitem(sys.modules,'streamlit',live)
    return runtime,live

def test_canonical_singleton_survives_shim(monkeypatch):
    r,s=install(monkeypatch,{'GITHUB_TOKEN':TOKEN,'GITHUB_REPO_NAME':'stock-app'})
    assert resolve_token(st=s,environ={})['token']==TOKEN
    assert resolve_token(environ={})['token']==TOKEN
    assert setting('GITHUB_REPO_NAME',st=s,environ={})=='stock-app'
    r.secrets_singleton['GITHUB_TOKEN']=OLD
    assert resolve_token(st=s,environ={})['token']==OLD
    r.secrets_singleton.clear()
    assert resolve_token(st=s,environ={})['state']=='MISSING'

def test_invalid_canonical_never_uses_old_token(monkeypatch):
    r,s=install(monkeypatch,{'GITHUB_TOKEN':'***'})
    s.secrets={'GITHUB_TOKEN':OLD}
    assert resolve_token(st=s,environ={'GITHUB_TOKEN':OLD})['state']=='SECRETS_INVALID'

def test_explicit_injected_secrets_are_isolated(monkeypatch):
    install(monkeypatch,{'GITHUB_TOKEN':TOKEN})
    assert resolve_token(secrets={},environ={})['state']=='MISSING'
    assert resolve_token(st=SimpleNamespace(secrets={}),environ={})['state']=='MISSING'

def test_real_missing_blocks_all_three_and_returns_safe_receipt(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    r,s=install(monkeypatch,{'other':{'GITHUB_TOKEN':TOKEN}})
    for k in TASK_LABELS:
        result=run(k,st=s,task_fn=lambda *a,**kw:pytest.fail('must not run'))
        assert result['status']=='BLOCKED' and result['failed_phase']==1
        assert result['credential_diagnostic']['structure']['misplaced_token_keys']==1
        assert TOKEN not in json.dumps(result)

def test_readonly_probe_passes_actual_ui_without_writes(monkeypatch):
    calls=[]
    class Transport:
        def get(self,url,**kw):
            calls.append(url)
            assert kw['headers']['Authorization']=='Bearer '+TOKEN
            return SimpleNamespace(status_code=200)
    result=run_readonly_probe(st=SimpleNamespace(secrets={'GITHUB_TOKEN':TOKEN}),environ={},transport=Transport())
    assert result['ok'] and len(calls)==2 and TOKEN not in json.dumps(result)
