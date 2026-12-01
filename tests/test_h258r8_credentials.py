from __future__ import annotations
import ast
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
import pytest
from godpick_h258r8_credentials import resolve_token, setting
from godpick_h162_github_auth_diagnostic import resolve_config, public_config, run_readonly_probe

ROOT=Path(__file__).resolve().parents[1]
A='github_pat_test_only_alpha_1234567890'
B='ghp_test_only_beta_1234567890'

class LazySecrets:
    def __init__(self, data): self.data=data
    def __bool__(self): raise RuntimeError('must not test truthiness')
    def get(self, name, default): return self.data.get(name, default)

class Unavailable:
    def get(self, key, default): raise RuntimeError('SECRET VALUE MUST NOT LEAK')

def test_lazy_secrets_no_bool():
    assert resolve_token(secrets=LazySecrets({'GITHUB_TOKEN':A}),environ={})['token']==A

@pytest.mark.parametrize('value',['','**********','••••••','在此填入完整的實際Token','<your-token>',None,123])
def test_explicit_invalid_does_not_select_stale_env(value):
    c=resolve_token(secrets={'GITHUB_TOKEN':value},environ={'GITHUB_TOKEN':B})
    assert c['state']=='SECRETS_INVALID' and not c['token']

def test_environment_fallback_only_when_absent_or_unreadable():
    for secret in ({}, Unavailable()):
        c=resolve_token(secrets=secret,environ={'GITHUB_TOKEN':B})
        assert c['state']=='ENV_FALLBACK' and c['token']==B

def test_supported_section_and_root_precedence():
    nested={'github':{'GITHUB_TOKEN':A,'GITHUB_REPO_NAME':'stock-app'}}
    assert resolve_token(secrets=nested,environ={})['secret_location']=='github'
    assert setting('GITHUB_TOKEN',secrets={**nested,'GITHUB_TOKEN':B},environ={})==B
    assert setting('GITHUB_REPO_NAME',secrets=nested,environ={})=='stock-app'

def test_misplaced_postgres_section_does_not_extract_secret():
    c=resolve_token(secrets={'postgres':{'GITHUB_TOKEN':A}},environ={})
    assert c['state']=='MISSING' and not c['token']

def test_unavailable_diagnostic_does_not_leak_exception():
    c=run_readonly_probe(secrets=Unavailable(),environ={})
    assert not c['ok'] and not c['steps']
    text=json.dumps(c,ensure_ascii=False)
    assert 'SECRETS_UNAVAILABLE' in text and 'SECRET VALUE MUST NOT LEAK' not in text

def test_public_report_never_contains_credentials():
    c=resolve_config(secrets={'GITHUB_TOKEN':A},environ={'GITHUB_TOKEN':B})
    s=json.dumps(public_config(c),ensure_ascii=False)
    assert A not in s and B not in s and c['sources_conflict']

def test_no_cache_on_rotation():
    st=SimpleNamespace(secrets={'GITHUB_TOKEN':A})
    assert setting('GITHUB_TOKEN',st=st,environ={})==A
    st.secrets={'GITHUB_TOKEN':B}
    assert setting('GITHUB_TOKEN',st=st,environ={})==B
    st.secrets={}
    assert setting('GITHUB_TOKEN',st=st,environ={})==''

def test_restart_fresh_process_reads_only_current_environment():
    code='from godpick_h258r8_credentials import resolve_token; import os; c=resolve_token(secrets={}); print(c["state"],int(c["token"]==os.environ["EXPECTED_TEST_VALUE"]))'
    for t in (A,B):
        proc=subprocess.run([sys.executable,'-c',code],cwd=ROOT,env={**os.environ,'GITHUB_TOKEN':t,'EXPECTED_TEST_VALUE':t},capture_output=True,text=True,check=True,timeout=15)
        assert proc.stdout.strip()=='ENV_FALLBACK 1' and t not in proc.stdout

def test_ui_monitor_and_persistence_share_effective_token():
    from godpick_h250r6_monitor import credentials
    st=SimpleNamespace(secrets={'GITHUB_TOKEN':A})
    with patch.dict(os.environ,{'GITHUB_TOKEN':B}):
        assert credentials(st)[0]==A
        fn=next(n for n in ast.parse((ROOT/'godpick_persistence_service.py').read_text()).body if isinstance(n,ast.FunctionDef) and n.name=='_secret')
        ns={'os':os,'st':st,'_safe_str':lambda x:str(x or '').strip()}
        exec(compile(ast.Module(body=[fn],type_ignores=[]),'<isolated>','exec'),ns)
        assert ns['_secret']('GITHUB_TOKEN')==A
        assert resolve_config(secrets=st.secrets)['token']==A
        st.secrets={}
        assert credentials(st)[0]==ns['_secret']('GITHUB_TOKEN')==B

def test_explicit_main_runtime_is_still_blocked():
    c=run_readonly_probe(secrets={'GITHUB_TOKEN':A,'GITHUB_RUNTIME_DATA_BRANCH':'main'},environ={})
    assert not c['ok'] and not c['steps']
