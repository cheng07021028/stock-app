import json
import subprocess
from types import SimpleNamespace
from pathlib import Path
from godpick_h258r8_credentials import inspect_secret_structure, resolve_token
from godpick_h162_github_auth_diagnostic import run_readonly_probe
from godpick_h258r31_page10 import run, TASK_LABELS, render_deployment_hint
from tools.h258r44_secret_guard import check

TOKEN='github_pat_synthetic_r44_only'

def test_postgres_only_is_explicit_without_leaking(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    st=SimpleNamespace(secrets={'postgres':{'password':'synthetic-db-password'}})
    for kind in TASK_LABELS:
        def fail(*args,**kwargs): raise AssertionError('must not run')
        result=run(kind,st=st,task_fn=fail)
        assert result['status']=='BLOCKED' and result['failed_phase']==1
        assert result['credential_diagnostic']['structure']['postgres_only'] is True
        assert '[postgres]' in result['message']
        assert 'synthetic-db-password' not in json.dumps(result)
    report=run_readonly_probe(st=st,environ={})
    assert not report['ok'] and not report['steps']
    assert report['config']['僅有postgres區段']

def test_restored_token_runs_all_three_without_storing_secret(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    st=SimpleNamespace(secrets={'postgres':{},'GITHUB_TOKEN':TOKEN},session_state={})
    seen=[]
    def task(kind,cfg,*,r10):
        seen.append(kind)
        return {'ok':True,'warning':True,'message':'pending','details':{}}
    for kind in TASK_LABELS:
        r=run(kind,st=st,task_fn=task)
        assert r['status']=='WARNING' and TOKEN not in json.dumps(r)
    assert seen==list(TASK_LABELS) and not st.session_state

def test_other_section_not_postgres_only():
    assert not inspect_secret_structure({'other':{}})['postgres_only']
    assert not inspect_secret_structure({'postgres':{},'other':{}})['postgres_only']
    assert resolve_token(secrets={'postgres':{'GITHUB_TOKEN':TOKEN}},environ={})['state']=='MISSING'

def test_hint_only_when_missing(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    seen=[]
    st=SimpleNamespace(secrets={'postgres':{}},warning=seen.append,caption=seen.append)
    render_deployment_hint(st)
    assert len(seen)==2 and '[postgres]' in seen[0]
    st.secrets={'GITHUB_TOKEN':TOKEN}
    render_deployment_hint(st)
    assert len(seen)==2

def test_guard_tracks_only_index_and_preserves_local_file(tmp_path):
    subprocess.run(['git','init','-q'],cwd=tmp_path,check=True)
    p=tmp_path/'.streamlit/secrets.toml';p.parent.mkdir();p.write_text('fake')
    assert check(tmp_path)
    subprocess.run(['git','add',str(p)],cwd=tmp_path,check=True)
    assert not check(tmp_path)
    subprocess.run(['git','rm','--cached',str(p)],cwd=tmp_path,check=True,capture_output=True)
    (tmp_path/'.gitignore').write_text((Path(__file__).resolve().parents[1]/'.gitignore').read_text())
    subprocess.run(['git','add','.'],cwd=tmp_path,check=True)
    assert check(tmp_path) and p.read_text()=='fake'
