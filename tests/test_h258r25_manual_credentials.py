"""R25: one live credential resolver and explicit click-time preflight."""
import json
from unittest.mock import patch
from types import SimpleNamespace
import pytest
import godpick_h250r6_monitor as monitor
from godpick_h162_github_auth_diagnostic import resolve_config
import godpick_h258r8_credentials as cred
from godpick_auto_scheduler import JOB_LABELS
from test_h258r1_monitor import UI, RID

A='github_pat_synthetic_r25_only'
B='github_pat_synthetic_r25_replaced'

class ClickUI(UI):
    def button(self,label,**kw):
        super().button(label,**kw)
        return kw.get('key')=='h250r5_force_enabled'


def render(st,dispatch):
    with patch.object(monitor,'recent_requests',return_value={'available':False,'rows':[]}):
        monitor.render_panel(st,{},JOB_LABELS,dispatch,lambda *a:pytest.fail('central plan'),lambda **kw:('',''),full_scope=True)


def test_shared_resolution_root_and_nested(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    for secrets in ({'GITHUB_TOKEN':A}, {'github':{'GITHUB_TOKEN':A}}):
        st=SimpleNamespace(secrets=secrets)
        cfg,summary,error=monitor.dispatch_credentials(st)
        assert not error and cfg['token']==A==resolve_config(secrets=secrets)['token']
        assert cfg['branch']=='runtime-data' and cfg['code_branch']=='main'
        assert A not in summary


def test_click_reacquires_missing_initial_token(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    st=ClickUI();st.secrets={}
    first=monitor.credentials
    def initial(st):
        old=first(st);st.secrets={'GITHUB_TOKEN':A};return old
    calls=[]
    def dispatch(**kw):
        calls.append(kw);kw['receipt'].update(request_id=RID);return True,'accepted'
    with patch.object(monitor,'credentials',side_effect=initial):render(st,dispatch)
    assert len(calls)==1 and calls[0]['token']==A
    assert st.session_state['_r5_receipt']['request_id']==RID
    assert A not in str(st.session_state) and A not in str(st.messages)


def test_click_retries_live_secret_after_missing(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    st=ClickUI();st.secrets={};delays=[]
    original=cred.resolve_token_for_probe
    def recover(delay):
        delays.append(delay);st.secrets={'GITHUB_TOKEN':A}
    monkeypatch.setattr(cred,'resolve_token_for_probe',lambda **kw:original(**kw,sleep=recover))
    calls=[]
    def dispatch(**kw):calls.append(kw);return True,'accepted'
    render(st,dispatch)
    assert delays==[.2] and len(calls)==1 and calls[0]['token']==A
    assert '本次讀取 2 次' in st.session_state['_r5_receipt']['auth_check']


def test_click_does_not_reuse_pre_render_token(monkeypatch):
    st=ClickUI();st.secrets={'GITHUB_TOKEN':A}
    def initial(st):
        st.secrets={'GITHUB_TOKEN':B};return A,'cheng07021028','stock-app'
    calls=[]
    with patch.object(monitor,'credentials',side_effect=initial):render(st,lambda **kw:(calls.append(kw) or (True,'accepted')))
    assert len(calls)==1 and calls[0]['token']==B


def test_missing_is_known_local_failure_and_no_dispatch(monkeypatch):
    monkeypatch.delenv('GITHUB_TOKEN',raising=False)
    st=ClickUI();st.secrets={}
    original=cred.resolve_token_for_probe
    monkeypatch.setattr(cred,'resolve_token_for_probe',lambda **kw:original(**kw,sleep=lambda _:None))
    render(st,lambda **kw:pytest.fail('must not dispatch'))
    r=st.session_state['_r5_receipt'];assert r['not_started'] and not r['uncertain'] and 'request_id' not in r
    assert 'MISSING' in r['auth_check'] and '本次讀取 3 次' in r['auth_check']
    assert '未派工' in monitor.progress_text({'plan':[1]*14,'finished':0,'origin':'設定預覽'},r,'')


def test_invalid_explicit_token_does_not_fall_back_or_leak(monkeypatch):
    monkeypatch.setenv('GITHUB_TOKEN',B)
    st=ClickUI();st.secrets={'GITHUB_TOKEN':'******'}
    render(st,lambda **kw:pytest.fail('must not dispatch'))
    r=st.session_state['_r5_receipt'];assert 'SECRETS_INVALID' in r['auth_check'] and '本次讀取 1 次' in r['auth_check']
    assert B not in json.dumps(r,ensure_ascii=False) and B not in str(st.messages)


@pytest.mark.parametrize('key,value',[('GITHUB_CODE_BRANCH','dev'),('GITHUB_RUNTIME_DATA_BRANCH','main'),('GITHUB_REPO_NAME','not/a/repo')])
def test_config_validation_distinguished_from_missing(key,value):
    st=SimpleNamespace(secrets={'GITHUB_TOKEN':A,key:value})
    # Config setting honors the environment, so explicitly remove competing env.
    with patch.dict('os.environ',{},clear=True):
        cfg,summary,error=monitor.dispatch_credentials(st)
    assert cfg['token']==A and 'SECRETS_OK' in summary and error
