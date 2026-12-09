from pathlib import Path
import ast
import json
from godpick_scheduler_wakeup_service import dispatch_with_preflight, dispatch_scheduler_wakeup

TOKEN = 'github_pat_synthetic_test_r6'

class DelayedSecrets(dict):
    def __init__(self):
        super().__init__(GITHUB_TOKEN=TOKEN)
        self.reads=0
    def __getitem__(self,k):
        if k=='GITHUB_TOKEN':
            self.reads+=1
            if self.reads<3: raise KeyError(k)
        return super().__getitem__(k)

def test_missing_never_dispatches_or_creates_queue():
    for job in ('','official_factors','h248_retry_due','full_refresh_and_recommend'):
        receipt={'old':True}; sleeps=[]
        def forbidden(**kw): raise AssertionError('must not dispatch')
        ok,msg=dispatch_with_preflight(dispatcher=forbidden,secrets={'postgres':{'password':'test-db-secret'}},environ={},manual_job=job,receipt=receipt,sleep=sleeps.append)
        assert not ok and receipt['credential_state']=='MISSING' and receipt['read_attempts']==3
        assert '[postgres]' in msg and 'test-db-secret' not in msg+json.dumps(receipt)
        assert sleeps==[.2,.5] and 'old' not in receipt and 'request_id' not in receipt

def test_delayed_secret_then_one_dispatch():
    calls=[]; receipt={}; sleeps=[]
    def dispatch(**kw):
        calls.append(kw);kw['receipt'].update(run_id='123',http_status=200)
        return True,'accepted'
    ok,msg=dispatch_with_preflight(dispatcher=dispatch,secrets=DelayedSecrets(),environ={},receipt=receipt,sleep=sleeps.append)
    assert ok and len(calls)==1 and calls[0]['token']==TOKEN
    assert receipt=={'credential_state':'SECRETS_OK','read_attempts':3,'run_id':'123','http_status':200}
    assert TOKEN not in msg+json.dumps(receipt)

def test_explicit_invalid_no_env_fallback_or_dispatch():
    calls=[]; sleeps=[]; receipt={}
    ok,msg=dispatch_with_preflight(dispatcher=lambda **kw:calls.append(kw),secrets={'GITHUB_TOKEN':'placeholder'},environ={'GITHUB_TOKEN':TOKEN},receipt=receipt,sleep=sleeps.append)
    assert not ok and not calls and not sleeps and receipt['credential_state']=='SECRETS_INVALID'

def test_environment_and_nested_valid():
    for secrets,env,state in [({}, {'GITHUB_TOKEN':TOKEN},'ENV_FALLBACK'),({'github':{'GITHUB_TOKEN':TOKEN,'GITHUB_REPO_OWNER':'custom'}},{},'SECRETS_OK')]:
        calls=[]; receipt={}
        def dispatch(**kw): calls.append(kw); return True,'accepted'
        ok,msg=dispatch_with_preflight(dispatcher=dispatch,secrets=secrets,environ=env,receipt=receipt,manual_job='official_factors')
        assert ok and len(calls)==1 and calls[0]['manual_job']=='official_factors' and receipt['credential_state']==state
        assert calls[0]['owner']==('custom' if 'github' in secrets else 'cheng07021028')

def test_auto_missing_no_sleep():
    calls=[]; sleeps=[]; receipt={}
    ok,msg=dispatch_with_preflight(dispatcher=lambda **kw:calls.append(kw),secrets={},environ={},manual=False,receipt=receipt,sleep=sleeps.append)
    assert not ok and not calls and not sleeps and receipt['read_attempts']==1

def test_no_secret_in_failure_or_message_and_no_retry():
    for failure in (True,False):
        calls=[]
        def dispatch(**kw):
            calls.append(kw)
            if failure: raise RuntimeError(TOKEN)
            return False,TOKEN
        ok,msg=dispatch_with_preflight(dispatcher=dispatch,secrets={'GITHUB_TOKEN':TOKEN},environ={})
        assert not ok and len(calls)==1 and TOKEN not in msg

def test_no_token_low_level_no_network():
    calls=[]
    ok,msg=dispatch_scheduler_wakeup(token='',owner='a',repo='b',http_post=lambda *a,**kw:calls.append(kw))
    assert not ok and not calls and '另行核實' in msg

def test_page_all_four_dispatch_routes_use_preflight():
    p=Path(__file__).resolve().parents[1]/'pages/17_系統健康檢查.py'
    t=ast.parse(p.read_text())
    funcs={n.name:n for n in ast.walk(t) if isinstance(n,ast.FunctionDef)}
    for name in ('_h159_dispatch_central','_dispatch_page17_autocatchup','_dispatch_h71_official_factor_worker','_h156_dispatch_refresh'):
        calls=[n for n in ast.walk(funcs[name]) if isinstance(n,ast.Call) and isinstance(n.func,ast.Name) and n.func.id=='_r6_dispatch_preflight']
        assert len(calls)==1
        assert next(k.value.value for k in calls[0].keywords if k.arg=='manual')==(name!='_dispatch_page17_autocatchup')
