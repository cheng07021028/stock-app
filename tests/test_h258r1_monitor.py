"""R1 read-only monitoring recovery and 404 regression."""
from types import SimpleNamespace
from contextlib import nullcontext
from unittest.mock import patch
import pytest
import godpick_h250r6_monitor as m
from godpick_h250r5_manual import active_manual

RID='20261130-'+'a'*32
OTHER='20261130-'+'b'*32
LABELS={'stock_master':'09','godpick_recommendation':'07'}
PLAN=list(LABELS)

def row(rid=RID,owner='123.1',state='CLAIMED',mode=m.MODE):
    return {'id':rid,'mode':mode,'owner':owner,'state':state,'jobs':{},'created_at':'2026-11-30T12:00:00+08:00'}

def snap(run='123',attempt='1',**kw):
    return {'available':True,'run_id':run,'attempt':attempt,'status':'queued',**kw}

def test_404_not_link():
    api=SimpleNamespace(base='https://api.github.com/repos/o/r')
    assert not m.verified_run_url(api,{'available':False,'error':'HTTP 404'},'123')
    assert not m.verified_run_url(api,snap('456'),'123')
    assert m.verified_run_url(api,snap(),'123')=='https://github.com/o/r/actions/runs/123'

def test_exact_recovery():
    assert m.exact_recovery([row(),row(OTHER,'456.1')],'123')['id']==RID
    assert m.exact_recovery([row(OTHER,'456.1')],'123') is None
    assert m.exact_recovery([row(),row(OTHER)],'123') is None
    assert m.exact_recovery([row(mode='stock_master')],'123') is None

@pytest.mark.parametrize('probe,recovery,expected',[
    ('',{'available':True,'rows':[]},True),
    ('',{'available':True,'rows':[row(state='VERIFIED')]},True),
    ('',{'available':True,'rows':[row()]},False),
    ('',{'available':False},False),
    (None,{'available':True,'rows':[]},False),
    ('456',{'available':True,'rows':[]},False),
])
def test_release_only_local_legacy(probe,recovery,expected):
    receipt={'ok':True,'run_id':'123'}
    assert m.may_release_legacy(receipt,{'available':False},probe,recovery)==expected
    assert not m.may_release_legacy({**receipt,'request_id':RID},{},probe,recovery)
    assert not m.may_release_legacy(receipt,snap(),probe,recovery)

def test_exact_title_recovery():
    class API:
        def get(self,path,**kw):
            return {'id':123,'path':m.WORKFLOW+'@refs/heads/main','event':'workflow_dispatch','display_title':'Central | force_enabled_jobs | h249_'+RID,'run_attempt':1,'status':'queued'},''
    assert m.snapshot(API(),'123')['request_id']==RID
    assert not m.request_from_title({'display_title':'Central | due_only | h249_'+RID})
    assert not m.request_from_title({'display_title':'Central | force_enabled_jobs | h249_'+RID+' extra'})

class UI:
    def __init__(self,receipt=None):
        self.session_state={'_r5_receipt':receipt} if receipt else {}
        self.secrets={'GITHUB_TOKEN':'fake','GITHUB_REPO_OWNER':'o','GITHUB_REPO_NAME':'r'}
        self.messages=[];self.buttons={}
    def __getattr__(self,key):
        if key=='fragment':return None
        return lambda *a,**kw:self.messages.append((key,a,kw))
    def button(self,label,**kw):self.buttons[kw.get('key')]=kw;return False
    def checkbox(self,*a,**kw):return False
    def columns(self,n):return [self]*n
    def expander(self,*a,**kw):return nullcontext()

def render(st,ss,rows=(),queue=None,probe=''):
    def dispatch(**kw):pytest.fail('monitor unexpectedly dispatched')
    with patch.object(m,'get_snapshot',side_effect=ss) as lookup,patch.object(m,'recent_requests',return_value={'available':True,'rows':list(rows)}),patch.object(m,'get_queue_snapshot',return_value=queue or {'available':False}):
        m.render_panel(st,{},LABELS,dispatch,lambda *a:PLAN,lambda **kw:(probe,''))
        return lookup

def test_render_404_disables_dispatch_and_offers_safe_clear():
    st=UI({'run_id':'46395869418','ok':True})
    render(st,lambda *a,**k:{'available':False,'error':'HTTP 404'})
    msgs=str(st.messages)
    assert 'HTTP 404' in msgs and '/actions/runs/46395869418' not in msgs
    assert st.buttons['h250r5_force_enabled']['disabled']
    assert 'h250r6_ack_unknown' in st.buttons
    assert st.buttons['h250r6_ack_unknown']['disabled']

def test_render_recovers_exact_owner_only():
    st=UI({'run_id':'123','ok':True});r=row()
    lookup=render(st,lambda *a,**k: snap() if k.get('queue_owner') else {'available':False,'error':'HTTP 404'},[r,row(OTHER,'456.1')],{'available':True,'row':r})
    assert st.session_state['_r5_receipt']['request_id']==RID
    assert lookup.call_args.kwargs['queue_owner']=='123.1'
    assert 'https://github.com/o/r/actions/runs/123' in str(st.messages)

def test_render_queue_wake_id_not_claimed():
    st=UI({'run_id':'123','request_id':RID,'ok':True});r=row(owner='',state='QUEUED')
    lookup=render(st,lambda *a,**k:pytest.fail('unclaimed wake must not be looked up as execution'),queue={'available':True,'row':r})
    assert not lookup.called and '非已認領 Run' in str(st.messages)
    assert st.buttons['h250r5_force_enabled']['disabled']

def test_render_no_stale_history_reattach_after_clear():
    st=UI();st.session_state['_r6_runtime_status']={'last_force_enabled_batch':{'batch_id':'123.1'}}
    lookup=render(st,lambda *a,**k:pytest.fail('historical status not current request'))
    assert not lookup.called and not st.buttons['h250r5_force_enabled']['disabled']

def test_render_active_queue_title_tracks_actual_claim():
    st=UI({'run_id':'123','ok':True});r=row(owner='456.2')
    lookup=render(st,lambda *a,**k:snap('456','2') if k.get('queue_owner') else snap(request_id=RID),queue={'available':True,'row':r})
    assert st.session_state['_r5_receipt']['request_id']==RID
    assert lookup.call_args.kwargs['queue_owner']=='456.2'
    assert 'https://github.com/o/r/actions/runs/456' in str(st.messages)
    assert 'https://github.com/o/r/actions/runs/123' not in str(st.messages)

def test_due_only_title_never_matches_manual():
    response=SimpleNamespace(status_code=200,json=lambda:{'workflow_runs':[{'id':123,'status':'queued','display_title':'Central | due_only | page17_h250r5_force_enabled'}]})
    assert active_manual(token='x',owner='o',repo='r',http_get=lambda *a,**k:response)[0]==''
