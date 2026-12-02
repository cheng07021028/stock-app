"""R14: actual progress from button click, before claim and after remote return."""
from unittest.mock import patch
import pytest
import godpick_h250r6_monitor as m
from test_h258r1_monitor import UI, RID, OTHER, LABELS, PLAN, row


def run(rid=RID, ident=123, status='queued', **kw):
    return {'id':ident,'run_attempt':1,'path':m.DIRECT_WORKFLOW,'event':'workflow_dispatch',
            'display_title':'Direct | force_enabled_jobs | '+rid,'head_branch':'main','status':status,**kw}

class FakeAPI:
    base='https://api.github.com/repos/o/r'
    def __init__(self,runs):self.runs=runs
    def get(self,path,**kw):return {'workflow_runs':self.runs},''


def test_discover_only_exact_request():
    assert m.discover_direct_run(FakeAPI([run(OTHER,456),run()]),RID)==('123','')
    assert m.discover_direct_run(FakeAPI([run(OTHER,456)]),RID)[0]==''
    assert m.discover_direct_run(FakeAPI([run(),run(ident=456)]),RID)[0]==''
    assert m.discover_direct_run(FakeAPI([{**run(),'head_branch':'other'}]),RID)[0]==''
    assert m.discover_direct_run(FakeAPI([{**run(),'path':m.WORKFLOW}]),RID)[0]==''


def test_preclaim_discards_business_telemetry():
    st=UI();api=FakeAPI([run()]);snap={'available':True,'run_id':'123','attempt':'1','request_id':RID,'workflow':m.DIRECT_WORKFLOW,'status':'in_progress','phase':'Install','progress':{'forged':True}}
    with patch.object(m,'get_snapshot',return_value=snap):
        rid,v,_=m.preclaim_snapshot(st,api,RID)
    assert rid=='123' and v['preclaim'] and v['progress'] is None and v['phase']=='Install'
    st=UI()
    with patch.object(m,'get_snapshot',return_value={**snap,'request_id':OTHER}):
        assert m.preclaim_snapshot(st,api,RID)[0]==''


def render(st,qr=None,ss=None,pre=None,dispatch=None,probe=''):
    with patch.object(m,'get_queue_snapshot',return_value={'available':True,'row':qr} if qr else {'available':False}),patch.object(m,'get_snapshot',return_value=ss or {}),patch.object(m,'preclaim_snapshot',return_value=pre or ('',{},'尚未找到本次專用 Run')),patch.object(m,'recent_requests',return_value={'available':True,'rows':[]}):
        m.render_panel(st,{},LABELS,dispatch or (lambda **kw:pytest.fail('unexpected dispatch')),lambda *a:PLAN,lambda **kw:(probe,''))


def progress(st):return [a for k,a,kw in st.messages if k=='progress']

def test_idle_bar():
    st=UI();render(st)
    assert progress(st)==[(0.0,)] and '尚未派工' in str(st.messages)


def test_queued_without_run_still_has_bar():
    st=UI({'ok':True,'request_id':RID,'message':'已受理'});r={**row(owner='',state='QUEUED'),'route':'direct_r13'}
    render(st,r)
    assert progress(st)==[(0.0,)] and '尚未找到本次專用 Run' in str(st.messages)
    assert st.buttons['h250r5_force_enabled']['disabled']


def test_preflight_run_visible_and_no_duplicate():
    st=UI({'ok':True,'request_id':RID});r={**row(owner='',state='QUEUED'),'route':'direct_r13'}
    ss={'available':True,'run_id':'123','attempt':'1','status':'in_progress','workflow':m.DIRECT_WORKFLOW,'request_id':RID,'preclaim':True,'phase':'Install dependencies'}
    render(st,r,pre=('123',ss,''))
    assert progress(st)==[(0.0,)] and 'Install dependencies' in str(st.messages)
    assert 'https://github.com/o/r/actions/runs/123' in str(st.messages)
    assert st.buttons['h258r13_resubmit']['disabled']


def test_preflight_failure_visible():
    st=UI({'ok':True,'request_id':RID});r={**row(owner='',state='QUEUED'),'route':'direct_r13'}
    ss={'available':True,'run_id':'123','attempt':'1','status':'completed','conclusion':'failure','workflow':m.DIRECT_WORKFLOW,'request_id':RID,'preclaim':True,'failed_phase':'pip install'}
    render(st,r,pre=('123',ss,''))
    assert 'Actions 未通過階段：pip install' in str(st.messages)
    assert '本次專用 Run 已結束' in str(st.messages)
    assert progress(st)==[(0.0,)]


@pytest.mark.parametrize('available',[True,False])
def test_claimed_journal_shows_actual_progress(available):
    st=UI({'ok':True,'request_id':RID});r={**row(),'route':'direct_r13','plan_owner':'123.1','planned_jobs':PLAN,'jobs':{'stock_master':{'state':'RETURNED','status':'SUCCESS'},'godpick_recommendation':{'state':'STARTED'}}}
    ss={'available':available,'run_id':'123','attempt':'1','status':'in_progress','workflow':m.DIRECT_WORKFLOW,'request_id':RID}
    render(st,r,ss=ss)
    assert progress(st)==[(0.5,)] and '1 / 2 項已返回結果' in str(st.messages)
    assert 'godpick_recommendation' not in str(st.messages) or 'RUNNING' in str(st.messages)


def test_click_feedback_before_network_dispatch():
    class ClickUI(UI):
        def button(self,label,**kw):
            super().button(label,**kw);return kw.get('key')=='h250r5_force_enabled'
    st=ClickUI()
    def dispatch(**kw):
        assert '正在受理手動強制更新' in str(st.messages)
        assert progress(st)==[(0.0,)]
        kw['receipt'].update(request_id=RID,route='direct_r13')
        return True,'受理'
    render(st,dispatch=dispatch)
    assert st.session_state['_r5_receipt']['request_id']==RID


def test_snapshot_failed_step():
    class API:
        def get(self,path,**kw):
            if path.endswith('/jobs'):return {'jobs':[{'steps':[{'name':'Install dependencies','status':'completed','conclusion':'failure'}]}]},''
            return run(status='completed',conclusion='failure'),''
        def read_json(self,path):return None,'HTTP 404'
    ss=m.snapshot(API(),'123')
    assert ss['available'] and ss['failed_phase']=='Install dependencies' and ss['request_id']==RID
