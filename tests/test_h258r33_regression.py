from unittest.mock import patch
import pytest
import godpick_h258r28_actions as actions
import godpick_h250r7_tracking as tracking
import godpick_h258r31_page10 as page
import test_h258r28_actions as fixture
import test_h250r7_tracking as t


def test_positive_event_followed_by_another_window(tmp_path,monkeypatch):
    # A real positive receipt in the first month must not shadow the
    # window-key callable before processing the next market/month.
    a=fixture.archive()
    row=t.row(推薦日期='2026-10-30')
    monkeypatch.setattr(actions,'_WINDOW_ATTEMPTS',{})
    from godpick_h250r9_evidence import resolve
    import godpick_h250r9_evidence as evidence
    monkeypatch.setattr(evidence,'resolve',lambda row,a:(row,{},'READY'))
    first=fixture.raw('2026-10-01','2026-10-31');first['data'][0][0]='115年10月03日'
    second=fixture.raw()
    class HTTP:
        def __init__(self):self.calls=[]
        def get(self,url,**kw):
            self.calls.append(kw['params']['startDate'])
            return type('Response',(),{'status_code':200,'json':lambda _:first if kw['params']['startDate']=='20261001' else second})()
    http=HTTP()
    idx,stats=actions.collect([row],a,tmp_path,http=http,live=True)
    assert stats['ACTION_REPORTS_VERIFIED']==2
    assert len(idx['TWSE','2330'])==2
    assert http.calls==['20261001','20261101']
    idx2,stats2=actions.collect([row],a,tmp_path,http=http,live=True)
    assert idx2==idx and len(http.calls)==2
    assert stats2.get('ACTION_REPORT_REQUESTS',0)==0


def test_receipt_preserves_failure_phase_and_no_false_success():
    def task(kind,cfg,*,r10):
        cfg['_h258r31_progress'](48,'action evidence')
        return {'ok':False,'message':'TypeError: tuple object is not callable','details':{'outcome':'EXECUTION_ERROR','failed_phase':48,'error_type':'TypeError'}}
    steps=[]
    result=page.run(tracking.TASKS[0],task_fn=task,auth_fn=lambda **kw:{'token':'synthetic','state':'SECRETS_OK','branch':'runtime-data'},progress=lambda n,label:steps.append(n))
    assert result['status']=='FAILED' and result['failed_phase']==48 and result['error_type']=='TypeError'
    assert 100 not in steps


def test_source_breakdown_visible_in_receipt():
    result=page.run(tracking.TASKS[1],task_fn=lambda *a,**kw:{'ok':True,'warning':True,'details':{'diagnostics':{'QUOTE_PENDING':23},'official_gap_recovery':{'requests':0,'source_reasons':{'COOLDOWN':4},'scope_reasons':{'ESB_SCOPE_PENDING':5}}}},auth_fn=lambda **kw:{'token':'synthetic','state':'SECRETS_OK','branch':'runtime-data'})
    assert result['status']=='WARNING' and result['stats']['QUOTE_PENDING']==23
    assert result['recovery']['source_reasons']['COOLDOWN']==4
