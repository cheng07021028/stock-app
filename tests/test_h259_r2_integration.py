import copy,json
from pathlib import Path
from datetime import datetime
from unittest.mock import patch
import pytest
from test_h250r7_tracking import Authority,row,archive,DAYS
from test_h259_period import POLICY
import godpick_h250r7_tracking as tracking
import godpick_h259_period as period
import godpick_h259_evidence_audit as audit
from godpick_h250r2_nday import Calendar,TZ
import godpick_h258r27_evidence as esb
import godpick_h258r28_actions as act
import godpick_h190_market_archive as ar

@pytest.mark.parametrize('kind',tracking.TASKS)
def test_central_active_scope_full_cas(monkeypatch,kind):
    obj=Authority();obj.setUp();obj.rows=[row('old'),row('new',推薦日期='2026-11-03')];monkeypatch.setattr(period,'read_policy',lambda p:POLICY)
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',return_value=archive()):
        out=tracking.task(kind,{'_h259_central_period':True,'official_gap_preflight':False,'adjusted_max_symbols':0},r10=True)
    assert out['ok'],out
    assert out['details']['period']['scope']=='current'
    assert out['details']['diagnostics']['PERIOD_SELECTED']==1
    assert len(obj.commit_calls)==1
    base,_,_,final,removed,_=obj.commit_calls[0]
    assert final[0]==base[0] and final[1]!=base[1] and removed==set() and base==obj.rows

@pytest.mark.parametrize('kind',tracking.TASKS)
def test_central_no_policy_keeps_original(monkeypatch,kind):
    obj=Authority();obj.setUp();monkeypatch.setattr(period,'read_policy',lambda p:None)
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',return_value=archive()):
        out=tracking.task(kind,{'_h259_central_period':True,'official_gap_preflight':False,'adjusted_max_symbols':0},r10=True)
    assert out['ok'] and out['details']['period']['scope']=='all' and out['details']['diagnostics']['PERIOD_SELECTED']==2

def test_policy_read_failure_blocks_before_archive(monkeypatch):
    obj=Authority();obj.setUp();monkeypatch.setattr(period,'read_policy',lambda p:(_ for _ in ()).throw(ValueError('HTTP_503')))
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',side_effect=AssertionError('no read')):
        out=tracking.task(tracking.TASKS[1],{'_h259_central_period':True},r10=True)
    assert not out['ok'] and not obj.commit_calls

def test_policy_change_blocks_commit(monkeypatch):
    obj=Authority();obj.setUp();obj.rows=[row('new',推薦日期='2026-11-03')];it=iter([POLICY,None]);monkeypatch.setattr(period,'read_policy',lambda p:next(it))
    with patch.dict('sys.modules',{'godpick_h241_github_records':obj.h,'godpick_persistence_service':obj.p,'godpick_auto_update_tasks':obj.tasks}),patch.object(tracking,'load_archive',return_value=archive()):
        out=tracking.task(tracking.TASKS[1],{'_h259_central_period':True,'official_gap_preflight':False},r10=True)
    assert not out['ok'] and not obj.commit_calls

def test_central_handler_opts_in():
    obj=Authority();obj.setUp();tracking.install_handlers(obj.tasks)
    with patch.object(tracking,'task',return_value={'ok':True}) as f:obj.tasks.TASK_HANDLERS[tracking.TASKS[0]]({})
    assert f.call_args.args[1]['_h259_central_period'] is True

# Real official JSON, not simulated price groups. The two groups remain distinct.
PROBE=json.loads((Path(__file__).parent/'fixtures/h258r40_source_probe.json').read_text('utf-8'))
NOW=datetime.fromisoformat(PROBE['observed_at'])
def actual_esb(root):
    s=PROBE['samples']['ESB_3585_2026-07'];v=esb.receipt(s['public_json'],'3585','2026-07',NOW,endpoint=s['source']);path=root/'data/h190/esb_r27/3585/2026-07'/(v['sha256']+'.json.gz');ar._write(path,v)
    days=sorted(v['average_rows']);cal=Calendar({'2026-07':set(days)},{'2026-07':NOW},NOW)
    a=tracking.Archive(cal,{}, {m:{d:True for d in days} for m in ('TWSE','TPEX')})
    return a,path,v

def test_real_esb_group_average_benchmark(tmp_path):
    a,path,v=actual_esb(tmp_path);_,ix,errors=audit.load_evidence(tmp_path,a)
    assert not errors
    out=audit.esb_preview(a,('A','TPEX','3585','2026-07-01'),ix)
    assert out['state']=='ESB_INDEPENDENT_BENCHMARK'
    g=out['periods']['1']['groups'];assert len(g)==1 and g[0]['group']==1
    assert g[0]['start_average']==73.85 and g[0]['end_average']==72.58
    assert g[0]['average_change_pct']==round((72.58/73.85-1)*100,2)
    assert not a.quotes and 'NOT_RECOMMENDATION_RETURN' in out['basis']

def test_esb_conflict_no_return(tmp_path):
    a,_,_=actual_esb(tmp_path);_,ix,_=audit.load_evidence(tmp_path,a);ix['3585','2026-07-02'][((1,1,1,1,1,1),(0,0,0,0,0,0))]={'bad'}
    out=audit.esb_preview(a,('A','TPEX','3585','2026-07-01'),ix)
    assert out['periods']['1']=={'state':'AVERAGE_CONFLICT'}

def test_bad_receipt_no_use(tmp_path):
    a,path,_=actual_esb(tmp_path);path.write_bytes(b'bad gzip');_,ix,errors=audit.load_evidence(tmp_path,a)
    assert not ix and errors['esb_invalid_receipts']==1

def test_real_action_receipt_index(tmp_path):
    a=archive();a.cal.now=NOW
    for m in ('TWSE','TPEX'):
        s=PROBE['samples'][m+'_2026_04'];v=act.receipt(s['public_json'],m,'2026-04-01','2026-04-30',NOW,source_url=s['source']);ar._write(tmp_path/'data/h190/actions_r28'/m/'2026-04'/(v['sha256']+'.json.gz'),v)
    ix,_,errors=audit.load_evidence(tmp_path,a)
    assert not errors and sum(len(v) for v in ix.values())==175

def test_known_event_only_preview_no_formal_proof():
    a=archive();a.markets={m:{d:True for d in DAYS} for m in ('TWSE','TPEX')};x=row();ident=tracking.identity(x,a.cal.now)
    ix={('TWSE','2330'):{(DAYS[1],'息',100,99):{'a'*64}}}
    out=audit.event_preview(x,a,ident,ix)
    assert out['state']=='KNOWN_EVENTS_PREVIEW_ONLY' and out['price_return_pct']==round((119/99-1)*100,2)
    assert tracking.ADJ_PROOF not in out and tracking.ADJ_VALUE not in out
    assert audit.event_preview(x,a,ident,{})['state']=='ACTION_EVIDENCE_PENDING'
    assert audit.event_preview(dict(x,推薦價格=90),a,ident,ix)['state']=='REFERENCE_PENDING'
    assert audit.event_preview(dict(x,推薦價格=None),a,ident,ix)['state']=='REFERENCE_PENDING'

def test_audit_scope_duplicate_global_and_no_mutation(tmp_path):
    rows=[row('same'),row('same',推薦日期='2026-11-03'),row('valid',推薦日期='2026-11-03')];original=copy.deepcopy(rows)
    out=audit.audit(rows,archive(),tmp_path,POLICY,'current')
    assert out['diagnostic_only'] and out['counts']['PERIOD_SELECTED']==2 and out['records'][0]['state']=='IDENTITY_REVIEW'
    assert rows==original and out['records'][1]['learning']=='NOT_AUTHORIZED_BY_THIS_AUDIT'
    json.dumps(out,allow_nan=False)

def test_central_esb_uses_real_json_endpoint(tmp_path):
    from types import SimpleNamespace
    a,_,_=actual_esb(tmp_path/'fixture');s=PROBE['samples']['ESB_3585_2026-07'];calls=[]
    class HTTP:
        def get(self,url,**kw):
            calls.append((url,kw));return SimpleNamespace(status_code=200,json=lambda:s['public_json'])
    result,stats=esb.collect_esb([{'market':'TPEX','code':'3585','day':'2026-07-01'}],a,tmp_path/'worker',http=HTTP())
    assert len(calls)==1 and calls[0][0]==s['source'] and calls[0][1]['allow_redirects'] is False
    assert stats['esb_average_verified_targets']==1 and stats['esb_verified_targets']==0
    assert not a.bars and not a.quotes

def test_esb_intervening_market_conflict_blocks_horizon(tmp_path):
    a,_,_=actual_esb(tmp_path);_,ix,_=audit.load_evidence(tmp_path,a)
    a.bars['TWSE','3585']={'2026-07-02':('2026-07-02',1,1,1,1)}
    out=audit.esb_preview(a,('A','TPEX','3585','2026-07-01'),ix)
    assert out['periods']['1']['state']=='SCOPE_PENDING' and out['periods']['3']['state']=='SCOPE_PENDING'
