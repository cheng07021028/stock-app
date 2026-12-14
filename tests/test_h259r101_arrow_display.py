"""H259-R10.1 UI regression: mixed H82/H89 diagnostics must not crash Page08."""
import copy
import json
from contextlib import nullcontext
import numpy as np
import pandas as pd
import pytest
import godpick_h259r9_learning_center as c


def full_receipt():
    return {'ok': True, 'warning': True, 'action':'full', 'message':'樣本不足', 'details':{
        'authority_count':6,
        'feedback':{'profile_summary':{'可信樣本':0,'資料品質':{'total_records':6,'trusted_records':0,'excluded_no_return':6}}},
        'learning':{'learning_summary':{'可驗證樣本':0,'樣本診斷':{'eligible_samples':0,'reason_counts':{'NOT_EXECUTABLE':6}},'研究樣本分流':{'official_raw_by_horizon':{'1':{'samples':1,'mean_pct':0.0,'positive_rate_pct':0.0},'3':{'samples':0,'mean_pct':None,'positive_rate_pct':None}},'stored_h103_t1':{'samples':0}}}},
        'r21_auxiliary':{'results':{'h82_adaptive_learning':True,'h89_selection_execution':True},'details':{
            'h82_adaptive_learning':{'model':{'available':False,'freeze_reasons':['沒有成熟可學習樣本','其他限制'],'data_quality':{'mature_samples':0}}},
            'h89_selection_execution':{'model':{'available':False,'reason':'沒有乾淨成熟樣本','clean_samples':0}},
            'future_model':{'model':{'available':True,'clean_samples':4}},
        }}}, 'duration_seconds':1.25, 'finished_at':'2026-12-14T18:54:00+08:00'}


class FakeStreamlit:
    def __init__(self, receipt):
        action=receipt['action']; self.session_state={'h259r9_results':{action:receipt},'h259r9_last':action}
        self.tables=[]; self.jsons=[]; self.warnings=[]; self.download=None
    def expander(self,*a,**kw): return nullcontext()
    def spinner(self,*a,**kw): return nullcontext()
    def columns(self,n): return [self]*n
    def checkbox(self,*a,**kw): return False
    def button(self,*a,**kw): return False
    def caption(self,*a,**kw): pass
    def markdown(self,*a,**kw): pass
    def metric(self,*a,**kw): pass
    def info(self,*a,**kw): pass
    def error(self,*a,**kw): pass
    def success(self,*a,**kw): pass
    def warning(self,msg): self.warnings.append(msg)
    def write(self,*a,**kw): pass
    def json(self,v): self.jsons.append(v)
    def table(self,frame):
        assert isinstance(frame,pd.DataFrame)
        assert all(str(d) in ('string','Int64','Float64','boolean') for d in frame.dtypes)
        self.tables.append(frame)
    def download_button(self,*a,**kw): self.download=kw


def test_full_render_preserves_receipt_and_all_seven_tables():
    r=full_receipt(); before=copy.deepcopy(r); st=FakeStreamlit(r)
    c.render(st)
    assert len(st.tables)==7
    model=next(df for df in st.tables if '凍結原因' in df)
    assert list(model['凍結原因'])==['沒有成熟可學習樣本；其他限制','沒有乾淨成熟樣本','—']
    assert list(model['成熟樣本'])==[0,0,4]
    assert list(model['模型可用'])==[False,False,True]
    research=next(df for df in st.tables if '平均原價報酬%' in df)
    assert research['平均原價報酬%'].iloc[0]==0 and pd.isna(research['平均原價報酬%'].iloc[1])
    assert r==before
    assert json.loads(st.download['data'])['results']['full']==before
    assert st.download['file_name']=='H259R12_AI_Learning_Diag.json'


def test_verify_render_preserves_unknown_and_false():
    st=FakeStreamlit({'action':'verify','ok':True,'warning':True,'details':{'a':{'remote_hash_verified':False,'status':'PENDING'},'b':{'status':'PENDING','error_type':'TimeoutError'},'c':{'remote_hash_verified':True,'status':'VERIFIED'}}})
    c.render(st)
    df=st.tables[0]
    assert df['遠端 Hash 正確'].iloc[0]==False
    assert pd.isna(df['遠端 Hash 正確'].iloc[1])
    assert df['遠端 Hash 正確'].iloc[2]==True


@pytest.mark.parametrize('values,dtype,expected',[
    ([['a','b'],'none',{'x':1}], 'string', ['["a", "b"]','none','{"x": 1}']),
    ([0,None,2], 'Int64', [0,pd.NA,2]),
    ([0.0,None,2.5], 'Float64', [0.0,pd.NA,2.5]),
    ([False,None,np.bool_(True)], 'boolean', [False,pd.NA,True]),
    ([0,'待核',False], 'string', ['0','待核','False']),
    ([np.nan,pd.NA,None], 'string', [pd.NA,pd.NA,pd.NA]),
    ([2**65,0,None], 'string', [str(2**65),'0',pd.NA]),
])
def test_typed_columns(values,dtype,expected):
    df=c._diagnostic_frame([{'x':v} for v in values]); assert str(df['x'].dtype)==dtype
    for a,b in zip(df['x'],expected):
        if b is pd.NA: assert pd.isna(a)
        else: assert a==b


def test_arrow_fallback_keeps_json_and_other_errors_propagate():
    ArrowInvalid=type('ArrowInvalid',(ValueError,),{'__module__':'pyarrow.lib'})
    st=FakeStreamlit(full_receipt())
    def fail(*a): raise ArrowInvalid('test')
    st.table=fail; c.render(st)
    assert len(st.jsons)==7 and st.download is not None
    def unrelated(*a): raise RuntimeError('unrelated')
    st.table=unrelated
    with pytest.raises(RuntimeError): c._diagnostic_table(st,[{'x':1}])


def test_real_arrow_roundtrip_if_available():
    pa=pytest.importorskip('pyarrow')
    # Reproduce original mixed list/string ArrowInvalid first.
    raw=pd.DataFrame({'凍結原因':[['a'],'b']})
    with pytest.raises((pa.ArrowInvalid,pa.ArrowTypeError)):
        pa.Table.from_pandas(raw)
    st=FakeStreamlit(full_receipt()); c.render(st)
    for df in st.tables:
        table=pa.Table.from_pandas(df,preserve_index=False)
        assert table.num_rows==len(df)
    st=FakeStreamlit({'action':'verify','ok':True,'details':{'a':{'remote_hash_verified':False},'b':{'status':'PENDING'}}}); c.render(st)
    for df in st.tables: pa.Table.from_pandas(df,preserve_index=False)


def test_r11_evidence_tables_safe():
    r=full_receipt();r['details']['evidence_audit']={'publication_day_counts':{'2026-12-07':2},'row_status_by_horizon':{'1':{'SAVED_PROOF_VALID':1,'NO_SAVED_PROOF':1}},'rows':[{'序號':1,'股票代號':'2330','T+1':'SAVED_PROOF_VALID'},{'序號':2,'股票代號':'2317','T+1':'NO_SAVED_PROOF'}],'displayed_rows':2,'input_count':2}
    st=FakeStreamlit(r);c.render(st)
    assert len(st.tables)==10
    assert list(next(x for x in st.tables if '股票代號' in x)['股票代號'])==['2330','2317']
    assert json.loads(st.download['data'])['results']['full']==r


def test_r12_current_audit_tables_and_download():
    r={'action':'current_audit','ok':True,'warning':True,'details':{'authority_count':14,'current_audit':{'status':'AUDITED','calendar':{'latest':'2026-12-14'},'due_missing_periods':1,'not_due_periods':1,'unknown_periods':0,'counts':{'5':{'PROOF_PENDING':1,'NOT_DUE':1}},'rows':[{'股票代號':'2330','T+5目標日':'2026-12-14','T+5':'PROOF_PENDING'},{'股票代號':'2317','T+5目標日':'','T+5':'NOT_DUE'}]},'market_review':{'status':'STALE_OR_PENDING'}}}
    st=FakeStreamlit(r);c.render(st)
    assert len(st.tables)==3 and st.jsons[0]['status']=='STALE_OR_PENDING'
    assert json.loads(st.download['data'])['results']['current_audit']==r
    r2=full_receipt();r2['details']['learning']['learning_summary']['研究樣本分流']['independent_day_study']={'official_raw_by_horizon':{'1':{'samples':1,'distinct_anchor_days':1,'equal_day_mean_pct':0.0}},'stored_h103_t1':{'samples':0,'distinct_anchor_days':0}}
    st=FakeStreamlit(r2);c.render(st)
    study=next(df for df in st.tables if '等權日均報酬%' in df)
    assert study.iloc[0]['等權日均報酬%']==0 and pd.isna(study.iloc[1]['等權日均報酬%'])
