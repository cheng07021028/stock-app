"""Regression: managed tables must not leak the internal bypass argument."""
import importlib.util
import sys
from contextlib import nullcontext
from pathlib import Path
from types import ModuleType
import pandas as pd
import pytest
ROOT = Path(__file__).resolve().parents[1]

@pytest.fixture
def manager(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    st = ModuleType('streamlit')
    st.cache_data = lambda **kw: lambda fn: fn
    st.session_state = {}
    st.form = lambda *a, **kw: nullcontext()
    st.form_submit_button = lambda *a, **kw: True
    st.success = lambda *a, **kw: None
    calls = []
    # Exact signatures deliberately reject _godpick_bypass like ArrowMixin.
    def dataframe(data, *, height=620, use_container_width=True, key=None):
        calls.append(('frame', data.copy(), key)); return 'rendered'
    def data_editor(data, *, height=620, column_config=None, key=None):
        calls.append(('editor', data.copy(), key, column_config))
        if isinstance(data, pd.DataFrame):
            data = data.copy()
            if '勾選' in data: data['勾選'] = True
        return data
    st.dataframe, st.data_editor = dataframe, data_editor
    monkeypatch.setitem(sys.modules, 'streamlit', st)
    spec = importlib.util.spec_from_file_location('r35_column_manager_under_test', ROOT/'godpick_column_manager.py')
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)
    views = []
    m.render_table_view_manager = lambda *args: views.append('filter')
    m.apply_table_view = lambda df, key: df.iloc[::-1]
    m.render_column_manager = lambda key,label,df,cols: [c for c in cols if c != 'hidden']
    m.apply_columns = lambda df,key,cols,**kw: df[list(cols)]
    m.render_checkbox_bulk_controls = lambda key,label,df: df
    return m, st, calls, views

@pytest.mark.parametrize('mode',['native','full','light','full_to_light','light_to_native','guarded'])
def test_managed_frame_and_editor(manager,mode):
    m,st,calls,views=manager
    if mode in ('full','full_to_light'): m.install_global_table_patch('test')
    if mode=='full_to_light': m.uninstall_global_table_patch()
    if mode in ('light','full_to_light','light_to_native'): m.install_light_checkbox_patch('test')
    if mode=='light_to_native': m.uninstall_light_checkbox_patch()
    if mode=='guarded':
        from godpick_h250r3_table_guard import install
        install(st)
    df=pd.DataFrame({'股票代號':['2330','2317'],'勾選':[False,False],'hidden':[11,22]})
    assert m.managed_dataframe(df,'frame','推薦清單',height=620,key='main')=='rendered'
    assert calls[-1][1]['股票代號'].tolist()==['2317','2330']
    assert 'hidden' not in calls[-1][1]
    out=m.managed_data_editor(df,'editor','推薦清單',key='edit',column_config={'hidden':None,'勾選':None})
    assert out['hidden'].tolist()==[11,22]
    assert out['勾選'].tolist()==[True,True]
    assert list(out.index)==list(df.index)
    assert calls[-1][3]=={'勾選':None}
    assert views==['filter','filter'] # no duplicate management wrappers
    assert len(calls)==2

@pytest.mark.parametrize('mode',['native','full','light'])
def test_empty_editor(manager,mode):
    m,st,calls,views=manager
    if mode=='full': m.install_global_table_patch('test')
    if mode=='light': m.install_light_checkbox_patch('test')
    assert m.managed_data_editor(pd.DataFrame(),'empty','empty').empty
    assert len(calls)==1 and not views

def test_unsubmitted_checkbox_keeps_original(manager):
    m,st,calls,views=manager
    st.form_submit_button=lambda *a,**kw:False
    df=pd.DataFrame({'勾選':[False], 'hidden':[9]})
    assert m.managed_data_editor(df,'editor','editor').equals(df)

def test_unknown_argument_not_silently_removed(manager):
    m,st,calls,views=manager
    with pytest.raises(TypeError,match='unknown'):
        m.managed_dataframe(pd.DataFrame({'a':[1]}),'frame','frame',unknown=True)
