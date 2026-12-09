from types import SimpleNamespace
import pandas as pd
import pytest
import sys
import importlib
import godpick_auto_update_tasks as t
from godpick_h250r6_monitor import safe_tracking_message


@pytest.fixture(autouse=True)
def master_module(monkeypatch):
    global m
    if not hasattr(sys.modules.get("streamlit"), "cache_data"):
        monkeypatch.setitem(sys.modules, "streamlit", SimpleNamespace(cache_data=lambda **kw:lambda f:f,secrets={}))
    m=importlib.import_module("stock_master_service")

def base(n=1200):
    return pd.DataFrame([dict(code=str(1000+i),name='測試',market=['上市','上櫃','興櫃'][i%3]) for i in range(n)])


def test_headless_optional_settings(monkeypatch):
    class Broken:
        def __getitem__(self,k): raise RuntimeError('no secrets')
        def get(self,*a): raise RuntimeError('no secrets')
    monkeypatch.setattr(m,'st',SimpleNamespace(secrets=Broken()))
    monkeypatch.setenv('GITHUB_REPO_BRANCH','main')
    c=m._stock_master_config()
    assert c['branch']=='runtime-data' and c['master_path']=='stock_master_cache.json'

@pytest.mark.parametrize('code,verified,expected',[('VERIFIED',True,True),('REMOTE_UNVERIFIED',False,False),('VERIFIED',False,False),('LOCAL_OR_QUEUED',False,False)])
def test_scheduler_requires_confirmed_persistence(monkeypatch,code,verified,expected):
    f=m._master_result(base(),code,verified=verified)
    def refresh(**kwargs):
        assert kwargs=={'sync_github':True,'require_remote':True}
        return f,[]
    monkeypatch.setattr(m,'refresh_stock_master',refresh)
    r=t.task_stock_master();assert r['ok']==expected
    assert bool(r['changed_files'])==expected
    assert code in safe_tracking_message('stock_master',r['message'])

@pytest.mark.parametrize('local,github,firestore,expected',[(True,False,True,False),(True,True,False,True),(False,True,True,False)])
def test_strict_save(monkeypatch,local,github,firestore,expected):
    import godpick_durability_service as d
    p=SimpleNamespace(save_named_json_permanent=None)
    monkeypatch.setitem(sys.modules,"godpick_persistence_service",p)
    monkeypatch.setattr(m,'_stock_master_config',lambda:{'master_path':'stock_master_cache.json'})
    monkeypatch.setattr(p,'save_named_json_permanent',lambda *a,**k:SimpleNamespace(local_ok=local,github_ok=github,firestore_ok=firestore))
    out=[];monkeypatch.setattr(d,'_set_outbox',lambda *a,**k:out.append(a))
    monkeypatch.setattr(d,'persist_json_async',lambda *a,**k:pytest.fail('async must not be accepted'))
    assert m._save_master_cache_to_repo(base(3),require_remote=True)[0]==expected
    assert out[0][1]['status']==('success' if expected else 'failed')


def test_failed_override_reports_stage_without_leak(monkeypatch):
    f=base();info={k:{'rows':400} for k in ('twse_info','tpex_o_info','tpex_r_info')}
    monkeypatch.setattr(m,'_build_formal_base_master',lambda:(f,info))
    monkeypatch.setattr(m,'_apply_aux_name_market',lambda x:x)
    monkeypatch.setattr(m,'_load_stock_master_cache_from_repo',lambda:m.empty_master_df())
    monkeypatch.setattr(m,'_overlay_repo_seed',lambda f,s:(f,0))
    monkeypatch.setattr(m,'_apply_yahoo_primary_categories',lambda f,**k:(f,{}))
    def error(f):raise RuntimeError('private-value')
    monkeypatch.setattr(m,'_apply_master_overrides',error)
    monkeypatch.setattr(m,'_save_master_cache_to_repo',lambda *a,**k:pytest.fail('partial must never save'))
    r=t.task_stock_master();assert not r['ok'] and 'OVERRIDE_REVIEW_ERROR' in r['message'] and 'private-value' not in str(r)


def test_low_count_no_enrichment_or_save(monkeypatch):
    f=base(9);info={k:{'rows':3} for k in ('twse_info','tpex_o_info','tpex_r_info')}
    monkeypatch.setattr(m,'_build_formal_base_master',lambda:(f,info))
    monkeypatch.setattr(m,'_apply_aux_name_market',lambda f:pytest.fail('partial base'))
    assert 'OFFICIAL_BASE_INCOMPLETE' in t.task_stock_master()['message']


def test_whitelist_rejects_arbitrary_message():
    assert safe_tracking_message('stock_master','H259R7H2 MASTER private｜rows 2｜TWSE 1｜TPEX 1｜ESB 0')==''
    assert 'private' not in safe_tracking_message('stock_master','H259R7H2 MASTER SAVE_ERROR｜rows 2｜TWSE 1｜TPEX 1｜ESB 0｜private')


def test_yahoo_wrong_market_does_not_replace_official_identity(monkeypatch):
    f=m._normalize_master_df(pd.DataFrame([{'code':'2330','name':'官方名稱','market':'上市','category':'其他'}]))
    monkeypatch.setattr(m,'_fetch_yahoo_profile_fill',lambda *a:{'name':'錯誤名稱','market':'上櫃','industry':'金融保險業'})
    result,_=m._apply_yahoo_primary_categories(f)
    assert result.iloc[0]['market']=='上市' and result.iloc[0]['name']=='官方名稱'


def test_complete_master_to_exact_receipt(monkeypatch):
    f=base();info={k:{'rows':400} for k in ('twse_info','tpex_o_info','tpex_r_info')}
    monkeypatch.setattr(m,'_build_formal_base_master',lambda:(f,info))
    monkeypatch.setattr(m,'_apply_aux_name_market',lambda x:x)
    monkeypatch.setattr(m,'_load_stock_master_cache_from_repo',lambda:m.empty_master_df())
    monkeypatch.setattr(m,'_overlay_repo_seed',lambda f,s:(f,0))
    monkeypatch.setattr(m,'_apply_yahoo_primary_categories',lambda f,**k:(f,{}))
    monkeypatch.setattr(m,'_apply_master_overrides',lambda f:f)
    monkeypatch.setattr(m,'_build_master_diagnostics',lambda *a:[])
    saves=[]
    monkeypatch.setattr(m,'_save_master_cache_to_repo',lambda f,**k:saves.append(k) or (True,'VERIFIED'))
    r=t.task_stock_master();assert r['ok'] and saves==[{'sync_github':True,'require_remote':True}]
    assert 'TWSE 400' in r['message'] and 'ESB 400' in r['message']


def test_identity_conflict_no_save(monkeypatch):
    f=base();info={k:{'rows':400} for k in ('twse_info','tpex_o_info','tpex_r_info')}
    monkeypatch.setattr(m,'_build_formal_base_master',lambda:(f,info))
    monkeypatch.setattr(m,'_apply_aux_name_market',lambda x:x)
    monkeypatch.setattr(m,'_load_stock_master_cache_from_repo',lambda:m.empty_master_df())
    monkeypatch.setattr(m,'_overlay_repo_seed',lambda f,s:(f,0))
    monkeypatch.setattr(m,'_apply_yahoo_primary_categories',lambda f,**k:(f,{}))
    monkeypatch.setattr(m,'_apply_master_overrides',lambda f:f.iloc[:-1].copy())
    monkeypatch.setattr(m,'_build_master_diagnostics',lambda *a:[])
    monkeypatch.setattr(m,'_save_master_cache_to_repo',lambda *a,**k:pytest.fail('identity conflict'))
    r=t.task_stock_master();assert not r['ok'] and 'IDENTITY_CONFLICT' in r['message']
