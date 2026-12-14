from datetime import timedelta
from pathlib import Path
import godpick_h212_data_recovery as d
import godpick_h213_quality_gate as m
import godpick_h258_calendar as cal
import godpick_h206_market_gap as market
from test_h213_quality_gate import OBS, DAY
from test_h259r16_gap_triage import snapshot

def pair(monkeypatch):
    monkeypatch.setattr(cal,'latest_quote_status',lambda *a:{'paired_ready':True,'latest':DAY})
    monkeypatch.setattr(market,'build',lambda *a:snapshot_with_ratio())

def snapshot_with_ratio():
    s=snapshot();s['coverage']['TPEX']['雙日覆蓋率%']=70;return s

def test_daily_current_pair_retry_only_after_six_hours(tmp_path,monkeypatch):
    pair(monkeypatch);monkeypatch.setattr(d,'gaps',lambda *a:{'day_queue':[],'coverage':{},'archive_errors':[]})
    monkeypatch.setattr(d.ar,'_get',lambda *a: {})
    monkeypatch.setattr(d.ar,'save_supplement',lambda *a:0)
    x=d.repair(tmp_path,OBS,budget=2,http=object(),pause=0);assert x['requests']==2
    x=d.repair(tmp_path,OBS+timedelta(hours=5),budget=2,http=object(),pause=0);assert x['requests']==0 and len(x['h206_cooldown_skips'])==2
    x=d.repair(tmp_path,OBS+timedelta(hours=6),budget=2,http=object(),pause=0);assert x['requests']==2 and x['new_valid_rows']==0

def test_monthly_new_explicit_target_once(tmp_path,monkeypatch):
    pair(monkeypatch);monkeypatch.setattr(d,'gaps',lambda *a:{'stock_gaps':[]})
    path=tmp_path/m.REL/'monthly_health.json';old=OBS-timedelta(hours=1)
    # Both single-day stocks had earlier evidence, but only 1702 lacked its now-needed target day.
    attempts={f'TPEX:{c}:2026-11':{'at':old.isoformat(),'status':'EVIDENCE_ONLY','detail':[],'requested_days':['2026-11-20']} for c in ('1700','1701','1702')}
    m.ar._write(path,m.ar._seal({'version':m.VERSION,'asof':old.isoformat(),'attempts':attempts}))
    calls=[];monkeypatch.setattr(m.ar,'_get',lambda http,url,params,timeout:calls.append(params['code']) or {})
    monkeypatch.setattr(m,'compare',lambda *a:([],[]))
    x=m.collect(tmp_path,OBS,budget=1,http=object(),pause=0);assert calls==['1702'] and DAY in x['attempts']['TPEX:1702:2026-11']['requested_days']
    m.collect(tmp_path,OBS,budget=3,http=object(),pause=0);assert calls.count('1702')==1

def test_monthly_active_error_has_bounded_retry(tmp_path,monkeypatch):
    pair(monkeypatch);monkeypatch.setattr(d,'gaps',lambda *a:{'stock_gaps':[]})
    path=tmp_path/m.REL/'monthly_health.json';old=OBS-timedelta(hours=1)
    attempts={f'TPEX:{c}:2026-11':{'at':old.isoformat(),'status':'ERROR','detail':[]} for c in ('1700','1701','1702')}
    m.ar._write(path,m.ar._seal({'version':m.VERSION,'asof':old.isoformat(),'attempts':attempts}))
    def error(*a):raise TimeoutError('simulated')
    monkeypatch.setattr(m.ar,'_get',error)
    assert m.collect(tmp_path,OBS,budget=3,http=object(),pause=0)['requests']==0
    x=m.collect(tmp_path,OBS+timedelta(hours=1),budget=3,http=object(),pause=0);assert x['requests']==2 and x['promoted_rows']==0
    assert m.collect(tmp_path,OBS+timedelta(hours=1,minutes=1),budget=3,http=object(),pause=0)['requests']<=1

def test_workflow_deps_unconditional():
    root=Path(__file__).resolve().parents[1]
    import yaml
    for name in ('h194_daily_learning.yml','h220_review.yml'):
        obj=yaml.safe_load((root/'.github/workflows'/name).read_text());steps=[s for j in obj['jobs'].values() for s in j['steps']]
        install=next(s for s in steps if str(s.get('run','')).startswith('python -m pip install'))
        assert 'if' not in install and all(p in install['run'] for p in ('lxml','beautifulsoup4','html5lib'))
