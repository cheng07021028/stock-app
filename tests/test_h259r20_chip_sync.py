from pathlib import Path
import yaml
import godpick_h221_evidence_closure as h
from test_h221_evidence_closure import NOW,DAYS,Response,twse,tpex
ROOT=Path(__file__).resolve().parents[1]
def workflow(name): return yaml.load((ROOT/'.github/workflows'/name).read_text(),Loader=yaml.BaseLoader)
def test_deps_all_three():
    for n in ('h190_market_archive.yml','h195_daily_command.yml','h221_official_chips.yml'):
        d=workflow(n); steps=next(iter(d['jobs'].values()))['steps']; install=next(x['run'] for x in steps if 'pip install' in x.get('run',''))
        assert all(x in install for x in ('lxml','beautifulsoup4','html5lib'))
def test_trigger_scope_and_serialization():
    d=workflow('h221_official_chips.yml'); assert d['on']['workflow_run']=={'workflows':['H190 official full-market historical archive'],'types':['completed'],'branches':['main']}
    assert d['on']['workflow_dispatch']=='' and len(d['on']['schedule'])==2
    g=d['jobs']['collect']['if'];assert all(x in g for x in ('conclusion == \'success\'','head_branch == \'main\'','head_repository.full_name == github.repository'))
    assert d['concurrency']==workflow('h124_tpex_tdcc_weekly_provenance.yml')['concurrency']
def test_remote_check_not_success_override():
    steps=workflow('h221_official_chips.yml')['jobs']['collect']['steps']; v=steps[-1];assert 'cmp - data/h221/health.json' in v['run'];assert 'git diff --exit-code' in v['run']; assert 'continue-on-error' not in v
    assert 'continue-on-error' not in next(x for x in steps if x.get('id')=='collect')
def test_historical_tpex_missing_not_invented(tmp_path):
    def http(url,**kw):return Response(url,twse(kw['params']['date']) if url==h.TWSE else tpex())
    r=h.collect(tmp_path,http=http,now=NOW,sessions=DAYS,min_rows={'TWSE':1,'TPEX':1}); assert r['diagnostic_version']=='H259-R20'; assert r['sources'][1]['historical_unavailable_days']==DAYS[:-1];assert r['status']=='EVIDENCE_PENDING'
def test_existing_low_coverage_not_overwritten(tmp_path):
    def http(url,**kw):return Response(url,twse(kw['params']['date']) if url==h.TWSE else tpex())
    h.collect(tmp_path,http=http,now=NOW,sessions=DAYS,min_rows={'TWSE':1,'TPEX':1})
    r=h.collect(tmp_path,http=lambda *a,**k: (_ for _ in ()).throw(AssertionError('unexpected request')),now=NOW,sessions=DAYS,min_rows={'TWSE':2,'TPEX':2});assert r['sources'][0]['existing_unqualified_days']==DAYS;assert r['sources'][1]['existing_unqualified_days']==DAYS[-1:];assert r['status']=='EVIDENCE_PENDING'
