from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
import copy,json,pytest
import godpick_h258r28_actions as act
import godpick_h258r27_evidence as esb
import godpick_h190_market_archive as ar
import godpick_h258r34_retry as retry
from tools import h258r22_publish_archive as pub
PROBE=json.loads((Path(__file__).parent/'fixtures/h258r40_source_probe.json').read_text(encoding='utf-8'))
NOW=datetime.fromisoformat(PROBE['observed_at'])
S=PROBE['samples']

@pytest.mark.parametrize('m,n',[('TWSE',79),('TPEX',96)])
def test_actual_actions_receipt(m,n,tmp_path):
    x=S[m+'_2026_04'];v=act.receipt(x['public_json'],m,'2026-04-01','2026-04-30',NOW,source_url=x['source'])
    assert len(v['events'])==n
    if m=='TWSE':assert '01004T' in {e['code'] for e in v['events']}
    p=tmp_path/'data/h190/actions_r28'/m/'2026-04'/(v['sha256']+'.json.gz');ar._write(p,v)
    assert act.verify_receipt(p,NOW)['events']==v['events'] and pub.ALLOW.fullmatch(p.relative_to(tmp_path).as_posix())

@pytest.mark.parametrize('change',['source','range','schema','title','count','duplicate','bad_code'])
def test_tpex_actual_report_rejects_mutations(change):
    x=copy.deepcopy(S['TPEX_2026_04']);raw=x['public_json'];t=raw['tables'][0]
    if change=='source':x['source']=act.URLS['TPEX']
    if change=='range':raw['date']='20260401~20260429'
    if change=='schema':t['fields'][5]='未知欄位'
    if change=='title':t['title']='預告'
    if change=='count':t['totalCount']-=1
    if change=='duplicate':t['data'][1]=t['data'][0]
    if change=='bad_code':t['data'][0][1]='!'
    with pytest.raises(ValueError):act.receipt(raw,'TPEX','2026-04-01','2026-04-30',NOW,source_url=x['source'])

@pytest.mark.parametrize('code,month,n',[('3585','2026-07',22),('7853','2026-09',20)])
def test_actual_esb_average_receipt(code,month,n,tmp_path):
    x=S['ESB_'+code+'_'+month];v=esb.receipt(x['public_json'],code,month,NOW,endpoint=x['source'])
    assert len(v['average_rows'])==n and v['rows']=={}
    assert all(len(row)==2 for row in v['average_rows'].values())
    p=tmp_path/'data/h190/esb_r27'/code/month/(v['sha256']+'.json.gz');ar._write(p,v)
    assert esb.verify_receipt(p,NOW)['average_rows']==v['average_rows'] and pub.ALLOW.fullmatch(p.relative_to(tmp_path).as_posix())
    with pytest.raises(ValueError):esb.parse_esb(x['public_json'],code,month,NOW)

@pytest.mark.parametrize('change',['source','range','code','fields','count','duplicate','average','volume','group','date'])
def test_esb_actual_report_rejects_mutations(change):
    x=copy.deepcopy(S['ESB_3585_2026-07']);raw=x['public_json'];t=raw['tables'][0]
    if change=='source':x['source']='https://www.tpex.org.tw/www/zh-tw/emerging/other'
    if change=='range':raw['date']='20260801'
    if change=='code':t['subtitle']='115年07月 7853 聯致'
    if change=='fields':t['fields'][5]='最後成交價'
    if change=='count':t['totalCount']-=1
    if change=='duplicate':t['data'][1]=t['data'][0]
    if change=='average':t['data'][0][5]='77.00'
    if change=='volume':t['data'][0][1]='0'
    if change=='group':t['data'][0][7]='10'
    if change=='date':t['data'][0][0]='115/08/01'
    with pytest.raises(ValueError):esb.receipt(raw,'3585','2026-07',NOW,endpoint=x['source'])

def test_esb_replay_pipeline_cache_no_formal_quote(tmp_path,monkeypatch):
    import godpick_h258r19_market_scope as scope
    monkeypatch.setattr(scope,'scope_review',lambda *args:{'scope_status':'EMERGING_SCOPE_REVIEW'})
    x=S['ESB_3585_2026-07'];a=SimpleNamespace(cal=SimpleNamespace(now=NOW),bars={});d='2026-07-01';item={'market':'TPEX','code':'3585','day':d}
    class HTTP:
        def get(self,*args,**kw):return SimpleNamespace(status_code=200,json=lambda:x['public_json'])
    r,s=esb.collect_esb([item],a,tmp_path,http=HTTP(),manual=True,endpoint_override=x['source'])
    assert s['esb_average_verified_targets']==1 and s['esb_verified_targets']==0
    v=r['TPEX',d,'3585'];assert v['esb_average_groups'][0][4]==73.85 and 'esb_last' not in v and not a.bars
    r,s=esb.collect_esb([item],a,tmp_path,http=object(),manual=True,endpoint_override=x['source'])
    assert s['esb_requests']==0 and s['esb_average_verified_targets']==1

def test_retry_schema_only():
    assert retry.wait_seconds('esb','ESB_FIELDS_UNPROVEN',manual=True)==1800
    assert retry.wait_seconds('esb','ESB_HTTP_429',manual=True)==86400

def test_all_actual_receipts_remote_roundtrip(tmp_path):
    import godpick_h258r32_archive as store
    from test_h258r32_convergence import Memory
    src=tmp_path/'src';dst=tmp_path/'dst';remote=Memory()
    for k,x in S.items():
        if k.startswith('ESB'):
            _,c,m=k.split('_');v=esb.receipt(x['public_json'],c,m,NOW,endpoint=x['source']);p=src/'data/h190/esb_r27'/c/m/(v['sha256']+'.json.gz')
        else:
            m=k.split('_')[0];v=act.receipt(x['public_json'],m,'2026-04-01','2026-04-30',NOW,source_url=x['source']);p=src/'data/h190/actions_r28'/m/'2026-04'/(v['sha256']+'.json.gz')
        ar._write(p,v)
    assert store.publish(src,remote,{},NOW)['published']==4
    assert store.restore(dst,remote,NOW)['restored']==4
    assert store.snapshot(src)==store.snapshot(dst)
    assert not (dst/'data/h190/daily').exists()
