from datetime import timedelta
from pathlib import Path
import pytest
import godpick_h214_universe as h
import godpick_h259r25_roster_governance as r
from test_h214_universe import html,NOW
from test_h259r25_roster_governance import Http, Response

@pytest.fixture
def small(monkeypatch):
    for m in h.URLS:monkeypatch.setitem(h.ar.MIN_ROWS,m,1)

def old_receipt(root,market='TWSE',reason='ValueError: roster response too large'):
    day=NOW.date().isoformat();p=root/r.ATTEMPTS/market/(day+'.json.gz')
    h.perf.immutable(p,{'version':r.VERSION,'market':market,'source':h.URLS[market],'attempt_day':day,'observed_at':NOW.isoformat(),'status':'PENDING','reason':reason})
    return p

@pytest.mark.parametrize('name,official,expected',[('唐榮公司','唐榮','NAME_PREFIX_REVIEW'),('寶雅','寶雅*','NAME_MARKER_REVIEW'),('夠麻吉','納維康','NAME_DIVERGENCE_REVIEW'),('方方土霖','方土霖','NAME_DIVERGENCE_REVIEW'),('測試','測試','EXACT_NORMALIZED_NAME'),('','測試','NAME_MISSING_REVIEW')])
def test_name_shape_only(name,official,expected):assert r._name_review(name,official)==expected

def test_old_size_single_retry(tmp_path,small):
    p=old_receipt(tmp_path);before=p.read_bytes();http=Http();now=NOW+timedelta(hours=1)
    a=r.collect(tmp_path,now,http)
    assert a['TWSE']['status']=='SAVED' and a['TWSE']['r26_retry_of']==NOW.isoformat()
    assert p.read_bytes()==before and r._receipt(tmp_path,'TWSE',NOW.date().isoformat(),now)['status']=='SAVED'
    assert r.collect(tmp_path,now+timedelta(minutes=1),http)['TWSE']['requests']==0 and len(http.calls)==2
    assert set(h.load_rosters(tmp_path,now)[0])=={'TWSE','TPEX'}

@pytest.mark.parametrize('market,reason',[('TWSE','TimeoutError: timeout'),('TPEX','ValueError: roster response too large')])
def test_other_old_failures_do_not_retry(tmp_path,small,market,reason):
    old_receipt(tmp_path,market,reason);a=r.collect(tmp_path,NOW+timedelta(hours=1),Http());assert a[market]['requests']==0

def test_failed_new_retry_stays_bounded(tmp_path,small):
    p=old_receipt(tmp_path);before=p.read_bytes();http=Http(fail=['TWSE']);now=NOW+timedelta(hours=1)
    a=r.collect(tmp_path,now,http);assert a['TWSE']['status']=='PENDING'
    assert r.collect(tmp_path,now+timedelta(minutes=1),http)['TWSE']['requests']==0 and len(http.calls)==2
    assert p.read_bytes()==before

def test_scoped_caps(tmp_path,small,monkeypatch):
    monkeypatch.setitem(h.ROSTER_DOWNLOAD_LIMIT,'TWSE',30)
    a=r.collect(tmp_path,NOW,Http());assert a['TWSE']['reason']=='ValueError: roster response too large' and a['TPEX']['status']=='SAVED'
    assert r.collect(tmp_path,NOW+timedelta(minutes=1),Http())['TWSE']['requests']==0

def test_large_roster_end_to_end(tmp_path,small):
    # Synthetic large securities page, ordinary stock at end. Repeated
    # warrants are intentionally ineligible under the existing CFI/code filter.
    warrant='<tr><td>700019　權證</td><td>TW25Z7000198</td><td>2025/10/01</td><td>上市</td><td></td><td>RWSCCA</td><td></td></tr>'
    big='<table>'+warrant*160000+html()[7:-8]+'</table>'
    raw=big.encode('cp950');assert len(raw)>16_000_000 and len(raw)<h.ROSTER_DOWNLOAD_LIMIT['TWSE']
    class LargeHttp(Http):
        def get(self,url,**kwargs):
            if url==h.URLS['TWSE']:
                self.calls.append(url);return Response(raw)
            return super().get(url,**kwargs)
    a=r.collect(tmp_path,NOW,LargeHttp());assert a['TWSE']['status']=='SAVED',a['TWSE']
    path=tmp_path/a['TWSE']['snapshot'];body=h.read_roster_snapshot(path,'TWSE');assert body['raw']==big and list(body['rows'])==['1234']
    with pytest.raises(ValueError,match='archive expanded too large'):h.ar._read(path)
    assert h.load_rosters(tmp_path,NOW)[0]['TWSE']==body['rows']
    before=path.read_bytes()
    with pytest.raises(ValueError):h.write_roster_snapshot(path,body)
    assert path.read_bytes()==before
    with pytest.raises(ValueError,match='termination'):h.parse_roster(big[:-8],'TWSE',NOW)

def test_readback_bounds_before_write(tmp_path,small,monkeypatch):
    monkeypatch.setattr(h,'TWSE_ROSTER_EXPANDED_LIMIT',40)
    p=tmp_path/'x.json.gz'
    with pytest.raises(ValueError,match='expanded too large'):h.write_roster_snapshot(p,{'market':'TWSE','raw':html()})
    assert not p.exists()

def test_snapshot_digest_protection(tmp_path,small):
    a=r.collect(tmp_path,NOW,Http());p=tmp_path/a['TWSE']['snapshot'];body=h.read_roster_snapshot(p,'TWSE');sealed=h.ar._seal(body);sealed['rows']={};h.ar._write(p,sealed)
    assert 'TWSE' not in h.load_rosters(tmp_path,NOW)[0]
