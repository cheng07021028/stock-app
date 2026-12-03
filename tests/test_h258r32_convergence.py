import base64, copy, json
from pathlib import Path
from unittest.mock import patch
import pytest
import godpick_h258r32_archive as store
import godpick_h250r7_tracking as r
import godpick_h250r10_recovery as rec
import godpick_h258r28_actions as act
from tools import h250r10_gap_repair as gap
import test_h250r7_tracking as t
import test_h258r28_actions as a28

class Memory:
    def __init__(self):self.data={};self.fail=False
    def names(self):return list(self.data)
    def get(self,name):return copy.deepcopy(self.data.get(name))
    def create(self,name,doc):
        if self.fail:raise ValueError('HTTP_403')
        assert name not in self.data
        self.data[name]=copy.deepcopy(doc)

def test_publish_and_restore_positive_event_after_reboot(tmp_path):
    source=tmp_path/'first';dest=tmp_path/'reboot';source.mkdir();dest.mkdir()
    a=a28.archive();remote=Memory();before=store.snapshot(source)
    act.collect([t.row()],a,source,http=a28.HTTP(a28.raw()),live=True)
    remote.fail=True
    result=store.publish(source,remote,before,a.cal.now)
    assert result['status']=='PUBLICATION_PENDING' and result['remaining']==1
    remote.fail=False
    # No new collection in this invocation: the retry ledger retains pending evidence.
    result=store.publish(source,remote,store.snapshot(source),a.cal.now)
    assert result['published']==1 and result['remaining']==0
    assert store.restore(dest,remote,a.cal.now)['restored']==1
    assert store.snapshot(dest)==store.snapshot(source)
    assert store.restore(dest,remote,a.cal.now)['restored']==0
    assert store.publish(source,remote,store.snapshot(source),a.cal.now)['published']==0

def test_invalid_remote_receipt_never_installed(tmp_path):
    remote=Memory();name='a'*64+'-'+'b'*64+'.json'
    remote.data[name]={'version':'H258R32_PUBLIC_V1','path':'godpick_records.json','data':base64.b64encode(b'private').decode()}
    with pytest.raises(ValueError):store.restore(tmp_path,remote,a28.archive().cal.now)
    assert not (tmp_path/'godpick_records.json').exists()

def test_tampered_positive_event_fails_before_local_install(tmp_path):
    remote=Memory();rel='data/h190/actions_r28/TWSE/2026-11/'+'a'*64+'.json.gz';raw=b'not gzip';name=store.name_for(rel,raw)
    remote.data[name]={'version':'H258R32_PUBLIC_V1','path':rel,'data':base64.b64encode(raw).decode()}
    with pytest.raises(Exception):store.restore(tmp_path,remote,a28.archive().cal.now)
    assert not (tmp_path/rel).exists()

def test_manual_no_global_cooldown_but_prior_source_status_preserved(tmp_path,monkeypatch):
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    report={'requests':0,'targets':[{'market':'TWSE','day':t.DAYS[5],'codes':['2330'],'status':'COOLDOWN'}]}
    monkeypatch.setattr(r,'_R17_REVIEWS',{})
    row=t.row();row[rec.GAP_FIELDS[0]]=r.compact({'source_review':[dict(market='TWSE',day=t.DAYS[5],code='2330',daily_status='HTTP_429',daily_observed_at=a.cal.now.isoformat())]})
    with patch.object(gap,'recover',return_value=report) as call,patch.object(gap,'monthly_review',return_value={'requests':0,'reviews':[],'remaining_groups':0}):
        for _ in range(3):r.recover_live_gaps([row],a,tmp_path,extended=True,local_manual=True)
        assert call.call_count==3
        assert call.call_args.kwargs['prior_reviews']['TWSE',t.DAYS[5],'2330']['daily_status']=='HTTP_429'
    assert r._R17_REVIEWS[(str(tmp_path.resolve()),a.latest)]['TWSE',t.DAYS[5],'2330']['daily_status']=='HTTP_429'

def test_remote_no_wrong_branch():
    with pytest.raises(ValueError):store.Remote({'branch':'main','token':'test'})

def test_task_specific_live_queue(tmp_path):
    a=t.archive(missing=t.DAYS[5]);a.markets={'TWSE':{d:1 for d in t.DAYS},'TPEX':{}}
    with patch.object(rec,'gap_days',return_value=[]) as f:
        rec.live_gap_items([t.row()],a,kind=r.TASKS[1]);assert f.call_count==1 and f.call_args.args[-1]==r.TASKS[1]

def test_action_window_failure_does_not_repeat_same_window(monkeypatch,tmp_path):
    a=a28.archive();monkeypatch.setattr(act,'_WINDOW_ATTEMPTS',{})
    h=a28.HTTP({'stat':'ERROR'})
    _,s=act.collect([t.row()],a,tmp_path,http=h,live=True,budget=1)
    assert s['ACTION_REPORT_REQUESTS']==1
    _,s=act.collect([t.row()],a,tmp_path,http=h,live=True,budget=1)
    assert len(h.calls)==1 and s['ACTION_WINDOWS_COOLDOWN']==1

def test_real_daily_receipt_roundtrip(tmp_path):
    import shutil
    from datetime import datetime
    import godpick_h190_market_archive as ar
    root=Path(__file__).resolve().parents[1]
    rel='data/h190/daily/TWSE/2026-11-27.json.gz'
    src=tmp_path/'src';dest=tmp_path/'dest';p=src/rel;p.parent.mkdir(parents=True);shutil.copyfile(root/rel,p)
    now=datetime(2026,12,3,23,tzinfo=ar.TZ);remote=Memory()
    assert store.publish(src,remote,{},now)['published']==1
    assert store.restore(dest,remote,now)['restored']==1
    assert (dest/rel).read_bytes()==p.read_bytes()
    assert ar.quote_rows(dest/'data/h190','TWSE','2026-11-27',now)

def test_esb_roundtrip_is_not_listed_close(tmp_path):
    import godpick_h258r27_evidence as e
    import test_h258r27_evidence as fixture
    a=a28.archive();src=tmp_path/'src';dest=tmp_path/'dest';remote=Memory()
    e.collect_esb([dict(market='TPEX',code='7853',day=t.DAYS[0])],a,src,http=a28.HTTP(fixture.esb_raw()))
    assert store.publish(src,remote,{},a.cal.now)['published']==1
    assert store.restore(dest,remote,a.cal.now)['restored']==1
    path=next(dest.glob('data/h190/esb_r27/*/*/*.gz'))
    assert e.verify_receipt(path,a.cal.now)['rows'][t.DAYS[0]][0]==42
    assert not (dest/'data/h190/daily').exists()
