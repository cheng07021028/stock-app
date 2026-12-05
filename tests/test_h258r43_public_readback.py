import base64,hashlib,json,copy
from types import SimpleNamespace
import pytest
import godpick_h258r32_archive as s
import godpick_h258r28_actions as act
import test_h258r28_actions as a28
import test_h250r7_tracking as t
from test_h258r32_convergence import Memory

def document():
    rel='data/h190/actions_r28/TWSE/2026-04/'+'a'*64+'.json.gz'
    raw=b'public test bytes';name=s.name_for(rel,raw)
    return name,{'version':'H258R32_PUBLIC_V1','path':rel,'data':base64.b64encode(raw).decode()}

class HTTP:
    def __init__(self,gets,status=201):self.gets=iter(gets);self.puts=[];self.status=status;self.get_calls=[]
    def get(self,url,**kw):
        self.get_calls.append((url,kw));code,obj=next(self.gets);return SimpleNamespace(status_code=code,json=lambda:obj)
    def put(self,url,**kw):self.puts.append((url,kw));return SimpleNamespace(status_code=self.status)

def remote(http):return s.Remote({'branch':'runtime-data','owner':'demo','repo':'repo','token':'test'},http=http)

@pytest.mark.parametrize('status',[201,409,422])
def test_delayed_readback_no_second_put(monkeypatch,status):
    monkeypatch.setattr(s.time,'sleep',lambda _:None);n,d=document();h=HTTP([(404,None),(503,None),(200,d)],status);r=remote(h);r.create(n,d)
    assert len(h.puts)==1 and r.readback_retries==2
    assert 'sha' not in h.puts[0][1]['json'] and all(kw['params']['ref']=='runtime-data' for _,kw in h.get_calls)

def test_missing_never_confirmed(monkeypatch):
    monkeypatch.setattr(s.time,'sleep',lambda _:None);n,d=document();h=HTTP([(404,None)]*4)
    with pytest.raises(ValueError,match='REMOTE_READBACK_MISMATCH'):remote(h).create(n,d)
    assert len(h.puts)==1

def test_rate_limit_stops(monkeypatch):
    monkeypatch.setattr(s.time,'sleep',lambda _:None);n,d=document();h=HTTP([(429,None)])
    with pytest.raises(ValueError,match='HTTP_429'):remote(h).create(n,d)
    assert len(h.get_calls)==1

def envelope(n,d):
    raw=json.dumps(d).encode();return dict(type='file',name=n,encoding='base64',size=len(raw),sha=hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest(),content=base64.b64encode(raw).decode())

def test_contents_envelope_exact():
    n,d=document();h=HTTP([(200,envelope(n,d))]);r=remote(h);r.create(n,d);assert r.readback_retries==0

@pytest.mark.parametrize('field,value',[('sha','0'*40),('name','wrong'),('size',1),('encoding','none')])
def test_contents_envelope_invalid(field,value):
    n,d=document();e=envelope(n,d);e[field]=value
    with pytest.raises(ValueError,match='REMOTE_CONTENT_ENVELOPE_INVALID'):remote(HTTP([(200,e)])).create(n,d)

def test_conflicting_doc_never_overwritten():
    n,d=document();other={**d,'extra':'different'};h=HTTP([(200,other)])
    with pytest.raises(ValueError,match='REMOTE_CONFLICT'):remote(h).create(n,d)
    assert len(h.puts)==1

def test_untracked_local_event_reconciles(tmp_path):
    a=a28.archive();r=Memory();act.collect([t.row()],a,tmp_path,http=a28.HTTP(a28.raw()),live=True)
    before=s.snapshot(tmp_path);assert before
    result=s.publish(tmp_path,r,before,a.cal.now)
    assert result['reconciled']==result['published']==1 and result['remaining']==0
    again=s.publish(tmp_path,r,s.snapshot(tmp_path),a.cal.now)
    assert again['reconciled']==again['published']==0
    assert s.restore(tmp_path/'reboot',r,a.cal.now)['restored']==1
