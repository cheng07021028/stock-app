"""Immutable public-only evidence store on runtime-data. No record or code writes.
Each blob is content addressed, create-only, and read back. Restore validates
against a staging copy of H190 before exposing anything to the tracking engine.
"""
from pathlib import Path
import base64, hashlib, json, tempfile, shutil, os, re, time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import godpick_h190_market_archive as ar
from tools.h258r22_publish_archive import ALLOW, copy_public

PREFIX='data/h258r32_public_evidence'
MAX_FILES=24
MAX_BYTES=900_000
READBACK_DELAYS=(0,0.35,0.8,1.5)
NAME=re.compile(r'([0-9a-f]{64})-([0-9a-f]{64})\.json\Z')

def allowed(rel):
    return bool(ALLOW.fullmatch(rel) and rel.endswith('.json.gz'))

def digest(raw): return hashlib.sha256(raw).hexdigest()
def snapshot(root):
    root=Path(root).resolve(); out={}
    for p in (root/'data/h190').rglob('*.json.gz'):
        rel=p.relative_to(root).as_posix()
        if allowed(rel) and not p.is_symlink() and p.resolve().is_relative_to(root):
            out[rel]=digest(p.read_bytes())
    return out

def name_for(rel,raw): return digest(rel.encode())+'-'+digest(raw)+'.json'
def unpack(name,doc):
    if not NAME.fullmatch(name) or not isinstance(doc,dict) or doc.get('version')!='H258R32_PUBLIC_V1':raise ValueError('invalid receipt')
    rel=doc.get('path','')
    if not isinstance(rel,str) or not allowed(rel):raise ValueError('invalid path')
    encoded=doc.get('data','')
    if not isinstance(encoded,str) or len(encoded)>MAX_BYTES*2:raise ValueError('oversize receipt')
    raw=base64.b64decode(encoded,validate=True)
    if not raw or len(raw)>MAX_BYTES or name_for(rel,raw)!=name:raise ValueError('digest mismatch')
    return rel,raw

class Remote:
    def __init__(self,cfg,http=None):
        if cfg.get('branch')!='runtime-data' or not cfg.get('token'):raise ValueError('authority unavailable')
        if not all(re.fullmatch(r'[A-Za-z0-9_.-]+',cfg.get(k,'')) for k in ('owner','repo')):raise ValueError('invalid repo')
        if http is None:
            import requests
            http=requests.Session()
        self.http=http;self.base=f"https://api.github.com/repos/{cfg['owner']}/{cfg['repo']}/contents/{PREFIX}"
        self.headers={'Authorization':'Bearer '+cfg['token'],'Accept':'application/vnd.github+json','Cache-Control':'no-cache','Pragma':'no-cache'}
        self.readback_retries=0
    def get(self,name=None):
        h=dict(self.headers)
        if name:h['Accept']='application/vnd.github.raw+json'
        r=self.http.get(self.base+('/'+name if name else ''),headers=h,params={'ref':'runtime-data','_':int(time.time()*1000)},timeout=(5,15))
        if r.status_code==404:return None
        if r.status_code!=200:raise ValueError('HTTP_'+str(r.status_code))
        obj=r.json()
        # Some proxies return a Contents API envelope despite the raw Accept.
        # Only decode an explicitly base64-encoded file; validate its Git blob
        # digest and size before using the enclosed receipt.
        if name and isinstance(obj,dict) and obj.get('type')=='file':
            if obj.get('name')!=name or obj.get('encoding')!='base64':raise ValueError('REMOTE_CONTENT_ENVELOPE_INVALID')
            content=obj.get('content');size=obj.get('size');sha=obj.get('sha')
            if not isinstance(content,str) or len(content)>MAX_BYTES*3 or not isinstance(size,int):raise ValueError('REMOTE_CONTENT_ENVELOPE_INVALID')
            raw=base64.b64decode(''.join(content.split()),validate=True)
            if len(raw)!=size or hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()!=sha:raise ValueError('REMOTE_CONTENT_ENVELOPE_INVALID')
            obj=json.loads(raw)
        return obj
    def names(self):
        rows=self.get()
        if rows is None:return []
        if not isinstance(rows,list) or len(rows)>=1000:raise ValueError('REMOTE_INDEX_LIMIT')
        return sorted(x['name'] for x in rows if x.get('type')=='file' and NAME.fullmatch(x.get('name','')))
    def create(self,name,doc):
        # No sha argument: never overwrite even on a competing writer.
        raw=json.dumps(doc,separators=(',',':')).encode()
        r=self.http.put(self.base+'/'+name,headers=self.headers,json={'message':'data: verified public H190 evidence','branch':'runtime-data','content':base64.b64encode(raw).decode()},timeout=(5,25))
        if r.status_code not in (201,409,422):raise ValueError('HTTP_'+str(r.status_code))
        # A successful PUT or a competing create is not a confirmed write.
        # Poll the same branch/path for exact contents, without another PUT.
        for delay in READBACK_DELAYS:
            if delay:time.sleep(delay);self.readback_retries+=1
            try:seen=self.get(name)
            except ValueError as exc:
                if str(exc) not in ('HTTP_500','HTTP_502','HTTP_503','HTTP_504'):raise
                seen=None
            if seen==doc:
                unpack(name,seen)
                return
            if seen is not None:
                # Real content conflict is never retried as an overwrite.
                try:unpack(name,seen)
                except (ValueError,TypeError):pass
                else:raise ValueError('REMOTE_CONFLICT')
        raise ValueError('REMOTE_READBACK_MISMATCH')

def _install(root,docs,now):
    if not docs:return 0
    root=Path(root).resolve()
    with tempfile.TemporaryDirectory(prefix='h258r32-') as tmp:
        src=Path(tmp)/'src';dest=Path(tmp)/'dest'
        if (root/'data/h190').exists():shutil.copytree(root/'data/h190',dest/'data/h190',dirs_exist_ok=True,symlinks=True)
        else:(dest/'data/h190').mkdir(parents=True)
        paths=set()
        for name,doc in docs:
            rel,raw=unpack(name,doc);p=src/rel
            if p.exists() and p.read_bytes()!=raw:raise ValueError('conflicting remote receipts')
            p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(raw);paths.add(rel)
        changed=copy_public(src,dest,paths,now)
        # Stage validated entire chain first; only add immutable paths locally.
        for rel in changed:
            p=root/rel
            if p.exists() or not p.resolve().is_relative_to(root):raise ValueError('local conflict')
        for rel in changed:
            p=root/rel;p.parent.mkdir(parents=True,exist_ok=True)
            fd,tmpfile=tempfile.mkstemp(dir=p.parent,prefix='.r32-install-')
            try:
                with os.fdopen(fd,'wb') as f:f.write((dest/rel).read_bytes())
                os.link(tmpfile,p)  # atomic create, no overwrite
            finally:os.unlink(tmpfile)
        return len(changed)

def restore(root,remote,now=None):
    local=snapshot(root);existing={digest(k.encode())+'-'+v+'.json' for k,v in local.items()}
    names=[n for n in remote.names() if n not in existing]
    # Restore the entire missing chain, including dependencies in a previous
    # batch. The directory API's explicit 1000-entry limit is fail-closed.
    with ThreadPoolExecutor(max_workers=6) as ex:
        docs=list(zip(names,ex.map(remote.get,names)))
    if any(doc is None for _,doc in docs):raise ValueError('REMOTE_RECEIPT_MISSING')
    return {'status':'VERIFIED','restored':_install(root,docs,now or datetime.now(ar.TZ)),'remaining':0}

def publish(root,remote,before,now=None):
    root=Path(root).resolve();now=now or datetime.now(ar.TZ);after=snapshot(root)
    ledger=root/'data/h190/h258r32_public_pending.json'
    pending=set()
    if ledger.exists():
        v=json.loads(ledger.read_text('utf-8'))
        if not isinstance(v,list) or not all(isinstance(x,str) and allowed(x) for x in v):raise ValueError('invalid public ledger')
        pending.update(v)
    pending.update(k for k,v in after.items() if before.get(k)!=v)
    def save():
        ledger.parent.mkdir(parents=True,exist_ok=True)
        fd,p=tempfile.mkstemp(dir=ledger.parent,prefix='.r32-')
        try:
            with os.fdopen(fd,'w',encoding='utf-8') as f:json.dump(sorted(pending),f)
            os.replace(p,ledger)
        finally:
            if os.path.exists(p):os.unlink(p)
    save();done=0;errors={};reconciled=0;retry_start=getattr(remote,'readback_retries',0)
    if remote is None:return {'status':'PUBLICATION_PENDING' if pending else 'VERIFIED','published':0,'remaining':len(pending),'errors':{'REMOTE_UNAVAILABLE':1} if pending else {}}
    # A previous process may have collected a verified receipt before its
    # pending ledger was saved. Reconcile the small independent receipt set
    # against the immutable remote index even if no new downloads occurred.
    candidates={k for k in after if '/actions_r28/' in k or '/esb_r27/' in k}
    if pending or candidates:
        try:
            names=set(remote.names());count=len(names)
            missing={k for k in candidates if digest(k.encode())+'-'+after[k]+'.json' not in names}
            reconciled=len(missing-pending);pending.update(missing);save()
        except Exception as exc:
            return {'status':'PUBLICATION_PENDING','published':0,'remaining':len(pending),'errors':{type(exc).__name__:1},'reconciled':reconciled}
        if pending and count>=950:return {'status':'PUBLICATION_PENDING','published':0,'remaining':len(pending),'errors':{'REMOTE_INDEX_NEAR_LIMIT':1},'reconciled':reconciled}
    for rel in sorted(pending)[:MAX_FILES]:
        try:
            p=root/rel
            if rel not in after or p.is_symlink() or not p.resolve().is_relative_to(root):raise ValueError('missing local receipt')
            if '/actions_r28/' in rel:
                from godpick_h258r28_actions import verify_receipt
                verify_receipt(p,now)
            elif '/esb_r27/' in rel:
                from godpick_h258r27_evidence import verify_receipt
                verify_receipt(p,now)
            else:
                parts=Path(rel).parts;m=parts[3];d=parts[4] if parts[2]=='supplemental_more' else p.name.removesuffix('.json.gz')
                if not ar.quote_rows(root/'data/h190',m,d,now):raise ValueError('NO_VERIFIED_QUOTES')
            raw=p.read_bytes();name=name_for(rel,raw)
            doc={'version':'H258R32_PUBLIC_V1','path':rel,'data':base64.b64encode(raw).decode()}
            unpack(name,doc);old=remote.get(name)
            if old is None:remote.create(name,doc)
            elif old!=doc:raise ValueError('REMOTE_CONFLICT')
            pending.remove(rel);done+=1;save()
        except Exception as e:
            msg=str(e);reason=msg if re.fullmatch(r'HTTP_[0-9]{3}|REMOTE_[A-Z_]+',msg) else type(e).__name__
            errors[reason]=errors.get(reason,0)+1
            if reason in ('HTTP_401','HTTP_403','HTTP_429'):break
    return {'status':'VERIFIED' if not pending else 'PUBLICATION_PENDING','published':done,'remaining':len(pending),'errors':errors,'reconciled':reconciled,'readback_retries':getattr(remote,'readback_retries',0)-retry_start}
