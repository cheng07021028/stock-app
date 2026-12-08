"""H259-R3: opt-in, immutable reporting-period policy on runtime-data.
Never deletes, replaces or migrates recommendation records. Page10 and central tracking use the same opt-in policy.
A policy points to an already verified immutable H127 full snapshot.
"""
import base64, hashlib, json, re, time
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo
from godpick_h127_sharded_records import MODE, manifest_path, load_snapshot

PATH='data/h259_period/first_period.json'
VERSION='H259_PERIOD_V1'
TZ=ZoneInfo('Asia/Taipei')
SCOPES=('current','history','all')
LABELS={'current':'新統計週期','history':'歷史封存／無日期待核','all':'全部歷史（原口徑）'}
HEAD_KEYS=('storage_mode','payload_hash','shard_manifest_path','shard_manifest_sha256','count','revision','latest_recommendation_date')

def publication(row):
    m=re.fullmatch(r'\s*(\d{4})[-/](\d{1,2})[-/](\d{1,2})(?:[ T].*)?\s*',str(row.get('推薦日期','')))
    if not m:return None
    try:return date(*map(int,m.groups()))
    except ValueError:return None

def cutoff(value):
    if not isinstance(value,str) or date.fromisoformat(value).isoformat()!=value:raise ValueError('H259_INVALID_DATE')
    return date.fromisoformat(value)

def validate(doc):
    if not isinstance(doc,dict) or set(doc)!={'version','start_date','created_at','archive_head'} or doc['version']!=VERSION:raise ValueError('H259_POLICY_INVALID')
    cutoff(doc['start_date']); dt=datetime.fromisoformat(doc['created_at'])
    if dt.tzinfo is None:raise ValueError('H259_POLICY_INVALID')
    h=doc['archive_head']
    if not isinstance(h,dict) or set(h)!=set(HEAD_KEYS) or h['storage_mode']!=MODE or h['shard_manifest_path']!=manifest_path(h['payload_hash']) or not re.fullmatch('[0-9a-f]{64}',h['shard_manifest_sha256']) or type(h['count']) is not int or h['count']<0 or type(h['revision']) is not int or h['revision']<1:raise ValueError('H259_ARCHIVE_INVALID')
    return doc

def split(rows,doc,scope):
    if scope not in SCOPES:raise ValueError('H259_SCOPE_INVALID')
    if doc is None:
        if scope!='all':raise ValueError('H259_POLICY_MISSING')
        return list(rows),{'PERIOD_TOTAL':len(rows),'PERIOD_SELECTED':len(rows)}
    start=cutoff(validate(doc)['start_date']);current=[];history=[];unknown=[]
    for row in rows:
        d=publication(row)
        (unknown if d is None else current if d>=start else history).append(row)
    selected=list(rows) if scope=='all' else current if scope=='current' else [r for r in rows if publication(r) is None or publication(r)<start]
    return selected,{'PERIOD_TOTAL':len(rows),'PERIOD_CURRENT':len(current),'PERIOD_HISTORY':len(history),'PERIOD_UNDATED':len(unknown),'PERIOD_SELECTED':len(selected),'PERIOD_OUTSIDE_SCOPE':len(rows)-len(selected)}

def read_policy(p):
    cfg=p.github_config()
    if not cfg.get('token') or cfg.get('branch')!='runtime-data':raise ValueError('H259_AUTHORITY_UNAVAILABLE')
    headers=p._github_headers(cfg['token']);headers.update({'Cache-Control':'no-cache, no-store','Pragma':'no-cache'})
    res=p.requests.get(p._github_url(PATH),headers=headers,params={'ref':'runtime-data','_':time.time_ns()},timeout=(5,15))
    if res.status_code==404:return None
    if res.status_code!=200:raise ValueError('H259_POLICY_HTTP_'+str(res.status_code))
    meta=res.json();raw=base64.b64decode(''.join(meta['content'].split()),validate=True)
    if len(raw)>100_000 or hashlib.sha1(f'blob {len(raw)}\0'.encode()+raw).hexdigest()!=meta.get('sha'):raise ValueError('H259_POLICY_BLOB_MISMATCH')
    return validate(json.loads(raw))

def archive_rows(p,doc):
    h=validate(doc)['archive_head']
    rows,_=load_snapshot(h,get_json=p.read_github_json,record_hash_func=p._json_hash,workers=4)
    if rows is None:raise ValueError('H259_ARCHIVE_READBACK_FAILED')
    return rows

def activate(p,h,start,*,now=None):
    """Explicit user action only. Reuse immutable full archive; no head writes."""
    now=now or datetime.now(TZ); d=cutoff(start)
    if d>now.date()+timedelta(days=1):raise ValueError('H259_START_TOO_FAR')
    with p._RECORDS_LOCAL_LOCK,p._RECORDS_GITHUB_UPLOAD_LOCK:
        if read_policy(p) is not None:raise ValueError('H259_ALREADY_ACTIVE')
        rows,_,_=h.ensure()
        if p.records_authority_verification_h240().get('status')!='VERIFIED':raise ValueError('H259_AUTHORITY_UNVERIFIED')
        base,head,sha=h._base(p.records_authority_signature())
        if base!=rows:raise ValueError('H259_BASE_CHANGED')
        doc=validate({'version':VERSION,'start_date':start,'created_at':now.isoformat(),'archive_head':{k:head[k] for k in HEAD_KEYS}})
        backup=archive_rows(p,doc)
        if p._json_hash(backup)!=p._json_hash(base):raise ValueError('H259_ARCHIVE_MISMATCH')
        # Ensure exact head has not moved during archive readback.
        latest,latest_sha=h._head()
        if latest!=head or latest_sha!=sha:raise ValueError('H259_BASE_CHANGED')
        ok,_=h._put_immutable(PATH,doc)
        if not ok:raise ValueError('H259_POLICY_CREATE_UNCONFIRMED')
        for delay in (0,.5,1,2):
            if delay:time.sleep(delay)
            seen=read_policy(p)
            if seen==doc:return doc
            if seen is not None:raise ValueError('H259_POLICY_CONFLICT')
        raise ValueError('H259_POLICY_READBACK_PENDING')

def render_selector(st,verified):
    """Return (policy, scope, ok). No remote fallback on failure."""
    import godpick_persistence_service as p
    if not verified:
        st.session_state.pop('_h259_task_scope',None)
        st.warning('H259-R3：權威尚未核實，暫停週期統計／啟用。')
        return None,'all',False
    try:
        doc=read_policy(p)
        prior=st.session_state.get('_h259_seen_policy')
        if prior is not None and prior!=doc:raise ValueError('H259_POLICY_CHANGED')
        if doc is not None:st.session_state['_h259_seen_policy']=doc
    except Exception as exc:
        st.error('H259-R3：週期設定未核實；不以全部歷史代替新統計。'+type(exc).__name__)
        return None,'all',False
    if doc is None:
        st.caption('H259-R3｜尚未啟用新週期，保留原統計。')
        scope='all'
    else:
        st.caption('H259-R3｜新週期自 '+doc['start_date']+'（台灣日期）')
        scope=st.selectbox('第10頁統計及手動工作範圍',SCOPES,format_func=lambda x:LABELS[x],key='_h259_scope_widget')
    st.session_state['_h259_task_scope']=scope
    st.session_state['_h259_expected_policy']=doc
    return doc,scope,True

def render_admin(st,doc,scope,rows):
    import godpick_persistence_service as p
    import godpick_h241_github_records as h
    with st.expander('H259-R3｜歷史完整封存與新統計週期',expanded=True):
        st.caption('第10頁可切換範圍；中央三項績效追蹤預設新週期（未啟用則原口徑）。08完整權威、其他模組及AI學習尚未切換，舊證據仍保留。不會刪除紀錄。')
        if doc is None:
            st.info('尚未啟用。先確認起始日與完整歷史備份。啟用後日期不可在本頁覆寫。')
            d=st.date_input('新統計起始日（含當日）',value=datetime.now(TZ).date()+timedelta(days=1),key='_h259_start')
            st.caption(f'目前權威視圖 {len(rows)} 筆；啟用時重新讀取遠端完整快照並驗證。')
            consent=st.checkbox('確認封存目前完整快照並啟用獨立統計；舊紀錄及異常不刪除',key='_h259_consent')
            if st.button('核實完整備份並啟用新週期',key='_h259_activate',disabled=not consent):
                try:
                    result=activate(p,h,d.isoformat());st.session_state['_h259_seen_policy']=result
                    st.session_state['_h259_scope_widget']='current';st.session_state['_h258r31_page10_reload']=True
                except Exception as exc:st.error('未確認啟用：'+str(exc) if isinstance(exc,ValueError) and str(exc).startswith('H259_') else '未確認啟用；重新載入核對。')
                else:st.rerun()
        else:
            _,counts=split(rows,doc,scope)
            st.write(f"全權威 {counts['PERIOD_TOTAL']}｜新週期 {counts['PERIOD_CURRENT']}｜歷史 {counts['PERIOD_HISTORY']}｜無日期待核 {counts['PERIOD_UNDATED']}｜目前範圍 {counts['PERIOD_SELECTED']}")
            st.caption(f"封存快照 {doc['archive_head']['count']} 筆｜revision {doc['archive_head']['revision']}｜SHA256 {doc['archive_head']['payload_hash']}")
            if st.button('核實並準備下載啟用時完整歷史備份',key='_h259_backup'):
                st.session_state.pop('_h259_backup_bytes',None)
                try:
                    archived=archive_rows(p,doc)
                    st.session_state['_h259_backup_bytes']=json.dumps({'policy':doc,'records':archived},ensure_ascii=False,separators=(',',':'),default=str).encode('utf-8')
                except Exception:st.error('封存讀回未確認，未提供不完整備份。')
            if st.session_state.get('_h259_backup_bytes'):
                st.download_button('下載完整歷史 JSON（含權威雜湊）',st.session_state['_h259_backup_bytes'],file_name='H259_Archive.json',mime='application/json',key='_h259_backup_dl')
            st.caption('切換歷史或全部可繼續查看及補證舊 WARNING；新週期無紀錄表示尚無樣本，不代表舊異常已修復。')
