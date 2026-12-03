# -*- coding: utf-8 -*-
"""Page10 interactive, synchronous history updates. No scheduler/Actions dispatch.
Use the existing R30 exact-ID evidence engine and H241 remote CAS; do not write
projected list rows, alter recommendations, or bypass missing credentials.
"""
from __future__ import annotations
import threading
import time
import re
from datetime import datetime
from zoneinfo import ZoneInfo

VERSION = 'H258-R31'
TASK_LABELS = {
    'recommend_list_performance': '更新推薦後績效',
    'recommend_list_n_day': '正式N日績效回補',
    'recommend_list_hits': '更新隔日命中追蹤',
}
_LOCK = threading.Lock()


def options(progress=None):
    # Explicit page-local options, independent of central scheduler settings.
    return dict(archive_max_rows=5000, process_all=True,
                official_gap_preflight=True, official_gap_days=4,
                h258r17_gap_review=True, h258r17_full_scan=True,
                h258r22_reprobe=True, h258r27_evidence=True,
                h258r28_actions=True, h258r30_reconcile=True,
                adjusted_max_symbols=768, adjusted_query_seconds=90,
                _h258r31_page_local=True, _h258r31_progress=progress)


def _receipt(kind, *, status, message, started, **details):
    return dict(kind=kind, label=TASK_LABELS[kind], status=status, message=message,
                duration_seconds=round(time.monotonic()-started, 2),
                finished_at=datetime.now(ZoneInfo('Asia/Taipei')).isoformat(timespec='seconds'),
                **details)


def _safe_message(value, token):
    s=str(value or '')
    if token: s=s.replace(token, '[REDACTED]')
    return re.sub(r'(?i)(?:github_pat_|gh[pousr]_)[A-Za-z0-9_]+', '[REDACTED]', s)[:2400]


def run(kind, *, st=None, progress=None, task_fn=None, auth_fn=None):
    if kind not in TASK_LABELS: raise ValueError('Unknown Page10 tracking task')
    started=time.monotonic()
    if not _LOCK.acquire(blocking=False):
        return _receipt(kind,status='BUSY',message='第10頁已有獨立工作執行中；未重複啟動。',started=started)
    def step(n,label):
        if progress:
            try: progress(n,label)
            except Exception: pass  # UI disconnected; safety of write is unchanged.
    auth={}
    try:
        from godpick_h258r8_credentials import diagnostic_message
        from godpick_h162_github_auth_diagnostic import resolve_config
        step(1,'核對本 APP 的 GitHub 權威憑證')
        auth=(auth_fn or resolve_config)(st=st,retry=True)
        if not auth.get('token'):
            return _receipt(kind,status='BLOCKED',message=diagnostic_message(auth.get('state')),started=started,credential_state=auth.get('state','UNKNOWN'))
        if auth.get('branch')!='runtime-data':
            return _receipt(kind,status='BLOCKED',message='資料分支非 runtime-data；未啟動，禁止寫入。',started=started,credential_state=auth.get('state','UNKNOWN'))
        if task_fn is None:
            from godpick_h250r7_tracking import task as task_fn
        result=task_fn(kind,options(step),r10=True)
        if not isinstance(result,dict): raise ValueError('Invalid task result')
        d=result.get('details') or {}; d=d if isinstance(d,dict) else {}
        stats=d.get('diagnostics') or {};stats=stats if isinstance(stats,dict) else {}
        # Store only numeric diagnostics and public status text, never credential objects.
        numeric={str(k):v for k,v in stats.items() if isinstance(v,(int,float)) and not isinstance(v,bool) and re.fullmatch(r'[A-Z0-9_]{1,100}',str(k))}
        outcome=d.get('outcome','')
        status=('WARNING' if result.get('warning') else 'SUCCESS') if result.get('ok') else ('BLOCKED' if outcome in ('AUTHORITY_PENDING','CALENDAR_PENDING','REMOTE_PENDING') else 'FAILED')
        step(100,'已返回結果；核對永久保存及剩餘待證')
        return _receipt(kind,status=status,message=_safe_message(result.get('message'),auth.get('token')),started=started,
                        credential_state=auth.get('state','UNKNOWN'),outcome=_safe_message(outcome,auth.get('token')),
                        authority_count=d.get('authority_count',0),confirmed=d.get('confirmed',0),
                        official_day=d.get('latest_official_day',''),stats=numeric,
                        retry_pending=bool(result.get('retry_pending')))
    except Exception as exc:
        return _receipt(kind,status='FAILED',message='第10頁獨立工作未確認：'+type(exc).__name__,started=started)
    finally:
        _LOCK.release()


def render_run(st,kind):
    bar=st.progress(0,text='第10頁獨立執行：'+TASK_LABELS[kind])
    result=run(kind,st=st,progress=lambda n,label:bar.progress(n,text=label))
    if result['status'] in ('BLOCKED','FAILED','BUSY'):
        bar.empty()
    else:
        bar.progress(100,text='本輪已返回；請查核下方永久確認與待證狀態')
    st.session_state['_h258r31_page10_receipt']=result
    # A rerun refreshes the source table, including the main-area buttons.
    # The receipt contains no secrets; all source data is read from authority again.
    st.session_state['_h258r31_page10_reload']=True
    st.rerun()


def render_receipt(st):
    r=st.session_state.get('_h258r31_page10_receipt')
    if not isinstance(r,dict): return
    status=r.get('status','UNKNOWN')
    text=f"{VERSION}｜{r.get('label','')}｜{status}｜{r.get('duration_seconds',0)}秒"
    fn=st.success if status=='SUCCESS' else st.warning if status in ('WARNING','BUSY') else st.error
    fn(text)
    st.caption(r.get('message',''))
    if r.get('authority_count'):
        st.caption(f"權威 {r['authority_count']} 筆｜官方至 {r.get('official_day','—')}｜永久確認 {r.get('confirmed',0)} 筆｜{r.get('outcome','')}")
    if r.get('stats'):
        with st.expander('本次獨立執行診斷（含待證）',expanded=False):
            st.json(r['stats'])
    st.caption('本輪已返回，不代表全部證據補齊；不透過中央派送。')
