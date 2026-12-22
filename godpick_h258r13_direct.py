"""Dedicated explicit manual refresh. No due checker, no scheduled status writes.
All business handlers are reused, with single invocation and verified durable receipts.
"""
from __future__ import annotations
import copy
import os
import re
import time
from pathlib import Path
import requests
import godpick_h249_queue as q

ROUTE = 'direct_r13'
WORKFLOW = 'godpick_manual_force_v191.yml'
MODE = 'force_enabled_jobs'
REC = 'godpick_recommendation'


def submit(store, rid, *, post=None):
    """Same request ID can be re-dispatched; only one exact claim can execute."""
    row = q.request_view(store, rid)
    if row.get('route') != ROUTE or row.get('mode') != MODE or row.get('state') != 'QUEUED':
        return False, 'R13 僅能重新送出尚未認領的同一人工派工', {}
    try:
        response = (post or requests.post)(store.base+'/actions/workflows/'+WORKFLOW+'/dispatches',
            headers=store.headers, json={'ref':'main','inputs':{'request_id':rid}}, timeout=(5,15), allow_redirects=False)
        code=int(response.status_code)
        return code in (200,204), ('R13 專用人工流程已受理' if code in (200,204) else f'R13 專用流程派送 HTTP {code}'), {'http_status':code}
    except Exception as exc:
        return False, 'R13 派送結果未知：'+type(exc).__name__, {}


def dispatch(*,token,owner,repo,branch='main',receipt=None,full_scope=False,coalesce_pending=False,**kw):
    if receipt is not None:receipt.clear()
    if branch!='main':return False,'R13 專用工作流程僅使用 main'
    from godpick_h258r23_deploy_guard import check_release
    errors=check_release(enqueue=q.enqueue)
    if errors:
        if receipt is not None:receipt.update(not_started=True,release_mismatch=True)
        return False,'R23 部署版本不一致；未建立永久派工、未送出 Actions：'+'、'.join(errors)
    try:
        store=q.Store(token,owner,repo)
        if full_scope and coalesce_pending:
            from godpick_h258r24_activity import active_pending_ids
            live=active_pending_ids(store)
            row,new=q.enqueue(store,MODE,route=ROUTE,full_scope=True,coalesce_pending=True,active_pending=live)
        else:
            row,new=q.enqueue(store,MODE,route=ROUTE,full_scope=full_scope)
        rid=row['id']
        if receipt is not None:receipt.update(request_id=rid,route=ROUTE,full_scope=bool(row.get('full_scope')))
        if not new:
            if receipt is not None:receipt.update(coalesced=True)
            return True,'R24 已加入尚未認領的完整人工派工 '+rid+'；未重複送出 Actions，請核對該批次啟動狀態'
        ok,msg,details=submit(store,rid)
        if receipt is not None:receipt.update(details)
        return True, msg+'｜永久派工 '+rid+('；待專用 Worker 認領' if ok else '；尚未確認啟動，可重新送出同一派工，不會由中央排程接手')
    except Exception as exc:return False,'R23 永久派工未確認：'+guard_code(exc)


def result_path(rid,identity):
    if not q.ID_RE.fullmatch(rid) or not q.RUN_RE.fullmatch(identity):raise q.GuardError('invalid direct identity')
    return f'data/h249/direct-results/{rid}/{identity}.json'


def validate_returned_result(doc,row):
    """Verify identity and returned journal, including non-success outcomes.
    This is a read-only integrity check, not the strict success verifier.
    """
    if not isinstance(doc,dict) or not isinstance(row,dict) or doc.get('version')!='H258-R13' or row.get('route')!=ROUTE:return False
    if row.get('state') not in ('INCOMPLETE','VERIFIED'):return False
    plan=doc.get('planned_jobs');results=doc.get('results');jobs=row.get('jobs');identity=row.get('owner')
    if not q.valid_force_plan(plan) or not isinstance(results,list) or not isinstance(jobs,dict) or not isinstance(identity,str) or not q.RUN_RE.fullmatch(identity):return False
    if row.get('full_scope') is True:
        from godpick_h258r21_full_scope import full_plan
        if plan!=full_plan():return False
    if doc.get('request_id')!=row.get('id') or doc.get('batch_id')!=identity or row.get('plan_owner')!=identity or row.get('planned_jobs')!=plan:return False
    if not all(isinstance(r,dict) for r in results) or [r.get('job') for r in results]!=plan or set(jobs)!=set(plan):return False
    terminal=row.get('result')
    if not isinstance(terminal,list) or len(terminal)!=len(results):return False
    for r,t in zip(results,terminal):
        k=r['job'];v=jobs[k];key=r.get('run_key');st=r.get('status')
        if not isinstance(v,dict) or not isinstance(t,dict) or st not in ('SUCCESS','WARNING','FAILED','BLOCKED'):return False
        if t.get('job')!=k or t.get('status')!=st or t.get('run_key')!=key:return False
        if not isinstance(key,str) or not key.startswith(k+'|FORCE|') or not key.endswith('|'+identity):return False
        if v.get('state')!='RETURNED' or v.get('status')!=st or r.get('formal_seal_status')!=v.get('formal_seal_status'):return False
        if r.get('formal_seal_status') not in (None,'NOT_DUE','CONFIRMED','UNCONFIRMED'):return False
        if st=='SUCCESS' and v.get('invoked') is not True:return False
    return doc.get('all_success') is all(r['status']=='SUCCESS' for r in results)


def validate_result(doc,row):
    """Independent durable receipt, never infer all-success from green Actions."""
    if not isinstance(doc,dict) or doc.get('version')!='H258-R13' or row.get('route')!=ROUTE:return False
    plan=doc.get('planned_jobs');results=doc.get('results');jobs=row.get('jobs') or {};identity=row.get('owner')
    if not q.valid_force_plan(plan) or not isinstance(results,list) or not all(isinstance(r,dict) for r in results):return False
    if row.get('full_scope') is True:
        from godpick_h258r21_full_scope import full_plan
        if plan!=full_plan():return False
    if doc.get('request_id')!=row.get('id') or doc.get('batch_id')!=identity or row.get('plan_owner')!=identity or row.get('planned_jobs')!=plan:return False
    if [r.get('job') for r in results]!=plan or set(jobs)!=set(plan):return False
    for r in results:
        k=r['job'];v=jobs[k];key=str(r.get('run_key') or '')
        if r.get('formal_seal_status')!=v.get('formal_seal_status') or r.get('formal_seal_status') not in (None,'NOT_DUE','CONFIRMED'):return False
        if r.get('status')!='SUCCESS' or v.get('state')!='RETURNED' or v.get('status')!='SUCCESS' or v.get('invoked') is not True or not key.startswith(k+'|FORCE|') or not key.endswith('|'+identity):return False
    return doc.get('all_success') is True


# R16: recovery is a control-plane operation only. No business handler is
# replayed by receipt reconciliation or by closing an interrupted batch.
def guard_code(exc):
    text=str(exc)
    if isinstance(exc,q.GuardError):
        for pattern,code in ((r'H249 (?:read|write) HTTP ([1-5][0-9]{2})','CONTENTS_HTTP'),
                (r'H249 transport','TRANSPORT'),(r'H249 (?:concurrent change|CAS conflict)','CAS'),
                (r'H249 write readback','READBACK'),(r'H249 duplicate manual job','DUPLICATE'),
                (r'H249 claim ownership lost','OWNER_LOST'),(r'H249 missing start','MISSING_START'),(r'H249 request not found','REQUEST_NOT_FOUND'),
                (r'H249 runtime-data unavailable','BRANCH_UNAVAILABLE')):
            m=re.search(pattern,text)
            if m:return code+('_'+m.group(1) if m.groups() else '')
        return 'GUARD_ERROR'
    return type(exc).__name__


def durable_job_event(store,rid,identity,job,state,*,result=None):
    """Retry the SAME event, not the handler. A proven nonce is required.
    A failed or unknown STARTED receipt cannot authorize a business call.
    """
    import uuid
    event_id=uuid.uuid4().hex
    attempts=q.RETURN_ATTEMPTS if state=='RETURNED' else 3
    for attempt in range(attempts):
        try:
            return q.note_job(store,rid,identity,job,state,result=result,event_id=event_id)
        except q.GuardError as exc:
            code=guard_code(exc)
            print(f'H258-R16 journal {job} {state} {code} attempt {attempt+1}',flush=True)
            if code not in ('TRANSPORT','CAS','READBACK','REQUEST_NOT_FOUND','CONTENTS_HTTP_404','CONTENTS_HTTP_500','CONTENTS_HTTP_502','CONTENTS_HTTP_503','CONTENTS_HTTP_504') or attempt+1>=attempts:
                raise
            time.sleep(q.return_retry_delay(attempt) if state=='RETURNED' else 0.5*(2**attempt))
    raise q.GuardError('H258-R16 event not confirmed')


def terminal_evidence(store,rid,identity):
    """Verify exact dedicated request and latest attempt, never just a 404."""
    if not q.ID_RE.fullmatch(str(rid)) or not q.RUN_RE.fullmatch(str(identity)):return None
    run,attempt=identity.split('.')
    expected='Direct | force_enabled_jobs | '+rid
    def read(url):
        r=store._request('get',store.base+url)
        if r.status_code!=200:return None
        d=r.json()
        if not isinstance(d,dict) or str(d.get('id'))!=run or str(d.get('run_attempt'))!=attempt:return None
        if d.get('path','').split('@')[0]!='.github/workflows/'+WORKFLOW or d.get('event')!='workflow_dispatch' or d.get('display_title')!=expected or d.get('head_branch')!='main':return None
        if d.get('status')!='completed' or d.get('conclusion') not in ('failure','cancelled','timed_out','success','startup_failure','action_required','neutral','skipped','stale'):return None
        return d
    exact=read(f'/actions/runs/{run}/attempts/{attempt}')
    latest=read(f'/actions/runs/{run}') if exact else None
    if not latest or latest.get('conclusion')!=exact.get('conclusion'):return None
    return {'owner':identity,'conclusion':exact['conclusion'],'completed_at':str(exact.get('updated_at') or '')[:40]}


def close_interrupted(store,rid,identity,*,acknowledged=False):
    """Operator closes a terminal partial request without inventing results.
    STARTED is kept as unknown; jobs absent from journal are never invoked.
    No automatic re-dispatch, no record rollback, no success upgrade.
    """
    if acknowledged is not True:return False
    def update(row):
        if row.get('route')!=ROUTE or row.get('mode')!=MODE or row.get('owner')!=identity or row.get('state') not in ('CLAIMED','REVIEW_REQUIRED','EXECUTION_RECORDED'):return False
        plan=row.get('planned_jobs');jobs=row['jobs']
        if row.get('plan_owner')!=identity or not q.valid_force_plan(plan) or not set(jobs)<=set(plan):return False
        evidence=terminal_evidence(store,rid,identity)
        if not evidence:return False
        uncertain=[k for k in plan if jobs.get(k,{}).get('state')=='STARTED']
        not_started=[k for k in plan if k not in jobs]
        row.update(state='INCOMPLETE',execution_ok=False,verification='DIRECT_TERMINAL_INTERRUPTED_REVIEW_CLOSED',updated_at=q.stamp(),
                   interrupted_review={**evidence,'uncertain_jobs':uncertain,'not_started_jobs':not_started,'acknowledged':True})
        return True
    return q.change_request(store,rid,update)


def execute(store,rid,identity,cfg,plan,handlers,*,emit=None,full_scope=False):
    """No scheduler lock, due slot, cooldown, completed key, or old status read.
    Workflow concurrency serializes shared business writers; only safe read-level
    parallelism inside existing handlers is retained. Per-request journal is CAS.
    """
    from godpick_auto_scheduler import H155_REQUIRED_REFRESH_JOBS, JOB_LABELS, _h1533_remote_failure, _H1533_REMOTE_FANOUT
    from godpick_h258r9_execution import observe_job
    from godpick_h250r6_monitor import safe_tracking_message
    if not q.valid_force_plan(plan):raise q.GuardError('R13 invalid plan')
    if full_scope:
        from godpick_h258r21_full_scope import full_plan
        if plan!=full_plan():raise q.GuardError('R21 incomplete full plan')
    if not all(callable(handlers.get(k)) for k in plan):raise q.GuardError('R13 missing handler; no partial start')
    q.note_force_plan(store,rid,identity,plan)
    def progress(event):
        if emit:
            try:emit(event)
            except Exception:pass
    progress({'event':'run_start','pending_jobs':plan,'total_jobs':len(plan),'force_all':True})
    from godpick_h259_r8_completion import SAMPLE_ADVISORY, sample_wait_only, add_advisory
    rows=[];states={};predecessor_results=[];sample_waits=set();breaker=''
    for i,job in enumerate(plan,1):
        jc=cfg['jobs'][job];opts=copy.deepcopy(jc.get('options') or {})
        opts.update({'only_active':False} if job=='record_latest_price' else {'process_all':True,'stale_minutes':0} if job=='record_performance' else {'process_all':True} if job=='recommend_list_performance' else {})
        if job=='recommend_list_performance':
            # Manual refresh gets a larger but still bounded provider wave budget.
            opts.update(h258r17_full_scan=True,adjusted_max_symbols=768,adjusted_query_seconds=360)
        if job in ('recommend_list_performance','recommend_list_n_day','recommend_list_hits'):
            opts.update(h258r17_gap_review=True,official_gap_days=12)
        if full_scope:
            from godpick_h258r21_full_scope import manual_options
            opts=manual_options(job,opts)
        if job=='feedback_learning':opts['h259r14_audit']=True
        deps=list(jc.get('dependencies') or []) if jc.get('require_dependencies') and not full_scope else []
        if job==REC:deps=list(dict.fromkeys([*H155_REQUIRED_REFRESH_JOBS,*deps]))
        missing=[d for d in deps if states.get(d)!='SUCCESS']
        t=time.monotonic();started=q.stamp();progress({'event':'job_start','job':job,'index':i,'total_jobs':len(plan),'started_at':started})
        if missing or (breaker and job in _H1533_REMOTE_FANOUT):
            why='DEPENDENCY' if missing else 'REMOTE_WRITE_BREAKER'
            q.note_not_invoked(store,rid,identity,job,why)
            result={'ok':False,'blocked':True,'message':('本輪必要前置未通過：'+','.join(missing)) if missing else '遠端永久寫入安全阻擋：'+breaker}
        else:
            durable_job_event(store,rid,identity,job,'STARTED')
            print('H258-R16 handler enter '+job,flush=True)
            try:
                with observe_job(job,progress):result=handlers[job](opts)
                if not isinstance(result,dict) or type(result.get('ok')) is not bool:result={'ok':False,'message':'R13 處理器未返回有效結果'}
            except Exception as exc:result={'ok':False,'message':'R13 handler exception '+type(exc).__name__}
            # Keep the recommendation advisory in the permanent result, not only UI.
            if job=='feedback_learning' and sample_wait_only(result): sample_waits.add(job)
            if job==REC and result.get('ok') and any(v!='SUCCESS' for v in states.values()):
                bad={k for k,v in states.items() if v!='SUCCESS'}
                from godpick_h259_r8_completion import independently_verified_predecessors
                independent=independently_verified_predecessors(predecessor_results)
                result=add_advisory(result,SAMPLE_ADVISORY if bad==sample_waits else (independent or '非核心前置未全數通過'))
            result.setdefault('duration_seconds',round(time.monotonic()-t,3))
            print('H258-R16 handler returned '+job,flush=True)
            durable_job_event(store,rid,identity,job,'RETURNED',result=result)
        state='WARNING' if result.get('ok') and result.get('warning') else 'SUCCESS' if result.get('ok') else 'BLOCKED' if result.get('blocked') else 'FAILED'
        states[job]=state
        predecessor_results.append({"job":job,"status":state,"details":result.get("details")})
        if _h1533_remote_failure(job,result):breaker=job
        # Avoid storing arbitrary provider messages containing secrets. Existing
        # tracking messages expose only whitelisted counters.
        safe=safe_tracking_message(job,result.get('message'))
        if missing:safe='本輪前置未通過：'+','.join(missing)
        elif not safe:
            # Whitelist machine codes and numeric counters; never persist raw URLs,
            # user records, traceback strings or credentials in progress receipts.
            codes=re.findall(r'\b(?:H190_[A-Z_]+|H258_CALENDAR_[A-Z_]+|H258R10_MACRO_BUDGET|H138_[A-Z_]+|H250R12_[A-Z_]+|HTTP [1-5][0-9]{2})\b',str(result.get('message') or ''))
            counts=[]
            if job==REC:
                seal=(result.get('details') or {}).get('h138_auto_seal') or {} if isinstance(result.get('details'),dict) else {}
                if isinstance(seal,dict) and seal:
                    codes.append('H259-R7-H3')
                    from godpick_h258r23_deploy_guard import syntax_receipt
                    syntax_text=syntax_receipt(seal)
                    if syntax_text: codes.append(syntax_text)
                    for k in ('status','eod_status','remote_status','recovery_status','error_type','freshness','empty_audit_status','empty_reason','h105_status','h105_error_type'):
                        v=str(seal.get(k,'') or '')
                        if re.fullmatch(r'[A-Za-z0-9_]{1,80}',v):codes.append(k+' '+v)
                    for key,label in (('source_days','行情日'),('initial_days','原來源日'),('dated_attempts','補證')):
                        values=seal.get(key,{})
                        if isinstance(values,dict):
                            for src in ('TWSE','TPEX','TAIEX'):
                                v=str(values.get(src,''))
                                if re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}|MISSING|DATED_VERIFIED|HTTP_[1-5][0-9]{2}|OBSERVATION_CLOCK_INVALID|DATED_REJECTED_[A-Za-z0-9_]{1,60}',v):
                                    counts.append(label+' '+src+' '+v)
                    for k,label in (('candidate_duplicate_columns','候選重複欄'),('core_duplicate_columns','核心重複欄'),('sector_duplicate_columns','族群重複欄')):
                        if type(seal.get(k)) is int and 0<=seal[k]<=1000000:counts.append(label+' '+str(seal[k]))
                    if seal.get('status')=='H126_EVIDENCE_NOT_CURRENT':
                        for k,label in (('expected_day','應核日'),('candidate_bar_latest','K線最新日')):
                            v=str(seal.get(k,''))
                            if re.fullmatch(r'\d{4}-\d{2}-\d{2}|UNKNOWN',v):counts.append(label+' '+v)
                        for k,label in (('evidence_rows','證據列'),('evidence_current','同日'),('evidence_missing','缺日'),('evidence_old','舊日'),('evidence_future','未來日'),('candidate_bar_current','同日K線'),('candidate_bar_missing','缺日K線'),('display_count','顯示'),('record_added','08新增'),('audit_current','稽核同日'),('audit_older','稽核舊日')):
                            v=seal.get(k)
                            if type(v) is int and 0<=v<=1000000:counts.append(label+' '+str(v))
                    if seal.get('empty_reason')=='H126_EMPTY_AUDIT_VERIFIED':
                        for k,label in (('display_count','顯示'),('record_added','08新增'),('audit_current','稽核同日'),('audit_older','稽核舊日'),('authority_audited','H126稽核')):
                            if type(seal.get(k)) is int and 0<=seal[k]<=1000000:counts.append(label+' '+str(seal[k]))
                    counts.append('封存已確認 '+str(int(seal.get('confirmed') is True)))
                    if seal.get('seal_required') is False:counts.append('本輪非盤後封存')
                    if seal.get('scan_ok') is True:counts.append('掃描已返回 1')
                prior=[v for k,v in states.items() if k!=REC]
                if any(v!='SUCCESS' for v in prior):counts.append('非核心前置警示 '+str(sum(v!='SUCCESS' for v in prior)))
            if job=='record_latest_price':
                summary=(result.get('details') or {}).get('summary') or {} if isinstance(result.get('details'),dict) else {}
                if isinstance(summary,dict):
                    for k in ('target','success','fail','actual_failure','waiting_new_trade','verified_waiting_new_trade','stale_quote','unverified_date','stale_time','future_quote','archive_fallback','unique_quote_queries','preserved_old_price'):
                        if type(summary.get(k)) is int and 0<=summary[k]<=1000000:counts.append(k+' '+str(summary[k]))
            safe='｜'.join([state,*dict.fromkeys(codes),*counts])[:500]
            if safe==state:safe+='｜詳細資料請核對該模組的資料驗收'
        # Safe, fixed enums only. Keep execution success separate from the
        # business evidence of a final after-close decision.
        detail=result.get('details') if isinstance(result.get('details'),dict) else {}
        scope=detail.get('h260r5_formal_seal_status') if job==REC else None
        if scope in ('NOT_DUE','CONFIRMED','UNCONFIRMED'):
            safe=('H260R5 FORMAL_SEAL_'+scope+'｜'+safe)[:500]
        if job==REC and detail.get('h260r18_independent_research') is True:
            safe=('H260R18 INDEPENDENT_RESEARCH｜'+safe)[:500]
        if job==REC and detail.get('h260r20_seal_verified_external_warning') is True:
            safe=('H260R20 SEAL_VERIFIED_EXTERNAL_WARNING｜'+safe)[:500]
        if job==REC and detail.get('h260r15_independent_seal') is True:
            safe=('H260R15 INDEPENDENT_SEAL｜'+safe)[:500]
        if job=='record_latest_price' and isinstance(detail.get('h260r9_quote_persistence'),dict):
            from godpick_h260_r9_quote_receipt import receipt_text
            from godpick_h260_r9_quote_receipt import quote_issue_text
            gap=quote_issue_text(detail.get('summary'))
            safe=('｜'.join(x for x in (receipt_text(detail['h260r9_quote_persistence']),gap,safe) if x))[:500]
        if job=='record_latest_price' and detail.get('h260r5_quote_wait_verified') is True:
            safe=('H260R5 QUOTE_WAIT_VERIFIED｜'+safe)[:500]
        row={'job':job,'status':state,'run_key':job+'|FORCE|'+started+'|'+identity,'seconds':round(time.monotonic()-t,3),'message':safe}
        if scope in ('NOT_DUE','CONFIRMED','UNCONFIRMED'):row['formal_seal_status']=scope
        rows.append(row)
        print('H258-R13 result '+job+' '+state+' '+str(row['seconds'])+'s',flush=True)
        progress({'event':'job_complete','job':job,'status':state,'message':str(result.get('message') or ''),'direct_message':safe,'finished_at':q.stamp(),'duration_seconds':row['seconds'],'index':i,'total_jobs':len(plan),'completed_jobs':i})
    doc={'version':'H258-R13','request_id':rid,'batch_id':identity,'planned_jobs':plan,'results':rows,'all_success':all(x['status']=='SUCCESS' for x in rows),'finished_at':q.stamp()}
    path=result_path(rid,identity)
    def save(old):
        if old is not None and old!=doc:raise q.GuardError('R13 conflicting final receipt')
        return doc,True
    store.change(path,save)
    remote,_=store.read(path)
    if remote!=doc:raise q.GuardError('R13 final readback mismatch')
    def finish(r):
        if r.get('state')!='CLAIMED' or r.get('owner')!=identity or r.get('planned_jobs')!=plan:raise q.GuardError('R13 final owner mismatch')
        if set(r['jobs'])!=set(plan) or any(r['jobs'][v['job']].get('state')!='RETURNED' or r['jobs'][v['job']].get('status')!=v['status'] for v in rows):raise q.GuardError('R13 incomplete journal')
        ok=validate_result(remote,r)
        r.update(state='VERIFIED' if ok else 'INCOMPLETE',execution_ok=ok,verification='DIRECT_REMOTE_VERIFIER_PASS' if ok else 'DIRECT_RETURNED_NOT_ALL_SUCCESS',result=[{k:x[k] for k in ('job','status','run_key')} for x in rows],updated_at=q.stamp())
        return ok
    ok=q.change_request(store,rid,finish)
    progress({'event':'run_complete','total_jobs':len(plan),'completed_jobs':len(rows),'finished_at':q.stamp()})
    return doc,ok


def main():
    print('R29 direct entry: loading scheduler and authority modules (not claimed)',flush=True)
    from godpick_auto_scheduler import BASE_DIR,SETTINGS_FILE,JOB_LABELS,normalize_settings
    from godpick_h250r5_manual import plan_enabled,verify_restored_settings
    from godpick_h250r6_monitor import ProgressPublisher
    import json
    rid=os.environ.get('GODPICK_DIRECT_REQUEST','');identity=q.batch();store=q.Store.worker()
    if os.getenv('GITHUB_ACTIONS')!='true':raise q.GuardError('R13 requires dedicated Actions worker')
    row=q.request_view(store,rid)
    if row.get('route')!=ROUTE:raise q.GuardError('R13 non-direct request rejected')
    full_scope=row.get('full_scope') is True
    if full_scope:
        from godpick_h258r21_full_scope import full_config,full_plan
        cfg=full_config();plan=full_plan()
    else:
        raw=json.loads((BASE_DIR/SETTINGS_FILE).read_text('utf-8'))
        verify_restored_settings(raw,BASE_DIR)
        cfg=normalize_settings(raw);plan=plan_enabled(cfg,JOB_LABELS,raw=raw)
    if not q.valid_force_plan(plan):raise q.GuardError('R13 no verified enabled jobs')
    print('R29 direct entry: verified request and plan; loading handlers',flush=True)
    import godpick_auto_update_tasks as tasks
    try:
        from godpick_h250r7_tracking import install_handlers
        install_handlers(tasks)
    except Exception as exc:
        # Never fall back to the legacy empty-list tracker. Other independent
        # handlers must still be allowed to run.
        reason=type(exc).__name__
        for k in ('recommend_list_performance','recommend_list_n_day','recommend_list_hits'):
            tasks.TASK_HANDLERS[k]=lambda opts,reason=reason:{'ok':False,'message':'R13 verified tracking unavailable '+reason}
    if not all(callable(tasks.TASK_HANDLERS.get(k)) for k in plan):raise q.GuardError('R13 handler missing')
    print('R29 direct entry: attempting exact durable claim',flush=True)
    claimed=q.claim(store,rid,MODE,identity,route=ROUTE)
    if not claimed:raise q.GuardError('R13 request not claimed; no duplicate execution')
    os.environ['GODPICK_PAGE17_FULL_REFRESH']='1'
    print(('H258-R21' if full_scope else 'H258-R16')+' dedicated manual worker '+identity+' | '+rid+' | '+str(len(plan))+' jobs',flush=True)
    _,ok=execute(store,rid,identity,cfg,plan,tasks.TASK_HANDLERS,emit=ProgressPublisher.worker(JOB_LABELS),full_scope=full_scope)
    return 0 if ok else 1

if __name__=='__main__':
    try:raise SystemExit(main())
    except Exception as exc:
        print('::error::H258-R16 direct worker incomplete: '+guard_code(exc),flush=True)
        raise SystemExit(1)
