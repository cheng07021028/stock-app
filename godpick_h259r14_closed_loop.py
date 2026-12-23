"""R14: same-session evidence audit and explicit serial Page08 recovery.

The central worker keeps its original job schedule and H249 journal. This
module neither marks scheduler slots complete nor runs Page07. Only the
explicit manual batch invokes the existing Page10 write engine.
"""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

VERSION = 'H259-R14'
TZ = ZoneInfo('Asia/Taipei')
TRACKERS = ('recommend_list_n_day', 'recommend_list_performance', 'recommend_list_hits')


def archive_status(root, now=None):
    from godpick_h258_calendar import latest_quote_status
    return latest_quote_status(Path(root)/'data/h190', now or datetime.now(TZ))


def audit_dependencies(rows, root, *, now=None, policy=None, refresh_worker=False):
    """Scope matches central three trackers; full-history learning is unchanged."""
    from godpick_h259_period import split
    from godpick_h259r12_research_audit import current_audit, market_review
    now = now or datetime.now(TZ)
    scope = 'current' if policy is not None else 'all'
    selected, counts = split(rows, policy, scope)
    pair = archive_status(root, now)
    audit = current_audit(selected, root, now=now)
    day = pair.get('latest')
    market = market_review(root, now=now, latest=day if pair.get('paired_ready') is True else None, **({'refresh_worker':True} if refresh_worker else {}))
    from godpick_h260_r19_evidence import raw_evidence_resolved
    raw_ready = bool(pair.get('paired_ready') is True and raw_evidence_resolved(audit,day))
    market_ready = bool(market.get('status') == 'SEALED_RESEARCH_ONLY' and market.get('snapshot_day') == day)
    issues = []
    if not pair.get('paired_ready'): issues.append('OFFICIAL_ARCHIVE_PENDING')
    if not raw_ready: issues.append('N_DAY_EVIDENCE_PENDING')
    if not market_ready: issues.append('H206_PENDING')
    return {'version': VERSION, 'status': 'READY' if not issues else 'PENDING',
            'scope': scope, 'period_start': policy['start_date'] if policy else '', 'scope_counts': counts,
            'archive': pair, 'current_audit': audit, 'market_review': market,
            'raw_ready': raw_ready, 'market_ready': market_ready, 'issues': issues,
            'trade_authority_changed': False}


def central_audit(rows, root):
    """Call only with the same verified rows used to rebuild learning."""
    from godpick_h259_period import read_policy
    import godpick_persistence_service as p
    try:
        proof=p.records_authority_verification_h240()
        if proof.get('status') != 'VERIFIED' or proof.get('count') != len(rows):
            return {'version':VERSION,'status':'PENDING','issues':['AUTHORITY_UNVERIFIED']}
        signature=p.records_authority_signature()
        policy = read_policy(p)
        out = audit_dependencies(rows, root, policy=policy, refresh_worker=True)
        if p.records_authority_signature()!=signature or p.records_authority_verification_h240().get('status')!='VERIFIED':
            return {'version':VERSION,'status':'PENDING','issues':['AUTHORITY_CHANGED']}
        if read_policy(p) != policy:
            return {'version':VERSION,'status':'PENDING','issues':['PERIOD_POLICY_CHANGED']}
        # Scheduler receipts need only summary counters, not hundreds of stock identities.
        if isinstance(out.get('current_audit'),dict):
            out['current_audit']={k:v for k,v in out['current_audit'].items() if k!='rows'}
        return out
    except Exception as exc:
        return {'version':VERSION,'status':'PENDING','issues':['DEPENDENCY_AUDIT_ERROR'],'error_type':type(exc).__name__}


def apply_audit(result, audit):
    """Do not turn an execution failure into success or waive evidence warnings."""
    out = dict(result)
    d = dict(out.get('details') or {})
    d['h259r14_dependencies'] = audit
    out['details'] = d
    if audit.get('status') != 'READY':
        if out.get('ok') is True: out['warning'] = True
        out['message'] = str(out.get('message','')) + '｜R14 前置證據待核：' + '、'.join(audit.get('issues') or ['UNKNOWN'])
    else:
        reviewed=(audit.get('current_audit') or {}).get('due_reviewed_no_price_periods',0)
        out['message'] = str(out.get('message','')) + ('｜R22 到期證據已核實（含無價格不可計算）／H206 已核實' if reviewed else '｜R14 同交易日原價績效／H206 已核實')
    # H260-R1: expose the actual H206 coverage deficit without changing
    # the denominator, guessing missing prices, or clearing AI warnings.
    if 'H206_PENDING' in (audit.get('issues') or []):
        from math import ceil
        import re
        market = audit.get('market_review') or {}
        if isinstance(market,dict):
            for key,label in (('snapshot_day','H206封存日'),('expected_day','應對齊日')):
                day=market.get(key)
                if isinstance(day,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',day): out['message']+='｜'+label+' '+day
            snapshot_day=market.get('snapshot_day'); expected_day=market.get('expected_day')
            if snapshot_day and expected_day and snapshot_day!=expected_day:
                out['message']+='｜H260R15 H206 SNAPSHOT_DAY_MISMATCH（下列覆蓋率為舊快照，非本交易日）'
            cov=market.get('coverage') or {}
            # R17 compact allowlisted diagnostic survives manual receipt filtering.
            import re
            safe_day=lambda v: v if isinstance(v,str) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',v) else 'UNKNOWN'
            parts=['｜H260R17 H206 snapshot '+safe_day(snapshot_day)+' expected '+safe_day(expected_day)]
            for m in ('TWSE','TPEX'):
                v=cov.get(m) if isinstance(cov,dict) else None
                n,k=(v.get('主檔一般股'),v.get('雙日有價')) if isinstance(v,dict) else (None,None)
                if type(n) is int and type(k) is int and 0<=k<=n<=100000 and n>0:
                    parts.append(f' {m} {k}/{n} need {max(0,(95*n+99)//100-k)}')
                else:parts.append(f' {m} UNKNOWN')
            out['message']+=''.join(parts)
            for m in ('TWSE','TPEX'):
                v=cov.get(m) if isinstance(cov,dict) else None
                if not isinstance(v,dict):continue
                n,paired=v.get('主檔一般股'),v.get('雙日有價')
                if type(n) is int and type(paired) is int and 0<=paired<=n<=100000 and n>0:
                    need=max(0,ceil(n*95/100)-paired)
                    out['message']+=f'｜H260R1 H206 {m} {paired}/{n} ({paired*100/n:.2f}%)／95%尚需 {need} 檔雙日行情'
    # Explicitly distinguish a verified absence of price from an unproven
    # outcome. The original strict due_missing_periods gate is unchanged.
    c=audit.get('current_audit') or {}; zero=c.get('due_zero_activity_periods'); other=c.get('due_other_pending_periods'); total=c.get('due_missing_periods')
    if all(type(x) is int and x>=0 for x in (zero,other,total)) and zero+other==total:
        out['message']+=f'｜H260R20 NDAY zero_no_price {zero} other_pending {other}'
    source=(audit.get('market_review') or {}).get('snapshot_source')
    if source in ('LOCAL','LOCAL_NEWER','REMOTE_MAIN_VERIFIED','REMOTE_UNAVAILABLE','REMOTE_UNVERIFIED'):
        out['message']+='｜H260R20 H206_SOURCE '+source
    remote_diag=(audit.get('market_review') or {}).get('remote_diagnostic') or {}
    reason=remote_diag.get('reason')
    import re
    if isinstance(reason,str) and re.fullmatch(r'REMOTE_[A-Z0-9_]{1,40}',reason):
        out['message']+='｜H260R22 H206_REASON '+reason
    reviewed=c.get('due_reviewed_no_price_periods'); unresolved=c.get('unresolved_due_periods')
    if all(type(x) is int and x>=0 for x in (reviewed,unresolved,total)) and reviewed+unresolved==total:
        out['message']+=f'｜H260R22 NDAY reviewed_no_price {reviewed} unresolved {unresolved}'
    pending=unresolved if type(unresolved) is int and type(reviewed) is int and reviewed+unresolved==total else total
    pending=str(pending) if type(pending) is int and pending>=0 else 'UNKNOWN'
    out['message']+='｜H259R14 DEP '+('READY' if audit.get('status')=='READY' else 'PENDING')+'／N日待補 '+pending+'／H206 '+('VERIFIED' if audit.get('market_ready') is True else 'PENDING')
    return out


def _track_receipt(key, result):
    # Keep fixed public diagnostics only; arbitrary remote error text not exposed.
    d = result.get('details') or {}
    stats = d.get('diagnostics') or {}
    return {'step':key,'status':'FAILED' if result.get('ok') is not True else 'WARNING' if result.get('warning') else 'SUCCESS',
            'outcome':d.get('outcome'),'official_day':d.get('latest_official_day'),
            'confirmed':d.get('confirmed'),'diagnostics':{k:v for k,v in stats.items() if isinstance(k,str) and isinstance(v,(int,float))},
            'error_type':d.get('error_type'),'duration_seconds':result.get('duration_seconds')}


def run_local(root):
    """Explicit, synchronous one-key recovery; caller holds Page08 scheduler lock.
    Take Page10 lock too, preserve the current period and stop on uncertain writes.
    Existing Page10 R10 engine owns exact-ID CAS, recovery and remote readback.
    H206 is published by the public GitHub workflow, not this app.
    """
    from godpick_h258r31_page10 import _LOCK, options
    from godpick_h258_calendar import refresh
    from godpick_h259_period import read_policy
    from godpick_auto_update_tasks import _ensure_records_authority_safe, task_feedback_learning
    from godpick_h250r7_tracking import task
    import godpick_persistence_service as p
    root = Path(root)
    steps=[]; details={'r14_steps':steps,'trade_authority_changed':False,'scheduler_slots_changed':False}
    def stop(message, blocked=False):
        return {'ok':False,'blocked':blocked,'message':message,'details':details}
    if not _LOCK.acquire(blocking=False):
        return stop('10 模組已有工作執行中；未重複執行',True)
    try:
        before=archive_status(root)
        after=before if before.get('paired_ready') is True else refresh(root,timeout=10,parallel_markets=True)
        details['archive_refresh']={'before':before,'after':after,'scope':'LOCAL_PUBLIC_ARCHIVE_ONLY','remote_persistence':'NOT_ATTEMPTED'}
        ready=after.get('paired_ready') is True and not after.get('errors')
        steps.append({'step':'official_archive','status':'SUCCESS' if ready else 'FAILED','official_day':after.get('latest')})
        if not ready: return stop('R14 官方雙市場尚未核實；未啟動績效或模型',True)
        day=after.get('latest')
        rows,_,_=_ensure_records_authority_safe()
        if not rows or p.records_authority_verification_h240().get('status')!='VERIFIED':
            return stop('R14 權威未核實或無紀錄；未啟動績效',True)
        policy=read_policy(p); scope='current' if policy else 'all'
        details['authority_count']=len(rows)
        details['scope']=scope
        details['period_start']=policy['start_date'] if policy else ''
        for key in TRACKERS:
            state=archive_status(root)
            if read_policy(p)!=policy or state.get('latest')!=day or state.get('paired_ready') is not True:
                return stop('R14 統計週期或交易日已改變；停止後續寫入',True)
            cfg=options()
            cfg.update(_h259_scope=scope,_h259_expected_policy=policy)
            result=task(key,cfg,root=root,r10=True)
            steps.append(_track_receipt(key,result))
            if result.get('ok') is not True:
                return stop('R14 '+key+' 未確認；停止後續工作，已確認的既有寫入不回滾')
            # A scoped-empty result has no latest day; it explicitly confirms no work.
            d=result.get('details') or {}
            if d.get('latest_official_day')!=day and not (d.get('outcome')=='NO_NEW_DUE' and (d.get('period') or {}).get('counts',{}).get('PERIOD_SELECTED')==0):
                return stop('R14 追蹤回執交易日未對齊；停止後續工作')
        rows,_,_=_ensure_records_authority_safe()
        if not rows or p.records_authority_verification_h240().get('status')!='VERIFIED' or read_policy(p)!=policy:
            return stop('R14 回補後權威或週期未核實；未重建模型')
        audit=audit_dependencies(rows,root,policy=policy)
        details['h259r14_dependencies']=audit
        details['current_audit']=audit['current_audit'];details['market_review']=audit['market_review']
        details['authority_count']=len(rows)
        if audit.get('archive',{}).get('latest')!=day or not audit.get('raw_ready'):
            return stop('R14 原價到期證據仍未齊或日期改變；保留回執，先不重建模型')
        result=task_feedback_learning({'h258r21_full_scope':True,'h259r14_audit':True})
        ld=result.get('details') or {}
        steps.append({'step':'feedback_learning','status':'FAILED' if result.get('ok') is not True else 'WARNING' if result.get('warning') else 'SUCCESS','duration_seconds':result.get('duration_seconds')})
        details.update({k:ld[k] for k in ('feedback','learning','r21_auxiliary','h259r7_readiness','h259r14_dependencies','h259r29_learning_tracks') if k in ld})
        warning=bool(result.get('warning') or any(s['status']!='SUCCESS' for s in steps) or audit.get('status')!='READY')
        return {'ok':result.get('ok') is True,'warning':warning,'message':'R14 一鍵回補及學習執行結束；逐項驗收，H206 遠端發布須獨立確認。','details':details}
    except Exception as exc:
        details['error_type']=type(exc).__name__
        return stop('R14 執行例外；未宣稱整批成功')
    finally:
        _LOCK.release()


def check_h206(root, *, require_snapshot=False):
    """GitHub public job checks main checkout, never runtime write authority."""
    from godpick_h259r12_research_audit import market_review
    pair=archive_status(root)
    result={'version':VERSION,'archive':pair}
    if not pair.get('paired_ready'):return False,result
    if not require_snapshot:return True,result
    market=market_review(root,latest=pair['latest']);result['market_review']=market
    return market.get('status')=='SEALED_RESEARCH_ONLY' and market.get('snapshot_day')==pair['latest'],result


def check_h206_publication(root, health, *, now=None):
    """Publish same-session diagnostics, not authorization or readiness.
    Require a verified paired archive, exact persisted snapshot and sane coverage.
    A partial snapshot remains partial and the post-publication gate still fails.
    """
    from godpick_h206_market_gap import load
    now=now or datetime.now(TZ)
    pair=archive_status(root,now); b=load(root,now); day=pair.get('latest')
    ok=bool(pair.get('paired_ready') is True and day and b and b.get('day')==day
        and b.get('expected_day')==day and b.get('asof')==health.get('asof')
        and health.get('day')==day and health.get('status')==b.get('status')
        and b.get('status') in ('MARKET_READY','PARTIAL_OR_STALE')
        and b.get('trade_authority_changed') is False and not b.get('errors')
        and health.get('coverage')==b.get('coverage'))
    cov=b.get('coverage') or {}
    ok=ok and set(cov)=={'TWSE','TPEX'}
    for v in cov.values():
        if not isinstance(v,dict):return False,{'publication_allowed':False}
        n,k=v.get('主檔一般股'),v.get('雙日有價')
        x=v.get('雙日覆蓋率%')
        ok=ok and type(n) is int and type(k) is int and 0<=k<=n<=100000 and n>0 and type(x) in (int,float) and abs(x-round(100*k/n,2))<0.005
    if b.get('status')=='MARKET_READY':
        ok=ok and all(v['雙日有價']*100>=v['主檔一般股']*95 for v in cov.values()) if ok else False
    return bool(ok),{'version':'H260-R19','publication_allowed':bool(ok),'research_ready':bool(ok and b.get('status')=='MARKET_READY'),'day':day,'status':b.get('status')}


if __name__=='__main__':
    import argparse,json
    ap=argparse.ArgumentParser();ap.add_argument('--root',type=Path,default=Path(__file__).resolve().parent);ap.add_argument('--snapshot',action='store_true');ap.add_argument('--health',type=Path);ap.add_argument('--publication',action='store_true')
    args=ap.parse_args()
    if args.publication:
        try:ok,report=check_h206_publication(args.root,json.loads(args.health.read_text(encoding='utf-8')))
        except Exception:ok,report=False,{'publication_allowed':False}
        print(json.dumps(report,ensure_ascii=False));raise SystemExit(0 if ok else 2)
    ok,report=check_h206(args.root,require_snapshot=args.snapshot)
    if args.health:
        from godpick_h206_market_gap import load
        try:
            health=json.loads(args.health.read_text(encoding='utf-8')); snapshot=load(args.root)
            ok=bool(ok and health.get('status')=='MARKET_READY' and health.get('day')==report['archive']['latest'] and health.get('asof')==snapshot.get('asof'))
        except Exception:
            ok=False
        report['same_build_verified']=ok
    print(json.dumps(report,ensure_ascii=False));raise SystemExit(0 if ok else 2)
