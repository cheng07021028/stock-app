"""H260-R18: independent learning execution and evidence-triggered recheck.
No authority changes, network, orders or training-policy changes.
"""
from datetime import date, datetime
from zoneinfo import ZoneInfo

VERSION='H260-R18'
TZ=ZoneInfo('Asia/Taipei')


def obj(v):
    return v if isinstance(v,dict) else {}


def iso_day(v):
    try:return isinstance(v,str) and date.fromisoformat(v).isoformat()==v
    except (ValueError,TypeError):return False


def stamp(v):
    try:
        t=datetime.fromisoformat(v)
        return t.astimezone(TZ) if t.tzinfo is not None else None
    except (ValueError,TypeError):return None


def _process_verified(result):
    r=obj(result); d=obj(r.get('details')); f=obj(d.get('feedback')); l=obj(d.get('learning'))
    tracks=obj(d.get('h259r29_learning_tracks')); aux=d.get('r21_auxiliary')
    if not (r.get('ok') is True and not r.get('blocked') and f.get('ok') is True and f.get('cache_ok') is True
            and l.get('ok') is True and l.get('persistence_status')=='VERIFIED'
            and tracks.get('status') in ('AVAILABLE','NO_EVIDENCE') and tracks.get('issues')==[]
            and type(d.get('authority_count')) is int and d['authority_count']>=0
            and tracks.get('authority_count')==d['authority_count']
            and tracks.get('trade_authority_changed') is False):return False
    if aux is not None and not (obj(aux).get('ok') is True and all(obj(obj(aux).get('results')).get(k) is True for k in ('h83_news','h82_adaptive_learning','h89_selection_execution'))):return False
    # Count/readiness contracts must agree with the actual R29 result.
    trusted=tracks.get('formal_feedback_samples'); eligible=tracks.get('formal_experience_samples')
    if any(type(x) is not int or not 0<=x<=d['authority_count'] for x in (trusted,eligible)):return False
    if (obj(f.get('profile_summary')).get('可信樣本')!=trusted or
            obj(l.get('learning_summary')).get('可驗證樣本')!=eligible or
            f.get('available') is not (trusted>0) or
            f.get('sample_readiness')!=('AVAILABLE' if trusted else 'NO_ELIGIBLE_SAMPLES') or
            l.get('sample_readiness')!=('AVAILABLE' if eligible else 'NO_ELIGIBLE_SAMPLES') or
            tracks.get('formal_model_wait') is not (trusted==0 or eligible==0)):return False
    # Only known sample waits can coexist with a verified process.
    for stage in (f,l):
        if stage.get('sample_readiness') not in ('AVAILABLE','NO_ELIGIBLE_SAMPLES'):return False
        if stage.get('warning') and stage.get('sample_readiness')!='NO_ELIGIBLE_SAMPLES':return False
    return True


def learning_wait_receipt(result):
    """Wait for verified dependencies only; never repeat an incomplete write.
    R21 also handles N-day-only pending after H206 has recovered. Both must
    pass a fresh audit before the original slot may be retried.
    """
    r=obj(result); d=obj(r.get('details')); a=obj(d.get('h259r14_dependencies')); m=obj(a.get('market_review')); arc=obj(a.get('archive'))
    if not (r.get('warning') is True and _process_verified(r) and a.get('status')=='PENDING'
            and obj(d.get('h259r29_learning_tracks')).get('status')=='AVAILABLE'
            and a.get('trade_authority_changed') is False and arc.get('paired_ready') is True
            and iso_day(arc.get('latest')) and m.get('expected_day')==arc['latest']):return {}
    issues=a.get('issues');scope='H206_ONLY_VERIFIED_LEARNING_RECHECK'
    if issues==['H206_PENDING'] and a.get('raw_ready') is True and a.get('market_ready') is False:pass
    elif (issues in (['N_DAY_EVIDENCE_PENDING','H206_PENDING'],['N_DAY_EVIDENCE_PENDING'])
          and a.get('raw_ready') is False and a.get('market_ready') is ('H206_PENDING' not in issues)):
        c=obj(a.get('current_audit')); due=c.get('due_missing_periods')
        if not (c.get('status')=='AUDITED' and obj(c.get('calendar')).get('latest')==arc['latest']
                and type(due) is int and due>0 and c.get('unknown_periods')==0):return {}
        scope='H206_AND_NDAY_VERIFIED_LEARNING_RECHECK' if 'H206_PENDING' in issues else 'NDAY_ONLY_VERIFIED_LEARNING_RECHECK'
        if scope=='NDAY_ONLY_VERIFIED_LEARNING_RECHECK' and not (m.get('status')=='SEALED_RESEARCH_ONLY' and m.get('snapshot_day')==arc['latest']):return {}
    else:return {}
    observed=m.get('snapshot_asof'); at=stamp(observed)
    if observed and at is None:return {}
    if scope=='NDAY_ONLY_VERIFIED_LEARNING_RECHECK' and at is None:return {}
    return {'version':VERSION,'expected_day':arc['latest'], 'snapshot_asof':at.isoformat() if at else '', 'scope':scope}


def current_raw_ready(root,day,now):
    """Recheck exact current Page08 authority and current-period N-day proof.
    Only called after H206 is ready. Restore local authority if needed, but
    never run a tracker, change a recommendation or fabricate a return.
    """
    try:
        import godpick_persistence_service as p
        from godpick_h259_period import read_policy,split
        from godpick_h259r12_research_audit import current_audit
        rows,_,_=p.ensure_records_local_authority_current()
        proof=p.records_authority_verification_h240();sig=p.records_authority_signature();policy=read_policy(p)
        if not rows or proof.get('status')!='VERIFIED' or proof.get('count')!=len(rows):return False
        selected,_=split(rows,policy,'current' if policy is not None else 'all')
        c=current_audit(selected,root,now=now)
        return bool(c.get('status')=='AUDITED' and obj(c.get('calendar')).get('latest')==day
                    and c.get('due_missing_periods')==0 and c.get('unknown_periods')==0
                    and p.records_authority_signature()==sig and p.records_authority_verification_h240().get('status')=='VERIFIED'
                    and read_policy(p)==policy)
    except Exception:return False


def annotate_learning(result):
    r=dict(result);d=dict(obj(r.get('details')));a=obj(d.get('h259r14_dependencies'));t=obj(d.get('h259r29_learning_tracks'))
    verified=_process_verified(r);wait=learning_wait_receipt(r)
    research=t.get('status');research=research if research in ('AVAILABLE','NO_EVIDENCE','PENDING') else 'UNPROVEN'
    model='WAIT' if verified and t.get('formal_model_wait') is True else 'SAMPLES_AVAILABLE' if verified and t.get('formal_model_wait') is False else 'UNPROVEN'
    evidence='VERIFIED' if a.get('market_ready') is True else 'PENDING' if 'H206_PENDING' in (a.get('issues') or []) else 'UNPROVEN'
    health={'version':VERSION,'process':'VERIFIED' if verified else 'UNPROVEN','h206':evidence,'research':research,'model':model,'recheck_pending':bool(wait),'trade_authority_changed':False}
    d['h260r18_learning_health']=health;r['details']=d
    # Do not clear real H206 warnings. Schedule only an evidence-ready recheck;
    # existing normal time slots and durable journal remain authoritative.
    if wait:r['retry_pending']=True
    r['message']=str(r.get('message') or '')+f"｜H260R18 AI process {health['process']} H206 {evidence} research {research} model {model} recheck {int(bool(wait))}"
    return r


def ready_for_recheck(root,row,slot,now):
    """Read-only, same-slot, fresh sealed H206 proof; fail closed on any issue."""
    try:
        r=obj(row);w=obj(r.get('h260r18_learning_wait'));prior=obj(r.get('h248_scheduled'))
        if now.tzinfo is None or slot.tzinfo is None:return False
        now=now.astimezone(TZ);tag=slot.astimezone(TZ).strftime('%Y-%m-%d %H:%M')
        if not (w.get('version')==VERSION and w.get('scope') in ('H206_ONLY_VERIFIED_LEARNING_RECHECK','H206_AND_NDAY_VERIFIED_LEARNING_RECHECK','NDAY_ONLY_VERIFIED_LEARNING_RECHECK')
                and w.get('slot')==prior.get('slot')==r.get('last_slot')==tag
                and prior.get('code')=='WAIT_H206_READY' and r.get('last_status')=='WARNING'
                and r.get('retry_pending') is True and w.get('batch_id') and w['batch_id']==prior.get('batch_id')
                and type(prior.get('attempts')) is int and 0<prior['attempts']<3
                and now.date()==slot.astimezone(TZ).date() and iso_day(w.get('expected_day'))):return False
        from godpick_h259r14_closed_loop import archive_status
        from godpick_h259r12_research_audit import market_review
        a=archive_status(root,now);day=a.get('latest')
        if not (a.get('paired_ready') is True and iso_day(day) and w['expected_day']<=day<=now.date().isoformat()):return False
        m=market_review(root,now=now,latest=day,refresh_worker=True);new=stamp(m.get('snapshot_asof'));old=stamp(w.get('snapshot_asof'))
        if w.get('snapshot_asof') and old is None:return False
        ready=bool(m.get('status')=='SEALED_RESEARCH_ONLY' and m.get('snapshot_day')==day and new is not None and new<=now
                    and (old is None or new>old or (w['scope']=='NDAY_ONLY_VERIFIED_LEARNING_RECHECK' and new==old and day==w['expected_day'])))
        if ready and w['scope'] in ('H206_AND_NDAY_VERIFIED_LEARNING_RECHECK','NDAY_ONLY_VERIFIED_LEARNING_RECHECK'):
            ready=current_raw_ready(root,day,now)
        return ready
    except Exception:return False
