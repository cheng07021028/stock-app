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
    """The sole unresolved dependency must be H206; full learning and write proof required."""
    r=obj(result); d=obj(r.get('details')); a=obj(d.get('h259r14_dependencies')); m=obj(a.get('market_review')); arc=obj(a.get('archive'))
    if not (r.get('warning') is True and _process_verified(r) and a.get('status')=='PENDING'
            and obj(d.get('h259r29_learning_tracks')).get('status')=='AVAILABLE'
            and a.get('issues')==['H206_PENDING'] and a.get('raw_ready') is True and a.get('market_ready') is False
            and a.get('trade_authority_changed') is False and arc.get('paired_ready') is True
            and iso_day(arc.get('latest')) and m.get('expected_day')==arc['latest']):return {}
    # Use only the original audit's observed time; missing evidence is allowed,
    # but a newer verified artifact must exist before a recheck is scheduled.
    observed=m.get('snapshot_asof'); at=stamp(observed)
    if observed and at is None:return {}
    return {'version':VERSION,'expected_day':arc['latest'], 'snapshot_asof':at.isoformat() if at else '',
            'scope':'H206_ONLY_VERIFIED_LEARNING_RECHECK'}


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
        if not (w.get('version')==VERSION and w.get('scope')=='H206_ONLY_VERIFIED_LEARNING_RECHECK'
                and w.get('slot')==prior.get('slot')==r.get('last_slot')==tag
                and prior.get('code')=='WAIT_H206_READY' and r.get('last_status')=='WARNING'
                and r.get('retry_pending') is True and w.get('batch_id') and w['batch_id']==prior.get('batch_id')
                and type(prior.get('attempts')) is int and 0<prior['attempts']<3
                and now.date()==slot.astimezone(TZ).date() and iso_day(w.get('expected_day'))):return False
        from godpick_h259r14_closed_loop import archive_status
        from godpick_h259r12_research_audit import market_review
        a=archive_status(root,now);day=a.get('latest')
        if not (a.get('paired_ready') is True and iso_day(day) and w['expected_day']<=day<=now.date().isoformat()):return False
        m=market_review(root,now=now,latest=day);new=stamp(m.get('snapshot_asof'));old=stamp(w.get('snapshot_asof'))
        if w.get('snapshot_asof') and old is None:return False
        return bool(m.get('status')=='SEALED_RESEARCH_ONLY' and m.get('snapshot_day')==day and new is not None and new<=now
                    and (old is None or new>old))
    except Exception:return False
