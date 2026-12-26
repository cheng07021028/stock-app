"""Separate successful decision sealing from learning readiness and aggregate warnings.
No network, writes, trade authority, historical backdating or inferred success.
"""
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from datetime import date, datetime
import re

VERSION = 'H259-R8'
SAMPLE_ADVISORY = 'H259-R8 AI樣本等待（非執行故障；保留AI警示）'


def mapping(value):
    return value if isinstance(value, dict) else {}


def sample_wait_only(result):
    r = mapping(result)
    d = mapping(r.get('details'))
    a, b = mapping(d.get('feedback')), mapping(d.get('learning'))
    aux = d.get('r21_auxiliary')
    if 'h259r29_learning_tracks' in d and mapping(d['h259r29_learning_tracks']).get('status') == 'PENDING':
        return False
    if 'h259r14_dependencies' in d and mapping(d['h259r14_dependencies']).get('status') != 'READY':
        return False
    # Require actual execution + feedback cache + verified learning persistence.
    # Unknown/legacy warnings and unsuccessful auxiliaries are NOT sample-only.
    return bool(r.get('ok') is True and r.get('warning') is True
        and a.get('ok') is True and a.get('cache_ok') is True
        and b.get('ok') is True and b.get('persistence_status') == 'VERIFIED'
        and (aux is None or mapping(aux).get('ok') is True)
        and a.get('sample_readiness') in ('AVAILABLE','NO_ELIGIBLE_SAMPLES')
        and b.get('sample_readiness') in ('AVAILABLE','NO_ELIGIBLE_SAMPLES')
        and (a.get('sample_readiness') == 'NO_ELIGIBLE_SAMPLES' or b.get('sample_readiness') == 'NO_ELIGIBLE_SAMPLES')
        and (not a.get('warning') or a.get('sample_readiness') == 'NO_ELIGIBLE_SAMPLES')
        and (not b.get('warning') or b.get('sample_readiness') == 'NO_ELIGIBLE_SAMPLES'))


def sealed_decision(details):
    d = mapping(details); s = mapping(d.get('h138_auto_seal')); ctx = mapping(d.get('execution_context'))
    day = str(s.get('research_day') or ''); run = str(s.get('run_id') or '')
    try:
        parsed = date.fromisoformat(day)
        if not is_session(parsed): return {}
    except ValueError: return {}
    trigger = ctx.get('trigger')
    source = {'V191中央自動排程':'SCHEDULED_PAGE07_H126','H258-R21獨立人工14項':'DIRECT_MANUAL_PAGE07_H126'}.get(trigger)
    path = str(s.get('path') or '')
    from godpick_h134_decision_vault import EMPTY_FRESHNESS, valid_empty_evidence
    fresh = s.get('freshness') == 'REPORTED_DAY_MATCHES_UNVERIFIED' or (
        s.get('freshness')==EMPTY_FRESHNESS and valid_empty_evidence(s.get('empty_scan_evidence'),day)
        and s.get('research_count')==0 and type(d.get('display_count')) is int
        and type(d.get('record_added')) is int
        and ((s['empty_scan_evidence']['schema']=='H260-EMPTY-1' and d['display_count']==d['record_added']==0)
             or (s['empty_scan_evidence']['schema']=='H260-EMPTY-2' and 0<=d['display_count']<=s['empty_scan_evidence']['candidate_count'] and d['display_count']==s.get('display_count')
                 and d['record_added']>=0 and d['record_added']==s.get('record_added')
                 and s.get('empty_reason')=='H126_EMPTY_AUDIT_VERIFIED'))
        and d.get('candidate_count')==s['empty_scan_evidence']['candidate_count']
        and d.get('universe_count')==s['empty_scan_evidence']['universe_count'])
    if not (d.get('ok') is True and d.get('record_integrity_failure') is False
            and d.get('execution_owner') == 'pages/7_股神推薦.py'
            and ctx.get('owner') == '07_股神推薦' and source
            and ctx.get('run_date') == day and ctx.get('run_id') == run
            and re.fullmatch(r'[A-Za-z0-9_-]{1,150}', run)
            and s.get('source_type') == source and s.get('status') == 'REMOTE_CONFIRMED'
            and s.get('confirmed') is True and s.get('scan_ok') is True and s.get('seal_required') is True
            and fresh
            and s.get('remote_status') in ('REMOTE_WRITE_READBACK_CONFIRMED','ALREADY_CONFIRMED')
            and re.fullmatch(r'godpick_h134_decision_vault/H134_'+day.replace('-','')+r'_[a-f0-9]{32}\.json',path)):
        return {}
    return {'version':VERSION,'day':day,'run_id':run,'path':path,'source_type':source,
            'remote_status':s['remote_status'],'confirmed':True}


def normal_empty_selection(details):
    d=mapping(details)
    return bool(sealed_decision(d) and d.get('warning') is True
        and type(d.get('display_count')) is int and d['display_count']==0
        and type(d.get('record_added')) is int and (d['record_added']==0 or
            mapping(mapping(d.get('h138_auto_seal')).get('empty_scan_evidence')).get('schema')=='H260-EMPTY-2')
        and type(d.get('candidate_count')) is int and d['candidate_count']>0
        and type(d.get('universe_count')) is int and d['universe_count']>0)


ISOLATED_ADVISORY_PREFIX = 'H260R15 INDEPENDENT_ADVISORY '
ISOLATED_ADVISORY_JOBS = frozenset({'record_latest_price','feedback_learning'})


def independent_advisory(states):
    if not isinstance(states,dict) or not states or not set(states)<=ISOLATED_ADVISORY_JOBS:
        return ''
    if any(v!='WARNING' for v in states.values()): return ''
    return ISOLATED_ADVISORY_PREFIX + ','.join(sorted(states))


def independently_verified_predecessors(rows):
    states={}
    for row in rows:
        if row.get('status')=='SUCCESS':continue
        job=row.get('job'); d=mapping(row.get('details'))
        if row.get('status')!='WARNING':return ''
        if job=='record_latest_price':
            p=mapping(d.get('h260r9_quote_persistence')); q=mapping(d.get('summary'))
            if not (p.get('status')=='VERIFIED' and all(p.get(k) is True for k in ('local_ok','github_ok','permanent_ok')) and p.get('github_pending') is False
                    and all(type(q.get(k)) is int and q[k]>=0 for k in ('target','success','fail'))
                    and q['fail']>0 and q['success']+q['fail']==q['target']):return ''
        elif job=='feedback_learning':
            if 'h259r29_learning_tracks' in d and mapping(d['h259r29_learning_tracks']).get('status')=='PENDING':return ''
            a=mapping(d.get('h259r14_dependencies'))
            b=mapping(d.get('learning'));f=mapping(d.get('feedback'))
            aux=d.get('r21_auxiliary')
            sample_check=dict(d);sample_check.pop('h259r14_dependencies',None)
            only_wait=sample_wait_only({'ok':True,'warning':True,'details':sample_check})
            clean=bool(f.get('available') is True and not f.get('warning') and not b.get('warning') and f.get('sample_readiness')=='AVAILABLE' and b.get('sample_readiness')=='AVAILABLE')
            if not (a.get('issues')==['H206_PENDING'] and a.get('raw_ready') is True and b.get('persistence_status')=='VERIFIED' and b.get('ok') is True and f.get('ok') is True and f.get('cache_ok') is True and (only_wait or clean) and (aux is None or (mapping(aux).get('ok') is True and all(mapping(mapping(aux).get('results')).get(k) is True for k in ('h83_news','h82_adaptive_learning','h89_selection_execution'))))):return ''
        else:return ''
        states[job]='WARNING'
    return independent_advisory(states)


def add_advisory(result, message):
    if not message or not result.get('ok'): return result
    r=dict(result); d=dict(mapping(r.get('details')))
    # Keep the real learning WARNING in its own row and batch summary. Do not
    # downgrade a verified decision solely for the sample-only wait.
    sample_only = message == SAMPLE_ADVISORY and bool(sealed_decision(d))
    isolated = message in (independent_advisory({'record_latest_price':'WARNING'}),
                           independent_advisory({'feedback_learning':'WARNING'}),
                           independent_advisory({'record_latest_price':'WARNING','feedback_learning':'WARNING'}))
    independent = bool(isolated and r.get('warning') is False and sealed_decision(d)
                       and mapping(d.get('h138_auto_seal')).get('trading_authority') is False)
    from godpick_h260_r5_completion import research_wait
    independent_research = bool((isolated or message == SAMPLE_ADVISORY)
                                and r.get('warning') is False
                                and d.get('h260r5_formal_seal_status') == 'NOT_DUE'
                                and research_wait(d))
    if independent_research:
        d['h260r18_independent_research'] = True
        message += '（07研究已完成；正式封存未到期；其他工作仍保留原狀態；非交易授權）'
    elif independent:
        d['h260r15_independent_seal'] = True
        message += '（07研究封存已核實；其他工作仍WARNING；非交易授權）'
    elif not sample_only:
        if (r.get('warning') is False and sealed_decision(d)
                and mapping(d.get('h138_auto_seal')).get('trading_authority') is False):
            d['h260r20_seal_verified_external_warning']=True
            message='H260R20 SEAL_VERIFIED_EXTERNAL_WARNING｜'+message
        r['warning']=True
    r['message']=str(r.get('message') or '')+'｜'+message
    d['h158_advisory_predecessors']=message
    r['details']=d
    return r


def record_scheduled_seal(job_state, result, row, *, force=False, simulate=False):
    if force or simulate or row.get('job')!='godpick_recommendation': return
    proof=sealed_decision(result.get('details')) if result.get('ok') is True else {}
    # The scheduler calls this only AFTER H249 guarded_execute has confirmed
    # the result. Never take a proof from a failed journal or manual run.
    slot=str(row.get('slot') or ''); end=str(row.get('finished_at') or '')
    if proof and proof['source_type']=='SCHEDULED_PAGE07_H126' and slot[:10]==end[:10]==proof['day']:
        entry={**proof,'slot':slot,'finished_at':end,'batch_id':str(row.get('batch_id') or ''),'job_status':row.get('status')}
        job_state['h259r8_last_scheduled_seal']=entry
        job_state['h259r8_last_scheduled_attempt']={**entry}
    else:
        job_state['h259r8_last_scheduled_attempt']={'version':VERSION,'slot':slot,'finished_at':end,'confirmed':False,'job_status':row.get('status')}


def saved_seal_day(value):
    s=mapping(value); day=str(s.get('day') or '')
    try:
        if not is_session(date.fromisoformat(day)): return ''
    except ValueError: return ''
    if (s.get('version')==VERSION and s.get('confirmed') is True
        and s.get('source_type')=='SCHEDULED_PAGE07_H126'
        and s.get('remote_status') in ('REMOTE_WRITE_READBACK_CONFIRMED','ALREADY_CONFIRMED')
        and s.get('job_status') in ('SUCCESS','WARNING')
        and str(s.get('slot') or '')[:10]==str(s.get('finished_at') or '')[:10]==day
        and bool(s.get('batch_id')) and re.fullmatch(r'[A-Za-z0-9_-]{1,150}',str(s.get('run_id') or ''))
        and re.fullmatch(r'godpick_h134_decision_vault/H134_'+day.replace('-','')+r'_[a-f0-9]{32}\.json',str(s.get('path') or ''))):
        return day
    return ''


def final_slot_gaps(settings, status, reference_day, now):
    """Read-only missing receipts for the reference session, not backfill."""
    jobs=mapping(settings.get('jobs')); rows=mapping(status.get('jobs'))
    keys=set(status.get('completed_run_keys') or [])
    if not settings.get('enabled'): return []
    gaps=[]
    for job, cfg in jobs.items():
        cfg=mapping(cfg)
        if not cfg.get('enabled'): continue
        times=[v for v in (cfg.get('times') or []) if isinstance(v,str) and re.fullmatch(r'(?:[01]\d|2[0-3]):[0-5]\d',v)]
        if not times: continue
        slot=reference_day+' '+max(times)
        if slot>now.strftime('%Y-%m-%d %H:%M'): continue
        row=mapping(rows.get(job)); scheduled=mapping(row.get('h248_scheduled'))
        # A matching attempted slot may be failed; show its real status elsewhere.
        if job+'|'+slot in keys or scheduled.get('slot')==slot or (row.get('last_slot')==slot and not mapping(row.get('h248_diagnostic')).get('force')): continue
        gaps.append({'job':job,'slot':slot})
    return gaps

# R29: independent research completion does not confer trading-model maturity.
# All sample counters are produced by the existing saved-proof/H103 research
# engine. The formal outcome filter, weighting and trade gates are unchanged.
R29_VERSION = 'H259-R29'
R29_HORIZONS = ('1', '3', '5', '10', '20')
R29_SHADOW_STATES = frozenset(('WAIT_TRAINING_EVIDENCE', 'WAIT_WALK_FORWARD_EVIDENCE',
                               'SHADOW_BEATS_BASELINE', 'SHADOW_NOT_BETTER'))


def _count(value):
    return value if type(value) is int and 0 <= value <= 10000000 else None


def research_tracks(profile):
    """Validate the current rebuild's descriptive, deduplicated research receipt.

    Saved proof is NOT a fresh exchange archive audit; H103 is NOT a fill.
    Missing/invalid receipts are fail-closed, not a successful empty study.
    """
    p = mapping(profile)
    diag = mapping(p.get('sample_diagnostics'))
    research = mapping(p.get('research_profile'))
    total = _count(diag.get('total_records'))
    eligible = _count(p.get('eligible_samples'))
    out = {'version':R29_VERSION, 'scope':'RESEARCH_ONLY_NO_PRODUCTION_WEIGHT',
           'status':'PENDING', 'authority_count':total, 'formal_experience_samples':eligible,
           'formal_readiness':'SAMPLES_AVAILABLE' if eligible else 'WAIT_FORMAL_SAMPLES' if eligible == 0 else 'UNPROVEN',
           'official_raw_by_horizon':{}, 'h103_simulation_samples':None,
           'shadow_state':'UNPROVEN', 'shadow_progress':{}, 'issues':[],
           'trade_authority_changed':False}
    issues = out['issues']
    if (total is None or total == 0 or eligible is None or eligible > total
            or _count(diag.get('eligible_samples')) != eligible
            or _count(research.get('authority_input_count')) != total
            or research.get('version') != 'H259-R10'
            or research.get('scope') != 'RESEARCH_ONLY_NO_PRODUCTION_WEIGHT'
            or research.get('raw_basis') != 'SAVED_OFFICIAL_RAW_PROOF_NOT_ADJUSTED_OR_EXECUTED'
            or research.get('simulation_basis') != 'STORED_H103_REPLAY_NOT_BROKER_FILL_NOT_FRESHLY_REPLAYED'):
        issues.append('RESEARCH_RECEIPT_UNVERIFIED')
        return out
    parts = [_count(diag.get(k)) for k in ('invalid_rows','excluded_stale_reference','excluded_no_outcome','excluded_ineligible')]
    if None in parts or sum(parts) + eligible != total:
        issues.append('SAMPLE_ACCOUNTING_MISMATCH')
    elif parts[0] or mapping(diag.get('reason_counts')).get('DUPLICATE_RECORD_ID',0):
        issues.append('INVALID_OR_DUPLICATE_AUTHORITY_ROWS')
    official = mapping(research.get('official_raw_by_horizon'))
    for n in R29_HORIZONS:
        v = mapping(official.get(n)); samples = _count(v.get('samples')); conflicts = _count(v.get('conflicts'))
        proofs = _count(mapping(v.get('proof_row_status')).get('SAVED_PROOF_VALID',0))
        if (None in (samples, conflicts, proofs) or not samples <= proofs <= total
                or samples + conflicts > total):
            issues.append('RAW_HORIZON_RECEIPT_INVALID_'+n)
            continue
        out['official_raw_by_horizon'][n] = samples
        if conflicts:
            issues.append('RAW_RETURN_CONFLICT_'+n)
    sim = mapping(research.get('stored_h103_t1'))
    samples, conflicts = _count(sim.get('samples')), _count(sim.get('conflicts'))
    if None in (samples,conflicts) or samples + conflicts > total:
        issues.append('H103_RECEIPT_INVALID')
    else:
        out['h103_simulation_samples'] = samples
        if conflicts: issues.append('H103_RETURN_CONFLICT')
    shadow = mapping(research.get('shadow_baseline'))
    state = shadow.get('state')
    progress = {k:_count(shadow.get(k)) for k in ('valid_samples','publication_days','walk_forward_days','min_training_samples','min_training_days','min_test_days','conflicts','invalid_observation')}
    if (shadow.get('version') != 'H259-R15' or shadow.get('scope') != 'RESEARCH_SHADOW_ONLY_NO_PRODUCTION_WEIGHT'
            or shadow.get('trade_authority_changed') is not False or not isinstance(state,str) or state not in R29_SHADOW_STATES
            or None in progress.values() or tuple(progress[k] for k in ('min_training_samples','min_training_days','min_test_days')) != (30,20,10)
            or not progress['walk_forward_days'] <= progress['publication_days'] <= progress['valid_samples'] <= out['official_raw_by_horizon'].get('1',-1)):
        issues.append('SHADOW_RECEIPT_INVALID')
    else:
        out['shadow_state'] = state
        out['shadow_progress'] = progress
        if progress['conflicts'] or progress['invalid_observation']:
            issues.append('SHADOW_EVIDENCE_CONFLICT')
        # This is a minimum-evidence check only; the existing R15 engine owns
        # the actual time-ordered validation and probability calculation.
        mature = progress['valid_samples'] >= 30 and progress['publication_days'] >= 20
        if (state == 'WAIT_TRAINING_EVIDENCE') == mature or (state in ('SHADOW_BEATS_BASELINE','SHADOW_NOT_BETTER') and progress['walk_forward_days'] < 10):
            issues.append('SHADOW_MATURITY_MISMATCH')
    if not issues:
        out['status'] = 'AVAILABLE' if any(out['official_raw_by_horizon'].values()) else 'NO_EVIDENCE'
    return out


def apply_research_completion(result):
    """Separate completed research from formal model wait, with narrow waiver.

    Never waive failed writes, failed auxiliary stages, explicit dependency
    audit errors, malformed/conflicting research, or unrelated warnings.
    No scheduler or recommendation gate is rewritten here.
    """
    r = dict(mapping(result)); d = dict(mapping(r.get('details')))
    a,b = mapping(d.get('feedback')), mapping(d.get('learning'))
    ls = mapping(b.get('learning_summary'))
    tracks = research_tracks({'sample_diagnostics':ls.get('樣本診斷'),
                              'research_profile':ls.get('研究樣本分流'),
                              'eligible_samples':ls.get('可驗證樣本')})
    trusted = _count(mapping(a.get('profile_summary')).get('可信樣本'))
    eligible = tracks['formal_experience_samples']
    aux = d.get('r21_auxiliary')
    auxiliary_ok = aux is None or (mapping(aux).get('ok') is True and all(mapping(mapping(aux).get('results')).get(k) is True for k in ('h83_news','h82_adaptive_learning','h89_selection_execution')))
    deps_ok = 'h259r14_dependencies' not in d or mapping(d['h259r14_dependencies']).get('status') == 'READY'
    sample_only = sample_wait_only(r)
    tracks['formal_feedback_samples'] = trusted
    tracks['dependency_audit'] = ('READY' if deps_ok else 'PENDING') if 'h259r14_dependencies' in d else 'NOT_REQUESTED'
    # Preserve an explicit reason for every original formal readiness warning.
    consistent = (trusted is not None and eligible is not None
                  and a.get('sample_readiness') == ('AVAILABLE' if trusted > 0 else 'NO_ELIGIBLE_SAMPLES')
                  and b.get('sample_readiness') == ('AVAILABLE' if eligible > 0 else 'NO_ELIGIBLE_SAMPLES')
                  and a.get('available') is (trusted > 0)
                  and _count(d.get('authority_count')) == tracks['authority_count'])
    cleared = bool(not r.get('blocked') and sample_only and consistent and auxiliary_ok and deps_ok and tracks['status']=='AVAILABLE')
    if cleared:
        r['warning'] = False
        r['message'] = str(r.get('message','')).replace('已重建（等待合格樣本／尚未核實完整條件）','已重建（研究執行成功；正式模型等待樣本）',1).replace('｜原因：','｜模型成熟度提示：',1)
    # Research receipt failure is itself visible for new builds, even if the
    # older formal-only task happened to report success.
    if r.get('ok') is True and tracks['status']=='PENDING' and ls.get('研究樣本分流'):
        r['warning'] = True
    task_state = 'SUCCESS' if r.get('ok') is True and not r.get('warning') else 'WARNING' if r.get('ok') is True else 'BLOCKED' if r.get('blocked') else 'FAILED'
    tracks['task_status'] = task_state
    tracks['sample_wait_only_resolved'] = cleared
    tracks['formal_model_wait'] = trusted == 0 or eligible == 0
    if tracks['formal_model_wait']:
        tracks['formal_readiness'] = 'WAIT_FORMAL_SAMPLES'
    elif trusted is None or eligible is None:
        tracks['formal_readiness'] = 'UNPROVEN'
    tracks['permanent_save_status'] = b.get('persistence_status','UNPROVEN')
    d['h259r29_learning_tracks'] = tracks
    r['details'] = d
    # The safe progress monitor only accepts fixed enum and numeric fields.
    if tracks['status'] in ('AVAILABLE','NO_EVIDENCE'):
        raw = tracks['official_raw_by_horizon']
        r['message'] = str(r.get('message','')) + ('｜H259R29 RESULT %s／RESEARCH %s／T1 %d／T3 %d／T5 %d／T10 %d／T20 %d／H103 %d／SHADOW %s／FORMAL %s' %
            (task_state, tracks['status'], *(raw[n] for n in R29_HORIZONS), tracks['h103_simulation_samples'],tracks['shadow_state'], 'WAIT' if tracks['formal_model_wait'] else 'SAMPLES_AVAILABLE'))
    else:
        r['message'] = str(r.get('message',''))+'｜H259R29 RESULT '+task_state+'／RESEARCH PENDING'
        issues=[x for x in tracks['issues'] if re.fullmatch(r'(?:RESEARCH_RECEIPT_UNVERIFIED|SAMPLE_ACCOUNTING_MISMATCH|INVALID_OR_DUPLICATE_AUTHORITY_ROWS|RAW_HORIZON_RECEIPT_INVALID_(?:1|3|5|10|20)|RAW_RETURN_CONFLICT_(?:1|3|5|10|20)|H103_RECEIPT_INVALID|H103_RETURN_CONFLICT|SHADOW_RECEIPT_INVALID|SHADOW_EVIDENCE_CONFLICT|SHADOW_MATURITY_MISMATCH)',x)]
        r['message']+='｜H260R16 R29_ISSUES '+(','.join(issues) or 'UNKNOWN')
    from godpick_h260_r18_evidence import annotate_learning
    return annotate_learning(r)
