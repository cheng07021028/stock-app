"""Separate successful decision sealing from learning readiness and aggregate warnings.
No network, writes, trade authority, historical backdating or inferred success.
"""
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
        if parsed.weekday() >= 5: return {}
    except ValueError: return {}
    trigger = ctx.get('trigger')
    source = {'V191中央自動排程':'SCHEDULED_PAGE07_H126','H258-R21獨立人工14項':'DIRECT_MANUAL_PAGE07_H126'}.get(trigger)
    path = str(s.get('path') or '')
    if not (d.get('ok') is True and d.get('record_integrity_failure') is False
            and d.get('execution_owner') == 'pages/7_股神推薦.py'
            and ctx.get('owner') == '07_股神推薦' and source
            and ctx.get('run_date') == day and ctx.get('run_id') == run
            and re.fullmatch(r'[A-Za-z0-9_-]{1,150}', run)
            and s.get('source_type') == source and s.get('status') == 'REMOTE_CONFIRMED'
            and s.get('confirmed') is True and s.get('scan_ok') is True and s.get('seal_required') is True
            and s.get('freshness') == 'REPORTED_DAY_MATCHES_UNVERIFIED'
            and s.get('remote_status') in ('REMOTE_WRITE_READBACK_CONFIRMED','ALREADY_CONFIRMED')
            and re.fullmatch(r'godpick_h134_decision_vault/H134_'+day.replace('-','')+r'_[a-f0-9]{32}\.json',path)):
        return {}
    return {'version':VERSION,'day':day,'run_id':run,'path':path,'source_type':source,
            'remote_status':s['remote_status'],'confirmed':True}


def normal_empty_selection(details):
    d=mapping(details)
    return bool(sealed_decision(d) and d.get('warning') is True
        and type(d.get('display_count')) is int and d['display_count']==0
        and type(d.get('record_added')) is int and d['record_added']==0
        and type(d.get('candidate_count')) is int and d['candidate_count']>0
        and type(d.get('universe_count')) is int and d['universe_count']>0)


def add_advisory(result, message):
    if not message or not result.get('ok'): return result
    r=dict(result); d=dict(mapping(r.get('details')))
    # Keep the real learning WARNING in its own row and batch summary. Do not
    # downgrade a verified decision solely for the sample-only wait.
    sample_only = message == SAMPLE_ADVISORY and bool(sealed_decision(d))
    if not sample_only: r['warning']=True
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
        if date.fromisoformat(day).weekday()>=5: return ''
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
