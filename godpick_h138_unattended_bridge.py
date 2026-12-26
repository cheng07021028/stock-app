# -*- coding: utf-8 -*-
"""H138 guarded bridge: existing Page07 scheduler -> current-run H126 -> H134.

No second stock-picking algorithm, no UI click simulation, no invented prices.
No archival unless all three H117 official EOD sessions, current H97 compact
scan authority and GitHub create-only readback have been independently checked
by their respective *internal* validators. SHA alone is not independent PIT.
"""
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure

from datetime import date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo
import gzip
import json
from typing import Any

import pandas as pd
from godpick_h117_official_market_closure import MARKET_URLS, MIN_COUNTS, verify_manifest, valid_source_url
from godpick_h134_decision_vault import build_snapshot, archive_once, EMPTY_FRESHNESS, valid_empty_evidence
from godpick_h126_authority_report import attach_authority

VERSION = 'V191-H258-R26'
DIRECT_TRIGGER = 'H258-R21獨立人工14項'
DIRECT_SOURCE = 'DIRECT_MANUAL_PAGE07_H126'
TW = ZoneInfo('Asia/Taipei')


def _state(code: str, **kw: Any) -> dict[str, Any]:
    return {'status': code, 'confirmed': False, 'trading_authority': False,
            'pit_independently_attested': False, **kw}


def verified_eod(root: Path, day: date, *, now: datetime) -> dict[str, Any]:
    """Fail closed on missing EOD; weekdays alone cannot prove trading."""
    if now.tzinfo is None or now.astimezone(TW).date() != day:
        return _state('REJECTED_CLOCK_OR_DATE')
    if not is_session(day):
        return _state('CLOSED_HOLIDAY' if is_announced_closed(day) else 'CLOSED_WEEKEND')
    if now.astimezone(TW).time() < time(15, 0):
        return _state('WAIT_FOR_MARKET_CLOSE')
    base = Path(root) / 'data' / 'h117' / 'daily'
    for source, expected_url in MARKET_URLS.items():
        path = base / source / (day.isoformat() + '.json.gz')
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 20_000_000:
                return _state('EOD_NOT_VERIFIED', missing=source)
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                item = json.load(f)
            observed = datetime.fromisoformat(str(item['collected_at']).replace('Z', '+00:00'))
            if (observed.tzinfo is None or observed.astimezone(TW).date() != day
                    or observed.astimezone(TW).time() < time(15, 0) or observed>now):
                return _state('EOD_COLLECTION_TIMESTAMP_INVALID', missing=source)
            if (not verify_manifest(item) or item.get('source') != source
                    or not valid_source_url(source,item.get('source_url')) or item.get('date') != day.isoformat()
                    or not isinstance(item.get('rows'), list)
                    or len(item['rows']) < MIN_COUNTS[source]
                    or int(item.get('row_count', -1)) != len(item['rows'])):
                return _state('EOD_PROVENANCE_INVALID', missing=source)
        except (OSError, TypeError, ValueError, KeyError, json.JSONDecodeError, EOFError, UnicodeError):
            return _state('EOD_READ_FAILED', missing=source)
    return _state('EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED',
                  market_date=day.isoformat())


def verified_eod_with_recovery(root: Path, day: date, *, now: datetime, clock=None) -> dict[str, Any]:
    """Try the existing official collector only for a missing same-day archive.
    Never overwrite an existing corrupt archive; local collection is not a
    claim of permanent H117 publication. H134 still needs remote readback.
    """
    state=verified_eod(root,day,now=now)
    if state.get('status')!='EOD_NOT_VERIFIED':
        return state
    if now.astimezone(TW).time()<time(18,15):
        return {**state,'recovery_status':'WAIT_FOR_OFFICIAL_EOD_1815'}
    from godpick_h117_official_market_closure import fetch_sources,resolve_freshness,persist_official_daily,repair_partial_sources,h260_reuse_archive,h260_source_diagnostics
    try:
        fetched=fetch_sources(timeout=8,attempts=1)
        observed=(clock or (lambda: datetime.now(TW)))()
        if observed.tzinfo is None or observed<now or observed.astimezone(TW).date()!=day:
            return _state('EOD_RECOVERY_PENDING',recovery_status='EOD_OBSERVATION_CLOCK_INVALID')
        fetched=repair_partial_sources(fetched,now=observed,clock=clock)
        observed=(clock or (lambda:datetime.now(TW)))()
        if observed.tzinfo is None or observed<now or observed.astimezone(TW).date()!=day:
            return _state('EOD_RECOVERY_PENDING',recovery_status='EOD_OBSERVATION_CLOCK_INVALID')
        fetched=h260_reuse_archive(fetched,archive_root=Path(root)/'data/h190',now=observed)
        fresh=resolve_freshness(fetched,now=observed)
        source_diagnostics=h260_source_diagnostics(fetched,day.isoformat())
        diagnostic={'source_days':{src:fetched.get('sources',{}).get(src,{}).get('day','MISSING') for src in MARKET_URLS},'initial_days':fetched.get('initial_days',{}),'dated_attempts':fetched.get('dated_attempts',{}),'source_diagnostics':source_diagnostics}
        if fresh.get('status')!='READY_FOR_IMMUTABLE_PUBLISH':
            missing=','.join(src for src,v in source_diagnostics.items() if v['status']!='VERIFIED')
            return _state('EOD_RECOVERY_PENDING',missing=missing,recovery_status=fresh.get('status','UNKNOWN'),**diagnostic)
        if any(len(fetched['sources'][src]['rows'])<MIN_COUNTS[src] for src in MARKET_URLS):
            return _state('EOD_RECOVERY_PENDING',recovery_status='EOD_COVERAGE_INSUFFICIENT')
        persist_official_daily(Path(root)/'data/h117/daily',fetched['sources'],collected_at=observed.isoformat(),require_day=day.isoformat())
        return {**verified_eod(root,day,now=observed),**diagnostic}
    except Exception as exc:
        return _state('EOD_RECOVERY_PENDING',missing=state.get('missing',''),recovery_status=type(exc).__name__)


def empty_scan_proof(result, tables, authority, day):
    """Bind a true no-qualified H126 placeholder to dated H97 audit evidence.
    No synthesized stock, date, ranking or buy authority. Missing dates fail closed.
    """
    if not (len(authority)==1 and not str(authority.iloc[0].get('股票代號') or '').strip()
            and authority.iloc[0].get('H126認證資格')=='NO_QUALIFIED'
            and result.get('record_integrity_failure') is False
            and type(result.get('display_count')) is int and result['display_count']==0
            and type(result.get('record_added')) is int and result['record_added']==0):
        return None
    cols=['股票代號','H110行情交易日','H110研究資訊截止日','H110研究模式']
    for name in ('audit','h112_audit_radar'):
        audit=tables.get(name)
        if not isinstance(audit,pd.DataFrame) or audit.empty or not set(cols).issubset(audit.columns):
            continue
        if audit[cols].isna().any().any(): continue
        if not audit['股票代號'].astype(str).str.fullmatch(r'\d{4}').all(): continue
        if not audit['H110行情交易日'].astype(str).eq(day).all() or not audit['H110研究資訊截止日'].astype(str).eq(day).all(): continue
        modes=set(audit['H110研究模式'].astype(str))
        if len(modes)!=1: continue
        proof={'schema':'H260-EMPTY-1','market_day':day,'research_day':day,'audit_count':int(audit['股票代號'].nunique()),
               'candidate_count':result.get('candidate_count'),'universe_count':result.get('universe_count'),'mode':next(iter(modes))}
        if valid_empty_evidence(proof,day): return proof
    return None



def empty_authority_proof(result, tables, authority, health, candidate, day, diagnostic):
    """H126 empty shortlist is independent of Page07 display/08 record counts.
    Bind audited identities and individual bar dates to current H97 scan.
    Never claim that older bars are current or that no trades exist.
    """
    from godpick_h126_authority_report import _merge_sources, _code
    def stop(reason):
        diagnostic['empty_reason']=reason
        return None
    if not (len(authority)==1 and not str(authority.iloc[0].get('股票代號') or '').strip()
            and authority.iloc[0].get('H126認證資格')=='NO_QUALIFIED'):
        return stop('NOT_EMPTY_PLACEHOLDER')
    if result.get('record_integrity_failure') is not False: return stop('RECORD_INTEGRITY_UNPROVEN')
    if diagnostic.get('h105_status')!='COMPLETED': return stop('H105_NOT_COMPLETED')
    keys=('display_count','record_added','candidate_count','universe_count')
    if any(type(result.get(k)) is not int or result[k]<0 for k in keys): return stop('RUN_COUNTS_INVALID')
    diagnostic.update({k:result[k] for k in keys})
    if not (0<len(candidate)==result['candidate_count']<=result['universe_count'] and result['display_count']<=len(candidate)):
        return stop('CANDIDATE_COUNT_MISMATCH')
    if not {'股票代號','K線最後交易日'}.issubset(candidate.columns): return stop('CANDIDATE_BAR_COLUMNS_MISSING')
    def parsed(v):
        try: return date.fromisoformat(str(v).strip()[:10]).isoformat()
        except (ValueError,TypeError): return None
    bars={}
    for row in candidate[['股票代號','K線最後交易日']].to_dict('records'):
        code=_code(row['股票代號']); bar=parsed(row['K線最後交易日'])
        if not code or code in bars: return stop('CANDIDATE_ID_INVALID_OR_DUPLICATE')
        if bar and bar>day: return stop('CANDIDATE_FUTURE_BAR')
        bars[code]=bar
    audit=tables.get('audit')
    cols=['股票代號','H110行情交易日','H110研究資訊截止日','H110研究模式']
    if not isinstance(audit,pd.DataFrame) or audit.empty or not set(cols).issubset(audit.columns): return stop('AUDIT_COLUMNS_MISSING')
    audit_days={}; modes=set()
    for row in audit[cols].to_dict('records'):
        code=_code(row['股票代號']); bar=parsed(row[cols[1]]); cutoff=parsed(row[cols[2]])
        if not code or code not in bars: return stop('AUDIT_CODE_UNBOUND')
        if not bar or bars[code]!=bar: return stop('AUDIT_BAR_UNBOUND')
        if cutoff!=day: return stop('AUDIT_RESEARCH_DAY_MISMATCH')
        modes.add(str(row[cols[3]])); audit_days[code]=bar
    diagnostic['audit_current']=sum(v==day for v in audit_days.values())
    diagnostic['audit_older']=sum(v<day for v in audit_days.values())
    if not diagnostic['audit_current']: return stop('NO_CURRENT_AUDIT_BAR')
    if len(modes)!=1 or not modes.issubset({'LIVE_EXPLICIT','LIVE_SAME_DAY','LIVE_DATED_METADATA'}): return stop('AUDIT_MODE_NOT_LIVE')
    if not isinstance(health,pd.DataFrame) or not {'項目','數值'}.issubset(health.columns): return stop('AUTHORITY_COUNTS_MISSING')
    counts=dict(zip(health['項目'],health['數值']))
    labels=('原候選去重數','A認證黑馬研究','B待驗證觀察','C稽核候選','禁止新倉／隔離觀察')
    try: total,a,b,c,blocked=(int(counts[k]) for k in labels)
    except (KeyError,ValueError,TypeError): return stop('AUTHORITY_COUNTS_MISSING')
    merged=_merge_sources(tables)
    if a or b or c<0 or blocked<0 or total!=c+blocked or total!=len(merged) or not set(merged).issubset(bars) or not set(audit_days).issubset(merged): return stop('AUTHORITY_PARTITION_UNPROVEN')
    proof={'schema':'H260-EMPTY-2','market_day':day,'research_day':day,'audit_count':len(audit_days),
           'candidate_count':len(bars),'universe_count':result['universe_count'],'mode':next(iter(modes)),
           'audit_current':diagnostic['audit_current'],'audit_older':diagnostic['audit_older'],
           'authority_audited':total,'authority_c':c,'authority_blocked':blocked,
           'candidate_current':sum(v==day for v in bars.values()),
           'candidate_older':sum(v is not None and v<day for v in bars.values()),
           'candidate_missing':sum(v is None for v in bars.values())}
    if not valid_empty_evidence(proof,day): return stop('PROOF_COUNTS_INVALID')
    diagnostic['empty_reason']='H126_EMPTY_AUDIT_VERIFIED'
    diagnostic['authority_audited']=total
    return proof

def evidence_date_diagnostics(rows, candidate, day):
    """Aggregate only dates/counts, never codes or arbitrary provider text."""
    def parse(value):
        try: return date.fromisoformat(str(value).strip()[:10])
        except (ValueError, TypeError): return None
    expected = date.fromisoformat(day)
    dates = [parse(r.get('H126研究資訊截止日')) for r in rows]
    bars = ([parse(v) for v in candidate['K線最後交易日']]
            if isinstance(candidate,pd.DataFrame) and 'K線最後交易日' in candidate else [])
    observed = [d for d in bars if d is not None]
    return {'evidence_rows':len(rows), 'evidence_missing':sum(d is None for d in dates),
            'evidence_old':sum(d is not None and d<expected for d in dates),
            'evidence_future':sum(d is not None and d>expected for d in dates),
            'evidence_current':sum(d==expected for d in dates),
            'candidate_bar_current':sum(d==expected for d in bars),
            'candidate_bar_missing':sum(d is None for d in bars),
            'candidate_bar_latest':max(observed).isoformat() if observed else 'UNKNOWN',
            'expected_day':day}


def seal_scheduled_decision(result: dict, namespace: dict[str, Any], *,
                            now: datetime | None = None, root: Path | None = None,
                            config: dict | None = None, transport: Any = None,
                            eod_checker: Any = verified_eod,
                            allow_direct_manual: bool = False,
                            scheduled_research_day: str | None = None) -> dict[str, Any]:
    """Seal only the *same scheduled execution*, never a saved/previous scan.

    All closures and disk/remote clients may be injected for offline tests. A
    successful Page07 scan and a successful H134 seal remain separate truths.
    """
    clock = now or datetime.now(TW)
    if clock.tzinfo is None:
        return _state('INVALID_CLOCK')
    clock = clock.astimezone(TW)
    if not isinstance(result, dict) or not result.get('ok'):
        return _state('SCAN_FAILED_NO_SEAL')
    ctx = result.get('execution_context')
    if (not isinstance(ctx, dict) or ctx.get('owner') != '07_股神推薦'
            or (ctx.get('trigger') != 'V191中央自動排程'
                and not (allow_direct_manual is True and ctx.get('trigger') == DIRECT_TRIGGER))
            or result.get('execution_owner') != 'pages/7_股神推薦.py'):
        return _state('NOT_CANONICAL_SCHEDULED_RUN')
    manual = ctx.get('trigger') == DIRECT_TRIGGER
    day = clock.date()
    if ctx.get('run_date') != day.isoformat():
        return _state('STALE_RUN_DATE')
    try:
        start = datetime.strptime(str(ctx.get('started_at')), '%Y-%m-%d %H:%M:%S').replace(tzinfo=TW)
    except (ValueError, TypeError):
        return _state('RUN_TIME_MISSING')
    elapsed = (clock - start).total_seconds()
    if elapsed < 0 or elapsed > 3600:
        return _state('RUN_NOT_CURRENT', elapsed_seconds=round(elapsed))
    scheduled_research = (not manual and scheduled_research_day == day.isoformat() and start.time() < time(18,15))
    if manual or scheduled_research:
        # A label or previous scan alone cannot authorize the independent path.
        try:
            same = namespace['__headless_st__'].session_state.get(namespace['_k']('recommend_execution_context_v191'), {})
            if not isinstance(same, dict) or not ctx.get('run_id') or any(same.get(k)!=ctx.get(k) for k in ('owner','trigger','run_id','run_date','started_at')):
                return _state('SESSION_SCAN_ID_MISMATCH')
        except (KeyError, AttributeError, TypeError):
            return _state('SESSION_SCAN_ID_MISMATCH')
        # A scan that started before EOD must not become a final EOD decision
        # merely because the clock crossed the close during execution.
        if not is_session(day) or start.time() < time(15,0):
            return _state('MANUAL_RESEARCH_SCAN_EOD_NOT_DUE' if manual else 'SCHEDULED_RESEARCH_SCAN_EOD_NOT_DUE', scan_ok=True, seal_required=False,
                          eod_status=('CLOSED_HOLIDAY' if is_announced_closed(day) else 'CLOSED_WEEKEND') if not is_session(day) else 'WAIT_FOR_MARKET_CLOSE',
                          run_id=ctx['run_id'], research_day=day.isoformat())
    checker = eod_checker(Path(root or Path(__file__).resolve().parent), day, now=clock)
    if checker.get('status') != 'EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED':
        # The official collector explicitly distinguishes normal publication
        # delay from corrupt or missing-after-cutoff evidence. Do not waive the
        # latter, even for an early research scan crossing the cutoff.
        if ((manual or scheduled_research) and start.time()<time(18,15)
                and clock.time()<time(18,15) and is_session(day)
                and checker.get('status')=='EOD_NOT_VERIFIED'
                and checker.get('recovery_status')=='WAIT_FOR_OFFICIAL_EOD_1815'):
            return _state('MANUAL_RESEARCH_SCAN_EOD_NOT_DUE' if manual else 'SCHEDULED_RESEARCH_SCAN_EOD_NOT_DUE',
                          scan_ok=True,seal_required=False,eod_status='WAIT_FOR_OFFICIAL_EOD_1815',
                          run_id=ctx['run_id'],research_day=day.isoformat())
        return _state('MARKET_DAY_UNVERIFIED', eod_status=checker.get('status', 'UNKNOWN'),
                      missing=checker.get('missing',''),recovery_status=checker.get('recovery_status',''),
                      source_days=checker.get('source_days',{}), initial_days=checker.get('initial_days',{}), dated_attempts=checker.get('dated_attempts',{}), source_diagnostics=checker.get('source_diagnostics',{}))
    if now is None:
        clock=datetime.now(TW)
        if clock.date()!=day or not 0<=(clock-start).total_seconds()<=3600:
            return _state('RUN_NOT_CURRENT_AFTER_EOD_CHECK')
    try:
        st = namespace['__headless_st__']
        key = namespace['_k']
        session = st.session_state
        same = session.get(key('recommend_execution_context_v191'), {})
        if not isinstance(same, dict) or same.get('run_id') != ctx.get('run_id') or not ctx.get('run_id'):
            return _state('SESSION_SCAN_ID_MISMATCH')
        candidate = session.get(key('candidate_diagnosis_store'))
        if not isinstance(candidate, pd.DataFrame) or candidate.empty:
            return _state('NO_CURRENT_CANDIDATE_EVIDENCE')
        compact_key = namespace['H85_H79_CORE_SESSION_KEY']
        raw = session.get(key(compact_key))
        raw = namespace['_h90_normalize_core_snapshot'](raw)
        validate = namespace.get('validate_h97_core_for_scan')
        if not raw or not callable(validate):
            return _state('H97_CURRENT_CORE_MISSING')
        valid, why = validate(raw, candidate, run_id=ctx['run_id'], require_audit=True)
        if not valid:
            return _state('H97_CURRENT_CORE_REJECTED', reason=str(why)[:160])
        tables = namespace['_h85_decode_h79_core_tables'](raw)
        if (not isinstance(tables, dict) or not tables or
                not any(isinstance(tables.get(k), pd.DataFrame) and not tables[k].empty
                        for k in ('audit', 'h112_audit_radar', 'waiting', 'research'))):
            return _state('CURRENT_H126_INPUT_MISSING')
        from godpick_h260_frame_contract import normalize_frame, normalize_tables, EvidenceColumnConflict
        try:
            candidate, candidate_duplicates = normalize_frame(candidate)
            tables, core_duplicates = normalize_tables(tables)
            sector, sector_duplicates = normalize_frame(session.get(key('category_strength_store')))
        except EvidenceColumnConflict:
            return _state('H138_EVIDENCE_COLUMN_CONFLICT', scan_ok=True, h105_status='INPUT_CONFLICT')
        diagnostic = {'candidate_duplicate_columns': candidate_duplicates,
                      'core_duplicate_columns': core_duplicates, 'sector_duplicate_columns': sector_duplicates}
        decorator = namespace.get('decorate_h94_decision_tables')
        if callable(decorator):
            tables = decorator(tables, candidate_df=candidate,
                               scan_report=session.get(key('scan_quality_report'), {}),
                               sector_df=sector)
            health = tables.get('health')
            if isinstance(health, pd.DataFrame) and {'項目','數值'}.issubset(health.columns):
                statuses = dict(zip(health['項目'], health['數值']))
                diagnostic['h105_status'] = str(statuses.get('H260R4 H105 status', 'NOT_REPORTED'))
                diagnostic['h105_error_type'] = str(statuses.get('H260R4 H105 error type', 'NONE'))
                if diagnostic['h105_status'] == 'FAILED':
                    if diagnostic['h105_error_type'] == 'SyntaxError':
                        from godpick_h258r23_deploy_guard import syntax_receipt
                        meta = {k: statuses.get(k) for k in ('h105_error_file','h105_error_line','h105_python')}
                        if syntax_receipt(meta): diagnostic.update(meta)
                    return _state('H138_H105_RESEARCH_FAILED', scan_ok=True, **diagnostic)
        authority_tables = attach_authority(tables)
        authority = authority_tables.get('h126_authority')
        if not isinstance(authority, pd.DataFrame) or authority.empty:
            return _state('H126_NO_AUTHORITY')
        empty_proof = None
        if len(authority)==1 and authority.iloc[0].get('H126認證資格')=='NO_QUALIFIED':
            if callable(decorator) or 'K線最後交易日' in candidate.columns:
                empty_proof = empty_authority_proof(result,tables,authority,authority_tables.get('h126_health'),candidate,day.isoformat(),diagnostic)
            else:
                empty_proof = empty_scan_proof(result,tables,authority,day.isoformat())
                diagnostic['empty_reason']='LEGACY_EMPTY_VERIFIED' if empty_proof else 'LEGACY_EMPTY_UNPROVEN'
        bundle = build_snapshot(authority, research_day=day,
                                source=DIRECT_SOURCE if manual else 'SCHEDULED_PAGE07_H126', captured_at=clock,
                                empty_scan_evidence=empty_proof)
        freshness = bundle['payload']['freshness']
        if freshness not in ('REPORTED_DAY_MATCHES_UNVERIFIED', EMPTY_FRESHNESS):
            rows = bundle['payload']['rows']
            return _state('H126_EVIDENCE_NOT_CURRENT', freshness=freshness, scan_ok=True,
                          **evidence_date_diagnostics(rows,candidate,day.isoformat()),
                          empty_audit_status='NOT_PROVEN' if not rows else 'NOT_APPLICABLE', **diagnostic)
        if transport is None:
            receipt = archive_once(bundle, config=config)
        else:
            receipt = archive_once(bundle, config=config, transport=transport)
        return _state('REMOTE_CONFIRMED' if receipt.get('confirmed') else 'REMOTE_UNCONFIRMED',
                      confirmed=bool(receipt.get('confirmed')), path=receipt.get('path', ''),
                      remote_status=receipt.get('status', ''), research_day=day.isoformat(),
                      research_count=int(bundle['payload']['summary'].get('研究股', 0)),
                      run_id=ctx['run_id'], freshness=freshness, scan_ok=True, seal_required=True,
                      empty_scan_evidence=empty_proof,
                      **diagnostic,
                      source_type=DIRECT_SOURCE if manual else 'SCHEDULED_PAGE07_H126',
                      source_days=checker.get('source_days',{}), initial_days=checker.get('initial_days',{}), dated_attempts=checker.get('dated_attempts',{}), source_diagnostics=checker.get('source_diagnostics',{}))
    except (ValueError, TypeError, KeyError, AttributeError) as exc:
        return _state('H138_GUARDED_BUILD_FAILED', reason=type(exc).__name__)
