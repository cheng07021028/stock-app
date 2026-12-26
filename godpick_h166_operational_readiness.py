# -*- coding: utf-8 -*-
"""V191-H166 | conservative, side-effect-free production readiness scoreboard.

Separates job execution, same-day verified market context, H126 transaction
permission and actual out-of-sample trade performance. A heartbeat is never a
recommendation, and a research ranking is never a hit-rate estimate.
"""
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure

from datetime import date, datetime, timedelta
from typing import Any, Mapping
from zoneinfo import ZoneInfo
from godpick_h259_r8_completion import saved_seal_day, final_slot_gaps

VERSION = 'V191-H166-OPERATIONAL-READINESS'
_TW = ZoneInfo('Asia/Taipei')
_REQUIRED = ('stock_master', 'macro_full', 'official_factors', 'super_ai_context', 'watchlist_runtime')


def _as_date(v: Any) -> date | None:
    if isinstance(v, datetime):
        return v.date()
    if isinstance(v, date):
        return v
    text = str(v or '').strip().replace('/', '-')
    try:
        return date.fromisoformat(text[:10])
    except (ValueError, TypeError):
        return None


def expected_finished_session(now: datetime | None = None) -> date:
    """Conservative business-day reference, not a Taiwan exchange holiday calendar."""
    t = (now or datetime.now(_TW)).astimezone(_TW)
    from datetime import time
    return expected_session(t, time(17))


def context_evidence(context: Mapping[str, Any] | None, now: datetime | None = None) -> dict[str, Any]:
    """Market/TAIFEX freshness requires a consistent confirmed session.

    API 'verified' only establishes source parsing; the date still must match
    the latest expected complete Taiwan market session (weekdays-only proxy).
    """
    context = context if isinstance(context, Mapping) else {}
    margin = context.get('market_margin') or {}
    margin = margin if isinstance(margin, Mapping) else {}
    tai = context.get('taifex') or {}
    tai = tai if isinstance(tai, Mapping) else {}
    # Distinct official release windows: TAIFEX institutional/PCR feed is
    # generally published after the afternoon market; TWSE margin sometimes
    # settles later in the evening. Never demand unpublished margin data at 17h,
    # or silently treat yesterday's TAIFEX as current after the release window.
    t = (now or datetime.now(_TW)).astimezone(_TW)
    wanted = expected_finished_session(now)
    from datetime import time
    margin_expected = expected_session(t, time(21,30))
    taifex_expected = expected_session(t, time(16,30))
    margin_day = _as_date(margin.get('TWSE融資券資料日期'))
    pcr_day = _as_date(tai.get('TAIFEX_PCR資料日期'))
    fut_day = _as_date(tai.get('TAIFEX期貨資料日期'))
    stocks = context.get('margin_by_stock') or {}
    stocks = stocks if isinstance(stocks, Mapping) else {}
    count = len(stocks)
    coverage = context.get('source_coverage') or {}
    coverage = coverage if isinstance(coverage, Mapping) else {}
    # Existing H158 snapshots predate explicit TPEx counters. Reconstruct a
    # conservative old-snapshot coverage estimate from each stock's market tag.
    tpex_count = int(coverage.get('TPEx融資券檔數') or 0) if coverage else sum(
        isinstance(v, Mapping) and str(v.get('市場別') or '') in {'上櫃', 'TPEx'}
        for v in stocks.values())
    try:
        from godpick_h158_taifex_openapi import complete as official_complete
        official = official_complete(dict(tai), now=now)
    except (ImportError, ValueError, TypeError):
        official = False
    strict=coverage.get('margin_schema')=='H258R7_DATED_BOTH_MARKETS'
    tpex_day=_as_date(margin.get('TPEx融資券資料日期'))
    if strict:
        valid_rows=[v for v in stocks.values() if isinstance(v,Mapping) and v.get('市場別')=='上櫃' and _as_date(v.get('資料日期'))==tpex_day and tpex_day is not None and all(isinstance(v.get(k),(int,float)) and not isinstance(v.get(k),bool) and 0<=v[k]<float('inf') for k in ('融資前日餘額張','融資今日餘額張','融券前日餘額張','融券今日餘額張'))]
        tpex_count=min(tpex_count,len(valid_rows))
    margin_aligned=(not strict or (margin_day==tpex_day==margin_expected and _as_date(coverage.get('TPEx資料日'))==tpex_day))
    good = bool(margin_aligned and count >= 100 and tpex_count >= 30 and official and margin_day and pcr_day and fut_day
                and margin_day == margin_expected
                and pcr_day == taifex_expected and fut_day == taifex_expected)
    missing = []
    if count < 100:
        missing.append(f'融資券個股樣本 {count}<100')
    if tpex_count < 30:
        missing.append(f'TPEx上櫃融資券覆蓋不足（{tpex_count}檔）；不可僅用TWSE宣稱全市場情境完成')
    if not margin_aligned:
        missing.append(f'TPEx／TWSE融資券日期未對齊：上櫃 {tpex_day or "未知"}、上市 {margin_day or "未知"}、預期 {margin_expected}')
    if not official:
        missing.append('TAIFEX官方PCR／外資TX淨未平倉數值未完全核實')
    for label, d, required in [
        ('融資券', margin_day, margin_expected),
        ('PCR', pcr_day, taifex_expected),
        ('外資臺指期', fut_day, taifex_expected),
    ]:
        if d is None or d != required:
            missing.append(f'{label}資料日 {d.isoformat() if d else "未知"}，預期至少 {required.isoformat()}')
    return {
        'verified': good,
        'reference_day': wanted.isoformat(),
        'margin_expected_day': margin_expected.isoformat(),
        'taifex_expected_day': taifex_expected.isoformat(),
        'margin_day': margin_day.isoformat() if margin_day else '',
        'pcr_day': pcr_day.isoformat() if pcr_day else '',
        'futures_day': fut_day.isoformat() if fut_day else '',
        'stock_count': count,
        'tpex_count': tpex_count,
        'tpex_margin_day': tpex_day.isoformat() if tpex_day else '',
        'reasons': missing,
    }


def evaluate_operational_readiness(settings: Mapping[str, Any] | None,
                                   status: Mapping[str, Any] | None,
                                   context: Mapping[str, Any] | None = None,
                                   now: datetime | None = None,
                                   records_state: Mapping[str, Any] | None = None) -> dict[str, Any]:
    settings = settings if isinstance(settings, Mapping) else {}
    status = status if isinstance(status, Mapping) else {}
    records_state = records_state if isinstance(records_state, Mapping) else {}
    jobs = status.get('jobs') or {}
    jobs = jobs if isinstance(jobs, Mapping) else {}
    refer = expected_finished_session(now)
    evidence = context_evidence(context, now=now)
    failures = []
    advisories = []
    if not settings.get('enabled'):
        failures.append('中央總開關已停用；Worker 喚醒不會進行正式到期工作')
    # A current completed *success* is required for each essential upstream.
    missing_status = []
    for name in _REQUIRED:
        data = jobs.get(name) or {}
        data = data if isinstance(data, Mapping) else {}
        ok = (str(data.get('last_status') or '') == 'SUCCESS'
              and (_as_date(data.get('last_success_at')) or date.min) >= refer)
        # Preserve historical failed receipts; use prior actual success only
        # if the newer attempt was on an announced closure, not a real session.
        last_run = _as_date(data.get("last_run_at"))
        last_success = _as_date(data.get("last_success_at"))
        if (not ok and last_run and last_run > refer and not is_session(last_run)
                and has_announced_closure(refer,last_run) and last_success == refer):
            ok = True
            advisories.append(f"{name}：休市日歷史回執保留；最近交易日成功仍有效，資料另行核實。")
        if not ok:
            missing_status.append(name)
    if missing_status:
        failures.append('必要資料工作未具有足夠新的 SUCCESS：' + ', '.join(missing_status))
    if not evidence['verified']:
        failures.append('SuperAI來源／同日資料不完整：' + '；'.join(evidence['reasons'][:4]))
    rec = jobs.get('godpick_recommendation') or {}
    rec = rec if isinstance(rec, Mapping) else {}
    result = str(rec.get('last_status') or '')
    last_ok = _as_date(rec.get('last_success_at'))
    sealed_day = saved_seal_day(rec.get('h259r8_last_scheduled_seal'))
    # Legacy last_success remains visible but is not a new verified seal.
    # A valid scheduled receipt is independent of optional batch warnings.
    seal_fresh = sealed_day == refer.isoformat()
    latest_attempt = rec.get('h259r8_last_scheduled_attempt') or {}
    if not isinstance(latest_attempt, Mapping): latest_attempt = {}
    legacy_fresh = not latest_attempt and not (rec.get('h248_diagnostic') or {}).get('force') and result == 'SUCCESS' and bool(last_ok and last_ok == refer)
    rec_fresh = seal_fresh or legacy_fresh
    if not rec_fresh:
        failures.append(f'07推薦未達最近完成交易日成功：{result or "尚無結果"}｜最近成功：{sealed_day or last_ok or "無"}')
    elif seal_fresh and latest_attempt.get('confirmed') is False and str(latest_attempt.get('slot') or '')[:10] == refer.isoformat():
        failures.append('07已有本期成功封存，但較新的自動嘗試未核實；保留原封存日期，最新工作仍須查核。')
    elif result != 'SUCCESS':
        advisories.append('07當期正式封存已核實；最近工作仍有警示或失敗，請查實際回執。')
    if legacy_fresh and not seal_fresh:
        advisories.append('舊版SUCCESS紀錄尚無R8獨立封存回執，不等於新封存驗收。')
    gaps = final_slot_gaps(settings,status,refer.isoformat(),(now or datetime.now(_TW)).astimezone(_TW))
    if gaps:
        advisories.append(f'最近完成交易日有 {len(gaps)} 項最終時段未見回執；核對中央Actions及Windows喚醒，不補造歷史封存。')
    # Pending means remote durability is not confirmed; never imply data loss.
    pending = records_state.get('github_pending') is True
    if pending:
        advisories.append('08歷史 GitHub 備份尚待遠端驗證，不能稱為已完成永久同步')
    return {
        'ready_for_current_research': not failures,
        'status': 'NOT_READY' if failures else 'READY_FOR_RESEARCH_ONLY',
        'reference_day': refer.isoformat(),
        'scheduler_enabled': bool(settings.get('enabled')),
        'super_ai': evidence,
        'recommendation_status': result or 'UNKNOWN',
        'last_recommendation_success': sealed_day or (last_ok.isoformat() if last_ok else ''),
        'last_scheduled_seal_day': sealed_day,
        'scheduled_seal_current': seal_fresh,
        'final_slot_gaps': gaps,
        'blockers': failures,
        'advisories': advisories,
        'h126_trade_authority': 'NOT_EVALUATED_HERE',
        'out_of_sample_performance': 'NOT_VERIFIED',
        'notice': 'READY_FOR_RESEARCH_ONLY不等於H126允許買進；未經獨立樣本外績效測試，不得宣稱隔日命中率。',
    }


__all__ = ['VERSION', 'expected_finished_session', 'context_evidence', 'evaluate_operational_readiness']
