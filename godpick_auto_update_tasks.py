# -*- coding: utf-8 -*-
"""V191 central automation task adapters.

Every adapter reuses existing production services/page business functions so the
scheduled result is the same data contract as a manual button press.  No task
clears caches/settings or deletes data.
"""
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure

from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any, Callable
from zoneinfo import ZoneInfo
import json
import time

import pandas as pd

BASE_DIR = Path(__file__).resolve().parent
TZ = ZoneInfo("Asia/Taipei")


def _now() -> str:
    return datetime.now(TZ).strftime("%Y-%m-%d %H:%M:%S")


def _report(ok: bool, message: str, *, details: Any = None, changed_files: list[str] | None = None, started: float | None = None, warning: bool = False) -> dict[str, Any]:
    return {
        "ok": bool(ok),
        "warning": bool(warning and ok),
        "message": str(message or ""),
        "details": details if details is not None else {},
        "changed_files": list(changed_files or []),
        "finished_at": _now(),
        "duration_seconds": round(time.perf_counter() - started, 3) if started is not None else None,
    }


def task_stock_master(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    try:
        from stock_master_service import refresh_stock_master
        df, msgs = refresh_stock_master(sync_github=True, require_remote=True)
        receipt = df.attrs.get("h259_master_receipt", {}) if isinstance(df, pd.DataFrame) else {}
        code = receipt.get("code", "UNPROVEN")
        counts = receipt.get("counts", {})
        n = len(df) if isinstance(df, pd.DataFrame) else 0
        ok = n >= 1000 and code == "VERIFIED" and receipt.get("github_verified") is True
        msg = f"H259R7H2 MASTER {code}｜rows {n}｜TWSE {int(counts.get('上市',0))}｜TPEX {int(counts.get('上櫃',0))}｜ESB {int(counts.get('興櫃',0))}"
        from godpick_h250r6_monitor import master_source_suffix, master_identity_suffix, master_transition_suffix
        msg += master_source_suffix(receipt.get("sources")) + master_identity_suffix(receipt.get("identity")) + master_transition_suffix(receipt.get("transitions"))
        return _report(ok, msg, details={"master_receipt": receipt}, changed_files=["stock_master_cache.json"] if ok else [], started=t0)
    except Exception as exc:
        return _report(False, "H259R7H2 MASTER ADAPTER_ERROR｜rows 0｜TWSE 0｜TPEX 0｜ESB 0", details={"error_type": type(exc).__name__}, started=t0)



def task_macro_full(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Exact Page0 V70 one-click: TWSE/TPEx/institutional/US/TAIFEX/overnight + bridge."""
    t0 = time.perf_counter()
    try:
        from godpick_headless_page_loader import load_page_namespace
        from godpick_h258r9_execution import stage, remaining, budget_exhausted, BUDGET_CODE
        stage("載入大盤引擎")
        ns = load_page_namespace("pages/0_大盤走勢.py", base_dir=BASE_DIR)
        fn = ns.get("_v70_run_one_click_update_and_write")
        if not callable(fn):
            return _report(False, "大盤頁 V70 一鍵更新函式未載入", started=t0)
        today = datetime.now(TZ).date()
        extras: dict[str, Any] = {}
        # Page0 manual items that are not duplicated by V70 but are useful to the
        # next-day model are also refreshed before the bridge is written.
        if remaining() and callable(ns.get("_v45_write_neutral_event_cache")):
            try:
                stage("事件安全快取")
                eok, emsg = ns["_v45_write_neutral_event_cache"]()
                extras["event_safety_cache"] = {"ok": bool(eok), "message": str(emsg)}
            except Exception as exc:
                extras["event_safety_cache"] = {"ok": False, "message": str(exc)}
        if remaining() and callable(ns.get("_batch_fetch_close_cache")):
            try:
                stage("20日收盤增量補值")
                added, messages = ns["_batch_fetch_close_cache"](today, days=20)
                extras["close_20d_backfill"] = {"ok": True, "added": int(added or 0), "messages": list(messages or [])[-20:]}
            except Exception as exc:
                extras["close_20d_backfill"] = {"ok": False, "message": str(exc)}
        if not remaining():
            return _report(False, BUDGET_CODE + "：大盤前置已達時間預算，未啟動後續更新；保留已完成快取", details={"v191_extra_page0_updates": extras, "h258r10_budget_exhausted": True}, started=t0)
        result = fn(today)
        stage("大盤結果驗證")
        if isinstance(result, dict):
            result["v191_extra_page0_updates"] = extras
        ok = bool(result.get("all_required_updated") and result.get("all_required_written")) if isinstance(result, dict) else False
        failed = result.get("failed_items", []) if isinstance(result, dict) else []
        # A completed stage is never interrupted to enforce a budget. If all
        # required steps really succeeded, keep that verdict even if slow.
        exhausted = budget_exhausted()
        msg = "大盤全頁必要更新、20日收盤補值與股神橋接完成" if ok else f"大盤更新部分失敗：{len(failed)} 項"
        if exhausted and not ok:
            msg = BUDGET_CODE + "：大盤部分工作未完成，保留既有資料；獨立工作可續跑｜" + msg
        if isinstance(result, dict):
            result['h258r10_budget_exhausted'] = exhausted
        return _report(ok, msg, details=result, changed_files=[
            "market_snapshot.json", "macro_mode_bridge.json", "macro_trend_records.json",
            "macro_market_close_cache.json", "macro_institutional_cache.json", "macro_taifex_cache.json",
            "macro_us_market_cache.json", "macro_otc_cache.json", "overnight_global_market_cache.json", "macro_news_event_cache.json",
        ], started=t0)
    except Exception as exc:
        return _report(False, f"大盤全項自動更新失敗：{type(exc).__name__}: {exc}", started=t0)


def task_official_factors(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Refresh official factors and verify the *content* business date.

    V191 hotfix2 prevents a successful HTTP/save operation from being reported
    as scheduler SUCCESS when the official cache itself did not advance.
    """
    t0 = time.perf_counter(); cfg = cfg or {}
    try:
        from godpick_system_health_service import load_schedule_settings, run_official_factor_update_once
        from official_factor_service import load_factor_cache, _factor_payload_business_date
        from godpick_official_release_timing import evaluate_twse_t86_release_timing
        official = dict(load_schedule_settings() or {})
        official.update(cfg.get("official_options", {}) if isinstance(cfg.get("official_options"), dict) else {})
        official["enabled"] = True
        result = run_official_factor_update_once(official, push_github=True)

        cache = load_factor_cache(force_authority_restore=False)
        official_date = _factor_payload_business_date(cache)
        market = {}
        try:
            market = json.loads((BASE_DIR / "market_snapshot.json").read_text(encoding="utf-8-sig"))
            if not isinstance(market, dict): market = {}
        except Exception:
            market = {}
        market_date = str(
            market.get("market_date") or market.get("twse_data_date") or market.get("otc_data_date")
            or market.get("data_date") or ""
        ).strip()[:10]
        timing = evaluate_twse_t86_release_timing(
            market_date=market_date, official_date=official_date, now=datetime.now(TZ)
        )
        timing_ok = bool(
            timing.get("phase") == "T0_READY" or timing.get("t1_is_normal_now")
        )
        fetch_ok = bool(result.get("ok"))
        content_ok = bool(official_date and market_date and timing_ok)
        ok = bool(fetch_ok and content_ok)
        details = dict(result) if isinstance(result, dict) else {"raw_result": result}
        details["business_date_validation"] = {
            "market_date": market_date, "official_date": official_date, **timing
        }
        if ok:
            msg = f"官方因子更新完成且內容日期驗證通過：官方 {official_date}／市場 {market_date}｜{timing.get('headline','')}"
        elif fetch_ok:
            msg = (
                f"官方因子抓取/保存完成，但內容日期未通過新鮮度驗證：官方 {official_date or '未驗證'}／"
                f"市場 {market_date or '未驗證'}｜{timing.get('headline') or timing.get('detail') or '內容日期未前進'}；不得列為SUCCESS"
            )
        else:
            msg = str(result.get("message") or "官方因子更新失敗")
        return _report(ok, msg, details=details, changed_files=["official_factors_cache.json", "official_factors_update_log.json"], started=t0)
    except Exception as exc:
        return _report(False, f"官方因子更新失敗：{type(exc).__name__}: {exc}", started=t0)


def task_super_ai_context(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0 = time.perf_counter(); cfg = cfg or {}
    try:
        from godpick_super_ai_market_context import refresh_super_ai_market_context
        payload, diagnostics = refresh_super_ai_market_context(fetch_etf=bool(cfg.get("fetch_etf", True)), unattended=True)
        from godpick_h166_operational_readiness import context_evidence
        from datetime import datetime as _dt
        from zoneinfo import ZoneInfo as _ZoneInfo
        now = _dt.now(_ZoneInfo("Asia/Taipei"))
        evidence = context_evidence(payload, now=now)
        complete = bool(evidence["verified"])
        margin_count = evidence["stock_count"]
        partial = margin_count > 0 or bool((payload or {}).get("taifex")) or bool(((payload or {}).get("etf") or {}).get("ETF有效檔數"))
        refresh = (payload or {}).get("h188_refresh") or {}
        persisted = str(refresh.get("persistence") or "")
        confirmed = persisted == "REMOTE_CONFIRMED"
        retained = refresh.get("status") == "RETAINED_PREVIOUS"
        if complete and confirmed and not retained:
            msg = "SuperAI同交易日官方資料核實且遠端永久保存完成｜" + evidence["reference_day"]
        elif partial:
            msg = "SuperAI來源部分有效，但未通過同日或永久保存驗證：" + "；".join(evidence["reasons"][:5])
            if retained: msg += "｜本次來源失敗，保留舊快照"
            if not complete:
                proof_diag = [str(x) for x in diagnostics if 'H258R4' in str(x) or 'H258R7' in str(x)]
                if proof_diag: msg += '｜' + '；'.join(proof_diag)[-420:]
        else:
            msg = "SuperAI融資券、期貨、PCR、ETF均未取得足夠資料；不覆蓋舊權威"
        if partial and not confirmed:
            msg += "｜持久化=" + (persisted or "未知")
        for item in diagnostics:
            if __import__("re").fullmatch(r"H260R16 SUPERAI_RECOVERY (?:CURRENT|HISTORY|NO_AUTHORITY|HISTORY_UNAVAILABLE|NO_CURRENT_PROOF|READ_UNAVAILABLE|CLOCK_CHANGED)",str(item)):
                msg += "｜"+str(item)
        from godpick_h250r6_monitor import superai_evidence_suffix
        msg += superai_evidence_suffix(evidence, refresh, diagnostics)
        # Partial official evidence remains WARNING for the scheduler (not a
        # fully trusted SUCCESS dependency), but can be inspected/retried.
        meaningful = bool(partial and (confirmed or retained or refresh.get("status") == "PARTIAL_NOT_PUBLISHED"))
        return _report(meaningful, msg, details={
            "diagnostics": diagnostics[-30:], "evidence": evidence, "refresh": refresh,
            "taifex": (payload or {}).get("taifex", {}),
            "etf": (payload or {}).get("etf", {}), "complete": complete,
        }, changed_files=["super_ai_market_context.json"] if confirmed and not retained else [],
            started=t0, warning=not complete or retained or not confirmed)

    except Exception as exc:
        return _report(False, f"SuperAI市場情境更新失敗：{type(exc).__name__}: {exc}", started=t0)


def _require_headless_callables(ns: dict[str, Any], page_name: str, names: list[str]) -> None:
    missing = [name for name in names if not callable(ns.get(name))]
    if missing:
        raise RuntimeError(
            f"{page_name} headless載入不完整，缺少可呼叫函式：{', '.join(missing)}；"
            "請檢查 APP_AUTH_GUARD_V84 與 headless loader 相容性"
        )


def _ensure_records_authority_safe() -> tuple[list[dict[str, Any]], list[str], bool]:
    """Resolve/repair Page08 history before any scheduled history-based job.

    V191-H3 treats an accidental 0/4-row full replacement as a data-integrity
    incident.  All scheduled consumers (latest price, performance, T+1 and AI
    learning) must pass through the same authority recovery gate before reading
    recommendation history, so a force-all run repairs history early instead of
    propagating an empty dataset into downstream truth/learning files.
    """
    try:
        from godpick_persistence_service import ensure_records_local_authority_current
        rows, msgs, restored = ensure_records_local_authority_current()
        # H241: even nonempty rows may be a read-only fallback after a failed
        # remote head read. Never spend a whole market scan on such a snapshot.
        from godpick_persistence_service import records_authority_verification_h240
        verification=records_authority_verification_h240()
        if verification.get("status") != "VERIFIED":
            return [], [*list(msgs or []), "H243 GitHub推薦權威未核實；實際筆數未知；暫停所有歷史寫入"], False
        return list(rows or []), list(msgs or []), bool(restored)
    except ModuleNotFoundError as import_exc:
        # The repository smoke environment may omit Streamlit; production does
        # not take this fallback.  Keep the guard testable without claiming a
        # remote recovery happened.
        if "streamlit" not in str(import_exc).lower():
            raise
        try:
            payload = json.loads((BASE_DIR / "godpick_records.json").read_text(encoding="utf-8-sig"))
            rows = payload if isinstance(payload, list) else []
        except Exception:
            rows = []
        return list(rows or []), ["headless smoke fallback：僅檢查本機 godpick_records.json"], False


def _load_page8_records():
    rows, msgs, restored = _ensure_records_authority_safe()
    if restored:
        msgs = [*msgs, f"V191-H3：排程執行前已先恢復推薦歷史權威，共 {len(rows)} 筆。"]
    return pd.DataFrame(rows or []), msgs


def task_watchlist_runtime(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter()
    try:
        from godpick_global_update_service import step_watchlist
        res=step_watchlist(BASE_DIR)
        ok=bool(res.get("ok",True))
        return _report(ok,res.get("message") or ("自選股runtime同步完成" if ok else "自選股runtime同步失敗"),details=res,changed_files=["watchlist_runtime_snapshot.json","watchlist_normalized.json"],started=t0)
    except Exception as exc:
        return _report(False,f"自選股runtime同步失敗：{type(exc).__name__}: {exc}",started=t0)


def task_record_latest_price(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Exact Page8 latest price semantics + immediate permanent save."""
    t0 = time.perf_counter(); cfg = cfg or {}
    try:
        from godpick_headless_page_loader import load_page_namespace
        ns = load_page_namespace("pages/8_股神推薦紀錄.py", base_dir=BASE_DIR)
        _require_headless_callables(ns, "Page8", ["_refresh_latest_prices", "_save_records_dual", "save_records_sync_fast"])
        df, load_msgs = _load_page8_records()
        if df.empty:
            return _report(
                False,
                "推薦紀錄最新價已安全暫停：股神推薦歷史未核實或為0筆；V191-H3拒絕把空資料再次保存成權威。",
                details={"load_messages": load_msgs[-30:]}, started=t0,
            )
        from godpick_persistence_service import records_authority_signature
        source_sig = records_authority_signature()
        ensure = ns.get("_ensure_godpick_record_columns")
        if callable(ensure): df = ensure(df)
        st = ns["__headless_st__"]
        st.session_state[ns.get("_k", lambda x:x)("latest_price_batch_size")] = int(cfg.get("batch_size", 100) or 100)
        st.session_state[ns.get("_k", lambda x:x)("records_source_sig")] = source_sig
        updated = ns["_refresh_latest_prices"](df, only_active=bool(cfg.get("only_active", False)))
        summary = dict(getattr(updated, "attrs", {}).get("latest_refresh_summary", {}) or {})
        try:
            save_ok = bool(ns["_save_records_dual"](updated, require_remote_confirm=True))
        except TypeError as _h18_save_type_error:
            # Compatibility for injected legacy smoke adapters; the real Page08
            # callable supports require_remote_confirm and must use it in production.
            if "require_remote_confirm" not in str(_h18_save_type_error):
                raise
            save_ok = bool(ns["_save_records_dual"](updated))
        from godpick_h260_r9_quote_receipt import persistence_receipt, receipt_text
        persistence = persistence_receipt(st.session_state.get(ns.get("_k", lambda x:x)("last_sync_report")), save_ok)
        if persistence["status"] != "VERIFIED" and updated.attrs.get("h260r9_quote_patch") is not None:
            save_ok = False
        success = int(summary.get("success", 0) or 0)
        target = int(summary.get("target", len(updated)) or len(updated))
        ok = bool(save_ok and (success > 0 or target == 0 or int(summary.get("unchanged_price", 0) or 0) > 0))
        fail = int(summary.get("fail", 0) or 0)
        waiting = int(summary.get("waiting_new_trade", 0) or 0)
        waiting_only = bool(target > 0 and waiting == target and fail == target and success == 0 and int(summary.get("preserved_old_price", 0) or 0) == target)
        if waiting_only and save_ok:
            ok = True  # completed safe check; no new quote, still WARNING
        from godpick_h260_r5_completion import quote_wait_only
        safe_wait = bool(save_ok and quote_wait_only(summary))
        if safe_wait:
            ok = True
        # Legacy/incomplete evidence keeps the old warning; only a verified
        # normal wait can change the execution status. The counts are retained.
        msg = f"H259R3 推薦紀錄最新價：目標 {target}／成功 {success}／未更新 {fail}／等待交易 {waiting}／永久同步 {'成功' if save_ok else '失敗'}"
        msg += "｜" + receipt_text(persistence)
        from godpick_h260_r9_quote_receipt import quote_issue_text
        gap_text=quote_issue_text(summary)
        if gap_text:msg+='｜'+gap_text
        if safe_wait:
            msg += "｜H260R5 QUOTE_WAIT_VERIFIED｜正常等待新交易，保留舊價，不計執行故障"
        return _report(ok, msg, details={"summary": summary, "load_messages": load_msgs[-10:],
            "h260r5_quote_wait_verified": safe_wait, "h260r9_quote_persistence": persistence}, changed_files=["godpick_records.json"] if save_ok else [], started=t0,
            warning=fail > 0 and not safe_wait)
    except Exception as exc:
        return _report(False, f"推薦紀錄最新價更新失敗：{type(exc).__name__}: {exc}", started=t0)


def task_record_performance(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0 = time.perf_counter(); cfg = cfg or {}
    try:
        from godpick_perf_fast_update_v77 import update_recommendation_perf_fast_v77
        from godpick_persistence_service import save_records_sync_fast
        authority_rows, authority_msgs, authority_restored = _ensure_records_authority_safe()
        if not authority_rows:
            return _report(
                False,
                "推薦後績效已安全暫停：股神推薦歷史未核實或為0筆；V191-H3先阻止空資料擴散，請完成歷史權威救援。",
                details={"authority_messages": authority_msgs[-30:], "authority_restored": authority_restored},
                started=t0,
            )
        result = update_recommendation_perf_fast_v77(
            json_files=["godpick_records.json", "godpick_calibration_samples.json", "godpick_latest_recommendations.json"], require_identity=True,
            max_records=int(cfg.get("max_records", 2000) or 2000),
            batch_limit=int(cfg.get("batch_limit", 100) or 100),
            max_workers=int(cfg.get("max_workers", 12) or 12),
            stale_minutes=int(cfg["stale_minutes"]) if cfg.get("stale_minutes") is not None else 30,
            process_all=bool(cfg.get("process_all", True)),
        )
        rows, load_msgs, _ = _ensure_records_authority_safe()
        from godpick_persistence_service import records_authority_verification_h240
        if records_authority_verification_h240().get("status") != "VERIFIED" or not (result or {}).get("ok", True):
            return _report(False, "H241 績效權威未確認；不重寫舊紀錄", details={"performance":result,"load_messages":load_msgs[-10:]}, started=t0)
        # H158: background GitHub "queued" is NOT a verified permanent write.
        # Under Actions, request synchronous remote confirmation when Firestore
        # did not confirm, instead of re-running all historical calculations
        # every 10 minutes while the independent H7 outbox eventually succeeds.
        report = save_records_sync_fast(
            rows or authority_rows,
            reason="V191-H158 scheduled Page8 performance + verified save sync",
            require_remote_confirm=True,
        )
        persist_ok = bool(getattr(report, "permanent_ok", False))
        perf_ok = bool((result or {}).get("ok", True))
        ok = bool(perf_ok and persist_ok)
        pending = bool(getattr(report, "github_pending", False))
        failure_hint = (str(getattr(report, "firestore_message", "") or "") + "｜" +
                        str(getattr(report, "github_message", "") or ""))[:650]
        msg = ("推薦後績效更新完成；推薦紀錄永久同步成功（遠端已確認）" if ok else
               "推薦後績效計算完成，但永久同步未確認（保留資料，待H7重試）：" + failure_hint if perf_ok else
               "推薦後績效計算未通過；不宣稱同步完成")
        return _report(ok, msg, details={"performance": result, "authority_messages": authority_msgs[-20:], "authority_restored": authority_restored, "load_messages": load_msgs[-10:], "persistence": getattr(report, "__dict__", str(report)), "github_pending": pending}, changed_files=["godpick_records.json", "godpick_recommend_list.json", "godpick_latest_recommendations.json", "godpick_calibration_samples.json"], started=t0)
    except Exception as exc:
        return _report(False, f"推薦後績效/儲存同步失敗：{type(exc).__name__}: {exc}", started=t0)


def _extract_named_rows_v191_h7(payload: Any) -> list[dict[str, Any]]:
    if isinstance(payload, list):
        return [dict(x) for x in payload if isinstance(x, dict)]
    if isinstance(payload, dict):
        for key in ("recommendations", "records", "data", "rows", "items"):
            rows = payload.get(key)
            if isinstance(rows, list):
                return [dict(x) for x in rows if isinstance(x, dict)]
    return []


def _recover_current_list_from_records_v191_h7(latest_payload: dict[str, Any], records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Recover only rows belonging to the same Page07 run as the latest snapshot.

    This prevents an actually-empty new run from resurrecting an older list while
    repairing the H6 split-brain case where Page08 got R1 rows but the latest
    snapshot/Page10 list were persisted as empty by double governance.
    """
    if not isinstance(latest_payload, dict) or not records:
        return []
    saved_at = str(latest_payload.get("saved_at") or "").strip()
    rec_date = str(latest_payload.get("recommendation_date") or saved_at[:10] or "").strip()[:10]
    try:
        snap_ts = pd.to_datetime(saved_at, errors="coerce")
    except Exception:
        snap_ts = pd.NaT
    rdf = pd.DataFrame(records)
    if rdf.empty or "股票代號" not in rdf.columns:
        return []
    if rec_date and "推薦日期" in rdf.columns:
        rdf = rdf[rdf["推薦日期"].astype(str).str[:10].eq(rec_date)].copy()
    if rdf.empty:
        return []
    src = pd.Series([False] * len(rdf), index=rdf.index)
    if "推薦執行來源" in rdf.columns:
        src = src | rdf["推薦執行來源"].fillna("").astype(str).str.contains("07_股神推薦", regex=False)
    if "紀錄來源" in rdf.columns:
        src = src | rdf["紀錄來源"].fillna("").astype(str).str.contains("07_股神推薦", regex=False)
    if src.any():
        rdf = rdf.loc[src].copy()
    if rdf.empty:
        return []
    if "紀錄層級" in rdf.columns:
        level = rdf["紀錄層級"].fillna("").astype(str)
        allowed = level.str.startswith("正式") | level.str.startswith("A-") | level.str.startswith("R1")
        if allowed.any():
            rdf = rdf.loc[allowed].copy()
    if rdf.empty:
        return []

    # Same-run guard: Page07 snapshot and Page08 rows are written within minutes.
    # Prefer 建立時間; fallback to 推薦日期+推薦時間.
    ts = pd.Series(pd.NaT, index=rdf.index, dtype="datetime64[ns]")
    if "建立時間" in rdf.columns:
        ts = pd.to_datetime(rdf["建立時間"], errors="coerce")
    if "推薦時間" in rdf.columns:
        fallback = pd.to_datetime(rdf.get("推薦日期", rec_date).astype(str).str[:10] + " " + rdf["推薦時間"].astype(str), errors="coerce") if isinstance(rdf.get("推薦日期"), pd.Series) else pd.to_datetime(rec_date + " " + rdf["推薦時間"].astype(str), errors="coerce")
        ts = ts.fillna(fallback)
    if pd.notna(snap_ts) and ts.notna().any():
        delta = (ts - snap_ts).abs().dt.total_seconds()
        same_run = delta.le(15 * 60)
        if same_run.any():
            rdf = rdf.loc[same_run].copy()
        else:
            return []
    else:
        return []
    if "股票代號" in rdf.columns:
        rdf = rdf.drop_duplicates(subset=["股票代號"], keep="last")
    return rdf.to_dict(orient="records")


def _load_recommend_list() -> tuple[pd.DataFrame, list[str]]:
    """H7 current-list authority election and self-repair.

    Priority: Page10 current list -> Page07 latest snapshot recommendations ->
    same-run Page08 records.  An empty current-list file no longer hides a valid
    Page07 run.  The Page08 fallback is guarded by latest-run timestamps.
    """
    from godpick_persistence_service import load_named_json_permanent, load_records_permanent, save_named_json_permanent
    msgs: list[str] = []
    payload, m0 = load_named_json_permanent("godpick_recommend_list.json", [])
    msgs.extend(list(m0 or []))
    rows = _extract_named_rows_v191_h7(payload)
    if rows:
        msgs.append(f"H7目前推薦清單權威：godpick_recommend_list.json {len(rows)}筆")
        return pd.DataFrame(rows), msgs

    latest, m1 = load_named_json_permanent("godpick_latest_recommendations.json", {})
    msgs.extend(list(m1 or []))
    latest = latest if isinstance(latest, dict) else {}
    rows = _extract_named_rows_v191_h7(latest)
    if rows:
        from godpick_h243_tracking_evidence import eligible
        if not all(eligible(row) for row in rows):
            msgs.append("H243最新快照含待補證身分，僅供參考；不自動覆寫10清單。")
            return pd.DataFrame(rows), msgs
        try:
            rep = save_named_json_permanent("godpick_recommend_list.json", rows)
            msgs.append(f"H7由Page07最新快照修復Page10清單：{len(rows)}筆｜永久化={'成功' if rep.permanent_ok else '警示'}")
        except Exception as exc:
            msgs.append(f"H7最新快照可用，但Page10清單修復保存例外：{exc}")
        return pd.DataFrame(rows), msgs

    try:
        records, m2 = load_records_permanent()
        msgs.extend(list(m2 or []))
    except Exception as exc:
        records = []
        msgs.append(f"H7 Page08同輪備援讀取失敗：{exc}")
    recovered = _recover_current_list_from_records_v191_h7(latest, list(records or []))
    if recovered:
        try:
            rep = save_named_json_permanent("godpick_recommend_list.json", recovered)
            msgs.append(f"H7由Page08同輪紀錄修復Page10清單：{len(recovered)}筆｜永久化={'成功' if rep.permanent_ok else '警示'}")
            # Repair the split-brain latest snapshot without changing run identity.
            repaired_latest = dict(latest)
            repaired_latest["recommendations"] = recovered
            repaired_latest["recommendation_count"] = len(recovered)
            repaired_latest["h7_current_list_repaired_at"] = _now()
            repaired_latest["h7_current_list_repair_source"] = "Page08 same-run records"
            rep2 = save_named_json_permanent("godpick_latest_recommendations.json", repaired_latest)
            msgs.append(f"H7同步修復Page07最新快照 recommendations：{'成功' if rep2.permanent_ok else '警示'}")
        except Exception as exc:
            msgs.append(f"H7同輪紀錄已找到，但清單/快照修復保存例外：{exc}")
        return pd.DataFrame(recovered), msgs

    msgs.append("H7目前推薦清單為0：最新快照亦無recommendations，且Page08沒有同一推薦批次可安全回補；視為真0，不復活舊名單。")
    return pd.DataFrame(), msgs


def _h243_identity_guard(df, msgs, started):
    from godpick_h243_tracking_evidence import eligible
    if not df.empty and not df.apply(eligible, axis=1).any():
        return _report(True, f"H243：{len(df)}筆缺原始推薦日期／唯一ID，隔離待補證；未計算、未同步、未清空歷史",
            details={"quarantined":len(df),"load_messages":msgs[-10:]},started=started,warning=True)
    return None


def task_recommend_list_performance(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        from godpick_perf_fast_update_v77 import update_recommendation_perf_fast_v77
        from godpick_headless_page_loader import load_page_namespace
        ns=load_page_namespace("pages/10_推薦清單.py",base_dir=BASE_DIR)
        _require_headless_callables(ns, "Page10", ["_sync_records", "upsert_records_authority_fast", "save_named_json_permanent"])
        df,msgs=_load_recommend_list()
        blocked=_h243_identity_guard(df,msgs,t0)
        if blocked is not None:return blocked
        result=update_recommendation_perf_fast_v77(
            json_files=["godpick_recommend_list.json"], require_identity=True,
            max_records=int(cfg.get("max_records",5000) or 5000), batch_limit=int(cfg.get("batch_limit",120) or 120),
            max_workers=int(cfg.get("max_workers",12) or 12), stale_minutes=int(cfg.get("stale_minutes",30) or 30), process_all=bool(cfg.get("process_all",True)),
        )
        df_after,msgs_after=_load_recommend_list()
        if not df_after.empty:
            df=df_after
        msgs.extend(msgs_after[-8:])
        sync_ok,sync_msgs=ns["_sync_records"](df)
        perf_ok=bool((result or {}).get("ok",True))
        ok=bool(perf_ok and sync_ok)
        no_data=bool(df.empty)
        _sync_label = "0筆安全略過（未清空歷史）" if no_data else ("永久同步成功" if sync_ok else "永久同步失敗")
        _failure_hint = "" if ok else "；原因：" + (_h1533_remote_failure_hint(sync_msgs) if not sync_ok else "推薦績效計算未通過，請查performance明細")
        return _report(ok,f"推薦清單績效{'更新完成' if perf_ok else '計算失敗'}；{_sync_label}{_failure_hint}",details={"performance":result,"load_messages":msgs[-10:],"sync_messages":sync_msgs[-20:]},changed_files=["godpick_recommend_list.json","godpick_records.json"],started=t0,warning=bool(no_data and ok))
    except Exception as exc:
        return _report(False,f"推薦清單績效更新失敗：{type(exc).__name__}: {exc}",started=t0)


def _h1533_remote_failure_hint(messages: Any) -> str:
    """Safe, non-secret operator hint for remote sync failures."""
    import re
    raw = " ".join(str(x) for x in (messages or [])).lower()
    for status, explanation in (
        ("401", "GitHub/遠端授權已失效"),
        ("403", "GitHub/遠端寫入權限不足或受限制"),
        ("409", "GitHub分支版本衝突，需重新取得SHA"),
        ("422", "GitHub提交格式或分支保護拒絕"),
        ("429", "遠端服務流量限制"),
    ):
        if re.search(r"(?<![0-9])"+status+r"(?![0-9])",raw):
            return explanation+f" (HTTP {status})"
    if "timeout" in raw or "逾時" in raw or "timed out" in raw:
        return "遠端同步逾時；保留本輪結果等待重試"
    if "token" in raw and ("未設定" in raw or "missing" in raw):
        return "GitHub Token 未設定或不可讀取"
    return "永久化未獲得遠端確認，請查看17系統健康檢查之同步明細"


def task_recommend_list_n_day(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        from godpick_headless_page_loader import load_page_namespace
        ns=load_page_namespace("pages/10_推薦清單.py", base_dir=BASE_DIR)
        _require_headless_callables(ns, "Page10", ["_update_formal_n_day_metrics_v98", "_sync_records", "upsert_records_authority_fast", "save_named_json_permanent"])
        df,msgs=_load_recommend_list()
        blocked=_h243_identity_guard(df,msgs,t0)
        if blocked is not None:return blocked
        from godpick_h243_tracking_evidence import eligible
        valid=df.apply(eligible,axis=1) if not df.empty else pd.Series([],dtype=bool)
        out,summary=ns["_update_formal_n_day_metrics_v98"](df.loc[valid],max_rows=int(cfg.get("max_rows",300) or 300),show_progress=False)
        if not df.empty and not valid.all():
            out=pd.concat([out,df.loc[~valid]],ignore_index=True)
        ok_sync,sync_msgs=ns["_sync_records"](out)
        hint = "" if ok_sync else f"；原因：{_h1533_remote_failure_hint(sync_msgs)}"
        ok=bool(ok_sync and (int(summary.get("processed",0) or 0)>=0))
        no_data=bool(df.empty)
        return _report(ok,f"正式N日績效回補：處理 {summary.get('processed',0)}／成功 {summary.get('success',0)}／剩餘 {summary.get('remaining',0)}；{'0筆安全略過（未清空歷史）' if no_data else ('同步成功' if ok_sync else '同步失敗')}{hint}",details={"summary":summary,"load_messages":msgs[-10:],"sync_messages":sync_msgs[-20:]},changed_files=["godpick_recommend_list.json","godpick_records.json"],started=t0,warning=bool(no_data and ok))
    except Exception as exc:
        return _report(False,f"正式N日績效回補失敗：{type(exc).__name__}: {exc}",started=t0)


def task_recommend_list_hits(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        from godpick_headless_page_loader import load_page_namespace
        ns=load_page_namespace("pages/10_推薦清單.py", base_dir=BASE_DIR)
        _require_headless_callables(ns, "Page10", ["_update_night_hit_tracking_v101", "_sync_records", "upsert_records_authority_fast", "save_named_json_permanent"])
        df,msgs=_load_recommend_list()
        from godpick_h243_tracking_evidence import missing_ids, repair
        repaired=0
        if not df.empty and missing_ids(df):
            try:
                from godpick_persistence_service import ensure_records_local_authority_current, records_authority_verification_h240
                history, _, _ = ensure_records_local_authority_current()
                if records_authority_verification_h240().get("status") == "VERIFIED":
                    df,repaired=repair(df,history)
            except Exception as exc:
                msgs=[*msgs,"H243推薦日期補證未完成："+type(exc).__name__]
        # Small scheduled batches are essential: a per-stock HTTP timeout is
        # not a whole-task deadline, especially with multi-source fallbacks.
        # Manual page10 keeps its existing explicit refresh UI behaviour.
        max_rows=max(1,min(int(cfg.get("max_rows",6) or 6),12))
        time_budget=max(8.0,min(float(cfg.get("time_budget_seconds",28) or 28),50.0))
        per_request=max(2,min(int(cfg.get("per_request_timeout_seconds",4) or 4),6))
        out,summary=ns["_update_night_hit_tracking_v101"](
            df,max_rows=max_rows,show_progress=False,
            time_budget_seconds=time_budget,per_request_timeout_seconds=per_request,require_identity=True,
        )
        # Empty/unchanged batches must not issue another round of remote
        # GitHub+Firestore writes (the prior four jobs may already be failing).
        summary["h243_repaired_dates"]=repaired
        if int(summary.get("success",0) or 0)==0:
            missing=int(summary.get("missing_recommendation_date",0) or 0)
            remaining=int(summary.get("remaining",0) or 0)
            failed=int(summary.get("fail",0) or 0)
            missing_identity=int(summary.get("missing_identity",0) or 0)
            if not df.empty and not missing and not missing_identity and not remaining and not failed and int(summary.get("processed",0) or 0)==0:
                return _report(True,"H243隔日命中追蹤：目前無到期可驗證新資料，正常略過；未計入勝率、未發出遠端同步",
                    details={"summary":summary,"load_messages":msgs[-10:],"outcome":"NO_NEW_DUE"},started=t0)
            note = "原始推薦日期缺失，隔離待補證" if (missing or missing_identity) and not remaining else "尚無成熟可驗證新資料／來源不足"
            result=_report(True,
                f"隔日命中追蹤：{note}；已嘗試 {summary.get('processed',0)}／失敗 {failed}／待續 {remaining}／缺推薦日期 {missing}／缺有效身分 {missing_identity}；同ID補證 {repaired}；未發出整檔遠端同步；下次續跑",
                details={"summary":summary,"load_messages":msgs[-10:]},started=t0,warning=True)
            # A missing date alone is not retryable every 10 minutes. It is
            # retried at the next configured slot after fresh evidence arrives.
            result["retry_pending"]=bool(remaining or failed)
            return result
        ok_sync,sync_msgs=ns["_sync_records"](out)
        hint = "" if ok_sync else f"；原因：{_h1533_remote_failure_hint(sync_msgs)}"
        no_data=bool(df.empty)
        remaining=int(summary.get("remaining",0) or 0)
        result = _report(bool(ok_sync),
            f"隔日命中追蹤：處理 {summary.get('processed',0)}／成功 {summary.get('success',0)}／失敗 {summary.get('fail',0)}／待續 {remaining}；"
            + ('0筆安全略過（未清空歷史）' if no_data else ('遠端同步已確認' if ok_sync else '遠端同步失敗，已保留本輪結果與失敗明細')) + hint,
            details={"summary":summary,"load_messages":msgs[-10:],"sync_messages":sync_msgs[-20:]},
            changed_files=["godpick_recommend_list.json","godpick_records.json"],started=t0,
            warning=bool(ok_sync and (no_data or remaining>0 or int(summary.get("fail",0) or 0)>0 or int(summary.get("missing_recommendation_date",0) or 0)>0)))
        result["retry_pending"]=bool(ok_sync and (remaining or int(summary.get("fail",0) or 0)))
        return result
    except Exception as exc:
        return _report(False,f"隔日命中追蹤失敗：{type(exc).__name__}: {exc}",started=t0)


def task_t1_truth(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        authority_rows, authority_msgs, authority_restored = _ensure_records_authority_safe()
        if not authority_rows:
            return _report(
                False,
                "T+1實戰真相已安全暫停：股神推薦歷史未核實或為0筆；V191-H3拒絕以空歷史重建真相/校準。",
                details={"authority_messages": authority_msgs[-30:], "authority_restored": authority_restored},
                started=t0,
            )
        from godpick_t1_trade_truth import refresh_t1_trade_truth
        # V191-H32：authority_rows 已經通過 Page08 權威選舉/歷史救援，必須直接
        # 傳給 truth service；不得再讓它回頭讀 fresh runner 上的空 godpick_records.json。
        res=refresh_t1_trade_truth(records=authority_rows,max_records=int(cfg.get("max_records",500) or 500),max_workers=int(cfg.get("max_workers",8) or 8),persist=True)
        ok=bool(res.get("ok") and res.get("persistence_ok",True))
        return _report(ok,f"T+1實戰真相：成熟 {res.get('matured_t1_samples',0)}／可執行 {res.get('executable_samples',0)}／永久化 {'成功' if res.get('persistence_ok',True) else '失敗'}",details={"authority_count":len(authority_rows),"authority_restored":authority_restored,"authority_messages":authority_msgs[-20:],"truth":res},changed_files=["godpick_t1_trade_truth.json","godpick_probability_calibration.json"],started=t0)
    except Exception as exc:
        return _report(False,f"T+1實戰真相更新失敗：{type(exc).__name__}: {exc}",started=t0)


def task_feedback_learning(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    t0=time.perf_counter();cfg=cfg or {}
    try:
        # Never rebuild AI learning from an accidentally empty authority.  First
        # run the same Page08 authority election/history-recovery gate used by
        # every other scheduled history consumer.
        rows, authority_msgs, restored = _ensure_records_authority_safe()
        if not rows:
            aux=None
            if cfg.get('h258r21_full_scope') is True:
                try:
                    from godpick_h258r21_full_scope import refresh_auxiliary
                    aux=refresh_auxiliary([])  # news may update; learning must not use empty authority
                except Exception as exc:
                    aux={'ok':False,'error_type':type(exc).__name__}
            return _report(
                False,
                "AI學習已安全暫停：股神推薦歷史未核實或為0筆，V191-H3拒絕用空資料重建/覆蓋模型；請先完成推薦紀錄歷史救援。",
                details={"authority_messages": authority_msgs[-30:], "restored": restored,"r21_auxiliary":aux},
                changed_files=[], started=t0,
            )
        from godpick_global_update_service import step_feedback_profile, step_learning_profile
        if cfg.get('h258r21_full_scope') is True:
            def run_step(fn):
                try:
                    v=fn(BASE_DIR, records=rows)
                    return v if isinstance(v,dict) and 'ok' in v else {'ok':False,'error_type':'INVALID_RESULT'}
                except Exception as exc:
                    return {'ok':False,'error_type':type(exc).__name__}
            a=run_step(step_feedback_profile);b=run_step(step_learning_profile)
        else:
            a=step_feedback_profile(BASE_DIR, records=rows); b=step_learning_profile(BASE_DIR, records=rows)
        ok=bool(a.get("ok") is True and b.get("ok") is True)
        trusted=int((a.get("profile_summary") or {}).get("可信樣本", 0) or 0)
        eligible=int((b.get("learning_summary") or {}).get("可驗證樣本", 0) or 0)
        persistence=b.get("persistence_status", "UNPROVEN")
        sample_wait=bool(a.get("sample_readiness") == "NO_ELIGIBLE_SAMPLES" or b.get("sample_readiness") == "NO_ELIGIBLE_SAMPLES")
        warning=bool(ok and (a.get("warning") or b.get("warning") or not a.get("available", False) or persistence != "VERIFIED" or sample_wait))
        aux=None
        if cfg.get('h258r21_full_scope') is True:
            try:
                from godpick_h258r21_full_scope import refresh_auxiliary
                aux=refresh_auxiliary(rows)
            except Exception as exc:
                aux={'ok':False,'error_type':type(exc).__name__}
            warning=bool(ok and (warning or not aux.get('ok')))
        state_text = ("已重建（等待合格樣本／尚未核實完整條件）" if sample_wait else "已重建（仍有待核項目）") if warning else ("完成" if ok else "部分失敗")
        aux_summary=''
        if aux is not None:
            aux_summary="｜H258R21新聞及H82/H89 "+("完成" if aux.get("ok") else "待核")
            for label,key in (("H83新聞","h83_news"),("H82學習","h82_adaptive_learning"),("H89學習","h89_selection_execution")):
                aux_summary+='｜'+label+' '+('SUCCESS' if (aux.get('results') or {}).get(key) is True else 'PENDING')
        warning_reasons=[]
        if not a.get("ok"): warning_reasons.append("績效回饋重建失敗")
        elif not a.get("available", False): warning_reasons.append("尚無合格績效回饋樣本")
        elif a.get("warning"): warning_reasons.append("績效回饋待核")
        if not b.get("ok"): warning_reasons.append("學習狀態重建失敗")
        elif eligible == 0: warning_reasons.append("尚無可驗證經驗樣本")
        if persistence != "VERIFIED": warning_reasons.append("GitHub學習狀態永久保存待核")
        if b.get("warning") and eligible > 0 and persistence == "VERIFIED": warning_reasons.append("學習狀態待核")
        if aux is not None and not aux.get("ok"): warning_reasons.append("輔助工作待核")
        result = _report(
            ok, f"AI績效回饋/每日學習重建 {state_text}｜權威紀錄 {len(rows)} 筆｜H259-R7 可信回饋 {trusted} 筆／經驗樣本 {eligible} 筆／GitHub保存 {persistence}" + aux_summary + ("｜原因："+"、".join(warning_reasons) if warning_reasons else ""),
            details={"authority_count":len(rows),"authority_restored":restored,"authority_messages":authority_msgs[-20:],"feedback":a,"learning":b,"r21_auxiliary":aux,
                     "h259r7_readiness":{"feedback_samples":trusted,"experience_samples":eligible,"sample_state":"WAITING_ELIGIBLE_SAMPLES" if sample_wait else "SAMPLES_AVAILABLE","persistence_status":persistence,"execution_ok":ok}},
            changed_files=["godpick_performance_profile.json","godpick_learning_state.json"], started=t0, warning=warning
        )
        if cfg.get("h259r14_audit") is True:
            from godpick_h259r14_closed_loop import central_audit, apply_audit
            result = apply_audit(result, central_audit(rows, BASE_DIR))
        from godpick_h259_r8_completion import sample_wait_only, apply_research_completion
        result = apply_research_completion(result)
        tracks = result["details"]["h259r29_learning_tracks"]
        dependency = result["details"].get("h259r14_dependencies") or {}
        issues = dependency.get("issues") or []
        result["details"]["h259r7_readiness"]["warning_kind"] = ("RESEARCH_SUCCESS_FORMAL_WAIT" if tracks["sample_wait_only_resolved"] else "H206_PENDING" if "H206_PENDING" in issues and result.get("ok") is True and result.get("warning") else "DEPENDENCY_PENDING" if issues and result.get("warning") else "SAMPLE_WAIT_ONLY" if sample_wait_only(result) else "OTHER_OR_NONE")
        return result
    except Exception as exc:
        return _report(False,f"AI績效回饋/每日學習重建失敗：{type(exc).__name__}: {exc}",started=t0)


def task_durability_retry(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """H7 bounded durability convergence.

    The old task re-queued every unconfirmed file into one background thread and
    audited after only 8 seconds, so Streamlit could show the same 16/17 pending
    forever.  H7 first verifies remote sync-state hashes, then synchronously
    confirms only a bounded remaining batch and checkpoints every file.
    """
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        authority_rows, authority_msgs, authority_restored = _ensure_records_authority_safe()
        from godpick_durability_service import sync_unconfirmed_critical_bounded
        excluded={"data/config/godpick_auto_scheduler_settings.json"} if cfg.get("h258r21_full_scope") is True else set()
        result=sync_unconfirmed_critical_bounded(
            base_dir=BASE_DIR,
            max_files=int(cfg.get("max_sync_per_run",6) or 6),
            time_budget_seconds=float(cfg.get("time_budget_seconds",35) or 35),
            **({"skip_paths":excluded} if excluded else {}),
        )
        audit=result.get("audit") if isinstance(result,dict) else {}
        pending=int(result.get("remaining",0) or 0)
        attempted=int(result.get("attempted",0) or 0)
        confirmed=int(result.get("confirmed_this_run",0) or 0)
        failed=int(result.get("failed_this_run",0) or 0)
        history_incident = bool(not authority_rows and any("歷史救援" in str(x) or "意外" in str(x) or "縮水" in str(x) or "權威未核實" in str(x) for x in authority_msgs))
        hard_missing=[r for r in (audit.get("rows") or []) if isinstance(r,dict) and r.get("critical") and not r.get("exists") and r.get("file") not in excluded] if isinstance(audit,dict) else []
        ok=not bool(hard_missing) and not history_incident and failed==0
        if history_incident:
            msg="永久化修復未完成：推薦歷史仍為0筆且符合意外縮水/歷史救援情境；已停止把0筆當成正常遠端狀態。"
        else:
            msg=(
                f"永久化H7收斂：本輪同步 {attempted} 項／新增確認 {confirmed} 項／失敗 {failed} 項；"
                f"剩餘遠端Hash未確認 {pending} 項"
                + ("；已逐檔checkpoint，下次只續跑剩餘項目" if pending and ok else "")
                + (f"；推薦歷史權威 {'已救援' if authority_restored else '已確認'} {len(authority_rows)} 筆" if authority_rows else "")
            )
        result_report = _report(
            ok,msg,details={
                "authority_count":len(authority_rows),"authority_restored":authority_restored,"authority_messages":authority_msgs[-30:],
                "convergence":result,"audit":audit,
            },
            changed_files=["godpick_durability_outbox.json","godpick_durability_audit.json"],started=t0,
            warning=bool(ok and pending)
        )
        result_report["retry_pending"] = bool(ok and pending)
        return result_report
    except Exception as exc:
        return _report(False,f"永久化重試失敗：{type(exc).__name__}: {exc}",started=t0)


def _page7_auto_universe(ns: dict[str,Any], master_df: pd.DataFrame, watchlist_map: dict[str,Any], settings: dict[str,Any]):
    mode=str(settings.get("universe_mode") or "全市場")
    if mode=="自選群組":
        return watchlist_map.get(str(settings.get("group") or ""),[])
    if mode=="手動輸入":
        return ns["_parse_manual_codes"](settings.get("manual_codes", ""),master_df)
    return ns["_build_universe_from_market"](
        master_df=master_df, market_mode=mode,
        limit_count=settings.get("scan_limit",1000),
        selected_categories=settings.get("selected_categories") or ["全部"],
    )


def _h260_eod_diagnostic_text(eod):
    import re
    parts=[]
    for src in ('TWSE','TPEX','TAIEX'):
        d=(eod.get('source_diagnostics') or {}).get(src,{})
        if not isinstance(d,dict) or not d:continue
        vals=[str(d.get(k,'')) for k in ('status','day','dated','archive')]
        safe='/'.join(v for v in vals if re.fullmatch(r'[A-Za-z0-9_-]{1,80}',v))
        rows=d.get('rows'); suffix=' rows='+str(rows) if type(rows) is int and 0<=rows<=100000 else ''
        parts.append(src+' '+safe+suffix)
    return ('｜H260R2 '+ '；'.join(parts)) if parts else ''


def task_auto_recommendation(cfg: dict[str, Any] | None = None) -> dict[str, Any]:
    """Invoke Page7's canonical automation runner; scheduler owns no pick logic.

    V191-H5 adds a recommendation-history authority preflight.  A force-all run
    previously reached Page07 before Page08's later jobs had a chance to finish
    H4 history recovery, so Page07 could scan successfully yet fail its record
    write with the integrity lock.  The same batch then repaired Page08, but the
    already-failed Page07 status stayed FAILED.  Preflight makes the authority
    safe *before* the expensive scan and exposes recovery diagnostics to Page07.
    """
    t0=time.perf_counter(); cfg=cfg or {}
    try:
        # R8: preflight official EOD before the scheduled final scan. A missing
        # source can be retried on a later wake because no scan or record write
        # has happened. Never replay a scan after an uncertain remote write.
        preflight_eod={}
        slot_day=cfg.get("h259r8_eod_slot_day")
        if slot_day:
            from godpick_h138_unattended_bridge import verified_eod_with_recovery
            clock=datetime.now(TZ)
            if clock.date().isoformat()!=slot_day or clock.strftime("%H:%M")<"18:15" or not is_session(clock):
                return _report(False,"H259R8_PRE_SCAN_DATE_INVALID｜未執行推薦",started=t0)
            eod=verified_eod_with_recovery(BASE_DIR,clock.date(),now=clock)
            preflight_eod=eod
            if eod.get("status")!="EOD_THREE_MARKETS_INTERNAL_HASH_VERIFIED":
                import re
                codes=[str(eod.get(k,"")) for k in ("status","missing","recovery_status")]
                safe="/".join(v for v in codes if re.fullmatch(r"[A-Za-z0-9_]{1,100}",v))
                pending=eod.get("status") in ("EOD_NOT_VERIFIED","EOD_RECOVERY_PENDING") and "CLOCK_INVALID" not in safe
                return _report(False,"H259R8_PRE_SCAN_EOD_PENDING｜"+safe+_h260_eod_diagnostic_text(eod)+"｜未啟動選股或推薦紀錄寫入",details={"h259r8_pre_scan_eod_pending":pending,"scan_invoked":False,"eod_slot_day":slot_day,"h260_eod_source_diagnostics":eod.get("source_diagnostics",{})},started=t0)
        authority_rows, authority_msgs, authority_restored = _ensure_records_authority_safe()
        if not authority_rows:
            return _report(
                False,
                "07股神推薦前置未通過：08推薦歷史權威未核實或為0筆；已停止掃描，避免推薦完成後無法永久記錄。",
                details={"authority_messages": authority_msgs[-40:], "authority_restored": authority_restored},
                started=t0,
            )
        # H260R11: resolve the actual research import chain before scanning.
        # A syntax error is a release defect, not a stock-picking warning.
        try:
            from godpick_h105_future_blackhorse_engine import decorate_decision_tables as _h105_preflight
        except SyntaxError as exc:
            from godpick_h258r23_deploy_guard import syntax_diagnostic, syntax_receipt
            meta=syntax_diagnostic(exc)
            seal={"status":"H138_H105_PRE_SCAN_SYNTAX_ERROR","h105_status":"FAILED","h105_error_type":"SyntaxError","confirmed":False,**meta}
            return _report(False,"H138_H105_PRE_SCAN_SYNTAX_ERROR｜"+syntax_receipt(meta),details={"scan_invoked":False,"h138_auto_seal":seal},started=t0)
        from godpick_headless_page_loader import load_page_namespace
        ns=load_page_namespace("pages/7_股神推薦.py",base_dir=BASE_DIR)
        _require_headless_callables(ns, "Page7", ["_run_page07_automation_v191_h2"])
        run_cfg=dict(cfg)
        run_cfg["authority_preflight_count_v191_h5"]=len(authority_rows)
        run_cfg["authority_preflight_restored_v191_h5"]=bool(authority_restored)
        result=ns["_run_page07_automation_v191_h2"](run_cfg) or {}
        result.setdefault("authority_preflight_count", len(authority_rows))
        result.setdefault("authority_preflight_restored", bool(authority_restored))
        result.setdefault("authority_preflight_messages", authority_msgs[-20:])
        # H138: scheduled Page07 already runs headlessly. Archive only *its*
        # H97-validated same-run H126 decision after verified H117 market close.
        # The scan's own success MUST NOT imply H134 remote durability.
        try:
            from godpick_h138_unattended_bridge import seal_scheduled_decision, verified_eod_with_recovery
            result["h138_auto_seal"] = seal_scheduled_decision(result, ns, root=BASE_DIR, eod_checker=verified_eod_with_recovery, allow_direct_manual=run_cfg.get("h258r21_full_scope") is True, scheduled_research_day=run_cfg.get("h260r5_research_slot_day"))
        except Exception as _h138_exc:
            result["h138_auto_seal"] = {"status": "H138_BRIDGE_EXCEPTION", "confirmed": False,
                                          "error_type": type(_h138_exc).__name__}
        ok=bool(result.get("ok"))
        msg=str(result.get("message") or ("07股神推薦模組自動執行完成" if ok else "07股神推薦模組自動執行失敗"))
        if ok and not result["h138_auto_seal"].get("confirmed"):
            if result["h138_auto_seal"].get("status") == "MANUAL_RESEARCH_SCAN_EOD_NOT_DUE":
                msg += "｜H258R26 人工研究掃描已完成；本輪非正式盤後封存時點，封存未確認（需另行盤後執行）"
            elif result["h138_auto_seal"].get("eod_status") in ("CLOSED_WEEKEND", "CLOSED_HOLIDAY"):
                msg += "｜H138非交易日休市：無當日官方盤後可封存（掃描與封存分開；不冒充已確認）"
            else:
                msg += "｜H138主管決策遠端封存尚未確認（與Page07掃描成功分開）"
                if result["h138_auto_seal"].get("recovery_status")=="WAIT_FOR_OFFICIAL_EOD_1815":
                    msg += "｜H260R1 下午研究掃描已完成；正式盤後資料核實時間18:15（台灣），本輪尚未到門檻；不計正式封存"
                seal=result["h138_auto_seal"]
                msg += _h260_eod_diagnostic_text(seal)
                # Only internal status identifiers; no token, path or arbitrary exception text.
                import re
                status=[str(seal.get(k,"")) for k in ("status","eod_status","missing","recovery_status","remote_status","error_type","freshness","empty_audit_status","empty_reason","h105_status","h105_error_type")]
                msg += "｜H259-R7-H4封存診斷："+"/".join(v for v in status if re.fullmatch(r"[A-Za-z0-9_]{1,100}",v))
                from godpick_h258r23_deploy_guard import syntax_receipt
                syntax_text=syntax_receipt(seal)
                if syntax_text: msg += '｜'+syntax_text
                for k,label in (('candidate_duplicate_columns','候選重複欄'),('core_duplicate_columns','核心重複欄'),('sector_duplicate_columns','族群重複欄')):
                    if type(seal.get(k)) is int and seal[k]>=0: msg += '｜'+label+' '+str(seal[k])
                if seal.get('status')=='H126_EVIDENCE_NOT_CURRENT':
                    for k,label in (('evidence_rows','H126證據列'),('evidence_missing','缺日期'),('evidence_old','舊日期'),('evidence_future','未來日期'),('evidence_current','同日證據'),('candidate_bar_current','同日K線'),('candidate_bar_missing','缺日K線'),('display_count','顯示'),('record_added','08新增'),('audit_current','稽核同日'),('audit_older','稽核舊日')):
                        if type(seal.get(k)) is int and seal[k]>=0: msg += '｜'+label+' '+str(seal[k])
                    for k,label in (('expected_day','應核日'),('candidate_bar_latest','K線最新日')):
                        v=str(seal.get(k,''))
                        if re.fullmatch(r'\d{4}-\d{2}-\d{2}|UNKNOWN',v):msg += '｜'+label+' '+v
                # H97 rejection category is useful; arbitrary exception text or
                # prior run IDs must not leak into the scheduler message.
                if seal.get("status") == "H97_CURRENT_CORE_REJECTED":
                    why = str(seal.get("reason", "")).split(":", 1)[0]
                    if why in {"CORE_EMPTY", "UNBOUND_LEGACY_CORE", "RUN_ID_MISMATCH", "CANDIDATE_SIGNATURE_MISMATCH", "AUDIT_EMPTY"}:
                        msg += "｜H97原因 " + why
                for key,label in (("source_days","行情日"),("initial_days","原來源日"),("dated_attempts","補證")):
                    vals=seal.get(key,{})
                    if isinstance(vals,dict):
                        for src in ("TWSE","TPEX","TAIEX"):
                            v=str(vals.get(src,""))
                            if re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}|MISSING|DATED_VERIFIED|HTTP_[1-5][0-9]{2}|OBSERVATION_CLOCK_INVALID|DATED_REJECTED_[A-Za-z0-9_]{1,60}",v):
                                msg += "｜"+label+" "+src+" "+v


        if preflight_eod.get('source_diagnostics'):
            result['h260_eod_source_diagnostics']=preflight_eod['source_diagnostics']
            msg += _h260_eod_diagnostic_text(preflight_eod)
        if ok and result["h138_auto_seal"].get("confirmed"):
            msg += "｜H259-R7-H4 H138封存 REMOTE_CONFIRMED（非交易授權）"
            seal=result['h138_auto_seal']
            if seal.get('empty_reason')=='H126_EMPTY_AUDIT_VERIFIED':
                msg += '｜H260R12 H126_EMPTY_AUDIT_VERIFIED'
                for k,label in (('display_count','顯示'),('record_added','08新增'),('audit_current','稽核同日'),('audit_older','稽核舊日'),('authority_audited','H126稽核')):
                    if type(seal.get(k)) is int: msg += '｜'+label+' '+str(seal[k])
            if not preflight_eod.get('source_diagnostics'):
                msg += _h260_eod_diagnostic_text(result['h138_auto_seal'])
        from godpick_h259_r8_completion import normal_empty_selection, sealed_decision
        seal_verified = bool(sealed_decision(result))
        if ok and result["h138_auto_seal"].get("confirmed") and not seal_verified:
            msg += "｜H259-R8封存回執同輪綁定未核實；不得標記SUCCESS"
        empty_verified = normal_empty_selection(result)
        if empty_verified:
            msg += "｜H259-R8 已核實空榜：H126研究名單為空，不授予買進權限"
            if result["h138_auto_seal"].get("freshness")=="H260_EMPTY_CURRENT_AUDIT_NOT_PIT":
                msg += "｜H260R1 當輪空榜稽核證據已封存並讀回（非交易授權）"
        from godpick_h260_r5_completion import research_wait
        research_verified = bool(ok and not seal_verified and research_wait(result))
        if research_verified:
            result['h260r5_formal_seal_status'] = 'NOT_DUE'
            msg += '｜H260R5 RESEARCH_COMPLETED｜FORMAL_SEAL_NOT_DUE｜正式封存未確認，須依晚間正式排程'
        elif seal_verified:
            result['h260r5_formal_seal_status'] = 'CONFIRMED'
        else:
            result['h260r5_formal_seal_status'] = 'UNCONFIRMED'
        return _report(
            ok, msg, details=result,
            changed_files=list(result.get("changed_files") or [
                "godpick_latest_recommendations.json","godpick_latest_run_anchor.json","godpick_records.json",
                "godpick_rotation_history.json","godpick_learning_state.json"
            ]), started=t0, warning=bool(not research_verified and ((result.get("warning") and not empty_verified) or (ok and not seal_verified)))
        )
    except Exception as exc:
        return _report(False,f"07股神推薦模組自動執行失敗：{type(exc).__name__}: {exc}",started=t0)


TASK_HANDLERS: dict[str, Callable[[dict[str, Any] | None], dict[str, Any]]] = {
    "stock_master": task_stock_master,
    "macro_full": task_macro_full,
    "official_factors": task_official_factors,
    "super_ai_context": task_super_ai_context,
    "watchlist_runtime": task_watchlist_runtime,
    "record_latest_price": task_record_latest_price,
    "record_performance": task_record_performance,
    "recommend_list_performance": task_recommend_list_performance,
    "recommend_list_n_day": task_recommend_list_n_day,
    "recommend_list_hits": task_recommend_list_hits,
    "t1_truth": task_t1_truth,
    "feedback_learning": task_feedback_learning,
    "durability_retry": task_durability_retry,
    "godpick_recommendation": task_auto_recommendation,
}

__all__=["TASK_HANDLERS"]+[f.__name__ for f in TASK_HANDLERS.values()]
