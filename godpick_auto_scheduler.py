# -*- coding: utf-8 -*-
"""V191 central automatic scheduler for the GodPick data/recommendation pipeline.

The scheduler is a *due checker*, not a background thread.  It is safe for
Streamlit and GitHub Actions: an external wake-up (GitHub Actions cron) invokes
``run_due_jobs`` and only jobs whose Taiwan-time slots are due are executed.
All settings/status/history are permanently persisted to runtime-data/Firestore
through the existing durability service.
"""
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure

from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo
import copy
import json
import os
import socket
import threading
import time

from godpick_h259_r8_completion import SAMPLE_ADVISORY, sample_wait_only, add_advisory, record_scheduled_seal

VERSION = "godpick_auto_scheduler_v191_h250r14_h243_retry_receipt"
# Compatibility lineage marker retained for H11 smoke/contracts: hotfix11_dual_wakeup
BASE_DIR = Path(__file__).resolve().parent
TZ = ZoneInfo("Asia/Taipei")
SETTINGS_FILE = "data/config/godpick_auto_scheduler_settings.json"
STATUS_FILE = "godpick_auto_scheduler_status.json"
HISTORY_FILE = "godpick_auto_scheduler_history.json"
LOCK_FILE = BASE_DIR / ".godpick_auto_scheduler_v191.lock"

JOB_LABELS = {
    "stock_master": "09｜股票主檔更新",
    "macro_full": "00｜大盤走勢全部必要資料＋股神橋接",
    "official_factors": "16｜官方因子快取",
    "super_ai_context": "17｜SuperAI 融資券/期貨/PCR/ETF情境",
    "watchlist_runtime": "04｜自選股 runtime/正規化同步",
    "godpick_recommendation": "07｜股神推薦（前置成功後）",
    "record_latest_price": "08｜股神推薦紀錄－最新價",
    "record_performance": "08｜股神推薦紀錄－推薦後績效＋儲存同步",
    "recommend_list_performance": "10｜推薦清單－更新推薦後績效",
    "recommend_list_n_day": "10｜推薦清單－正式N日績效回補",
    "recommend_list_hits": "10｜推薦清單－隔日命中追蹤",
    "t1_truth": "V188｜T+1實戰真相＋機率校準",
    "feedback_learning": "AI｜績效回饋＋每日學習狀態重建",
    "durability_retry": "17｜永久化失敗/待同步重試",
}

# H28: canonical AI-first order.  Existing installations without an explicit
# order are migrated to this sequence; Page17 can permanently customize it.
# Recommendation is deliberately last by default so performance truth, T+1
# calibration and daily learning are rebuilt before the next decision.
DEFAULT_EXECUTION_ORDER = [
    "stock_master",
    "macro_full",
    "official_factors",
    "super_ai_context",
    "watchlist_runtime",
    "record_latest_price",
    "record_performance",
    "recommend_list_performance",
    "recommend_list_n_day",
    "recommend_list_hits",
    "t1_truth",
    "feedback_learning",
    "durability_retry",
    "godpick_recommendation",
]

DEFAULT_JOB_OPTIONS = {
    "stock_master": {"scheduler_immediate_retries": 0},
    "macro_full": {},
    "official_factors": {},
    "super_ai_context": {"fetch_etf": True, "scheduler_immediate_retries": 0},
    "watchlist_runtime": {},
    "godpick_recommendation": {"force_full_market": False, "scheduler_immediate_retries": 0},
    "record_latest_price": {"only_active": False, "batch_size": 120, "scheduler_immediate_retries": 0},
    "record_performance": {"process_all": True, "max_records": 5000, "batch_limit": 120, "max_workers": 12, "stale_minutes": 30},
    "recommend_list_performance": {"process_all": True, "max_records": 5000, "batch_limit": 120, "max_workers": 12, "stale_minutes": 30},
    "recommend_list_n_day": {"max_rows": 300},
    "recommend_list_hits": {"max_rows": 6, "time_budget_seconds": 28, "per_request_timeout_seconds": 4, "scheduler_immediate_retries": 0},
    "t1_truth": {"max_records": 500, "max_workers": 8},
    "feedback_learning": {},
    "durability_retry": {"max_sync_per_run": 6, "time_budget_seconds": 35},
}

# Default is deliberately disabled until the user explicitly saves/enables it.
# Suggested times are production-safe Taiwan-time presets and remain editable.
DEFAULT_SETTINGS: dict[str, Any] = {
    "version": VERSION,
    "timezone": "Asia/Taipei",
    "enabled": False,
    "weekdays_only": True,
    "grace_minutes": 35,
    "catch_up_missed_same_day": True,
    "retry_count": 2,
    "retry_delay_seconds": 20,
    "history_keep": 400,
    "updated_at": "",
    "execution_order": list(DEFAULT_EXECUTION_ORDER),
    "recommendation_run_last_after_all_enabled": True,
    "jobs": {
        "stock_master": {"enabled": True, "times": ["07:30"], "options": DEFAULT_JOB_OPTIONS["stock_master"]},
        "macro_full": {"enabled": True, "times": ["14:20", "20:40"], "options": DEFAULT_JOB_OPTIONS["macro_full"]},
        "official_factors": {"enabled": True, "times": ["20:25"], "options": DEFAULT_JOB_OPTIONS["official_factors"]},
        "super_ai_context": {"enabled": True, "times": ["20:35"], "options": DEFAULT_JOB_OPTIONS["super_ai_context"]},
        "watchlist_runtime": {"enabled": True, "times": ["20:38"], "options": DEFAULT_JOB_OPTIONS["watchlist_runtime"]},
        "godpick_recommendation": {
            "enabled": True, "times": ["20:55"], "options": DEFAULT_JOB_OPTIONS["godpick_recommendation"],
            "require_dependencies": True,
            "dependencies": ["stock_master", "macro_full", "official_factors", "super_ai_context", "watchlist_runtime"],
        },
        "record_latest_price": {"enabled": True, "times": ["14:30", "21:05"], "options": DEFAULT_JOB_OPTIONS["record_latest_price"]},
        "record_performance": {"enabled": True, "times": ["21:10"], "options": DEFAULT_JOB_OPTIONS["record_performance"]},
        "recommend_list_performance": {"enabled": True, "times": ["21:15"], "options": DEFAULT_JOB_OPTIONS["recommend_list_performance"]},
        "recommend_list_n_day": {"enabled": True, "times": ["21:20"], "options": DEFAULT_JOB_OPTIONS["recommend_list_n_day"]},
        "recommend_list_hits": {"enabled": True, "times": ["21:25"], "options": DEFAULT_JOB_OPTIONS["recommend_list_hits"]},
        "t1_truth": {"enabled": True, "times": ["21:30"], "options": DEFAULT_JOB_OPTIONS["t1_truth"]},
        "feedback_learning": {"enabled": True, "times": ["21:35"], "options": DEFAULT_JOB_OPTIONS["feedback_learning"]},
        "durability_retry": {"enabled": True, "times": ["21:40"], "options": DEFAULT_JOB_OPTIONS["durability_retry"]},
    },
}


def now_tw() -> datetime:
    return datetime.now(TZ)


def now_text(dt: datetime | None = None) -> str:
    return (dt or now_tw()).strftime("%Y-%m-%d %H:%M:%S")


def _read_local(path_name: str, default: Any):
    p=BASE_DIR/path_name
    try:
        if p.exists(): return json.loads(p.read_text(encoding="utf-8-sig"))
    except Exception: pass
    return copy.deepcopy(default)


def _normalize_times(values: Any) -> list[str]:
    if isinstance(values, str): values=[x.strip() for x in values.replace("，",",").split(",") if x.strip()]
    if not isinstance(values, list): values=[]
    out=[]
    for raw in values:
        text=str(raw or "").strip()
        try:
            hh,mm=[int(x) for x in text.split(":",1)]
            if 0<=hh<=23 and 0<=mm<=59:
                val=f"{hh:02d}:{mm:02d}"
                if val not in out: out.append(val)
        except Exception: pass
    return sorted(out)


def _normalize_execution_order(values: Any) -> list[str]:
    raw = values if isinstance(values, list) else []
    out: list[str] = []
    for value in raw:
        key = str(value or "").strip()
        if key in JOB_LABELS and key not in out:
            out.append(key)
    for key in DEFAULT_EXECUTION_ORDER:
        if key in JOB_LABELS and key not in out:
            out.append(key)
    for key in JOB_LABELS:
        if key not in out:
            out.append(key)
    return out


def _ordered_job_keys(cfg: dict[str, Any]) -> list[str]:
    order = _normalize_execution_order((cfg or {}).get("execution_order"))
    if bool((cfg or {}).get("recommendation_run_last_after_all_enabled", True)):
        order = [x for x in order if x != "godpick_recommendation"] + ["godpick_recommendation"]
    return order


def resolve_execution_rank_edits(
    current_order: Any,
    requested_ranks: Any,
    *,
    pin_recommendation_last: bool = False,
) -> list[str]:
    """Resolve Page17 rank edits as *exact destination positions*.

    H28 previously sorted every row by the numeric rank that happened to be in
    the form.  When one row was changed to an already occupied rank (the common
    UI action, e.g. 6 -> 2), the unchanged occupant kept the same rank and the
    edited job could land at 3 instead of 2.  On the next Streamlit rerun the
    stale widget session value made this look as if rank editing was not saved.

    H39 treats only values that differ from the persisted order as explicit
    placement requests.  Explicit jobs claim their requested slots first; all
    untouched jobs keep relative order and fill the remaining slots.  This makes
    changing a single number sufficient to move a job to that exact position.
    Duplicate explicit destinations are normalized deterministically to the
    nearest free slot.
    """
    order = _normalize_execution_order(current_order)
    n = len(order)
    if n <= 1:
        return order
    ranks = requested_ranks if isinstance(requested_ranks, dict) else {}
    pinned_job = "godpick_recommendation" if pin_recommendation_last and "godpick_recommendation" in order else ""
    slots: list[str | None] = [None] * n
    if pinned_job:
        slots[-1] = pinned_job

    def _rank_for(job: str, fallback: int) -> int:
        try:
            value = int(ranks.get(job, fallback))
        except Exception:
            value = fallback
        return max(1, min(value, n))

    changed: list[tuple[int, str, int]] = []
    for idx, job in enumerate(order):
        if job == pinned_job:
            continue
        desired = _rank_for(job, idx + 1)
        if desired != idx + 1:
            changed.append((idx, job, desired))

    def _nearest_free(target_idx: int) -> int | None:
        candidates = [idx for idx, value in enumerate(slots) if value is None]
        if not candidates:
            return None
        return min(candidates, key=lambda idx: (abs(idx - target_idx), idx))

    # Original row order is the deterministic tie-breaker for simultaneous edits.
    for _old_idx, job, desired in changed:
        target_idx = desired - 1
        free_idx = target_idx if slots[target_idx] is None else _nearest_free(target_idx)
        if free_idx is not None:
            slots[free_idx] = job

    already = {x for x in slots if x}
    untouched = [job for job in order if job not in already]
    it = iter(untouched)
    for idx, value in enumerate(slots):
        if value is None:
            slots[idx] = next(it, None)
    resolved = [str(x) for x in slots if x]
    return _normalize_execution_order(resolved)


def normalize_settings(raw: Any) -> dict[str, Any]:
    out=copy.deepcopy(DEFAULT_SETTINGS)
    if isinstance(raw,dict):
        for k in ["enabled","weekdays_only","catch_up_missed_same_day","grace_minutes","retry_count","retry_delay_seconds","history_keep","updated_at","recommendation_run_last_after_all_enabled"]:
            if k in raw: out[k]=raw[k]
        rjobs=raw.get("jobs") if isinstance(raw.get("jobs"),dict) else {}
        for key,default in out["jobs"].items():
            src=rjobs.get(key) if isinstance(rjobs.get(key),dict) else {}
            merged=copy.deepcopy(default); merged.update(src)
            merged["enabled"]=bool(merged.get("enabled",False))
            merged["times"]=_normalize_times(merged.get("times")) or list(default.get("times",[]))
            opts=copy.deepcopy(DEFAULT_JOB_OPTIONS.get(key,{})); opts.update(merged.get("options") if isinstance(merged.get("options"),dict) else {})
            merged["options"]=opts
            if key=="godpick_recommendation":
                merged["require_dependencies"]=bool(merged.get("require_dependencies",True))
                deps=merged.get("dependencies") if isinstance(merged.get("dependencies"),list) else default.get("dependencies",[])
                merged["dependencies"]=[str(x) for x in deps if str(x) in JOB_LABELS and str(x)!=key]
            out["jobs"][key]=merged
    _raw_order = raw.get("execution_order") if isinstance(raw, dict) else None
    out["execution_order"] = _normalize_execution_order(_raw_order or out.get("execution_order"))
    out["recommendation_run_last_after_all_enabled"] = bool(out.get("recommendation_run_last_after_all_enabled", True))
    if out["recommendation_run_last_after_all_enabled"]:
        out["execution_order"] = [x for x in out["execution_order"] if x != "godpick_recommendation"] + ["godpick_recommendation"]
    out["catch_up_missed_same_day"]=bool(out.get("catch_up_missed_same_day", True))
    out["grace_minutes"]=max(5,min(int(out.get("grace_minutes",35) or 35),180))
    out["retry_count"]=max(0,min(int(out.get("retry_count",2) or 0),5))
    out["retry_delay_seconds"]=max(1,min(int(out.get("retry_delay_seconds",20) or 20),300))
    out["history_keep"]=max(50,min(int(out.get("history_keep",400) or 400),2000))
    out["version"]=VERSION; out["timezone"]="Asia/Taipei"
    return out


def _payload_clock(payload: Any, *fields: str) -> str:
    if not isinstance(payload, dict):
        return ""
    for field in fields:
        value = str(payload.get(field) or "").strip()
        if value:
            return value
    return ""


def _refresh_small_json_from_github(path_name: str, local_payload: Any, *, clock_fields: tuple[str, ...]) -> Any:
    """Refresh small scheduler control files without a heavy full authority election.

    Streamlit is a long-lived process while GitHub Actions is a separate process.
    H10 therefore cannot trust a non-empty local scheduler status forever.  For
    these small control files only, compare the remote business/update clock and
    adopt the newer GitHub payload.  Network failure is fail-soft and keeps the
    current local payload.
    """
    try:
        from godpick_persistence_service import read_github_json, write_local_json_atomic
        remote, _ = read_github_json(path_name, {})
        if not isinstance(remote, dict) or not remote:
            return local_payload
        local_clock = _payload_clock(local_payload, *clock_fields)
        remote_clock = _payload_clock(remote, *clock_fields)
        if (not isinstance(local_payload, dict) or not local_payload) or (remote_clock and remote_clock > local_clock):
            write_local_json_atomic(path_name, remote)
            return remote
    except Exception:
        pass
    return local_payload


def load_settings(*, refresh_remote: bool = False) -> dict[str, Any]:
    # Actions restores runtime-data before headless execution.  Page17 may stay
    # alive for days, so an explicit remote refresh is available for the UI.
    local=_read_local(SETTINGS_FILE,{})
    if refresh_remote:
        local = _refresh_small_json_from_github(SETTINGS_FILE, local, clock_fields=("updated_at",))
    if isinstance(local,dict) and local:
        return normalize_settings(local)
    try:
        from godpick_persistence_service import load_named_json_permanent
        payload,_=load_named_json_permanent(SETTINGS_FILE, {})
        if isinstance(payload,dict) and payload: return normalize_settings(payload)
    except Exception: pass
    return normalize_settings(local)


def save_settings(settings: dict[str, Any]) -> tuple[bool,str]:
    payload=normalize_settings(settings); payload["updated_at"]=now_text()
    try:
        from godpick_durability_service import persist_json_permanent
        ok, msg = persist_json_permanent(SETTINGS_FILE,payload,reason="V191-H39 central auto scheduler settings/rank order")
        # H39: local readback is mandatory.  A green UI must never be shown if
        # the exact execution_order written by the form cannot be read back.
        local = _read_local(SETTINGS_FILE, {})
        local_cfg = normalize_settings(local) if isinstance(local, dict) else normalize_settings({})
        expected_order = list(payload.get("execution_order") or [])
        actual_order = list(local_cfg.get("execution_order") or [])
        if actual_order != expected_order:
            return False, (
                f"排程順位回讀驗證失敗：預期={expected_order}｜實際={actual_order}｜{msg}"
            )
        order_text = ",".join(str(x) for x in actual_order)
        return bool(ok), f"{msg}｜H39順位回讀驗證成功：{order_text}"
    except Exception as exc:
        return False,f"排程永久保存失敗：{exc}"


def load_status(*, refresh_remote: bool = False) -> dict[str,Any]:
    raw=_read_local(STATUS_FILE,{})
    if refresh_remote:
        raw = _refresh_small_json_from_github(STATUS_FILE, raw, clock_fields=("updated_at", "last_wakeup_at"))
    if not (isinstance(raw,dict) and raw):
        try:
            from godpick_persistence_service import load_named_json_permanent
            raw,_=load_named_json_permanent(STATUS_FILE,{})
        except Exception:
            raw={}
    return raw if isinstance(raw,dict) else {}


def load_history(*, refresh_remote: bool = False) -> list[dict[str,Any]]:
    raw=_read_local(HISTORY_FILE,[])
    if refresh_remote:
        try:
            from godpick_persistence_service import read_github_json, write_local_json_atomic
            remote,_ = read_github_json(HISTORY_FILE,{})
            local_records = raw.get("records",[]) if isinstance(raw,dict) else (raw if isinstance(raw,list) else [])
            remote_records = remote.get("records",[]) if isinstance(remote,dict) else (remote if isinstance(remote,list) else [])
            def _last_clock(rows):
                if not isinstance(rows,list) or not rows: return ""
                row=rows[-1] if isinstance(rows[-1],dict) else {}
                return str(row.get("finished_at") or row.get("started_at") or "")
            if isinstance(remote_records,list) and remote_records and (_last_clock(remote_records) > _last_clock(local_records) or len(remote_records) > len(local_records)):
                raw=remote
                write_local_json_atomic(HISTORY_FILE, remote)
        except Exception:
            pass
    empty = raw in (None, {}, [])
    if empty:
        try:
            from godpick_persistence_service import load_named_json_permanent
            raw,_=load_named_json_permanent(HISTORY_FILE,[])
        except Exception:
            raw=[]
    if isinstance(raw,dict): raw=raw.get("records",[])
    return [x for x in raw if isinstance(x,dict)] if isinstance(raw,list) else []


def _persist_runtime(path_name:str,payload:Any,reason:str)->tuple[bool,str]:
    try:
        from godpick_durability_service import persist_json_permanent
        return persist_json_permanent(path_name,payload,reason=reason)
    except Exception as exc:
        p=BASE_DIR/path_name; p.parent.mkdir(parents=True,exist_ok=True)
        p.write_text(json.dumps(payload,ensure_ascii=False,indent=2,default=str),encoding="utf-8")
        return False,f"僅本機保存：{exc}"


def _slot_datetime(day: datetime, hhmm: str) -> datetime:
    hh,mm=[int(x) for x in hhmm.split(":")]
    return day.replace(hour=hh,minute=mm,second=0,microsecond=0)


def _run_key(job:str, slot_dt:datetime, *, force:bool=False)->str:
    if force:
        # A manual force-all is deployment/diagnostic execution, not a scheduled
        # slot.  Never consume a future production slot such as 20:25.
        return f"{job}|FORCE|{slot_dt.strftime('%Y-%m-%d %H:%M')}"
    return f"{job}|{slot_dt.strftime('%Y-%m-%d %H:%M')}"


def _h243_retry_warning(job: str, row: dict[str, Any]) -> bool:
    # A core source WARNING is not a completed dependency. Other WARNINGs
    # retry only when the handler explicitly identifies remaining actionable work.
    return row.get("last_status") == "WARNING" and (
        job in H155_REQUIRED_REFRESH_JOBS or row.get("retry_pending") is True)


def _h243_same_due_warning(row, slot):
    last=str(row.get("last_slot") or "")
    return len(last)==16 and len(slot)==16 and last[:10]==slot[:10] and last>=slot


def _already_done(status:dict[str,Any],run_key:str)->bool:
    job, _, slot = run_key.partition("|")
    row = (status.get("jobs") or {}).get(job) or {}
    if isinstance(row, dict) and _h243_same_due_warning(row, slot) and _h243_retry_warning(job, row):
        # Evidence retries bind to the exact slot, never reopen older slots.
        if job!='feedback_learning' or (row.get('h248_scheduled') or {}).get('code')!='WAIT_H206_READY' or row.get('last_slot')==slot:
            return False
    return run_key in set(status.get("completed_run_keys",[]) or [])


def _h248_plan(status, job, slot, now, cfg=None):
    from godpick_h248_retry_policy import decision, slot_record
    row = (status.get("jobs") or {}).get(job) or {}
    prior = slot_record(row, slot)
    ready = False
    if prior and prior.get("code")=="WAIT_DEPENDENCY" and cfg is not None:
        jc = (cfg.get("jobs") or {}).get(job) or {}
        # Re-evaluate blocked dependencies against the same authoritative state.
        # The original execution gates still run immediately before each job.
        ready, _ = _dependency_check(jc, status, now)
        if ready:
            ready, _ = _recommendation_final_gate(cfg, status, now, job, recommendation_slot=slot)
    if job=='feedback_learning' and prior and prior.get('code')=='WAIT_H206_READY':
        from godpick_h260_r18_evidence import ready_for_recheck
        ready=ready_for_recheck(BASE_DIR,row,slot,now)
    plan=decision(job, row, slot, now, dependency_ready=ready)
    # H243 migration: an older completed key may have been reopened by a
    # later same-day legacy warning. Respect its original cooldown, without
    # lending its retry budget to a different formal slot.
    if prior is None and not row.get("h248_scheduled") and not (row.get("h248_diagnostic") or {}).get("force") and _h243_retry_warning(job,row) and _h243_same_due_warning(row,slot.strftime("%Y-%m-%d %H:%M")):
        last=_parse_status_datetime(row.get("last_run_at"))
        if last is not None and (now-last).total_seconds()<20*60:
            return {**plan,"allow":False,"retry":False,"reason":"COOLDOWN","next_at":now_text(last+timedelta(minutes=20))}
    return plan


def _h243_due_allowed(status, job, slot, now, cfg=None):
    # Shared by actual Worker, Page17 wakeup preview and next-run table.
    return _h248_plan(status, job, slot, now, cfg)["allow"]


def _h248_retry_candidates(cfg, status, now):
    if not cfg.get("enabled") or (is_announced_closed(now) or (cfg.get("weekdays_only", True) and now.weekday() >= 5)):
        return []
    out=[]
    for job in _ordered_job_keys(cfg):
        jc=(cfg.get("jobs") or {}).get(job) or {}
        if not jc.get("enabled"): continue
        for slot in _due_slots(jc, now, int(cfg.get("grace_minutes",35)), catch_up_missed_same_day=bool(cfg.get("catch_up_missed_same_day",True))):
            if not _already_done(status,_run_key(job,slot)) and _h248_plan(status,job,slot,now,cfg)["retry"]:
                out.append(job)
                break
    return out



def _due_slots(job_cfg:dict[str,Any], now:datetime, grace_minutes:int, *, force:bool=False, catch_up_missed_same_day: bool = True)->list[datetime]:
    if force:
        # Use the actual force execution minute.  Previous V191 code used the
        # day's last configured schedule and could mark a FUTURE slot complete.
        return [now.replace(second=0,microsecond=0)]
    past=[]; within_grace=[]
    for t in _normalize_times(job_cfg.get("times")):
        slot=_slot_datetime(now,t)
        if slot <= now:
            past.append(slot)
            if now <= slot + timedelta(minutes=grace_minutes):
                within_grace.append(slot)
    if within_grace:
        # Only the latest due slot matters for refresh-style jobs; an older slot
        # is superseded by a newer same-day refresh.
        return [max(within_grace)]
    if catch_up_missed_same_day and past:
        # GitHub scheduled workflows are a wake-up hint, not a hard real-time
        # clock.  H10 catches up the latest missed slot on the same trading day
        # instead of silently losing the job after grace_minutes expires.
        return [max(past)]
    return []


def _dependency_check(job_cfg:dict[str,Any],status:dict[str,Any],now:datetime)->tuple[bool,str]:
    if not bool(job_cfg.get("require_dependencies",False)): return True,""
    jobs=status.get("jobs") if isinstance(status.get("jobs"),dict) else {}
    missing=[]
    for dep in job_cfg.get("dependencies",[]) or []:
        row=jobs.get(dep) if isinstance(jobs.get(dep),dict) else {}
        if row.get("last_status")!="SUCCESS" or str(row.get("last_success_at",""))[:10]!=now.strftime("%Y-%m-%d"):
            missing.append(JOB_LABELS.get(dep,dep))
    if missing: return False,"前置尚未於今日成功："+"、".join(missing)
    return True,""


# H155: exact same-batch dependency proof, not "it succeeded sometime today".
H155_REQUIRED_REFRESH_JOBS = (
    "stock_master", "macro_full", "official_factors",
    "super_ai_context", "watchlist_runtime",
)


def h155_verify_same_run_dependencies(executed: list[dict[str, Any]]) -> tuple[bool, str]:
    statuses = {
        str(row.get("job") or ""): str(row.get("status") or "")
        for row in (executed or []) if isinstance(row, dict)
    }
    missing = [JOB_LABELS.get(job, job) + " (" + (statuses.get(job) or "NOT_RUN") + ")"
               for job in H155_REQUIRED_REFRESH_JOBS if statuses.get(job) != "SUCCESS"]
    if missing:
        return False, "H155本輪前置未全部成功，停止推薦重算；不得使用今日較早的成功結果冒充本輪：" + "、".join(missing)
    return True, ""


# H156: manual Page17 refresh has two explicit scopes, independent of the
# user's unattended schedule and independently editable permanent run order.
H156_CORE_REFRESH_AND_RECOMMEND = (*H155_REQUIRED_REFRESH_JOBS, "godpick_recommendation")
H156_MANUAL_BATCH_MODES = ("market_refresh_and_recommend", "full_refresh_and_recommend", "force_enabled_jobs")


def h156_plan_manual_batch(settings: dict[str, Any], mode: str) -> list[str]:
    """Return an exact, fixed dependency order for a one-time Page17 batch.

    CORE avoids unrelated historical/performance network runs; FULL preserves
    the earlier H155 meaning (all currently enabled work, plus the six required
    items). Neither plan changes a permanently saved setting.
    """
    if mode not in H156_MANUAL_BATCH_MODES:
        raise ValueError(f"不支援的17頁更新模式：{mode}")
    if mode == "force_enabled_jobs":
        from godpick_h250r5_manual import plan_enabled
        return plan_enabled(normalize_settings(settings), JOB_LABELS)
    if mode == "market_refresh_and_recommend":
        return list(H156_CORE_REFRESH_AND_RECOMMEND)
    normalized = normalize_settings(settings)
    jobs = normalized.get("jobs") or {}
    enabled = {
        key for key in JOB_LABELS
        if bool((jobs.get(key) or {}).get("enabled", False))
    } | set(H156_CORE_REFRESH_AND_RECOMMEND)
    # Use the known canonical dependency order only for THIS manual dispatch.
    # Force recommendation last even when the saved custom rank has it first.
    order = [key for key in DEFAULT_EXECUTION_ORDER if key in enabled and key != "godpick_recommendation"]
    order.extend(key for key in JOB_LABELS if key in enabled and key not in order and key != "godpick_recommendation")
    return [*order, "godpick_recommendation"]


def h156_manual_batch_summary(rows: list[dict[str, Any]], planned_jobs: list[str] | None = None) -> dict[str, Any]:
    """Derived outcome: dispatched / refreshed / recommended are not synonyms."""
    latest = {str(r.get("job") or ""): str(r.get("status") or "") for r in rows if isinstance(r, dict)}
    essentials = {k: latest.get(k, "NOT_RUN") for k in H155_REQUIRED_REFRESH_JOBS}
    recommendation = latest.get("godpick_recommendation", "NOT_RUN")
    all_fresh = all(s == "SUCCESS" for s in essentials.values())
    return {
        "essential_jobs": essentials,
        "essential_success": all_fresh,
        "recommendation_status": recommendation,
        "recommendation_executed": recommendation in {"SUCCESS", "WARNING"},
        # H159: FULL mode cannot report complete success when its Page10,
        # performance, T+1 or durability predecessor has failed or warned.
        "all_success": all_fresh and recommendation == "SUCCESS" and (
            all(latest.get(job) == "SUCCESS" for job in planned_jobs)
            if planned_jobs is not None else True
        ),
        "unfinished_jobs": [k for k, v in latest.items() if v not in {"SUCCESS", "WARNING"}],
    }


def h156_verify_full_batch_predecessors(executed: list[dict[str, Any]], planned: list[str]) -> tuple[bool, str]:
    """FULL means all requested enabled predecessor jobs, not five core jobs."""
    latest = {str(r.get("job") or ""): str(r.get("status") or "") for r in executed if isinstance(r, dict)}
    missing = [JOB_LABELS.get(job, job) + " (" + (latest.get(job) or "NOT_RUN") + ")"
               for job in planned if job != "godpick_recommendation" and latest.get(job) != "SUCCESS"]
    if missing:
        return False, "H156全模組本輪尚有更新失敗／警示，停止本輪07重新推薦：" + "、".join(missing)
    return True, ""


def _recommendation_final_gate(global_cfg: dict[str, Any], status: dict[str, Any], now: datetime, job: str, *, force: bool = False, recommendation_slot: datetime | None = None) -> tuple[bool, str]:
    """H28: recommendation waits for every enabled predecessor's final daily slot.

    Merely sorting the loop is insufficient when recommendation is scheduled at
    20:55 but learning/performance jobs are configured for 21:05~21:40.  With
    the guard enabled, Page07 stays retryable and the next external wake runs it
    only after all earlier enabled jobs have completed their latest configured
    slot for the same Taiwan date.  SUCCESS and WARNING both create completion
    keys; FAILED/BLOCKED never do, so they naturally keep Page07 waiting.
    """
    if job != "godpick_recommendation" or force:
        return True, ""
    if not bool((global_cfg or {}).get("recommendation_run_last_after_all_enabled", True)):
        return True, ""
    order = _ordered_job_keys(global_cfg)
    try:
        rec_index = order.index("godpick_recommendation")
    except ValueError:
        return True, ""
    waiting: list[str] = []
    # H158: the five market/authority dependencies remain hard SUCCESS gates;
    # history/learning/remote-sync jobs are ordered advisory predecessors.
    # After they have ACTUALLY attempted their final slot, their failure must
    # remain a visible warning rather than block Page07 forever.
    advisory: list[str] = []
    sample_wait = False
    advisory_states = {}
    jobs_cfg = (global_cfg or {}).get("jobs") if isinstance((global_cfg or {}).get("jobs"), dict) else {}
    status_jobs = status.get("jobs") if isinstance(status.get("jobs"), dict) else {}
    for dep in order[:rec_index]:
        dep_cfg = jobs_cfg.get(dep) if isinstance(jobs_cfg.get(dep), dict) else {}
        if not bool(dep_cfg.get("enabled", False)):
            continue
        times = _normalize_times(dep_cfg.get("times"))
        if not times:
            continue
        # Preserve final daily barrier, but an explicitly configured earlier
        # recommendation slot should only wait for its own preceding slots.
        rec_times=_normalize_times((jobs_cfg.get("godpick_recommendation") or {}).get("times"))
        if recommendation_slot is not None and len(rec_times)>1 and recommendation_slot.strftime("%H:%M") < max(rec_times):
            times=[x for x in times if x<=recommendation_slot.strftime("%H:%M")]
            if not times:continue
        latest_slot = _slot_datetime(now, max(times))
        label = JOB_LABELS.get(dep, dep)
        if now < latest_slot:
            waiting.append(f"{label}（最後時段 {latest_slot.strftime('%H:%M')} 尚未到）")
            continue
        key = _run_key(dep, latest_slot)
        dep_state = status_jobs.get(dep) if isinstance(status_jobs.get(dep), dict) else {}
        last_status = str(dep_state.get("last_status") or "尚未完成")
        last_slot = str(dep_state.get("last_slot") or "")
        # Success/warning completion keys are authoritative only for this slot.
        if _already_done(status, key):
            if dep not in H155_REQUIRED_REFRESH_JOBS and last_status == "WARNING" and last_slot == latest_slot.strftime("%Y-%m-%d %H:%M"):
                if dep == "feedback_learning" and dep_state.get("h259r8_warning_kind") == "SAMPLE_WAIT_ONLY":
                    sample_wait = True
                else:
                    advisory.append(f"{label}(WARNING)")
                    advisory_states[dep] = "WARNING"
            continue
        # A fresh, attempted failure is not the same as never running.  Do not
        # let failed historical GitHub/Firestore sync permanently suppress a
        # fully verified five-source stock study.  Retain the warning and H126.
        attempted_this_slot = (
            last_slot == latest_slot.strftime("%Y-%m-%d %H:%M")
            and str(dep_state.get("last_run_at") or "")[:10] == now.strftime("%Y-%m-%d")
        )
        if dep not in H155_REQUIRED_REFRESH_JOBS and attempted_this_slot and last_status in {"FAILED", "BLOCKED", "WARNING"}:
            advisory.append(f"{label}({last_status})")
            advisory_states[dep] = last_status
            continue
        suffix = f"{last_status} {last_slot}".strip()
        waiting.append(f"{label}（{latest_slot.strftime('%H:%M')} 最終時段未完成；{suffix}）")
    if waiting:
        return False, "H28最終推薦閘門等待：" + "、".join(waiting)
    if advisory:
        from godpick_h259_r8_completion import independent_advisory
        independent = independent_advisory(advisory_states)
        # Use same-slot structured result from the current scheduler, never infer
        # independence from a legacy free-text warning or an older receipt.
        if any((status_jobs.get(dep) or {}).get('h260r15_advisory_verified') is not True for dep in advisory_states):
            independent = ''
        if independent:return True, independent
        return True, "H158研究前置非核心工作未完全成功，07僅能標記警示並保留交易授權規則：" + "、".join(advisory) + ("｜" + SAMPLE_ADVISORY if sample_wait else "")
    return True, SAMPLE_ADVISORY if sample_wait else ""


def _pid_alive(pid: Any, owner_host: str = "") -> bool | None:
    """Return True/False for a same-host PID, None when another host owns it."""
    try:
        pid_i = int(pid or 0)
    except Exception:
        return False
    if pid_i <= 0:
        return False
    current_host = socket.gethostname()
    if owner_host and owner_host != current_host:
        return None
    if pid_i == os.getpid():
        return True
    if os.name == "nt":
        try:
            import ctypes
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            handle = ctypes.windll.kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid_i)
            if handle:
                ctypes.windll.kernel32.CloseHandle(handle)
                return True
            return False
        except Exception:
            return None
    try:
        os.kill(pid_i, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except Exception:
        return None


def _read_lock_meta() -> dict[str, Any]:
    try:
        raw = json.loads(LOCK_FILE.read_text(encoding="utf-8-sig")) if LOCK_FILE.exists() else {}
        return raw if isinstance(raw, dict) else {}
    except Exception:
        return {}


def _acquire_lock(max_age_minutes:int=240)->tuple[bool,str]:
    """Acquire scheduler lock and immediately reclaim locks left by a dead PID."""
    try:
        if LOCK_FILE.exists():
            age=max(0.0, time.time()-LOCK_FILE.stat().st_mtime)
            meta=_read_lock_meta()
            alive=_pid_alive(meta.get("pid"), str(meta.get("host") or ""))
            if alive is True:
                return False,f"中央排程已有執行中鎖定（PID {meta.get('pid')}，{age/60:.1f}分鐘）"
            if alive is None and age<max_age_minutes*60:
                return False,f"中央排程可能由其他主機執行中（{age/60:.1f}分鐘）"
            # Same-host dead PID or genuinely stale cross-host lock: reclaim now.
            LOCK_FILE.unlink(missing_ok=True)
        payload={"pid":os.getpid(),"host":socket.gethostname(),"started_at":now_text(),"updated_at":now_text(),"current_job":""}
        LOCK_FILE.write_text(json.dumps(payload,ensure_ascii=False),encoding="utf-8")
        return True,""
    except Exception as exc:
        return False,f"排程鎖建立失敗：{exc}"


def _touch_lock(current_job: str = "") -> None:
    try:
        if not LOCK_FILE.exists():
            return
        meta=_read_lock_meta()
        if int(meta.get("pid") or 0) != os.getpid():
            return
        meta["updated_at"]=now_text()
        meta["current_job"]=str(current_job or "")
        LOCK_FILE.write_text(json.dumps(meta,ensure_ascii=False),encoding="utf-8")
    except Exception:
        pass


def _release_lock():
    try:
        meta=_read_lock_meta()
        if not meta or int(meta.get("pid") or 0)==os.getpid():
            LOCK_FILE.unlink(missing_ok=True)
    except Exception:
        pass


def _repair_failed_completed_keys(status: dict[str, Any]) -> int:
    """V191 hotfix: FAILED/BLOCKED slots must remain retryable within grace window."""
    completed=list(status.get("completed_run_keys",[]) or [])
    if not completed:
        return 0
    bad=set()
    jobs=status.get("jobs") if isinstance(status.get("jobs"),dict) else {}
    for job, row in jobs.items():
        if not isinstance(row,dict) or row.get("last_status") == "SUCCESS" or (row.get("last_status") == "WARNING" and not _h243_retry_warning(job,row)):
            continue
        if (row.get("h248_diagnostic") or {}).get("force") is True:
            continue  # manual failure cannot invalidate a scheduled success key
        slot=str(row.get("last_slot") or "").strip()
        if slot:
            bad.add(f"{job}|{slot}")
    if not bad:
        return 0
    repaired=[k for k in completed if k not in bad]
    removed=len(completed)-len(repaired)
    status["completed_run_keys"]=repaired[-1200:]
    return removed


def _repair_future_completed_keys(status: dict[str, Any], now: datetime) -> int:
    """Remove legacy non-FORCE completion keys that point to future slots.

    H2 stopped creating these keys, but old bad keys can survive in runtime-data
    and suppress tonight's real 20:25/20:55 jobs.  FORCE keys are diagnostic
    history and are never touched.
    """
    completed=list(status.get("completed_run_keys",[]) or [])
    if not completed:
        return 0
    repaired=[]; removed=0
    for key in completed:
        text=str(key or "")
        if "|FORCE|" in text:
            repaired.append(text); continue
        try:
            job, slot_text = text.split("|",1)
            slot_dt=datetime.strptime(slot_text,"%Y-%m-%d %H:%M").replace(tzinfo=TZ)
        except Exception:
            repaired.append(text); continue
        if slot_dt > now + timedelta(minutes=1):
            removed += 1
            continue
        repaired.append(text)
    status["completed_run_keys"]=repaired[-1200:]
    return removed


def _checkpoint_runtime(status: dict[str, Any], history: list[dict[str, Any]], cfg: dict[str, Any], reason: str) -> None:
    """H153.3: immediate local atomic checkpoint; coalesced remote verification.

    Before/after each of 14 jobs, the former implementation synchronously
    performed four or more remote GitHub/Firestore operations. When credentials
    or network failed, the scheduler appeared frozen for minutes. Intermediate
    checkpoints are now locally atomic; the terminal checkpoint still uses
    synchronous remote persistence for external reboot safety. Intermediate
    statuses must not be called remotely confirmed until that terminal save.
    """
    history[:] = history[-int(cfg.get("history_keep",400)):]
    status["updated_at"] = now_text()
    terminal = reason in {"run-finished", "run-paused-pending-retry"}
    files = (
        (STATUS_FILE, status, "status"),
        (HISTORY_FILE, {"version": VERSION, "updated_at": now_text(), "records": history}, "history"),
    )
    for path, payload, label in files:
        try:
            if terminal:
                _persist_runtime(path, payload, f"H153.3 terminal remote checkpoint｜{reason}｜{label}")
            else:
                # Avoid racing the final authoritative status with an old
                # asynchronous remote write. Do not claim remote confirmation.
                from godpick_persistence_service import write_local_json_atomic
                write_local_json_atomic(path, payload)
        except Exception:
            # Even a failed durable coordinator must not destroy the scheduler
            # status. Reported remote confirmation remains false until proven.
            try:
                from godpick_persistence_service import write_local_json_atomic
                write_local_json_atomic(path, payload)
            except Exception:
                pass


def _execute_one(job:str, job_cfg:dict[str,Any], global_cfg:dict[str,Any]) -> dict[str,Any]:
    from godpick_auto_update_tasks import TASK_HANDLERS
    handler=TASK_HANDLERS.get(job)
    if not callable(handler): return {"ok":False,"message":f"找不到工作處理器：{job}"}
    options = job_cfg.get("options") if isinstance(job_cfg.get("options"), dict) else {}
    if job == "feedback_learning":
        options = {**options, "h259r14_audit": True}
    retry_override = options.get("scheduler_immediate_retries")
    if retry_override is None:
        # Remote-record jobs are individually network-heavy, and H7 already
        # provides a durable follow-up. Never retry an entire completed
        # calculation + remote save 2 more times in the same UI request.
        retry_count = 0 if job in {"record_latest_price", "record_performance", "recommend_list_performance", "recommend_list_n_day", "recommend_list_hits", "super_ai_context"} else int(global_cfg.get("retry_count",2) or 0)
    else:
        retry_count = max(0, min(int(retry_override or 0), 1 if job in {"record_latest_price", "record_performance", "recommend_list_performance", "recommend_list_n_day", "recommend_list_hits"} else 5))
    # H248: scheduled retries are spaced across wakes, not repeated expensive
    # calls inside a single wake. Keep manual retry settings as an upper bound.
    from godpick_h248_retry_policy import immediate_retry_allowed
    attempts=1 if global_cfg.get("_h248_single_attempt") else max(1,retry_count+1)
    delay=int(global_cfg.get("retry_delay_seconds",20) or 20)
    last={}
    for n in range(1,attempts+1):
        _touch_lock(job)
        try: last=handler(dict(options)) or {}
        except Exception as exc: last={"ok":False,"message":f"{type(exc).__name__}: {exc}"}
        last["attempt"]=n; last["max_attempts"]=attempts
        if last.get("ok"): break
        if job in _H1533_REMOTE_FANOUT and _r12_remote_diagnostic(last) in {"PERMISSION", "REMOTE_RATE_LIMIT", "AUTHORITY_CONFLICT", "DURABILITY_ONLY"}:
            # Never replay a full history mutation after an unconfirmed write.
            break
        if not immediate_retry_allowed(job,last): break
        if n<attempts:
            _touch_lock(f"{job}｜等待重試 {n+1}/{attempts}")
            time.sleep(delay)
    _touch_lock(job)
    return last


_H1533_REMOTE_FANOUT = {
    "record_latest_price", "record_performance", "recommend_list_performance",
    "recommend_list_n_day", "recommend_list_hits",
}


def _r12_remote_diagnostic(result):
    from godpick_h248_retry_policy import classify
    return classify('', result)['code']


def _h1533_remote_failure(job: str, result: dict[str, Any]) -> bool:
    """Open a per-run circuit only for an explicit remote persistence failure.

    Do not conflate absent historical data, price service errors or a slow
    provider with failed remote permission; those have separate diagnostics.
    """
    if job not in _H1533_REMOTE_FANOUT or bool(result.get("ok")):
        return False
    message = str(result.get("message") or "")
    if _r12_remote_diagnostic(result) in {"PERMISSION", "REMOTE_RATE_LIMIT"}:
        details = result.get("details") if isinstance(result.get("details"), dict) else {}
        text = message + " " + " ".join(str(x) for x in (details.get("sync_messages") or []))
        if "H250R12" in text:
            return True
    if not any(x in message for x in ("永久同步失敗", "同步失敗", "永久化失敗")):
        return False
    # H159: a generic failed remote confirmation may be a transient GitHub
    # conflict/timeout. Do not stop every later Page10 tracker on that basis.
    # Open the safety circuit only when an actual persistent credentials/rights
    # failure is evidenced. Preserve each per-job failure in history regardless.
    details = result.get("details") if isinstance(result.get("details"), dict) else {}
    report = " ".join(str(v) for v in (details.get("sync_messages") or []))
    text = (message + " " + report).lower()
    hard_markers = ("http 401", "http 403", "401 unauthorized", "403 forbidden",
                    "token 未設定", "token missing", "invalid token", "bad credentials",
                    "permission denied", "resource not accessible by integration")
    return any(marker in text for marker in hard_markers)


def _emit_progress(progress_callback, event: dict[str, Any]) -> None:
    """Best-effort live progress callback; UI failures must never stop scheduler work."""
    if not callable(progress_callback):
        return
    try:
        progress_callback(dict(event or {}))
    except Exception:
        # Progress rendering is observational only.  Never let a Streamlit/UI
        # callback failure change durable scheduler execution semantics.
        return


def run_due_jobs(*, now:datetime|None=None, force_all_enabled:bool=False, simulate:bool=False, selected_jobs:list[str]|None=None, progress_callback=None, temporary_enable_jobs:list[str]|None=None, strict_same_run:bool=False, execution_order_override:list[str]|None=None, manual_batch_mode:str="", retry_only:bool=False) -> dict[str,Any]:
    from godpick_h248_retry_policy import record_result
    if retry_only and (force_all_enabled or temporary_enable_jobs or strict_same_run or manual_batch_mode or selected_jobs is not None or execution_order_override):
        raise ValueError("H248 selective retry cannot combine with force or override")
    now=(now or now_tw()).astimezone(TZ); cfg=load_settings(); status=load_status(); history=load_history()
    if simulate:
        cfg,status,history=copy.deepcopy((cfg,status,history))
    _r5_manual=manual_batch_mode == "force_enabled_jobs"
    if _r5_manual:
        from godpick_h250r5_manual import plan_enabled, verify_restored_settings
        if not force_all_enabled or temporary_enable_jobs or selected_jobs is not None or execution_order_override:
            raise ValueError("R5 手動全啟用不接受其他工作範圍或臨時啟用覆寫")
        _r5_raw=_read_local(SETTINGS_FILE,{})
        if os.environ.get("GITHUB_ACTIONS")=="true":
            verify_restored_settings(_r5_raw,BASE_DIR)
        selected_jobs=plan_enabled(cfg,JOB_LABELS,raw=_r5_raw)
        if not selected_jobs:
            return {"ok":False,"skipped":True,"executed":[],"message":"R5 沒有已啟用工作；未執行任何項目"}
        execution_order_override=list(selected_jobs)
        strict_same_run=True
        # H258-R5: use the saved enabled scope, but actual refresh options for
        # this explicit full update only. No edits to persistent settings.
        cfg=copy.deepcopy(cfg)
        for _key,_options in {
            'record_latest_price':{'only_active':False},
            'record_performance':{'process_all':True,'stale_minutes':0},
            'recommend_list_performance':{'process_all':True},
        }.items():
            if _key in selected_jobs:cfg['jobs'][_key].setdefault('options',{}).update(_options)
    # H156: fixed one-run order. Do not persist this override to scheduler JSON.
    if execution_order_override:
        cfg=copy.deepcopy(cfg)
        cfg["execution_order"]=_normalize_execution_order(execution_order_override)
        cfg["recommendation_run_last_after_all_enabled"]=True
    if manual_batch_mode and manual_batch_mode not in H156_MANUAL_BATCH_MODES:
        raise ValueError(f"無效的17頁手動批次模式：{manual_batch_mode}")
    batch_id=(str(os.environ.get("GITHUB_RUN_ID") or "").strip() + "." + str(os.environ.get("GITHUB_RUN_ATTEMPT") or "1")) if os.environ.get("GITHUB_RUN_ID") else f"local-{now.strftime('%Y%m%dT%H%M%S')}-{os.getpid()}"

    # H155: a Page17 explicitly requested full refresh must run every *required*
    # dependency in this batch, even when its unattended schedule is disabled.
    # This in-memory override never modifies permanently saved scheduler settings.
    if temporary_enable_jobs:
        cfg=copy.deepcopy(cfg)
        for _required_job in temporary_enable_jobs:
            if _required_job in JOB_LABELS:
                cfg.setdefault("jobs", {}).setdefault(_required_job, {})["enabled"]=True
    status.setdefault("version",VERSION); status.setdefault("jobs",{}); status.setdefault("completed_run_keys",[])
    # R5 manual state is isolated from the regular schedule's completion keys and last-slot retry state.
    _r5_scheduled_jobs=copy.deepcopy(status["jobs"]) if _r5_manual else None
    _r5_scheduled_keys=list(status["completed_run_keys"]) if _r5_manual else None
    repaired_count=0 if _r5_manual else _repair_failed_completed_keys(status)
    repaired_future_count=0 if _r5_manual else _repair_future_completed_keys(status, now)
    status["version"]=VERSION; status["last_wakeup_at"]=now_text(now); status["scheduler_enabled"]=bool(cfg.get("enabled"))
    _wake_source = str(os.environ.get("GODPICK_WAKEUP_SOURCE") or os.environ.get("GODPICK_WAKEUP_EVENT") or ("page17_force" if force_all_enabled else "interactive_due_check")).strip()
    status["last_wakeup_source"] = _wake_source[:80]
    # H27: bind every persisted heartbeat to the concrete external wake.  GitHub
    # exposes GITHUB_RUN_ID/GITHUB_RUN_ATTEMPT automatically; Windows/manual wakes
    # may leave them blank but still retain source/time.
    status["last_wakeup_run_id"] = str(os.environ.get("GITHUB_RUN_ID") or os.environ.get("GODPICK_WAKEUP_RUN_ID") or "").strip()
    status["last_wakeup_attempt"] = str(os.environ.get("GITHUB_RUN_ATTEMPT") or "").strip()
    status["last_wakeup_event"] = str(os.environ.get("GODPICK_WAKEUP_EVENT") or "").strip()

    # H10: a manual force-all is deployment validation and must never hijack
    # unattended production slots.  Older H5 behavior converted the next cron
    # wake into force-all retry-only mode; two stubborn failed jobs could then
    # suppress every real due job for up to 12 hours.  Preserve the diagnostic
    # evidence, but let the normal scheduled due-check proceed independently.
    resumed_force=False
    prior_active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
    if not force_all_enabled and selected_jobs is None and prior_active.get("mode")=="force_all":
        pending=[str(x) for x in (prior_active.get("pending_jobs") or []) if str(x) in JOB_LABELS]
        if pending:
            snapshot={**prior_active}
            snapshot["deferred_at"]=now_text(now)
            snapshot["reason"]="H10：未完成強制驗證不再攔截正式無人值守排程；正式時段優先，必要時可由Page17再次手動強制驗證。"
            status["last_incomplete_run"]=snapshot
            status["last_force_pending_jobs"]=pending
        status.pop("active_run",None)

    if not cfg.get("enabled") and not force_all_enabled:
        _skip_msg="V191中央自動排程目前未啟用；未執行任何工作。"
        status["last_wakeup_result"]="SKIPPED_DISABLED"
        status["last_wakeup_message"]=_skip_msg
        status["updated_at"]=now_text(now)
        if not simulate:
            _persist_runtime(STATUS_FILE,status,"V191-H27 wake heartbeat｜scheduler disabled")
        return {"ok":True,"skipped":True,"message":_skip_msg,"executed":[],"settings":cfg,"status":status}
    if (is_announced_closed(now) or (cfg.get("weekdays_only",True) and now.weekday()>=5)) and not force_all_enabled:
        _holiday=is_announced_closed(now)
        _skip_msg="今日為公告休市日，不執行自動交易資料工作。" if _holiday else "今日為週末，依設定不執行自動交易資料工作。"
        status["last_wakeup_result"]="SKIPPED_HOLIDAY" if _holiday else "SKIPPED_WEEKEND"
        status["last_wakeup_message"]=_skip_msg
        status["updated_at"]=now_text(now)
        if not simulate:
            _persist_runtime(STATUS_FILE,status,"V191-H27 wake heartbeat｜weekend skip")
        return {"ok":True,"skipped":True,"message":_skip_msg,"executed":[],"settings":cfg,"status":status}
    lock_ok,lock_msg=(True,"") if simulate else _acquire_lock()
    if not lock_ok:
        status["last_wakeup_result"]="SKIPPED_ACTIVE_LOCK"
        status["last_wakeup_message"]=str(lock_msg or "中央排程已有執行中鎖定")
        status["updated_at"]=now_text(now)
        if not simulate:
            _persist_runtime(STATUS_FILE,status,"V191-H27 wake heartbeat｜active lock")
        return {"ok":False,"skipped":True,"message":lock_msg,"executed":[],"settings":cfg,"status":status}

    # H248: decide only after the existing lock. An empty selective plan must
    # never fall through to the original 'all enabled' behavior.
    if retry_only:
        selected_jobs=_h248_retry_candidates(cfg,status,now)
    enabled_order=[job for job in _ordered_job_keys(cfg) if bool(((cfg.get("jobs") or {}).get(job) or {}).get("enabled",False)) and (selected_jobs is None or job in selected_jobs)]
    planned_order=[]
    for _job in enabled_order:
        _jc=(cfg.get("jobs") or {}).get(_job) or {}
        _slots=_due_slots(
            _jc, now, int(cfg.get("grace_minutes",35)),
            force=force_all_enabled,
            catch_up_missed_same_day=bool(cfg.get("catch_up_missed_same_day",True)),
        )
        if any(force_all_enabled or (not _already_done(status, _run_key(_job, _slot, force=force_all_enabled)) and _h243_due_allowed(status,_job,_slot,now,cfg)) for _slot in _slots):
            planned_order.append(_job)
    # H258-R6: permanent actual scope, not the mutable Page17 preview.
    _r6_request=os.environ.get('GODPICK_H249_REQUEST','') if _r5_manual and not simulate and os.environ.get('GITHUB_ACTIONS')=='true' else ''
    _r6_store=None
    if _r6_request:
        from godpick_h249_queue import Store, note_force_plan, GuardError
        try:
            _r6_store=Store.worker()
            note_force_plan(_r6_store,_r6_request,batch_id,list(planned_order))
        except Exception as exc:
            _release_lock()
            reason=str(exc) if isinstance(exc,GuardError) else type(exc).__name__
            return {'ok':False,'executed':[],'message':'H258-R6 永久計畫未確認；未執行工作：'+reason,'batch_id':batch_id,'manual_batch_mode':manual_batch_mode}
    _progress_total=len(planned_order)
    _progress_counts={"success":0,"warning":0,"failed":0,"blocked":0}
    _emit_progress(progress_callback,{
        "event":"run_start","force_all":bool(force_all_enabled),"simulate":bool(simulate),
        "resumed_force_batch":bool(resumed_force),"total_jobs":_progress_total,"completed_jobs":0,
        "pending_jobs":list(planned_order),"started_at":now_text(now),**_progress_counts,
    })
    if not simulate:
        if not resumed_force:
            status["active_run"]={
                "mode":"force_all" if force_all_enabled else "scheduled",
                "batch_id":batch_id,"batch_mode":manual_batch_mode or ("force_all" if force_all_enabled else "scheduled"),
                "started_at":now_text(now),"updated_at":now_text(now),"pid":os.getpid(),"host":socket.gethostname(),
                "pending_jobs":list(planned_order),"planned_jobs":list(planned_order),"completed_jobs":[],"failed_jobs":[],"blocked_jobs":[],
                "current_job":"","current_job_started_at":"","last_progress_at":now_text(now),
            }
        else:
            status["active_run"]["resumed_at"]=now_text(now)
            status["active_run"]["pid"]=os.getpid(); status["active_run"]["host"]=socket.gethostname()
        repair_msgs=[]
        if repaired_count:
            repair_msgs.append(f"清除 {repaired_count} 個舊版誤標失敗完成鍵")
        if repaired_future_count:
            repair_msgs.append(f"清除 {repaired_future_count} 個尚未到時卻誤標完成的未來正式slot")
        if repair_msgs:
            status["last_repair_message"]="；".join(repair_msgs)+"，恢復正確排程。"
        status["last_wakeup_result"]="RUNNING"
        status["last_wakeup_message"]="中央排程已喚醒並進入到期工作檢查/執行。"
        _checkpoint_runtime(status,history,cfg,"run-start")

    executed=[]; overall=True
    _h1533_sync_breaker = ""  # reset every wake; no permanent circuit lockout
    try:
        for job in _ordered_job_keys(cfg):
            job_cfg=(cfg.get("jobs") or {}).get(job) or {}
            if selected_jobs is not None and job not in selected_jobs: continue
            if not bool(job_cfg.get("enabled",False)): continue
            due=_due_slots(job_cfg,now,int(cfg.get("grace_minutes",35)),force=force_all_enabled,catch_up_missed_same_day=bool(cfg.get("catch_up_missed_same_day",True)))
            job_had_slot=False
            for slot in due:
                key=_run_key(job,slot,force=force_all_enabled)
                if _r5_manual: key += "|" + batch_id
                if not force_all_enabled and (_already_done(status,key) or not _h243_due_allowed(status,job,slot,now,cfg)): continue
                if retry_only and not _h248_plan(status,job,slot,now,cfg)["retry"]: continue
                job_had_slot=True
                if not simulate: _touch_lock(job)
                try:
                    _progress_index=planned_order.index(job)+1
                except Exception:
                    _progress_index=len(executed)+1
                if not simulate:
                    active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
                    active["current_job"]=job
                    active["current_job_started_at"]=now_text()
                    active["last_progress_at"]=now_text()
                    active["updated_at"]=now_text()
                    status["last_progress_at"]=active["last_progress_at"]
                    _checkpoint_runtime(status,history,cfg,f"before-{job}")
                _emit_progress(progress_callback,{
                    "event":"job_start","job":job,"job_label":JOB_LABELS.get(job,job),
                    "index":_progress_index,"total_jobs":_progress_total,"completed_jobs":len(executed),
                    "slot":slot.strftime("%Y-%m-%d %H:%M"),"started_at":now_text(now) if simulate else now_text(),
                    **_progress_counts,
                })
                _h158_advisory_warning = ""
                if strict_same_run and job=="godpick_recommendation":
                    # A complete H156 manual batch proves its own dependencies;
                    # stale/missing earlier-day status never substitutes for it.
                    deps_ok,deps_msg=h155_verify_same_run_dependencies(executed)
                    if deps_ok and _r5_manual and job_cfg.get("require_dependencies",False):
                        _r5_done={r.get("job"):r.get("status") for r in executed}
                        _r5_missing=[d for d in (job_cfg.get("dependencies") or []) if _r5_done.get(d)!="SUCCESS"]
                        if _r5_missing:
                            deps_ok=False
                            deps_msg="R5 本輪自訂前置尚未成功："+"、".join(JOB_LABELS.get(d,d) for d in _r5_missing)
                    if deps_ok and manual_batch_mode in ("full_refresh_and_recommend","force_enabled_jobs"):
                        _full_ok, _full_msg = h156_verify_full_batch_predecessors(executed, list(selected_jobs or []))
                        if not _full_ok:
                            # H159: after five verified core sources, optional
                            # performance/sync failures are warnings to the 07
                            # research run, not an infinite block. The FULL
                            # batch remains NOT all-success in its validation.
                            _bad = [r for r in executed if r.get("status") != "SUCCESS"]
                            _sample_only = bool(_bad and all(r.get("job")=="feedback_learning" and r.get("status")=="WARNING" and sample_wait_only({"ok":True,"warning":True,"details":r.get("details")}) for r in _bad))
                            from godpick_h259_r8_completion import independently_verified_predecessors
                            _independent = independently_verified_predecessors(_bad)
                            _h158_advisory_warning = SAMPLE_ADVISORY if _sample_only else (_independent or "H159全模組非核心工作未全數成功：" + _full_msg)
                elif _r5_manual:
                    # Never use earlier routine slot state as a manual dependency.
                    # Explicitly configured data dependencies still need evidence
                    # from this same batch; normally only 07 declares them.
                    _manual_done={r.get('job'):r.get('status') for r in executed}
                    _missing=[d for d in (job_cfg.get('dependencies') or []) if _manual_done.get(d)!='SUCCESS'] if job_cfg.get('require_dependencies',False) else []
                    deps_ok=not _missing
                    deps_msg='' if deps_ok else 'R5 本輪資料前置未成功：'+'、'.join(JOB_LABELS.get(d,d) for d in _missing)
                else:
                    deps_ok,deps_msg=_dependency_check(job_cfg,status,now)
                if deps_ok:
                    deps_ok,deps_msg=_recommendation_final_gate(cfg,status,now,job,force=force_all_enabled,recommendation_slot=slot)
                    if deps_ok and job == "godpick_recommendation":
                        _h158_advisory_warning = "｜".join(
                            x for x in (_h158_advisory_warning, str(deps_msg or "")) if x
                        )
                started=now_text(now) if simulate else now_text()
                _r6_not_invoked=''
                _r10_started=time.monotonic()
                if not deps_ok:
                    _r6_not_invoked='DEPENDENCY'
                    result={"ok":False,"blocked":True,"message":deps_msg,"finished_at":now_text(now) if simulate else now_text()}
                elif _h1533_sync_breaker and job in _H1533_REMOTE_FANOUT and not simulate:
                    # A confirmed remote failure earlier this wake must not
                    # trigger four more full-history syncs and minute-long
                    # network retries. Keep the slot BLOCKED (retryable), not
                    # SUCCESS, and allow the dedicated H7 durability job.
                    _r6_not_invoked='REMOTE_WRITE_BREAKER'
                    result={"ok":False,"blocked":True,
                        "message":f"H153.3遠端永久同步暫停：{_h1533_sync_breaker} 已失敗；本工作尚未執行，保留資料，下輪重試／使用17永久化修復。",
                        "finished_at":now_text()}
                elif simulate:
                    result={"ok":True,"simulated":True,"message":"模擬：到期且前置條件已通過，未實際執行。","finished_at":now_text(now)}
                else:
                    from godpick_h249_queue import guarded_execute
                    from godpick_h258r9_execution import observe_job
                    def _r9_invoke():
                        with observe_job(job,lambda e:_emit_progress(progress_callback,e)):
                            invoke_cfg = job_cfg
                            if job == "godpick_recommendation" and not force_all_enabled and slot.strftime("%H:%M") >= "18:15":
                                # Only the real scheduled EOD slot, not research scans
                                # or manual force; bind preflight to the due date.
                                invoke_cfg = {**job_cfg,"options":{**(job_cfg.get("options") or {}),"h259r8_eod_slot_day":slot.strftime("%Y-%m-%d")}}
                            elif job == "godpick_recommendation" and not force_all_enabled:
                                # The afternoon slot is research only if the
                                # same-day official publication is not yet due.
                                # Never apply this allowance to an evening slot.
                                invoke_cfg = {**job_cfg,"options":{**(job_cfg.get("options") or {}),"h260r5_research_slot_day":slot.strftime("%Y-%m-%d")}}
                            raw_result = _execute_one(job,invoke_cfg,{**cfg,"_h248_single_attempt":_r5_manual or not force_all_enabled})
                            # Classify BEFORE H249 stores the return; UI and journal must agree.
                            return add_advisory(raw_result, _h158_advisory_warning)
                    result=guarded_execute(job,slot,force_all_enabled,batch_id,status,_r9_invoke)
                if not simulate and not _r6_not_invoked and not result.get('blocked') and result.get('duration_seconds') is None:
                    result['duration_seconds']=round(max(0,time.monotonic()-_r10_started),3)
                if _r6_request and _r6_not_invoked:
                    from godpick_h249_queue import note_not_invoked
                    try:note_not_invoked(_r6_store,_r6_request,batch_id,job,_r6_not_invoked)
                    except GuardError as exc:
                        result['message']=str(result.get('message') or '')+'｜H258-R6 未執行回執未確認：'+str(exc)
                row={
                    "batch_id":batch_id,"batch_mode":manual_batch_mode or ("force_all" if force_all_enabled else "scheduled"),
                    "run_key":key,"job":job,"job_label":JOB_LABELS.get(job,job),"slot":slot.strftime("%Y-%m-%d %H:%M"),
                    "started_at":started,"finished_at":result.get("finished_at") or now_text(),"status":("WARNING" if result.get("ok") and result.get("warning") else ("SUCCESS" if result.get("ok") else ("BLOCKED" if result.get("blocked") else "FAILED"))),
                    "message":str(result.get("message") or ""),"duration_seconds":result.get("duration_seconds"),"attempt":result.get("attempt"),"details":result.get("details",{}),
                }
                if _h1533_remote_failure(job, result):
                    _h1533_sync_breaker = job
                js=status["jobs"].setdefault(job,{})
                record_result(job,js,result,row,slot,force=force_all_enabled,simulate=simulate)
                if not simulate and job in ('record_latest_price','feedback_learning'):
                    from godpick_h259_r8_completion import independently_verified_predecessors
                    js['h260r15_advisory_verified'] = bool(independently_verified_predecessors([row]))
                if not simulate and job == "feedback_learning":
                    js["h259r8_warning_kind"] = "SAMPLE_WAIT_ONLY" if sample_wait_only(result) else "OTHER_OR_NONE"
                record_scheduled_seal(js,result,row,force=force_all_enabled,simulate=simulate)
                if not simulate and job == 'godpick_recommendation':
                    detail=result.get('details') if isinstance(result.get('details'),dict) else {}
                    scope=detail.get('h260r5_formal_seal_status')
                    js['h260r5_formal_seal_status']=scope if scope in ('NOT_DUE','CONFIRMED','UNCONFIRMED') else 'UNCONFIRMED'
                if not simulate:
                    row["h248_diagnostic"]=dict(js.get("h248_diagnostic") or {})
                executed.append(row); history.append({k:v for k,v in row.items() if k != "details"})
                js.update({"label":JOB_LABELS.get(job,job),"last_status":row["status"],"last_run_at":row["finished_at"],"last_message":row["message"],"last_duration_seconds":row.get("duration_seconds"),"last_slot":row["slot"]})
                completed=list(status.get("completed_run_keys",[]) or [])
                js["retry_pending"] = bool(row["status"] == "WARNING" and (job in H155_REQUIRED_REFRESH_JOBS or result.get("retry_pending") is True))
                if job=='feedback_learning':
                    js['retry_pending']=bool(js['retry_pending'] and (js.get('h248_diagnostic') or {}).get('code')=='WAIT_H206_READY')
                if row["status"] in {"SUCCESS","WARNING"}:
                    if row["status"]=="SUCCESS":
                        js["last_success_at"]=row["finished_at"]
                    else:
                        js["last_warning_at"]=row["finished_at"]
                    if js["retry_pending"]:
                        overall=False
                        completed=[x for x in completed if x != key]
                        # The H206 warning is an attempted, independently verified
                        # non-core job; keep its historical completion key for the
                        # advisory gate. _already_done still reopens its exact slot.
                        if job=='feedback_learning' and (js.get('h248_scheduled') or {}).get('code')=='WAIT_H206_READY':
                            completed.append(key)
                    else:
                        js["last_completed_at"]=row["finished_at"]
                        if key not in completed: completed.append(key)
                else:
                    overall=False
                    # Failed/blocked slots remain retryable; warnings are complete
                    # degraded runs and must not loop forever.
                    completed=[x for x in completed if x != key]
                    js["last_failed_at"]=row["finished_at"]
                status["completed_run_keys"]=completed[-1200:]
                if not simulate:
                    active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
                    if row["status"]=="FAILED" and job not in active.get("failed_jobs",[]): active.setdefault("failed_jobs",[]).append(job)
                    if row["status"]=="BLOCKED" and job not in active.get("blocked_jobs",[]): active.setdefault("blocked_jobs",[]).append(job)
                    if row["status"]=="WARNING" and job not in active.get("warning_jobs",[]): active.setdefault("warning_jobs",[]).append(job)
                    active["last_job"]=job; active["last_status"]=row["status"]; active["updated_at"]=now_text()
                    active["last_progress_at"]=active["updated_at"]
                    active["current_job"]=""
                    active["current_job_started_at"]=""
                    status["last_progress_at"]=active["last_progress_at"]
                    status["last_summary"]={"executed":len(executed),"success":sum(1 for x in executed if x["status"]=="SUCCESS"),"warning":sum(1 for x in executed if x["status"]=="WARNING"),"failed":sum(1 for x in executed if x["status"]=="FAILED"),"blocked":sum(1 for x in executed if x["status"]=="BLOCKED"),"in_progress":True}
                    _checkpoint_runtime(status,history,cfg,f"after-{job}-{row['status'].lower()}")
                _progress_counts={
                    "success":sum(1 for x in executed if x["status"]=="SUCCESS"),
                    "warning":sum(1 for x in executed if x["status"]=="WARNING"),
                    "failed":sum(1 for x in executed if x["status"]=="FAILED"),
                    "blocked":sum(1 for x in executed if x["status"]=="BLOCKED"),
                }
                _emit_progress(progress_callback,{
                    "event":"job_complete","job":job,"job_label":JOB_LABELS.get(job,job),
                    "index":_progress_index,"total_jobs":_progress_total,"completed_jobs":len(executed),
                    "status":row["status"],"message":row["message"],"finished_at":row["finished_at"],
                    "duration_seconds":row.get("duration_seconds"),**_progress_counts,
                })
            if not simulate and job_had_slot:
                active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
                pending=active.get("pending_jobs") if isinstance(active.get("pending_jobs"),list) else []
                _last_job_status = str((status.get("jobs",{}).get(job,{}) or {}).get("last_status") or "")
                if _last_job_status in {"SUCCESS","WARNING"} and not (status.get("jobs",{}).get(job,{}) or {}).get("retry_pending"):
                    active["pending_jobs"]=[x for x in pending if x != job]
                    if job not in active.get("completed_jobs",[]): active.setdefault("completed_jobs",[]).append(job)
                else:
                    # Keep failed/blocked force-all evidence pending in this manual
                    # validation batch.  H10 no longer lets an unattended cron wake
                    # switch into force-only retry mode; production slots stay first.
                    active["pending_jobs"]=list(pending)
                    active["resume_reason"]="存在FAILED/BLOCKED工作；H10保留診斷但不攔截正式排程"
                active["updated_at"]=now_text()
                _checkpoint_runtime(status,history,cfg,f"job-finished-{job}-{_last_job_status.lower() or 'unknown'}")

        history=history[-int(cfg.get("history_keep",400)):]
        summary={"executed":len(executed),"success":sum(1 for x in executed if x["status"]=="SUCCESS"),"warning":sum(1 for x in executed if x["status"]=="WARNING"),"failed":sum(1 for x in executed if x["status"]=="FAILED"),"blocked":sum(1 for x in executed if x["status"]=="BLOCKED"),"in_progress":False}
        status["updated_at"]=now_text(); status["last_progress_at"]=status["updated_at"]; status["last_summary"]=summary
        if manual_batch_mode:
            status["last_manual_batch"]={
                "batch_id":batch_id,"batch_mode":manual_batch_mode,
                "started_at":now_text(now),"finished_at":now_text(),
                "planned_jobs":list(planned_order),"summary":summary,
                "validation":h156_manual_batch_summary(executed, planned_jobs=list(planned_order)),
                "remote_confirmation":"PENDING_TERMINAL_CHECKPOINT",
            }
        if _r5_manual:
            from godpick_h250r5_manual import validation
            _r5_batch=status["last_manual_batch"]
            _r5_batch["validation"]=validation(executed,list(planned_order),H155_REQUIRED_REFRESH_JOBS)
            overall=bool(_r5_batch["validation"]["all_success"])
            status["last_force_enabled_batch"]=copy.deepcopy(_r5_batch)
            status["jobs"]=_r5_scheduled_jobs
            status["completed_run_keys"]=_r5_scheduled_keys
        if retry_only:
            from godpick_h248_retry_policy import retry_receipt
            status["last_h248_retry_batch"]=retry_receipt(batch_id,planned_order,executed,summary,now_text())
            overall=bool(status["last_h248_retry_batch"]["all_success"])
        status["last_wakeup_result"]="COMPLETED" if overall else "COMPLETED_WITH_FAILURE"
        status["last_wakeup_message"]=(
            f"本輪完成：成功 {summary['success']}／警示 {summary['warning']}／失敗 {summary['failed']}／前置阻擋 {summary['blocked']}"
        )
        if retry_only and not executed:
            status["last_wakeup_message"]="H248：本輪沒有符合安全條件的到期補跑；未執行任何工作。"
        if not simulate:
            active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
            remaining=[str(x) for x in (active.get("pending_jobs") or []) if str(x)] if isinstance(active,dict) else []
            if force_all_enabled and remaining:
                # Do not erase manual force validation evidence when work failed,
                # but H10 will not auto-convert the next production wake into this
                # force batch.
                active["paused_at"]=now_text(); active["summary"]=summary
                active["resume_reason"]="本輪仍有未完成強制驗證工作；正式排程不受影響，可人工再次強制驗證"
                status["active_run"]=active
                status["last_incomplete_run"]={**active}
                _checkpoint_runtime(status,history,cfg,"run-paused-pending-retry")
            else:
                active=status.pop("active_run",None)
                if isinstance(active,dict):
                    active["finished_at"]=now_text(); active["summary"]=summary
                    status["last_completed_run"]=active
                _checkpoint_runtime(status,history,cfg,"run-finished")
        resume_text="（續跑上次中斷的強制批次）" if resumed_force else ""
        _emit_progress(progress_callback,{
            "event":"run_complete","force_all":bool(force_all_enabled),"simulate":bool(simulate),
            "resumed_force_batch":bool(resumed_force),"total_jobs":_progress_total,"completed_jobs":len(executed),
            "pending_jobs":list(((status.get("active_run") or {}).get("pending_jobs") or [])) if isinstance(status,dict) else [],
            **{k:summary.get(k,0) for k in ("success","warning","failed","blocked")},
            "finished_at":now_text(now) if simulate else now_text(),
        })
        return {"ok":overall,"message":f"V191排程{resume_text}本輪執行 {len(executed)} 項：成功 {summary['success']}／警示 {summary['warning']}／失敗 {summary['failed']}／前置阻擋 {summary['blocked']}","executed":executed,"settings":cfg,"status":status,"batch_id":batch_id,"manual_batch_mode":manual_batch_mode,"resumed_force_batch":resumed_force,"repaired_failed_run_keys":repaired_count,"repaired_future_run_keys":repaired_future_count}
    finally:
        if not simulate: _release_lock()


def job_status_rows(job_ids: list[str] | None = None) -> list[dict[str, Any]]:
    cfg=load_settings(); status=load_status(); rows=next_run_rows(cfg,status)
    wanted=set(job_ids or [])
    return [r for r in rows if not wanted or r.get("工作ID") in wanted]


def _parse_status_datetime(value: Any) -> datetime | None:
    text=str(value or "").strip()
    if not text:
        return None
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M"):
        try:
            return datetime.strptime(text,fmt).replace(tzinfo=TZ)
        except Exception:
            continue
    try:
        dt=datetime.fromisoformat(text.replace("Z","+00:00"))
        if dt.tzinfo is None:
            dt=dt.replace(tzinfo=TZ)
        return dt.astimezone(TZ)
    except Exception:
        return None


def scheduler_wakeup_decision(settings:dict[str,Any]|None=None,status:dict[str,Any]|None=None,now:datetime|None=None,*,active_grace_minutes:int=70,recent_wakeup_minutes:int=8)->dict[str,Any]:
    """Pure H19 decision used by Page17 to decide whether an external wake is needed.

    Entering Page17 must not run 07/08 inside the Streamlit request itself.  Instead
    the page may enqueue one GitHub workflow_dispatch when work is due and there is
    no healthy worker/recent wake already handling it.  This function contains no
    Streamlit/GitHub side effects, so it is safe to regression-test.
    """
    cfg=normalize_settings(settings or load_settings())
    status=status if isinstance(status,dict) else load_status()
    now=(now or now_tw()).astimezone(TZ)
    due_jobs=[]
    completed=set(status.get("completed_run_keys",[]) or [])
    if cfg.get("enabled") and (not is_announced_closed(now) and (not cfg.get("weekdays_only",True) or now.weekday()<5)):
        for job in _ordered_job_keys(cfg):
            jc=(cfg.get("jobs") or {}).get(job) or {}
            if not bool((jc or {}).get("enabled",False)):
                continue
            slots=_due_slots(
                jc or {}, now, int(cfg.get("grace_minutes",35) or 35),
                force=False, catch_up_missed_same_day=bool(cfg.get("catch_up_missed_same_day",True)),
            )
            if any(not _already_done(status,_run_key(job,slot)) and _h243_due_allowed(status,job,slot,now,cfg) for slot in slots):
                due_jobs.append(job)

    active=status.get("active_run") if isinstance(status.get("active_run"),dict) else {}
    pending=[str(x) for x in (active.get("pending_jobs") or []) if str(x)] if active else []
    progress_text=(active.get("last_progress_at") or active.get("updated_at") or status.get("last_progress_at") or status.get("updated_at") or "") if active else ""
    progress_dt=_parse_status_datetime(progress_text)
    progress_age=None if progress_dt is None else max(0.0,(now-progress_dt).total_seconds()/60.0)
    active_healthy=bool(pending) and not active.get("paused_at") and (progress_age is None or progress_age<=max(10,int(active_grace_minutes)))

    wake_dt=_parse_status_datetime(status.get("last_wakeup_at"))
    wake_age=None if wake_dt is None else max(0.0,(now-wake_dt).total_seconds()/60.0)
    recent_wakeup=bool(wake_age is not None and wake_age<=max(1,int(recent_wakeup_minutes)))

    enabled=bool(cfg.get("enabled"))
    weekday_ok=not is_announced_closed(now) and (not cfg.get("weekdays_only",True) or now.weekday()<5)
    should_dispatch=bool(enabled and weekday_ok and due_jobs and not active_healthy and not recent_wakeup)
    if not enabled:
        reason="scheduler_disabled"
    elif not weekday_ok:
        reason="weekend_disabled"
    elif not due_jobs:
        reason="nothing_due"
    elif active_healthy:
        reason="active_worker"
    elif recent_wakeup:
        reason="recent_wakeup"
    else:
        reason="due_without_worker"
    return {
        "should_dispatch":should_dispatch,"reason":reason,"due_jobs":due_jobs,
        "active_run":active,"active_pending_jobs":pending,"active_healthy":active_healthy,
        "active_progress_age_minutes":progress_age,"last_wakeup_age_minutes":wake_age,
        "recent_wakeup":recent_wakeup,"now":now_text(now),
    }


def next_run_rows(settings:dict[str,Any]|None=None,status:dict[str,Any]|None=None,now:datetime|None=None)->list[dict[str,Any]]:
    cfg=normalize_settings(settings or load_settings()); now=(now or now_tw()).astimezone(TZ); status=status if isinstance(status,dict) else load_status(); rows=[]
    completed=set(status.get("completed_run_keys",[]) or []) if isinstance(status,dict) else set()
    catch_up=bool(cfg.get("catch_up_missed_same_day",True))
    grace=int(cfg.get("grace_minutes",35) or 35)
    active=(status.get("active_run") or {}) if isinstance(status,dict) and isinstance(status.get("active_run"),dict) else {}
    active_pending=[str(x) for x in (active.get("pending_jobs") or []) if str(x)]
    active_planned=[str(x) for x in (active.get("planned_jobs") or active_pending) if str(x)]
    active_completed=set(str(x) for x in (active.get("completed_jobs") or []) if str(x))
    active_failed=set(str(x) for x in (active.get("failed_jobs") or []) if str(x))
    active_blocked=set(str(x) for x in (active.get("blocked_jobs") or []) if str(x))
    current_job=str(active.get("current_job") or "")
    current_started=str(active.get("current_job_started_at") or "")
    progress_dt=_parse_status_datetime(active.get("last_progress_at") or active.get("updated_at")) if active else None
    active_age=None if progress_dt is None else max(0.0,(now-progress_dt).total_seconds()/60.0)
    live_active=bool(active_pending) and not active.get("paused_at") and (active_age is None or active_age<=70)
    configured_order=_ordered_job_keys(cfg)
    # H158: Page17 must not show Saturday/Sunday slots as "overdue" when the
    # actual central worker correctly returned SKIPPED_WEEKEND.
    trading_day_today = bool(not is_announced_closed(now) and (not cfg.get("weekdays_only", True) or now.weekday() < 5))

    for job in configured_order:
        jc=(cfg.get("jobs") or {}).get(job) or {}
        times=_normalize_times(jc.get("times"))
        today_slots=[_slot_datetime(now,t) for t in times]
        past=[dt for dt in today_slots if dt<=now]
        latest_past=max(past) if past else None
        overdue=False
        overdue_slot=None
        if bool(cfg.get("enabled")) and bool(jc.get("enabled")) and trading_day_today and latest_past is not None:
            key=_run_key(job,latest_past)
            if not _already_done(status,key) and _h243_due_allowed(status,job,latest_past,now,cfg) and (catch_up or now<=latest_past+timedelta(minutes=grace)):
                overdue=True; overdue_slot=latest_past
        candidates=[]
        for add in range(0,32):
            day=now+timedelta(days=add)
            if is_announced_closed(day) or (cfg.get("weekdays_only",True) and day.weekday()>=5): continue
            for t in times:
                dt=_slot_datetime(day,t)
                if dt>now: candidates.append(dt)
        nxt=min(candidates) if candidates else None
        js=(status.get("jobs",{}) or {}).get(job,{})
        next_text=now_text(overdue_slot)+"（到期待執行/補跑）" if overdue and overdue_slot else (now_text(nxt) if nxt else "—")
        due_state=("到期待執行" if overdue_slot and now<=overdue_slot+timedelta(minutes=grace) else "漏點待補跑") if overdue else ("非交易日暫停（下個工作日）" if not trading_day_today else "等待下次時段")
        batch_order=""
        if job in active_planned:
            try: batch_order=f"{active_planned.index(job)+1}/{len(active_planned)}"
            except Exception: batch_order=""
        if live_active:
            if current_job==job:
                due_state="▶ 執行中"
                next_text=(now_text(overdue_slot) if overdue_slot else (js.get("last_slot") or ""))+"（執行中）"
            elif job in active_failed:
                due_state="❌ 本輪失敗／待下次補跑"
            elif job in active_blocked:
                due_state="⛔ 前置阻擋／待下次補跑"
            elif job in active_completed:
                due_state="✓ 本輪完成"
            elif job in active_pending:
                due_state="⏳ 本輪排隊"
        from godpick_h248_retry_policy import display
        _h248_due=bool(cfg.get("enabled") and jc.get("enabled") and trading_day_today and latest_past and not _already_done(status,_run_key(job,latest_past)) and (catch_up or now<=latest_past+timedelta(minutes=grace)))
        _h248_plan_row=_h248_plan(status,job,latest_past,now,cfg) if latest_past else {}
        _h248_cols=display(job,js,latest_past,now,dependency_ready=_h248_plan_row.get("reason") in ("DEPENDENCY_READY","RETRY_READY","COOLDOWN"),due=_h248_due)
        if _h248_due and not _h248_plan_row.get("allow") and not (live_active and job in active_planned):
            due_state="H248｜"+_h248_cols["H248補跑資格"]
        rows.append({
            "設定順位": configured_order.index(job)+1,
            "工作ID":job,"自動更新項目":JOB_LABELS.get(job,job),"啟用":bool(jc.get("enabled")),
            "每日時間":",".join(times),"到期狀態":due_state,"本輪順序":batch_order,"目前工作開始":current_started if current_job==job else "","下次預計":next_text,
            "回執通道":"中央例行排程","最後執行":js.get("last_run_at",""),"最後批次":(js.get("h248_scheduled") or {}).get("batch_id", "") if isinstance(js.get("h248_scheduled"),dict) else "",
            "最後狀態":js.get("last_status","尚未執行"),"最後成功":js.get("last_success_at",""),"最後訊息":js.get("last_message",""),**_h248_cols
        })
    return rows


RUNTIME_ARTIFACTS=[
    SETTINGS_FILE,STATUS_FILE,HISTORY_FILE,
    "market_snapshot.json","macro_mode_bridge.json","macro_trend_records.json","market_nextday_forecast_records.json",
    "macro_market_close_cache.json","macro_institutional_cache.json","macro_taifex_cache.json","macro_us_market_cache.json","macro_otc_cache.json","overnight_global_market_cache.json","macro_news_event_cache.json","macro_v70_one_click_status.json",
    "official_factors_cache.json","official_factors_update_log.json","official_factor_institutional_history.json",
    "stock_master_cache.json","godpick_records.json","godpick_latest_recommendations.json","godpick_latest_run_anchor.json","godpick_recommend_list.json",
    "godpick_rotation_history.json","godpick_learning_state.json","godpick_calibration_samples.json","godpick_performance_profile.json",
    "super_ai_market_context.json","super_ai_experience_index.json","super_ai_experience_profile.json","godpick_t1_trade_truth.json","godpick_probability_calibration.json",
    "godpick_durability_outbox.json","godpick_durability_audit.json","godpick_recommendation_readiness.json",
]

__all__=["VERSION","SETTINGS_FILE","STATUS_FILE","HISTORY_FILE","JOB_LABELS","DEFAULT_SETTINGS","load_settings","save_settings","load_status","load_history","run_due_jobs","next_run_rows","job_status_rows","normalize_settings","RUNTIME_ARTIFACTS"]
