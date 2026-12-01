# -*- coding: utf-8 -*-
"""V191-H156: central worker entry; Page17 manual scopes remain auditable."""
from pathlib import Path
import json, sys, os
ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from godpick_auto_scheduler import (
    JOB_LABELS, H155_REQUIRED_REFRESH_JOBS, H156_MANUAL_BATCH_MODES,
    h156_plan_manual_batch, load_settings, run_due_jobs,
)


def _run_worker_dispatch_original(manual_job: str):
    manual_job = str(manual_job or "").strip()
    # H250-R7: use the same verified historical tracking handlers for every central wake.
    import godpick_auto_update_tasks as _tasks
    try:
        from godpick_h250r7_tracking import install_handlers
        install_handlers(_tasks)
    except Exception as exc:
        # A missing/incompatible R7 dependency must not send these three jobs
        # back to the unsafe empty-current-list path, or disable other jobs.
        reason = type(exc).__name__
        def _r7_unavailable(cfg=None):
            return _tasks._report(False, "R7 歷史追蹤處理器不可用：" + reason + "；禁止回退空清單更新")
        for key in ("recommend_list_performance", "recommend_list_n_day", "recommend_list_hits"):
            _tasks.TASK_HANDLERS[key] = _r7_unavailable
    if manual_job == "force_enabled_jobs":
        # The scheduler re-reads the restored settings exactly once, inside this invocation.
        _prior=os.environ.get("GODPICK_PAGE17_FULL_REFRESH")
        os.environ["GODPICK_PAGE17_FULL_REFRESH"]="1"
        try:
            from godpick_h250r6_monitor import ProgressPublisher
            return run_due_jobs(force_all_enabled=True,strict_same_run=True,manual_batch_mode=manual_job,progress_callback=ProgressPublisher.worker(JOB_LABELS))
        finally:
            if _prior is None: os.environ.pop("GODPICK_PAGE17_FULL_REFRESH",None)
            else: os.environ["GODPICK_PAGE17_FULL_REFRESH"]=_prior
    if manual_job == "h248_retry_due":
        return run_due_jobs(retry_only=True)
    if manual_job in H156_MANUAL_BATCH_MODES:
        plan = h156_plan_manual_batch(load_settings(), manual_job)
        os.environ["GODPICK_PAGE17_FULL_REFRESH"] = "1"
        return run_due_jobs(
            force_all_enabled=True,
            selected_jobs=plan,
            execution_order_override=plan,
            temporary_enable_jobs=[*H155_REQUIRED_REFRESH_JOBS, "godpick_recommendation"],
            strict_same_run=True,
            manual_batch_mode=manual_job,
        )
    if manual_job:
        if manual_job not in JOB_LABELS:
            return {"ok": False, "message": f"未知中央手動工作：{manual_job}；未執行任何工作", "executed": [], "skipped": True}
        # H156: manual refresh still runs if its unattended schedule is disabled.
        return run_due_jobs(force_all_enabled=True, selected_jobs=[manual_job], temporary_enable_jobs=[manual_job])
    return run_due_jobs()


def run_worker_dispatch(manual_job: str):
    from godpick_h249_queue import worker_dispatch
    return worker_dispatch(str(manual_job or "").strip(),_run_worker_dispatch_original)


if __name__ == "__main__":
    # Print the actual checked-out code identity, not the workflow's trigger SHA.
    # This makes old batch results distinguishable from current deployment.
    import hashlib, subprocess
    try:
        head=subprocess.check_output(['git','rev-parse','HEAD'],cwd=ROOT,text=True,timeout=10).strip()
    except Exception:
        head='unavailable'
    files={n:hashlib.sha256((ROOT/n).read_bytes()).hexdigest() if (ROOT/n).is_file() else 'missing' for n in ('godpick_h258_calendar.py','godpick_h250r7_tracking.py','godpick_h249_queue.py','godpick_auto_scheduler.py','godpick_h250r6_monitor.py','godpick_h258r9_execution.py','godpick_auto_update_tasks.py','pages/0_大盤走勢.py','godpick_h127_sharded_records.py','godpick_h241_github_records.py','godpick_persistence_service.py')}
    print(json.dumps({'worker_release':'V191-H258-R11','checkout_sha':head,'run_id':os.getenv('GITHUB_RUN_ID',''),'attempt':os.getenv('GITHUB_RUN_ATTEMPT',''),'source_sha256':files},ensure_ascii=False),flush=True)
    res = run_worker_dispatch(os.environ.get("GODPICK_MANUAL_JOB") or "")
    print(json.dumps({
        "ok": res.get("ok"), "message": res.get("message"),
        "batch_id": res.get("batch_id"), "manual_batch_mode": res.get("manual_batch_mode"),
        "executed": res.get("executed", []),
    }, ensure_ascii=False, indent=2, default=str))
    # Preserve H33: the always-on 10-minute wake shall not produce email noise
    # for provider failures. Runtime status/history is the operational authority.
    raise SystemExit(0)
