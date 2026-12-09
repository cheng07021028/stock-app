# -*- coding: utf-8 -*-
"""V191-H19 external wake helper for Page17.

This module deliberately contains no Streamlit code and never executes scheduler
business jobs itself.  It only submits one GitHub Actions workflow_dispatch so
07/08/09 continue to run in the existing unattended worker environment.
"""
from __future__ import annotations

from typing import Any, Callable
import requests

VERSION = "godpick_scheduler_wakeup_service_v191_hotfix19_page17_autocatchup_h71_20260915"
WORKFLOW_FILE = "godpick_auto_scheduler_v191.yml"


def dispatch_scheduler_wakeup(
    *,
    token: str,
    owner: str,
    repo: str,
    branch: str = "main",
    wakeup_source: str = "page17_auto_catchup",
    timeout_seconds: int = 12,
    manual_job: str = "",
    http_post: Callable[..., Any] | None = None,
    receipt: dict | None = None,
) -> tuple[bool, str]:
    """Submit one workflow_dispatch without exposing the token in URL/log text."""
    if receipt is not None:
        receipt.clear()
    token = str(token or "").strip()
    owner = str(owner or "").strip()
    repo = str(repo or "").strip()
    branch = str(branch or "main").strip() or "main"
    wakeup_source = str(wakeup_source or "page17_auto_catchup").strip()[:80] or "page17_auto_catchup"
    manual_job = str(manual_job or "").strip()[:80]
    if not token:
        return False, "未取得有效 GITHUB_TOKEN，Page17 未送出 GitHub workflow_dispatch；Windows/GitHub 例行喚醒須另行核實。"
    if not owner or not repo:
        return False, "GitHub repository 設定不完整，Page17 未送出補跑喚醒。"

    post = http_post or requests.post
    url = f"https://api.github.com/repos/{owner}/{repo}/actions/workflows/{WORKFLOW_FILE}/dispatches"
    headers = {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": "2026-03-10" if receipt is not None else "2022-11-28",
        "User-Agent": "GodPick-V191-H19-Page17",
    }
    try:
        response = post(
            url,
            headers=headers,
            json={"ref": branch, "inputs": {"wakeup_source": wakeup_source, "manual_job": manual_job}},
            timeout=max(3, min(int(timeout_seconds or 12), 30)),
        )
        code = int(getattr(response, "status_code", 0) or 0)
        if code in (200, 204):
            run_id = ""
            if code == 200:
                try:
                    candidate = str(response.json().get("workflow_run_id") or "")
                    run_id = candidate if candidate.isdigit() else ""
                except Exception:
                    pass
            if receipt is not None:
                receipt.update({"run_id": run_id, "http_status": code})
            if run_id:
                return True, f"已受理 {'手動工作 ' + manual_job if manual_job else '到期工作'}｜Run {run_id}；尚未完成驗收。"
            if manual_job:
                return True, f"已送出中央 worker 手動工作：{manual_job}；GitHub worker 啟動後，runtime-data 狀態會更新真正執行結果。"
            return True, "已送出 Page17 自動補跑喚醒；GitHub worker 啟動後，即時狀態區會自動更新目前執行項目。"
        return False, f"Page17 自動補跑喚醒未送出：GitHub HTTP {code or 'unknown'}。不會在 Streamlit 內重跑大型工作，避免重複執行。"
    except Exception as exc:
        return False, f"Page17 自動補跑喚醒失敗：{type(exc).__name__}；遠端是否受理未知，請先查 Actions，勿直接重送。"


def dispatch_with_preflight(*, dispatcher, st=None, manual=True,
                            manual_job="", wakeup_source="page17_auto_catchup",
                            receipt=None, secrets=None, environ=None, sleep=None):
    """One credential preflight, one dispatch at most. No secret persistence."""
    from godpick_h258r8_credentials import (resolve_token, resolve_token_for_probe,
        inspect_secret_structure, diagnostic_message, setting)
    if receipt is not None:
        receipt.clear()
    if not callable(dispatcher):
        return False, "H259-R6｜中央派送服務未載入；未派工。"
    args = dict(secrets=secrets, environ=environ, st=st)
    if manual:
        probe_args = dict(args)
        if sleep is not None:
            probe_args['sleep'] = sleep
        auth = resolve_token_for_probe(**probe_args)
    else:
        auth = resolve_token(**args)
    state = auth['state']
    attempts = auth.get('read_attempts', 1)
    meta = {'credential_state': state, 'read_attempts': attempts}
    if receipt is not None:
        receipt.update(meta)
    prefix = f"H259-R6｜憑證 {state}｜讀取 {attempts} 次｜"
    if not auth['token']:
        structure = inspect_secret_structure(secrets=secrets, st=st)
        if receipt is not None:
            receipt['structure'] = structure
        return False, prefix + diagnostic_message(state, structure) + "｜未派工，未建立佇列；例行喚醒須另行核實。"
    local = {}
    try:
        ok, msg = dispatcher(token=auth['token'],
            owner=setting('GITHUB_REPO_OWNER','cheng07021028',**args),
            repo=setting('GITHUB_REPO_NAME','stock-app',**args),
            branch=setting('GITHUB_CODE_BRANCH','main',**args),
            manual_job=manual_job, wakeup_source=wakeup_source, receipt=local)
    except Exception as exc:
        # Exception bodies may contain credentials or request headers.
        return False, prefix + f"派送回應未確認：{type(exc).__name__}；請先核對 Actions，不要直接重送。"
    if receipt is not None:
        for key in ('request_id','run_id','http_status'):
            if key in local:
                receipt[key] = local[key]
    return bool(ok), prefix + str(msg).replace(auth['token'], '[REDACTED]')


__all__ = ["VERSION", "WORKFLOW_FILE", "dispatch_scheduler_wakeup", "dispatch_with_preflight"]
