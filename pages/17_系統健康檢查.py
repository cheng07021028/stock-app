# -*- coding: utf-8 -*-
from __future__ import annotations
from godpick_h258r8_credentials import setting as _r8_setting

try:
    from app_auth import require_login
    require_login()
except Exception as _auth_e:
    import streamlit as st
    st.error(f"登入系統載入失敗：{_auth_e}")
    st.stop()

import json
import time
from pathlib import Path

import pandas as pd
import streamlit as st

try:
    from utils import inject_pro_theme
except Exception:
    def inject_pro_theme() -> None:  # type: ignore
        return None

from godpick_system_health_service import (
    DEFAULT_SCHEDULE_SETTINGS,
    full_safe_repair,
    load_schedule_settings,
    run_compile_smoke_test,
    run_health_check,
    run_official_factor_update_once,
    save_schedule_settings,
)

from godpick_global_update_service import (
    check_all_module_data_status,
    load_global_update_settings,
    run_global_update,
    save_global_update_settings,
)

try:
    from godpick_h249_queue import dispatch_page17 as dispatch_auto_scheduler_wakeup
except Exception:
    dispatch_auto_scheduler_wakeup = None

try:
    from godpick_auto_scheduler import (
        VERSION as AUTO_SCHEDULER_VERSION, JOB_LABELS as AUTO_JOB_LABELS, DEFAULT_SETTINGS as AUTO_DEFAULT_SETTINGS,
        load_settings as load_auto_scheduler_settings, save_settings as save_auto_scheduler_settings,
        load_status as load_auto_scheduler_status, load_history as load_auto_scheduler_history,
        run_due_jobs as run_auto_due_jobs, next_run_rows as auto_next_run_rows, normalize_settings as normalize_auto_scheduler_settings,
        scheduler_wakeup_decision as auto_wakeup_decision, resolve_execution_rank_edits as resolve_auto_execution_rank_edits,
    )
except Exception:
    AUTO_SCHEDULER_VERSION = "V191 scheduler unavailable"
    AUTO_JOB_LABELS = {}
    AUTO_DEFAULT_SETTINGS = {}
    load_auto_scheduler_settings = save_auto_scheduler_settings = load_auto_scheduler_status = load_auto_scheduler_history = None
    run_auto_due_jobs = auto_next_run_rows = normalize_auto_scheduler_settings = auto_wakeup_decision = resolve_auto_execution_rank_edits = None

try:
    from godpick_durability_service import audit_core_durability, retry_failed_durability, queue_existing_critical_for_migration
except Exception:
    audit_core_durability = None
    retry_failed_durability = None
    queue_existing_critical_for_migration = None
try:
    from godpick_super_ai_market_context import refresh_super_ai_market_context, load_super_ai_market_context
except Exception:
    refresh_super_ai_market_context = None
    load_super_ai_market_context = None

st.set_page_config(page_title="17_系統健康檢查", layout="wide")
inject_pro_theme()

st.title("17_系統健康檢查 / 全模組一鍵更新中心")
st.caption("V191-H159｜Page17中央Worker派送、推薦清單遠端核實、暫時性同步失敗不連鎖阻擋、全批次誠實告警；保留H158｜SuperAI期交所官方資料／08永久同步確認／非核心歷史阻擋／假日到期狀態修復；H156 中央 worker 真正執行：核心6項完整更新／全模組更新分流、固定前置次序、本輪批次身分與資料成功驗證；保留 H155、H71、H39 及既有所有功能。")

# H162: admin-only credential/Contents diagnostic. Never access records, never
# render the token, and never write anything until a confirmed button click.
try:
    from godpick_h162_github_auth_diagnostic import (
        run_readonly_probe as _h162_readonly_probe,
        run_write_probe as _h162_write_probe,
        current_public_config as _h162_current_public_config,
        old_local_failure_recovered as _h162_old_local_failure_recovered,
    )
except Exception:
    _h162_readonly_probe = _h162_write_probe = None
    _h162_current_public_config = _h162_old_local_failure_recovered = None

with st.expander("🔐 H162｜GitHub 安全授權診斷（runtime-data／僅管理員）", expanded=False):
    st.caption("只檢查目前 Streamlit 生效的憑證來源、儲存庫及資料分支；不顯示 Token 或任何憑證摘要。"
               "唯讀模式不寫入；寫入模式只建立唯一小型測試檔，回讀後立即清除，不碰推薦紀錄、H126、設定或歷史。")
    if str(st.session_state.get("auth_role") or "").strip().lower() != "admin":
        st.info("此項涉及 GitHub 寫入權限，僅登入管理員可以執行。")
    elif not callable(_h162_readonly_probe) or not callable(_h162_write_probe):
        st.error("H162 授權診斷服務未載入；請確認 godpick_h162_github_auth_diagnostic.py 已部署。")
    else:
        # R18: show current local configuration independently from historical
        # API probe results; do not persist any credentials in session state.
        _h162_live = _h162_current_public_config(secrets=st.secrets)
        st.caption("H258-R20｜目前本機憑證讀取狀態（非 GitHub 授權結果）")
        st.dataframe(pd.DataFrame([{"檢查": k, "狀態": str(v)} for k, v in _h162_live.items()]),
                     use_container_width=True, hide_index=True)
        if _h162_live.get("憑證解析狀態") == "MISSING":
            if _h162_live.get("其他區段疑似Token鍵數") or _h162_live.get("大小寫或空白差異鍵數"):
                st.warning("發現疑似位置或拼寫不符的設定鍵；請移到最上層或 [github]，不會自動採用其他區段的憑證。")
            elif _h162_live.get("已識別非機密GitHub設定鍵數") == 0:
                st.warning("目前生效的 Secrets 未見已知 GitHub 設定鍵。請核對正在使用的 APP、Secrets 儲存結果及部署載入；不是 GitHub 拒絕授權。")
            else:
                st.warning("目前已讀到部分 GitHub 設定，但未讀到 GITHUB_TOKEN；請核對該鍵位置及名稱。")
        _h162_confirm = st.checkbox(
            "我了解：小型寫入測試會在 runtime-data 建立專用臨時檔，驗證後自動清除",
            key="h162_confirm_temporary_contents_probe",
        )
        _h162_c1, _h162_c2 = st.columns(2)
        if _h162_c1.button("🔎 檢查目前憑證與儲存庫（唯讀）",
                          key="h162_readonly_github_auth", use_container_width=True):
            st.session_state["h162_auth_diagnostic_result"] = _h162_readonly_probe(secrets=st.secrets)
            st.session_state["h162_auth_diagnostic_time"] = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
        if _h162_c2.button("🧪 測試 Contents 寫入／回讀／清除",
                          key="h162_write_github_auth", disabled=not _h162_confirm,
                          use_container_width=True):
            st.session_state["h162_auth_diagnostic_result"] = _h162_write_probe(secrets=st.secrets)
            st.session_state["h162_auth_diagnostic_time"] = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())
        _h162_report = st.session_state.get("h162_auth_diagnostic_result")
        if isinstance(_h162_report, dict):
            st.caption("上次人工授權測試：" + str(st.session_state.get("h162_auth_diagnostic_time") or "舊版未記錄時間"))
            _h162_public = _h162_report.get("config") or {}
            if _h162_public:
                st.dataframe(pd.DataFrame([
                    {"檢查": k, "狀態": str(v)} for k, v in _h162_public.items()
                ]), use_container_width=True, hide_index=True)
            _h162_steps = _h162_report.get("steps") or []
            if _h162_steps:
                st.dataframe(pd.DataFrame(_h162_steps), use_container_width=True, hide_index=True)
            if _h162_old_local_failure_recovered(_h162_report, _h162_live):
                st.info("前次本機憑證讀取警告已不符合目前狀態；請重新執行唯讀授權檢查。尚未驗證 GitHub 權限。")
            elif _h162_report.get("ok"):
                st.success("上次測試：" + str(_h162_report.get("message") or "授權測試完成"))
            else:
                st.error("上次測試：" + str(_h162_report.get("message") or "授權測試未完成"))
            if _h162_public.get("兩處憑證不同"):
                st.warning("H162 發現環境變數與 Streamlit Secrets 的 Token 不同；"
                           "推薦紀錄保存已改為 Secrets 優先，若需排除舊憑證請檢查雲端部署環境。")
            if _h162_report.get("probe_path"):
                st.error("測試檔未確認清除；請在 runtime-data 分支檢查此專用探針路徑："
                         + str(_h162_report["probe_path"]))



# H168: independent read-only Actions truth while the worker's local
# checkpoint has not yet reached runtime-data. A UI dispatch is never proof of
# the actual scheduler's success; this reader has no write permissions.
try:
    from godpick_h168_worker_live import (
        read_shared_workers as _h168_read_live_worker,
        should_autodispatch as _h168_allow_auto_dispatch,
    )
except Exception:
    _h168_read_live_worker = None
    _h168_allow_auto_dispatch = None


@st.cache_data(ttl=35, show_spinner=False)
def _h168_actions_snapshot(token: str, owner: str, repo: str) -> dict:
    if not callable(_h168_read_live_worker):
        return {"available": False, "occupied": False, "message": "H168監控服務未載入。"}
    return _h168_read_live_worker(token=token, owner=owner, repo=repo)


def _h168_get_actions_snapshot() -> dict:
    try:
        return _h168_actions_snapshot(
            str(_r8_setting("GITHUB_TOKEN", "", st=st) or "").strip(),
            str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or "cheng07021028").strip(),
            str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or "stock-app").strip(),
        )
    except Exception as exc:
        return {"available": False, "occupied": False,
                "message": "H168遠端狀態查詢未完成：" + type(exc).__name__}


# ---------------------------------------------------------------------------
# V191 Central Scheduler UI
# ---------------------------------------------------------------------------
# R21: manual panel must be reachable BEFORE any scheduler settings read or
# form rendering. It never needs a successful central status/settings load.
try:
    from godpick_h250r5_manual import render_button as _r5_render_button
    from godpick_auto_scheduler import JOB_LABELS as _r21_labels
    from godpick_h258r13_direct import dispatch as _r23_direct_dispatch
    with st.expander("🚀 H258-R30｜獨立人工一鍵更新全部14項",expanded=True):
        _r5_render_button(st,{},_r21_labels,_r23_direct_dispatch)
except Exception as _r21_exc:
    st.error("R29人工更新入口異常："+type(_r21_exc).__name__)
if callable(load_auto_scheduler_settings):
    _auto_cfg = load_auto_scheduler_settings(refresh_remote=True)
    _auto_status = load_auto_scheduler_status(refresh_remote=True) if callable(load_auto_scheduler_status) else {}
    _h168_live_worker = _h168_get_actions_snapshot()
    # H167: the Streamlit process can start with an old/blank SuperAI JSON
    # while GitHub runtime-data already has a newer verified snapshot. Keep
    # source labels, do not overwrite any authority or claim readiness on count.
    from godpick_h167_remote_truth import (
        select_super_ai_snapshot as _h167_select_context,
        scheduler_transition as _h167_transition,
    )

    @st.cache_data(ttl=150, show_spinner=False)
    def _h167_read_remote_superai():
        try:
            from godpick_persistence_service import read_github_json, github_config
            if str(github_config().get('branch') or '') != 'runtime-data':
                return {}, False
            remote_payload, remote_message = read_github_json('super_ai_market_context.json', {})
            return (remote_payload if isinstance(remote_payload, dict) else {}), bool(
                isinstance(remote_payload, dict) and remote_payload.get('updated_at')
            )
        except Exception:
            return {}, False

    _h167_snapshot = {'source': '未取得', 'warning': '', 'remote_available': False}
    _h167_status_transition = _h167_transition(_auto_cfg, _auto_status)
    # H166: Show production truth before the 14-job table. This panel never
    # auto-enables the scheduler or changes trade authorization.
    try:
        from godpick_h166_operational_readiness import evaluate_operational_readiness as _h166_evaluate
        _h166_market_local = load_super_ai_market_context() if callable(load_super_ai_market_context) else {}
        _h167_remote_market, _h167_remote_ok = _h167_read_remote_superai()
        _h167_snapshot = _h167_select_context(
            _h166_market_local, _h167_remote_market, remote_reachable=_h167_remote_ok
        )
        _h166_market = _h167_snapshot['context']
        _h166_records = {}
        try:
            from godpick_persistence_service import read_local_json as _h166_read_local
            _h166_records, _, _ = _h166_read_local("godpick_records_sync_state.json", {})
        except Exception:
            pass
        _h166_truth = _h166_evaluate(_auto_cfg, _auto_status, _h166_market, records_state=_h166_records)
    except Exception as _h166_error:
        _h166_truth = {"status": "NOT_READY", "reference_day": "未知", "blockers": [
            "H166就緒度模組無法載入：" + type(_h166_error).__name__
        ], "super_ai": {}, "last_recommendation_success": ""}
    with st.expander("🧭 H166｜選股系統可靠度與真實推薦狀態", expanded=True):
        st.caption("監控基準為已完成交易日（週末回推，國定假日仍須交易所日曆）；資料成功不等於選股成功，研究榜不等於H126買進資格，也不等於已證明績效。")
        st.caption("H167 SuperAI資料取用：" + str(_h167_snapshot.get('source') or '未知')
                   + "｜本機更新：" + str(_h167_snapshot.get('local_updated_at') or '無')
                   + "｜遠端更新：" + str(_h167_snapshot.get('remote_updated_at') or '無'))
        if _h167_snapshot.get('warning'):
            st.warning("H167來源確認：" + str(_h167_snapshot['warning']))
        if _h167_status_transition.get('pending_new_checkpoint'):
            st.info("H167排程狀態核對：" + str(_h167_status_transition.get('message') or ''))
        elif _h167_status_transition.get('settings_status_conflict'):
            st.error("H167排程狀態核對：" + str(_h167_status_transition.get('message') or ''))
        _hc1, _hc2, _hc3, _hc4 = st.columns(4)
        _hc1.metric("正式總排程", "已啟用" if _auto_cfg.get("enabled") else "停用")
        _hc2.metric("最近完成交易日", str(_h166_truth.get("reference_day") or "未知"))
        _hc3.metric("最近07成功推薦", str(_h166_truth.get("last_recommendation_success") or "尚無"))
        _hc4.metric("研究資料就緒", "已核對" if _h166_truth.get("status") == "READY_FOR_RESEARCH_ONLY" else "未就緒")
        for _h166_problem in (_h166_truth.get("blockers") or [])[:6]:
            st.warning(str(_h166_problem))
        for _h166_advisory in (_h166_truth.get("advisories") or [])[:3]:
            st.info(str(_h166_advisory))
        st.caption("績效證據：尚未依T+1/T+5/T+10樣本外策略、成本、基準指數及最大回撤完成認證；不提供虛構勝率。H126正式權威獨立判斷。")
        _h166_src = _h166_truth.get("super_ai") or {}
        if _h166_src:
            with st.expander("SuperAI三來源日期對帳", expanded=False):
                st.dataframe(pd.DataFrame([{"指標": _k, "實際日期／數值": str(_v)} for _k, _v in [
                    ("預期交易日", _h166_src.get("reference_day")),
                    ("融資券資料日", _h166_src.get("margin_day")),
                    ("PCR資料日", _h166_src.get("pcr_day")),
                    ("外資臺指期資料日", _h166_src.get("futures_day")),
                    ("融資券個股數", _h166_src.get("stock_count")),
                    ("TPEx上櫃融資券數", _h166_src.get("tpex_count")),
                ]]), use_container_width=True, hide_index=True)
        if not bool(_auto_cfg.get("enabled")):
            st.error("中央排程永久設定目前為 enabled=false。GitHub 喚醒仍會被標為 SKIPPED_DISABLED；不會自行重新啟用。")
            if str(st.session_state.get("auth_role") or "").strip().lower() == "admin":
                _h166_confirm = st.checkbox(
                    "我確認要恢復中央每日自動排程；保留目前14項工作、時段及順位",
                    key="h166_confirm_resume_scheduler")
                if st.button("啟用原中央排程並驗證 runtime-data", key="h166_resume_scheduler",
                             disabled=not _h166_confirm, use_container_width=True):
                    try:
                        from godpick_persistence_service import read_github_json, github_config
                        if str(github_config().get("branch") or "") != "runtime-data":
                            st.error("GitHub 設定資料分支不是 runtime-data，禁止更動排程。")
                        else:
                            _h166_candidate = dict(_auto_cfg)
                            _h166_candidate["enabled"] = True
                            _h166_saved, _h166_save_msg = save_auto_scheduler_settings(_h166_candidate)
                            _h166_remote, _h166_remote_msg = read_github_json(
                                "data/config/godpick_auto_scheduler_settings.json", {})
                            _h166_match = (isinstance(_h166_remote, dict)
                                and _h166_remote.get("enabled") is True
                                and _h166_remote.get("updated_at")
                                    == (load_auto_scheduler_settings().get("updated_at"))
                                and _h166_remote.get("execution_order") == _auto_cfg.get("execution_order"))
                            if _h166_saved and _h166_match:
                                st.success("H166總開關已在 runtime-data 遠端回讀確認。下一個GitHub喚醒可依原時段執行，成功狀態仍需看各工作履歷。")
                            else:
                                st.error("H166尚未驗證遠端啟用：" + str(_h166_save_msg)[:280]
                                         + "｜" + str(_h166_remote_msg)[:160]
                                         + "。請勿把本機保存成功當成Worker已啟用。")
                    except Exception as _h166_exc:
                        st.error("恢復排程驗證例外：" + type(_h166_exc).__name__)
            else:
                st.caption("只有登入管理員可選擇恢復永久排程；不會在背景自行修改。")
    with st.expander("⏰ V191｜中央自動排程中心（每日自動更新＋永久記錄＋自動股神推薦）", expanded=True):
        # H168: GitHub Actions run truth is independent of the runtime-data
        # checkpoint. Runtime data is the permanent result, not live queue state.
        if _h168_live_worker.get("available"):
            if _h168_live_worker.get("occupied"):
                st.info("H168｜GitHub Actions 即時 Worker："
                        + str(_h168_live_worker.get("message") or "")
                        + "｜本頁不會再自動補送另一個重複的 H19 喚醒。")
            elif _h168_live_worker.get("recent_cancelled", 0):
                st.warning(
                    f"H168｜最近90分鐘有 {_h168_live_worker.get('recent_cancelled', 0)} 個取消的中央排程；"
                    "GitHub 並行群組只保留有限待處理項目，取消不代表業務工作完成。"
                )
            _h168_rows = _h168_live_worker.get("runs") or []
            _h168_active_rows = [
                {"通道": x.get("channel", "中央"), "GitHub Run": x.get("run_id"), "Actions狀態": x.get("status"),
                 "結果": x.get("conclusion") or "未完成",
                 "事件": x.get("event"), "排隊/執行開始UTC": x.get("created_at_utc"),
                 "已經過分鐘": x.get("age_minutes"), "紀錄": x.get("url")}
                for x in _h168_rows
                if x.get("status") in {"in_progress", "queued", "pending", "waiting", "requested"}
            ]
            if _h168_active_rows:
                st.caption("🛰️ H168｜GitHub Actions 執行中／排隊中的真實批次（非業務完成證明）")
                st.dataframe(pd.DataFrame(_h168_active_rows), use_container_width=True, hide_index=True, height=170)
                st.caption("Actions執行中 ≠ 某項工作完成。要等 runtime-data 的最新工作結果確認。")
        else:
            st.caption("H168｜GitHub Actions 即時狀態暫不可用："
                       + str(_h168_live_worker.get("message") or "讀取未完成")
                       + "；保留原H19排程與8分鐘本頁冷卻邏輯。")
        st.caption("H159 狀態說明：頁面上的派送／等待不等於執行成功；最後成功、最後失敗與本輪 Worker 應以 runtime-data 永久紀錄為準。H159 已將手動實際執行移到中央 GitHub Worker。")
        _h159_job_rows = (_auto_status.get("jobs") or {}) if isinstance(_auto_status, dict) else {}
        _h159_failures = [
            {"工作": AUTO_JOB_LABELS.get(_jid, _jid), "最後狀態": _j.get("last_status"),
             "執行日期": _j.get("last_run_at", ""), "實際原因": str(_j.get("last_message") or "")[:500]}
            for _jid, _j in _h159_job_rows.items()
            if isinstance(_j, dict) and str(_j.get("last_status") or "") in {"FAILED", "BLOCKED", "WARNING"}
        ]
        if _h159_failures:
            with st.expander("🔎 中央遠端最新異常原因（不必橫向捲動尋找最後訊息）", expanded=True):
                st.caption("此處是 runtime-data 最新持久化的各工作最後狀態；不是目前按鈕派送成功的證明。")
                st.dataframe(pd.DataFrame(_h159_failures), use_container_width=True, hide_index=True)
        # Independent control-plane evidence; never advance job success timestamps.
        @st.cache_data(ttl=120, show_spinner=False)
        def _h243_wake_probe():
            try:
                from godpick_persistence_service import read_github_json
                v,_=read_github_json("godpick_scheduler_wake_probe.json",{})
                return v if isinstance(v,dict) and v.get("version")=="V191-H243" else {}
            except Exception:
                return {}
        _h243_probe=_h243_wake_probe()
        if _h243_probe:
            with st.expander("H243｜獨立喚醒與環境驗收",expanded=False):
                st.caption("此憑據只證明Worker啟動／結束，不代表選股成功。")
                st.json({k:_h243_probe.get(k) for k in ("run_id","attempt","phase","observed_at","stages")})
                _h243_stages=_h243_probe.get("stages") or {}
                if _h243_probe.get("phase")=="FINISH" and any(_h243_stages.get(k)!="success" for k in ("checkout","python","deps","restore","due","verify")):
                    st.warning("H243 Worker前置環境或遠端驗收失敗；請依上方階段查看Actions診斷附件。")
        st.caption("H243｜必要來源警示後同時段至少20分鐘才補跑；未成熟績效不計勝率；缺推薦日期不以更新時間冒充。")
        _rank_flash = st.session_state.pop("_v191_rank_save_flash", None)
        if isinstance(_rank_flash, dict):
            if bool(_rank_flash.get("ok")):
                st.success(str(_rank_flash.get("message") or "中央排程順位已永久保存並回讀驗證。"))
            else:
                st.error(str(_rank_flash.get("message") or "中央排程順位保存驗證失敗。"))
        _active_run = (_auto_status.get("active_run") or {}) if isinstance(_auto_status, dict) else {}
        # H258R4: paused manual batches retain evidence, but are not live Workers.
        _paused_batch = bool(isinstance(_active_run, dict) and _active_run.get("paused_at"))
        if _paused_batch:
            st.info("H258-R4｜先前手動批次已結束／暫停待補跑；保留未完成清單，不視為 Worker 卡住。")
        if isinstance(_active_run, dict) and _active_run.get("pending_jobs") and not _paused_batch:
            _pending_labels = [AUTO_JOB_LABELS.get(str(x), str(x)) for x in (_active_run.get("pending_jobs") or [])]
            _current_job_key = str(_active_run.get("current_job") or _active_run.get("last_job") or "")
            _current_job_label = AUTO_JOB_LABELS.get(_current_job_key, _current_job_key or "尚未開始")
            _active_mode = str(_active_run.get("mode") or "unknown")
            if _active_mode == "force_all":
                st.warning(
                    f"偵測到未完成手動強制驗證批次：目前/最後工作={_current_job_label}；"
                    f"待處理 {len(_pending_labels)} 項。H18：手動 force_all 不會攔截正式無人值守排程；"
                    "失敗工作改由下一次中央喚醒再試，避免同一輪反覆執行大型任務。"
                )
            else:
                st.info(
                    f"中央排程批次執行中：目前工作={_current_job_label}；"
                    f"本輪實際待處理 {len(_pending_labels)} 項。H18 已只顯示真正到期工作，"
                    "且 07 全市場推薦、08 最新價、09 股票主檔不會在同一次喚醒內反覆重跑；失敗時由下一次喚醒安全補跑。"
                )
        _m1, _m2, _m3, _m4, _m5 = st.columns(5)
        _m1.metric("總開關", "啟用" if _auto_cfg.get("enabled") else "停用")
        _m2.metric("已啟用工作", sum(1 for x in (_auto_cfg.get("jobs") or {}).values() if isinstance(x, dict) and x.get("enabled")))
        _sum = (_auto_status.get("last_summary") or {}) if isinstance(_auto_status, dict) else {}
        _m3.metric("最近 成功/警示/失敗", f"{_sum.get('success', 0)}/{_sum.get('warning', 0)}/{_sum.get('failed', 0)}")
        _last_wakeup_text = str((_auto_status or {}).get("last_wakeup_at") or "")
        _m4.metric("最後喚醒", _last_wakeup_text or "尚未執行")
        _m5.metric("喚醒來源", str((_auto_status or {}).get("last_wakeup_source") or "未標記"))
        st.caption("例行排程各工作最後狀態與上方手動批次回執為不同驗收口徑；手動成功不會覆寫例行歷史。")
        # H158: central heartbeat success is NOT the same as completed Page07.
        # Surface the last authoritative per-job result without rewriting history.
        _h158_jobs = (_auto_status.get("jobs") or {}) if isinstance(_auto_status, dict) else {}
        _h158_recommend = (_h158_jobs.get("godpick_recommendation") or {}) if isinstance(_h158_jobs, dict) else {}
        _h158_super = (_h158_jobs.get("super_ai_context") or {}) if isinstance(_h158_jobs, dict) else {}
        _h158_perf = (_h158_jobs.get("record_performance") or {}) if isinstance(_h158_jobs, dict) else {}
        if _h158_recommend.get("last_status") in {"BLOCKED", "FAILED"}:
            st.error(
                "07 股神推薦尚未完成：" + str(_h158_recommend.get("last_message") or "原因待查")
                + "｜最近成功：" + str(_h158_recommend.get("last_success_at") or "無可驗證成功紀錄")
                + "。排程喚醒成功不等於股神選股成功。"
            )
        if _h158_super.get("last_status") in {"WARNING", "FAILED"}:
            st.warning("17 SuperAI 最近未完整更新：" + str(_h158_super.get("last_message") or "來源未驗證")
                       + "。H243 OpenAPI滯後時核實期交所官方網頁（日期、表頭、口數及比率）；警示時段限頻補跑。")
        if _h158_perf.get("last_status") == "FAILED":
            st.warning("08 推薦績效最近永久同步未確認：" + str(_h158_perf.get("last_message") or "待查")
                       + "。H158 會要求當次遠端確認；未確認的資料不會被標為成功。")
        _last_wakeup_result = str((_auto_status or {}).get("last_wakeup_result") or "").strip()
        _last_wakeup_message = str((_auto_status or {}).get("last_wakeup_message") or "").strip()
        _last_wakeup_run_id = str((_auto_status or {}).get("last_wakeup_run_id") or "").strip()
        if _last_wakeup_result:
            st.caption(
                f"最後喚醒結果：{_last_wakeup_result}"
                + (f"｜{_last_wakeup_message}" if _last_wakeup_message else "")
                + (f"｜run_id={_last_wakeup_run_id}" if _last_wakeup_run_id else "")
            )
        try:
            from datetime import datetime as _dt
            from zoneinfo import ZoneInfo as _ZoneInfo
            _tz_tw = _ZoneInfo("Asia/Taipei")
            _now_tw = _dt.now(_tz_tw)
            _wake_dt = _dt.strptime(_last_wakeup_text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=_tz_tw)
            _wake_age_min = max(0.0, (_now_tw - _wake_dt).total_seconds() / 60.0)
        except Exception:
            _wake_age_min = None
            _now_tw = None
            _tz_tw = None

        _progress_text = ""
        if isinstance(_active_run, dict) and _active_run:
            _progress_text = str(
                _active_run.get("last_progress_at")
                or _active_run.get("updated_at")
                or (_auto_status or {}).get("last_progress_at")
                or (_auto_status or {}).get("updated_at")
                or ""
            )
        _progress_age_min = None
        if _progress_text and _now_tw is not None and _tz_tw is not None:
            try:
                _progress_dt = _dt.strptime(_progress_text, "%Y-%m-%d %H:%M:%S").replace(tzinfo=_tz_tw)
                _progress_age_min = max(0.0, (_now_tw - _progress_dt).total_seconds() / 60.0)
            except Exception:
                _progress_age_min = None

        _h243_probe_age=None
        if _h243_probe and _now_tw is not None:
            try:
                _h243_probe_dt=_dt.fromisoformat(str(_h243_probe.get("observed_at") or ""))
                if _h243_probe_dt.tzinfo is not None:
                    _h243_probe_age=max(0.0,(_now_tw-_h243_probe_dt).total_seconds()/60.0)
            except (ValueError,TypeError):
                pass
        if _auto_cfg.get("enabled"):
            if isinstance(_active_run, dict) and _active_run.get("pending_jobs") and not _paused_batch:
                _current_job_key = str(_active_run.get("current_job") or _active_run.get("last_job") or "")
                _current_job_label = AUTO_JOB_LABELS.get(_current_job_key, _current_job_key or "尚未開始")
                if _progress_age_min is not None and _progress_age_min <= 35:
                    st.success(
                        f"中央排程 worker 正在執行：目前工作「{_current_job_label}」，"
                        f"最後進度約 {_progress_age_min:.0f} 分鐘前。最後喚醒時間可早於目前工作進度，這不代表 Windows 喚醒器失效。"
                    )
                elif _progress_age_min is not None:
                    st.warning(
                        f"中央排程工作可能真的卡住：目前工作「{_current_job_label}」已約 {_progress_age_min:.0f} 分鐘沒有進度。"
                        "H18 會由 GitHub 60 分鐘硬逾時保護終止真正僵死的單輪，下一次 Windows/GitHub 喚醒再安全補跑；"
                        "此狀態不再誤導成單純『Windows 10分鐘喚醒器故障』。"
                    )
                else:
                    st.info(f"中央排程已有執行中批次，目前工作「{_current_job_label}」；正在等待下一個可驗證進度點。")
            elif _h168_live_worker.get("available") and _h168_live_worker.get("occupied"):
                st.info("GitHub Actions 共享並行群組正在執行或排隊（中央／人工分列）；runtime-data 的最後喚醒時間仍是舊的批次紀錄。"
                        "H168 已辨識到真實 Worker，不能僅因 heartbeat 尚未更新就判斷外部喚醒故障。")
            elif _wake_age_min is not None:
                if _wake_age_min <= 35 and _last_wakeup_result == "SKIPPED_WEEKEND":
                    st.success(
                        f"GitHub/中央排程喚醒正常：最後可驗證喚醒約 {_wake_age_min:.0f} 分鐘前；"
                        "今日為週末，依『僅交易日週一～週五執行』設定不執行交易資料工作。這不是排程故障。"
                    )
                elif _wake_age_min <= 35 and _last_wakeup_result == "SKIPPED_DISABLED":
                    st.info(f"外部喚醒器正常：最後喚醒約 {_wake_age_min:.0f} 分鐘前，但中央自動排程總開關目前停用。")
                elif _wake_age_min <= 35:
                    st.success(f"GitHub/中央排程 heartbeat 正常：最後可驗證喚醒約 {_wake_age_min:.0f} 分鐘前。")
                elif _h243_probe_age is not None and _h243_probe_age<=70 and _h243_probe.get("phase")=="START":
                    st.info("H243已核實Worker最近喚醒，但尚未取得終態；不將舊heartbeat直接判為Windows喚醒故障。")
                elif _h243_probe_age is not None and _h243_probe_age<=70 and _h243_probe.get("phase")=="FINISH":
                    st.warning("H243 Worker已有終態但業務heartbeat尚未更新，請檢查獨立喚醒憑據的restore／due／verify階段，而非重複派送。")
                else:
                    st.warning(
                        f"中央排程 heartbeat 已約 {_wake_age_min:.0f} 分鐘未更新。"
                        + ("目前兩通道均未查到活動批次。" if _h168_live_worker.get("available") else "遠端活動批次未完整核實，不能確認空閒。")
                        + "此時才需要檢查 Windows 嚴格10分鐘工作排程、網路或 GitHub 備援喚醒。"
                    )
        st.caption(
            "H18 執行規則：大型工作一次業務運算＋一次遠端永久化確認；失敗不在同一次喚醒內重做全市場/全紀錄，"
            "而由下一次中央喚醒補跑。狀態定義：SUCCESS＝完整完成；WARNING＝非致命待確認；FAILED＝執行失敗；BLOCKED＝前置條件未通過。"
        )

        with st.form("v191_central_scheduler_form", clear_on_submit=False):
            _enable_all = st.checkbox("啟用 V191 中央自動排程", value=bool(_auto_cfg.get("enabled", False)))
            _weekdays = st.checkbox("僅交易日週一～週五執行", value=bool(_auto_cfg.get("weekdays_only", True)))
            _catch_up = st.checkbox(
                "GitHub 喚醒延遲時，同交易日自動補跑漏掉的最新時段",
                value=bool(_auto_cfg.get("catch_up_missed_same_day", True)),
                help="建議保持啟用。建議保持啟用。任何喚醒來源若延遲，下一次成功喚醒仍會補跑今天尚未完成的最新排程時段。",
            )
            _rec_force_full = st.checkbox(
                "自動股神推薦固定使用全市場完整掃描",
                value=bool((((_auto_cfg.get("jobs") or {}).get("godpick_recommendation") or {}).get("options") or {}).get("force_full_market", False)),
                help="未勾選時，沿用第7頁已永久保存的掃描範圍/群組/市場/門檻；勾選時只覆寫自動排程的掃描範圍為全市場，不修改第7頁人工設定。",
            )
            _run_last = st.checkbox(
                "07｜股神推薦固定等待所有排在前面的已啟用工作『當日最後時段完成』後才執行（建議）",
                value=bool(_auto_cfg.get("recommendation_run_last_after_all_enabled", True)),
                help="不是只改畫面順序。若前置工作今天還有較晚的排程時段、尚未完成或失敗，07 會保持待補跑，等下一次中央喚醒再判斷；避免用部分新、部分舊資料推薦。",
            )
            _auto_order_raw = _auto_cfg.get("execution_order") if isinstance(_auto_cfg.get("execution_order"), list) else []
            _auto_order = []
            for _key in [*_auto_order_raw, *AUTO_JOB_LABELS.keys()]:
                _key = str(_key or "")
                if _key in AUTO_JOB_LABELS and _key not in _auto_order:
                    _auto_order.append(_key)
            if _run_last and "godpick_recommendation" in _auto_order:
                _auto_order = [x for x in _auto_order if x != "godpick_recommendation"] + ["godpick_recommendation"]

            # H39: keyed Streamlit number_input values survive reruns.  Without
            # an explicit sync, the widget can keep the old rank even though the
            # permanent JSON has a new execution_order, making saved ranks appear
            # to revert.  Sync only when the persisted config changed, or after a
            # successful save requested a one-shot refresh.
            _rank_force_order = st.session_state.pop("_v191_rank_force_order", None)
            _rank_cfg_sig = json.dumps({
                "order": _auto_order,
                "updated_at": str(_auto_cfg.get("updated_at") or ""),
                "run_last": bool(_run_last),
            }, ensure_ascii=False, sort_keys=True)
            _rank_prev_sig = st.session_state.get("_v191_rank_cfg_sig")
            if isinstance(_rank_force_order, list) and _rank_force_order:
                _sync_order = [str(x) for x in _rank_force_order if str(x) in AUTO_JOB_LABELS]
                for _idx, _job_key in enumerate(_sync_order, start=1):
                    st.session_state[f"v191_rank_{_job_key}"] = int(_idx)
                st.session_state["_v191_rank_cfg_sig"] = _rank_cfg_sig
            elif _rank_prev_sig != _rank_cfg_sig:
                for _idx, _job_key in enumerate(_auto_order, start=1):
                    st.session_state[f"v191_rank_{_job_key}"] = int(_idx)
                st.session_state["_v191_rank_cfg_sig"] = _rank_cfg_sig

            st.caption(
                "每日時間可填一個或多個，例如 14:20,20:40。H39：只要把某一列順位改成想去的位置（例如 6→2），"
                "保存後系統會自動把其他工作順移，不需要手動交換兩列；保存完成會立即從本機權威回讀驗證並重新載入畫面。"
                "若勾選推薦最終閘門，07 的順位固定最後且欄位會鎖定。"
            )
            _h1, _h2, _h3, _h4 = st.columns([0.7, 0.8, 4.0, 2.2])
            _h1.caption("啟用")
            _h2.caption("順位")
            _h3.caption("自動更新項目")
            _h4.caption("台灣時間")
            _edited_jobs = {}
            _edited_rank = {}
            for _job in _auto_order:
                _label = AUTO_JOB_LABELS.get(_job, _job)
                _jc = ((_auto_cfg.get("jobs") or {}).get(_job) or {})
                _c1, _c2, _c3, _c4 = st.columns([0.7, 0.8, 4.0, 2.2])
                with _c1:
                    _jen = st.checkbox("啟用", value=bool(_jc.get("enabled", False)), key=f"v191_en_{_job}", label_visibility="collapsed")
                with _c2:
                    _rank = st.number_input(
                        "順位", min_value=1, max_value=max(1, len(AUTO_JOB_LABELS)),
                        value=_auto_order.index(_job)+1, step=1, key=f"v191_rank_{_job}",
                        label_visibility="collapsed",
                        disabled=bool(_run_last and _job == "godpick_recommendation"),
                        help=("已啟用『07 最終閘門』，股神推薦固定最後順位；取消該勾選後即可自訂。" if _job == "godpick_recommendation" else "輸入目的順位；保存後其他列會自動順移。"),
                    )
                with _c3:
                    st.markdown(f"**{_label}**")
                    if _job == "godpick_recommendation":
                        st.caption("H28：建議維持最後順位。除原有股票主檔/大盤/官方因子/SuperAI/自選股前置外，最終閘門還會等待排在 07 前面的績效、T+1 校準、AI 每日學習與永久化工作完成，才使用最新資訊推薦。")
                with _c4:
                    _jtimes = st.text_input("台灣時間", value=",".join(_jc.get("times") or []), key=f"v191_times_{_job}", label_visibility="collapsed")
                _newj = dict(_jc)
                _newj["enabled"] = bool(_jen)
                _newj["times"] = [x.strip() for x in str(_jtimes).replace("，", ",").split(",") if x.strip()]
                if _job == "godpick_recommendation":
                    _opts = dict(_newj.get("options") or {})
                    _opts["force_full_market"] = bool(_rec_force_full)
                    _newj["options"] = _opts
                _edited_jobs[_job] = _newj
                _edited_rank[_job] = int(_rank)
            _s1, _s2, _s3 = st.columns(3)
            _grace = _s1.number_input("到期容許分鐘", min_value=10, max_value=120, value=int(_auto_cfg.get("grace_minutes", 35) or 35), step=5)
            _retry = _s2.number_input("失敗重試次數", min_value=0, max_value=5, value=int(_auto_cfg.get("retry_count", 2) or 2), step=1)
            _delay = _s3.number_input("重試間隔秒", min_value=5, max_value=180, value=int(_auto_cfg.get("retry_delay_seconds", 20) or 20), step=5)
            _save_auto = st.form_submit_button("💾 永久保存 V191 自動排程設定", type="primary", use_container_width=True)
        if _save_auto:
            if callable(resolve_auto_execution_rank_edits):
                _new_order = resolve_auto_execution_rank_edits(
                    _auto_order, _edited_rank, pin_recommendation_last=bool(_run_last)
                )
            else:
                _new_order = sorted(_edited_rank.keys(), key=lambda _j: (_edited_rank[_j], _auto_order.index(_j)))
                if _run_last and "godpick_recommendation" in _new_order:
                    _new_order = [x for x in _new_order if x != "godpick_recommendation"] + ["godpick_recommendation"]
            _new_cfg = dict(_auto_cfg)
            _new_cfg.update({
                "enabled": bool(_enable_all), "weekdays_only": bool(_weekdays),
                "catch_up_missed_same_day": bool(_catch_up), "grace_minutes": int(_grace),
                "retry_count": int(_retry), "retry_delay_seconds": int(_delay),
                "jobs": _edited_jobs, "execution_order": _new_order,
                "recommendation_run_last_after_all_enabled": bool(_run_last),
            })
            _ok, _msg = save_auto_scheduler_settings(_new_cfg)
            if _ok:
                # Do not mutate already-instantiated widget keys in this run.
                # Carry the verified order across one rerun and sync before the
                # rank widgets are created next time.
                _verify_cfg = load_auto_scheduler_settings(refresh_remote=False)
                _verify_order = list((_verify_cfg or {}).get("execution_order") or [])
                _verified = _verify_order == list(_new_order)
                if _verified:
                    st.session_state["_v191_rank_force_order"] = list(_verify_order)
                    st.session_state.pop("_v191_rank_cfg_sig", None)
                    st.session_state["_v191_rank_save_flash"] = {
                        "ok": True,
                        "message": "V191-H39 中央排程設定已永久保存並回讀驗證；順位已重新載入。",
                    }
                    try:
                        st.rerun()
                    except AttributeError:
                        st.experimental_rerun()
                else:
                    st.error("H39 順位保存後回讀不一致，已拒絕顯示成功。")
                    st.caption(f"預期順位：{_new_order}｜回讀順位：{_verify_order}｜{_msg}")
            else:
                st.error("V191-H39 排程永久保存未確認；本機/遠端任一權威失敗都不會假裝保存成功。")
                st.caption(_msg)

        def _run_v191_with_live_progress(*, force_all: bool):
            """Run scheduler with live, observational UI progress.

            Scheduler remains the source of truth.  Rendering errors are isolated
            inside scheduler callback handling and cannot alter job execution.
            """
            _progress = st.progress(0, text="準備 V191 排程工作...")
            _live = st.empty()
            _stats = st.empty()
            _recent_box = st.empty()
            _started_perf = time.perf_counter()
            _recent_rows = []

            def _fmt_elapsed() -> str:
                _sec = max(0, int(time.perf_counter() - _started_perf))
                return f"{_sec // 60:02d}:{_sec % 60:02d}"

            def _on_progress(evt):
                if not isinstance(evt, dict):
                    return
                _event = str(evt.get("event") or "")
                _total = max(1, int(evt.get("total_jobs") or 1))
                _completed = max(0, int(evt.get("completed_jobs") or 0))
                _index = max(0, int(evt.get("index") or 0))
                _success = int(evt.get("success") or 0)
                _warning = int(evt.get("warning") or 0)
                _failed = int(evt.get("failed") or 0)
                _blocked = int(evt.get("blocked") or 0)
                _job_label = str(evt.get("job_label") or "")

                if _event == "run_start":
                    _progress.progress(0, text=f"0/{_total}｜V191 已建立執行清單")
                    _live.info(f"準備開始，共 {_total} 項已啟用工作｜累計耗時 {_fmt_elapsed()}")
                elif _event == "job_start":
                    _ratio = min(0.99, _completed / _total)
                    _progress.progress(_ratio, text=f"{_completed}/{_total} 已完成｜目前第 {_index} 項：{_job_label}")
                    _live.info(
                        f"▶ **正在執行第 {_index}/{_total} 項**｜{_job_label}\n"
                        f"已完成 {_completed} 項｜累計耗時 {_fmt_elapsed()}｜本項完成後立即本機 checkpoint；本輪結束再確認遠端永久同步。"
                    )
                elif _event == "job_complete":
                    _ratio = min(1.0, _completed / _total)
                    _status = str(evt.get("status") or "")
                    _progress.progress(_ratio, text=f"{_completed}/{_total} 已完成｜剛完成：{_job_label} [{_status}]")
                    _recent_rows.append({
                        "#": _index, "工作": _job_label, "狀態": _status,
                        "訊息": str(evt.get("message") or "")[:160],
                    })
                    del _recent_rows[:-6]
                    _live.info(f"✓ 剛完成第 {_index}/{_total} 項：**{_job_label}**｜{_status}｜累計耗時 {_fmt_elapsed()}")
                elif _event == "run_complete":
                    _progress.progress(1.0, text=f"本輪完成｜執行 {_completed} 項")
                    _live.success(f"V191 本輪排程已結束｜累計耗時 {_fmt_elapsed()}")

                _stats.markdown(
                    f"**即時統計**｜成功 **{_success}**　警示 **{_warning}**　失敗 **{_failed}**　"
                    f"前置阻擋 **{_blocked}**　｜　累計耗時 **{_fmt_elapsed()}**"
                )
                if _recent_rows:
                    _recent_box.dataframe(pd.DataFrame(_recent_rows), use_container_width=True, hide_index=True)

            return run_auto_due_jobs(force_all_enabled=force_all, progress_callback=_on_progress)

        # H159: the Streamlit request is not the unattended worker. Running 14
        # jobs here creates a local RUNNING state that is lost on page rerun and
        # can disagree with runtime-data (observed on the 2026-11-14 weekend).
        # Keep all three controls, but route real work to GitHub Actions.
        def _h159_dispatch_central(*, manual_job: str, wake_source: str):
            if not callable(dispatch_auto_scheduler_wakeup):
                st.error("H159 中央 Worker 派送服務未載入；未在 Streamlit 執行大型任務。")
                return
            try:
                _token = str(_r8_setting("GITHUB_TOKEN", "", st=st) or "").strip()
                _owner = str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or "cheng07021028").strip()
                _repo = str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or "stock-app").strip()
                _branch = str(_r8_setting("GITHUB_CODE_BRANCH", "main", st=st) or "main").strip()
                _ok, _msg = dispatch_auto_scheduler_wakeup(
                    token=_token, owner=_owner, repo=_repo, branch=_branch,
                    wakeup_source=wake_source, manual_job=manual_job,
                )
                st.session_state["h159_worker_dispatch"] = {
                    "ok": bool(_ok), "manual_job": manual_job,
                    "time": time.strftime("%Y-%m-%d %H:%M:%S"), "message": str(_msg),
                }
                if _ok:
                    # H167: avoid the H19 fragment sending a second wake in
                    # the same Streamlit session immediately after manual dispatch.
                    st.session_state["_v191_h19_autocatchup_try_epoch"] = time.time()
                    st.info(str(_msg) + "｜僅確認派送成功，不代表14項已完成；請以下方遠端批次履歷和最後訊息為準。")
                else:
                    st.error(_msg)
            except Exception as _exc:
                st.error(f"H159 Worker 派送失敗：{type(_exc).__name__}: {_exc}")

        _b1, _b2, _b3 = st.columns(3)
        if _b1.button("🧭 模擬目前到期項目（不執行）", use_container_width=True):
            _sim = run_auto_due_jobs(simulate=True)
            if _sim.get("executed"):
                st.dataframe(pd.DataFrame(_sim.get("executed", [])), use_container_width=True, hide_index=True)
            else:
                st.info(_sim.get("message"))
        if _b2.button("▶ 執行目前已到期項目", use_container_width=True):
            _h159_dispatch_central(manual_job="", wake_source="page17_h159_due_only")
            st.caption("交易日到期排程由 GitHub worker 執行；若今日為週末，Worker 將依原設定安全略過。")
        _b3.caption("固定14項人工更新請使用本頁上方獨立按鈕")
        # R14: preview and worker share the same H248 policy; worker rechecks after lock.
        _r14_rows=auto_next_run_rows(_auto_cfg,_auto_status) if callable(auto_next_run_rows) else []
        _r14_candidates=[r for r in _r14_rows if r.get("H248可選擇補跑")]
        st.caption(f"H250-R14｜目前符合安全補跑條件：{len(_r14_candidates)} 項；同一正式時段最多3次，間隔20分鐘。")
        if st.button("🔄 僅補跑目前符合安全條件的工作", disabled=not bool(_r14_candidates), use_container_width=True, key="h250r14_retry_due"):
            _h159_dispatch_central(manual_job="h248_retry_due", wake_source="page17_h250r14_retry")
        st.caption("Worker 會重新核對資格，零項符合不會轉為全模組執行。中斷且回執未確認的工作需查核，禁止盲目重跑。")
        with st.expander("H250-R15｜永久派工回執（最近兩個台灣日期）", expanded=False):
            from godpick_h249_queue import queue_view
            if st.button("讀取最新永久派工清單", key="h250r15_queue_refresh"):
                try:
                    _rows,_err=queue_view(str(_r8_setting("GITHUB_TOKEN", "", st=st) or ""),str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or ""),str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or ""))
                    st.session_state["_r15_queue_snapshot"]={"rows":_rows,"error":_err,"at":time.strftime("%Y-%m-%d %H:%M:%S")}
                except Exception as _exc:
                    st.session_state["_r15_queue_snapshot"]={"error":type(_exc).__name__}
            _r15_queue=st.session_state.get("_r15_queue_snapshot") or {}
            if _r15_queue.get("error"): st.warning(_r15_queue["error"])
            elif _r15_queue:
                st.caption("查詢時間："+str(_r15_queue.get("at")))
                if _r15_queue.get("rows"): st.dataframe(pd.DataFrame(_r15_queue["rows"]),hide_index=True,use_container_width=True)
                else: st.caption("最近兩日無永久派工紀錄。")
            else: st.caption("按上方按鈕取得遠端證據；不以本機快取冒充即時狀態。")
            st.caption("QUEUED 已受理｜CLAIMED 已認領｜EXECUTION_RECORDED 待驗證｜VERIFIED 遠端驗收通過｜INCOMPLETE 未通過｜REVIEW_REQUIRED 不明副作用待人工核對｜EXPIRED 逾期。人工全啟用批次優先由下一個空閒Worker認領；其他手動模式仍維持例行優先。不明結果禁止盲目重跑。")
        st.caption("R21 固定14項獨立人工更新入口位於本頁上方，不需保存此處設定。")
        _h159_last_dispatch = st.session_state.get("h159_worker_dispatch")
        if isinstance(_h159_last_dispatch, dict):
            st.caption("最近 Worker 派送：" + str(_h159_last_dispatch.get("time")) + "｜" + (
                "已受理，待遠端確認" if _h159_last_dispatch.get("ok") else "派送失敗"
            ))

        def _dispatch_page17_autocatchup() -> tuple[bool, str]:
            """Send one external wake; never run heavy 07/08 work in Streamlit UI thread."""
            try:
                _token = str(_r8_setting("GITHUB_TOKEN", "", st=st) or "").strip()
                _owner = str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or "cheng07021028").strip()
                _repo = str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or "stock-app").strip()
                _branch = str(_r8_setting("GITHUB_CODE_BRANCH", "main", st=st) or "main").strip()
            except Exception:
                _token, _owner, _repo, _branch = "", "cheng07021028", "stock-app", "main"
            if not callable(dispatch_auto_scheduler_wakeup):
                return False, "H19 外部喚醒服務載入失敗；未在 Streamlit 內執行大型工作。"
            return dispatch_auto_scheduler_wakeup(
                token=_token, owner=_owner, repo=_repo, branch=_branch, wakeup_source="page17_auto_catchup"
            )

        def _h19_fragment_decorator(func):
            _fragment = getattr(st, "fragment", None)
            if callable(_fragment):
                return _fragment(run_every="8s")(func)
            return func

        @_h19_fragment_decorator
        def _render_v191_live_status() -> None:
            _live_cfg = load_auto_scheduler_settings(refresh_remote=True)
            _live_status = load_auto_scheduler_status(refresh_remote=True) if callable(load_auto_scheduler_status) else {}
            _decision = auto_wakeup_decision(_live_cfg, _live_status) if callable(auto_wakeup_decision) else {
                "should_dispatch": False, "reason": "decision_unavailable", "due_jobs": [], "active_run": {},
                "active_healthy": False, "active_progress_age_minutes": None, "last_wakeup_age_minutes": None,
            }

            # H19: page entry/live fragment may enqueue one catch-up wake when work is
            # truly due and no healthy/recent worker is already responsible for it.
            # Session cooldown prevents every Streamlit rerun from creating Actions runs.
            _h168_fragment_live = _h168_get_actions_snapshot()
            _h168_should_dispatch = bool(_decision.get("should_dispatch"))
            if callable(_h168_allow_auto_dispatch):
                _h168_should_dispatch = _h168_allow_auto_dispatch(
                    _h168_should_dispatch, _h168_fragment_live
                )
            if _decision.get("should_dispatch") and not _h168_should_dispatch:
                st.info("H168｜GitHub Actions 已有執行中／排隊中的中央 Worker；"
                        "即使 runtime-data 尚未收到中途 checkpoint，本頁也不再重複派送。")
            if _h168_should_dispatch:
                _now_epoch = time.time()
                _last_try = float(st.session_state.get("_v191_h19_autocatchup_try_epoch", 0.0) or 0.0)
                if _now_epoch - _last_try >= 8 * 60:
                    st.session_state["_v191_h19_autocatchup_try_epoch"] = _now_epoch
                    _wake_ok, _wake_msg = _dispatch_page17_autocatchup()
                    st.session_state["_v191_h19_autocatchup_last_message"] = _wake_msg
                    st.session_state["_v191_h19_autocatchup_last_ok"] = bool(_wake_ok)
                    (st.success if _wake_ok else st.warning)(_wake_msg)
                else:
                    _remain = max(0, int((8 * 60 - (_now_epoch - _last_try)) / 60) + 1)
                    st.info(f"已在本頁送過補跑喚醒，等待 worker 接手；為避免重複排隊，約 {_remain} 分鐘內不再重送。")
            elif st.session_state.get("_v191_h19_autocatchup_last_message") and str(_decision.get("reason")) in {"active_worker", "recent_wakeup"}:
                st.caption(str(st.session_state.get("_v191_h19_autocatchup_last_message")))

            _active = (_decision.get("active_run") or {}) if isinstance(_decision, dict) else {}
            _due_jobs = [str(x) for x in (_decision.get("due_jobs") or [])]
            _current_key = str(_active.get("current_job") or "") if isinstance(_active, dict) else ""
            _last_key = str(_active.get("last_job") or "") if isinstance(_active, dict) else ""
            _current_label = AUTO_JOB_LABELS.get(_current_key, _current_key) if _current_key else ""
            _last_label = AUTO_JOB_LABELS.get(_last_key, _last_key) if _last_key else ""
            _pending = [str(x) for x in (_active.get("pending_jobs") or [])] if isinstance(_active, dict) else []
            _completed = [str(x) for x in (_active.get("completed_jobs") or [])] if isinstance(_active, dict) else []
            _failed = [str(x) for x in (_active.get("failed_jobs") or [])] if isinstance(_active, dict) else []
            _progress_age = _decision.get("active_progress_age_minutes")

            st.markdown("#### 即時排程狀態 / 成功失敗訊息")
            if _decision.get("active_healthy"):
                if _current_key:
                    st.info(
                        f"▶ **目前執行：{_current_label}**　｜　本輪待處理 {len(_pending)} 項　｜　"
                        f"已完成 {len(_completed)} 項　｜　失敗待下次補跑 {len(_failed)} 項"
                        + (f"　｜　最後進度 {_progress_age:.0f} 分鐘前" if isinstance(_progress_age, (int, float)) else "")
                    )
                else:
                    st.info(
                        f"🟢 **中央 worker 已在執行**；目前正處於工作切換/舊版 worker 尚未回報 current_job。"
                        + (f"最後已知項目：{_last_label}。" if _last_label else "")
                        + f"本輪尚有 {len(_pending)} 項。H19 下一次喚醒開始會精確回報目前工作。"
                    )
            elif _due_jobs:
                if _h168_fragment_live.get("available") and _h168_fragment_live.get("occupied"):
                    st.info(
                        f"GitHub Actions 已接手（執行中 {_h168_fragment_live.get('running', 0)}、"
                        f"排隊 {_h168_fragment_live.get('queued', 0)}）；"
                        f"目前仍有 {len(_due_jobs)} 項未收到永久完成回報。"
                        "這些是尚未回報，不等於 Worker 不存在或全部執行失敗。"
                    )
                elif _decision.get("recent_wakeup"):
                    st.info(f"⏳ 已有近期中央喚醒，正在等待 worker 建立 active_run；目前仍有 {len(_due_jobs)} 項到期工作。")
                elif _decision.get("should_dispatch"):
                    st.warning(f"偵測到 {len(_due_jobs)} 項到期工作且沒有健康 worker；H19 正自動補送一次喚醒。")
                else:
                    st.warning(f"目前有 {len(_due_jobs)} 項到期/漏點工作，但尚未偵測到健康 worker。")
            else:
                st.success("目前沒有待補跑工作；中央排程等待下一個正式時段。")

            _c1, _c2, _c3, _c4 = st.columns(4)
            _c1.metric("目前執行", _current_label or (
                "GitHub Worker 執行中" if _h168_fragment_live.get("available") and _h168_fragment_live.get("running", 0)
                else "GitHub 排隊中" if _h168_fragment_live.get("available") and _h168_fragment_live.get("queued", 0)
                else "worker執行中" if _decision.get("active_healthy") else "—"
            ))
            _c2.metric("本輪待處理", len(_pending) if _decision.get("active_healthy") else len(_due_jobs))
            _c3.metric("本輪已完成", len(_completed))
            _c4.metric("需下次補跑", len(_failed))

            from godpick_h250r5_manual import render_status as _r5_render_status
            _r5_render_status(st,_live_status,AUTO_JOB_LABELS)
            _next_rows = auto_next_run_rows(_live_cfg, _live_status) if callable(auto_next_run_rows) else []
            if _next_rows:
                st.dataframe(pd.DataFrame(_next_rows), use_container_width=True, hide_index=True, height=480)
            st.caption("H19：本區每 8 秒自動讀取 runtime-data；若工作到期而無健康 worker，進入/停留本頁會自動補送一次 GitHub 喚醒，但不會在 Streamlit UI 執行 07/08 大型任務。")

        _render_v191_live_status()

        _hist = load_auto_scheduler_history(refresh_remote=True) if callable(load_auto_scheduler_history) else []
        with st.expander("最近自動更新履歷", expanded=False):
            if _hist:
                _hdf = pd.DataFrame(_hist[-120:][::-1])
                _cols = [c for c in ["batch_id", "batch_mode", "finished_at", "job_label", "status", "duration_seconds", "attempt", "message"] if c in _hdf.columns]
                st.dataframe(_hdf[_cols], use_container_width=True, hide_index=True, height=420)
            else:
                st.caption("尚無 V191 自動執行履歷。")

        st.markdown("#### 已納入自動化的完整盤點")
        st.markdown(
            "- **00 大盤走勢**：加權指數、櫃買、三大法人、外盤/美盤、台指期/期貨、隔夜國際盤、market_snapshot、macro_mode_bridge、macro_trend_records。\n"
            "- **08 股神推薦紀錄**：最新價、推薦後績效、權威儲存同步；另納入 V188 T+1 實戰真相/機率校準。\n"
            "- **09 股票主檔**：股票主檔智慧更新並永久保存。\n"
            "- **10 推薦清單**：推薦後績效、正式 N 日績效、隔日命中追蹤及同步。\n"
            "- **16 官方因子**：法人/營收/PER/PBR/EPS 多來源快取＋V187來源可信度＋V190盤後時序治理；Hotfix2 另驗證官方內容業務日期，抓取成功但日期沒前進會列 FAILED 而非假 SUCCESS。\n"
            "- **補充納入**：SuperAI 融資券/期貨/PCR/ETF情境、AI績效回饋/每日學習、永久化失敗重試。\n"
            "- **07 股神推薦**：只在必要前置工作今日成功後，由 Page7 自己的 canonical runner 自動執行；中央排程不再複製選股邏輯。沿用 Page7 永久保存的掃描範圍、門檻、模式與權重，完成後仍同步永久寫入 08 股神推薦紀錄。"
        )
        st.caption("不自動化的按鈕：清除快取、清空紀錄、重置設定、強制修復/編譯測試等維護或破壞性操作，仍保留人工確認。")

with st.sidebar:
    st.header("V191 操作")
    do_check = st.button("🔍 重新健康檢查", use_container_width=True, type="primary")
    do_repair = st.button("🛠 一鍵安全修復缺檔/缺欄", use_container_width=True)
    do_compile = st.button("🧪 執行編譯煙霧測試", use_container_width=True)
    do_durability = st.button("🧾 稽核所有核心資料永久化", use_container_width=True)
    do_migrate_durable = st.button("📦 將既有權威資料排入永久化", use_container_width=True, help="只排程尚未以相同Hash完成遠端確認的既有核心JSON；本機先保留，GitHub/Firestore背景同步。")
    do_retry_durable = st.button("🔁 重試失敗/待同步永久化", use_container_width=True)
    do_super_context = st.button("🧠 更新SuperAI融資/期貨/ETF情境", use_container_width=True)
    st.divider()
    st.subheader("官方因子排程｜V191 中央權威")
    st.caption("H71：這裡不再維護第二套 21:00 cron。正式排程時間、最後成功/警示/失敗與手動更新都以 V191 中央排程 runtime-data 為唯一真相。")

    _central_cfg_sidebar = load_auto_scheduler_settings(refresh_remote=True) if callable(load_auto_scheduler_settings) else {}
    _central_status_sidebar = load_auto_scheduler_status(refresh_remote=True) if callable(load_auto_scheduler_status) else {}
    _official_job_cfg = (((_central_cfg_sidebar or {}).get("jobs") or {}).get("official_factors") or {}) if isinstance(_central_cfg_sidebar, dict) else {}
    _official_job_status = (((_central_status_sidebar or {}).get("jobs") or {}).get("official_factors") or {}) if isinstance(_central_status_sidebar, dict) else {}
    _official_times = [str(x) for x in (_official_job_cfg.get("times") or []) if str(x).strip()]
    _official_enabled = bool(_official_job_cfg.get("enabled", False)) and bool((_central_cfg_sidebar or {}).get("enabled", False))
    _official_last_status = str(_official_job_status.get("last_status") or "尚未執行")
    _official_last_run = str(_official_job_status.get("last_run_at") or "尚未執行")
    _official_last_msg = str(_official_job_status.get("last_message") or "")
    st.metric("中央官方因子工作", "啟用" if _official_enabled else "停用", delta=" / ".join(_official_times) if _official_times else "尚未設定時段")
    st.caption(f"最近狀態：{_official_last_status}｜最後執行：{_official_last_run}")
    if _official_last_msg:
        st.caption(f"中央回報：{_official_last_msg}")

    def _dispatch_h71_official_factor_worker() -> tuple[bool, str]:
        try:
            _token = str(_r8_setting("GITHUB_TOKEN", "", st=st) or "").strip()
            _owner = str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or "cheng07021028").strip()
            _repo = str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or "stock-app").strip()
            _branch = str(_r8_setting("GITHUB_CODE_BRANCH", "main", st=st) or "main").strip()
        except Exception:
            _token, _owner, _repo, _branch = "", "cheng07021028", "stock-app", "main"
        if not callable(dispatch_auto_scheduler_wakeup):
            return False, "中央 workflow_dispatch 服務載入失敗；H71 不會退回 Streamlit UI 執行大型官方因子更新。"
        return dispatch_auto_scheduler_wakeup(
            token=_token, owner=_owner, repo=_repo, branch=_branch,
            wakeup_source="page17_h71_manual_official_factors", manual_job="official_factors",
        )

    if st.button("⚡ 立即由中央 worker 更新官方因子", use_container_width=True, type="primary"):
        _ok_h71, _msg_h71 = _dispatch_h71_official_factor_worker()
        (st.success if _ok_h71 else st.error)(_msg_h71)
        if _ok_h71:
            st.info("已送出工作，不在 Streamlit 頁面內等待 40~240 秒。請看上方中央排程即時狀態；完成後 Page16/Page07 會從 runtime-data 權威同步。")

    with st.expander("舊版官方因子排程（唯讀相容資訊）", expanded=False):
        _legacy_cfg = load_schedule_settings()
        _legacy_times = _legacy_cfg.get("times") if isinstance(_legacy_cfg.get("times"), list) else []
        st.warning("此設定不再是正式自動更新權威。若此處顯示 21:00，但中央排程是 05:10/14:10/20:10，應以中央排程為準。")
        st.write({
            "舊版啟用": bool(_legacy_cfg.get("enabled", True)),
            "舊版時間": _legacy_times,
            "舊版最後保存": _legacy_cfg.get("last_saved_at") or _legacy_cfg.get("updated_at") or "尚未保存",
            "用途": "只供舊版相容/診斷，不再驅動獨立 cron",
        })


    st.divider()
    st.subheader("股神推薦全域更新")
    global_cfg = load_global_update_settings()
    g_update_stock_master = st.checkbox("更新股票主檔", value=bool(global_cfg.get("update_stock_master", True)))
    g_update_macro = st.checkbox("更新大盤快照 / 股神橋接", value=bool(global_cfg.get("update_macro", True)))
    g_update_official = st.checkbox("更新官方因子快取", value=bool(global_cfg.get("update_official_factors", True)))
    g_update_watchlist = st.checkbox("同步自選股 runtime 檔", value=bool(global_cfg.get("update_watchlist_runtime", True)))
    g_update_perf = st.checkbox("更新推薦紀錄/清單最新價與績效", value=bool(global_cfg.get("update_performance", True)))
    g_repair_schema = st.checkbox("先安全補缺檔/缺欄", value=bool(global_cfg.get("repair_schema", True)))
    g_process_all_perf = st.checkbox("績效完整更新全部紀錄（較慢）", value=bool(global_cfg.get("process_all_performance", False)))
    g_max_records = st.selectbox("智慧增量模式單次最多更新筆數", [80, 150, 300, 500, 800, 1200], index=[80, 150, 300, 500, 800, 1200].index(int(global_cfg.get("max_records", 300)) if int(global_cfg.get("max_records", 300)) in [80, 150, 300, 500, 800, 1200] else 300))
    g_batch_limit = st.selectbox("每批更新股票數", [30, 50, 80, 120, 200], index=[30, 50, 80, 120, 200].index(int(global_cfg.get("batch_limit", 80)) if int(global_cfg.get("batch_limit", 80)) in [30, 50, 80, 120, 200] else 80))
    g_stale_minutes = st.selectbox("推薦績效幾分鐘內已更新則略過", [0, 15, 30, 60, 120, 360], index=[0, 15, 30, 60, 120, 360].index(int(global_cfg.get("stale_minutes", 30)) if int(global_cfg.get("stale_minutes", 30)) in [0, 15, 30, 60, 120, 360] else 30))
    g_force_source_refresh = st.checkbox("手動強制全部來源重抓（疑難排除才勾）", value=bool(global_cfg.get("force_source_refresh", False)), help="正常不必勾。新版智慧略過會驗證內容日期、完整度與外資欄位；只要內容落後或異常便自動強制重抓，不會只看檔案時間。")
    with st.expander("⏱️ 網路來源逾時保護（建議維持預設）", expanded=False):
        g_macro_timeout = st.selectbox("大盤快照/橋接最長執行秒數", [20, 30, 35, 45, 60], index=[20, 30, 35, 45, 60].index(int(global_cfg.get("macro_max_runtime_seconds", 35)) if int(global_cfg.get("macro_max_runtime_seconds", 35)) in [20, 30, 35, 45, 60] else 35))
        g_official_timeout = st.selectbox("官方因子最長執行秒數", [45, 60, 75, 90, 120], index=[45, 60, 75, 90, 120].index(int(global_cfg.get("official_max_runtime_seconds", 75)) if int(global_cfg.get("official_max_runtime_seconds", 75)) in [45, 60, 75, 90, 120] else 75))
        g_official_requests = st.selectbox("官方/備援本輪最多網路請求", [24, 36, 48, 60, 90], index=[24, 36, 48, 60, 90].index(int(global_cfg.get("official_max_requests", 48)) if int(global_cfg.get("official_max_requests", 48)) in [24, 36, 48, 60, 90] else 48))
        g_official_quick = st.checkbox("一鍵更新使用快速安全模式（FinMind僅批次、不逐檔）", value=bool(global_cfg.get("official_quick_mode", True)), help="避免120檔×多資料集逐檔請求造成數十分鐘卡住。完整補值交由第16頁或排程分批執行。")
    g_rebuild_feedback = st.checkbox("重建績效回饋與精準度摘要", value=bool(global_cfg.get("rebuild_feedback_profile", True)))
    g_invalidate_cache = st.checkbox("更新後清除所有模組舊表格快取", value=bool(global_cfg.get("invalidate_runtime_caches", True)))
    g_push_github = st.checkbox("更新後背景同步 GitHub（不阻塞按鈕）", value=bool(global_cfg.get("push_github", True)))
    if st.button("💾 套用全域更新設定（永久保存）", use_container_width=True):
        ok, msg = save_global_update_settings({
            "update_stock_master": g_update_stock_master,
            "update_macro": g_update_macro,
            "update_official_factors": g_update_official,
            "update_watchlist_runtime": g_update_watchlist,
            "update_performance": g_update_perf,
            "repair_schema": g_repair_schema,
            "process_all_performance": g_process_all_perf,
            "max_records": g_max_records,
            "batch_limit": g_batch_limit,
            "stale_minutes": g_stale_minutes,
            "force_source_refresh": g_force_source_refresh,
            "rebuild_feedback_profile": g_rebuild_feedback,
            "invalidate_runtime_caches": g_invalidate_cache,
            "push_github": g_push_github,
            "macro_max_runtime_seconds": g_macro_timeout,
            "official_max_runtime_seconds": g_official_timeout,
            "official_max_requests": g_official_requests,
            "official_quick_mode": g_official_quick,
        })
        if ok:
            st.success("已永久保存全域更新設定。")
        else:
            st.error(msg)
    # H156: keep the original H155 full 14-job mode and ADD a fast core-only
    # option. Both dispatch to the same canonical GitHub worker; neither runs
    # an expensive stock scan on Streamlit's UI thread.
    st.markdown("#### H156｜一鍵更新分流：核心6項／全模組（含績效、學習）")
    st.caption("核心6項：股票主檔 → 01大盤所有必要資料及橋接 → 16官方因子 → SuperAI → 自選股 → 07股神重新推薦。全模組：上述六項，再加上目前已啟用的歷史績效、T+1、AI學習及永久化工作。兩者皆強制推薦最後、前置必須本輪全部SUCCESS，不永久改動自動排程。")

    def _h156_dispatch_refresh(_manual_job: str) -> None:
        if not callable(dispatch_auto_scheduler_wakeup):
            st.error("中央 worker 派送服務未載入；未進行資料更新或選股。")
            return
        try:
            _token = str(_r8_setting("GITHUB_TOKEN", "", st=st) or "").strip()
            _owner = str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st) or "cheng07021028").strip()
            _repo = str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st) or "stock-app").strip()
            _branch = str(_r8_setting("GITHUB_CODE_BRANCH", "main", st=st) or "main").strip()
            _ok, _msg = dispatch_auto_scheduler_wakeup(
                token=_token, owner=_owner, repo=_repo, branch=_branch,
                wakeup_source="page17_h156_" + _manual_job,
                manual_job=_manual_job,
            )
            st.session_state["h156_last_dispatch"] = {
                "ok": bool(_ok), "mode": _manual_job,
                "time": time.strftime("%Y-%m-%d %H:%M:%S"), "message": str(_msg),
            }
            if _ok:
                # H167: avoid immediate duplicate H19 catch-up dispatches.
                st.session_state["_v191_h19_autocatchup_try_epoch"] = time.time()
                st.info(_msg + "｜僅代表已派送，並非完成。請查看下方『最近完整更新批次』與履歷，需五項前置SUCCESS、07推薦SUCCESS才算完整成功。")
            else:
                st.error(_msg)
        except Exception as _exc:
            st.error(f"中央更新派送失敗；未開始選股：{type(_exc).__name__}: {_exc}")

    _core_btn, _all_btn = st.columns(2)
    if _core_btn.button("🚀 完整更新01＋重新推薦（核心6項）", key="h156_page17_core_update", use_container_width=True, type="primary"):
        _h156_dispatch_refresh("market_refresh_and_recommend")
    if _all_btn.button("🧩 全模組更新＋重新推薦（含績效／學習）", key="h155_page17_full_update", use_container_width=True):
        _h156_dispatch_refresh("full_refresh_and_recommend")

    _dispatch_state = st.session_state.get("h156_last_dispatch")
    if isinstance(_dispatch_state, dict) and _dispatch_state:
        st.caption(f"本頁最近派送：{_dispatch_state.get('time')}｜{_dispatch_state.get('mode')}｜{'已受理，待 worker 執行' if _dispatch_state.get('ok') else '派送失敗'}")
    _full_last = (_auto_status.get("last_manual_batch") or {}) if isinstance(_auto_status, dict) else {}
    if isinstance(_full_last, dict) and _full_last:
        _batch_validator = _full_last.get("validation") if isinstance(_full_last.get("validation"), dict) else {}
        _batch_summary = _full_last.get("summary") if isinstance(_full_last.get("summary"), dict) else {}
        st.markdown("##### 最近完整更新批次（以中央紀錄為準）")
        st.caption(f"批次ID：{_full_last.get('batch_id', '—')}｜模式：{_full_last.get('batch_mode', '—')}｜完成：{_full_last.get('finished_at', '—')}")
        _a, _b, _c, _d = st.columns(4)
        _a.metric("五項必要資料", "全部成功" if _batch_validator.get("essential_success") else "未完全成功")
        _b.metric("07推薦", str(_batch_validator.get("recommendation_status") or "未執行"))
        _c.metric("本輪成功", _batch_summary.get("success", 0))
        _d.metric("警示／失敗／阻擋", f"{_batch_summary.get('warning', 0)}/{_batch_summary.get('failed', 0)}/{_batch_summary.get('blocked', 0)}")
        _essential = _batch_validator.get("essential_jobs") or {}
        if _essential:
            st.dataframe(pd.DataFrame([{"前置工作": key, "本輪狀態": value} for key,value in _essential.items()]), use_container_width=True, hide_index=True)
        if _batch_validator.get("all_success"):
            st.success("本批次必要資料及07推薦全部成功；其他已啟用的績效工作仍請查閱履歷。")
        else:
            st.warning("本批次未達全綠標準：派送成功、單項更新完成或推薦WARNING，都不等於全部資料已更新並完成遠端確認。")
    st.caption("原本的快速更新流程仍保留如下。快速完成不代表01所有資料、同輪推薦都已更新。")
    run_global_update_now = st.button("⚡ 快速更新既有全域資料（不重新選股）", use_container_width=True, help="原有快速更新功能完整保留：快取/大盤快照/官方因子/績效/健康檢查；此按鈕不等於完整大盤更新與股神重算。")
    if st.button("🧹 解除逾時更新鎖定", use_container_width=True, help="只在畫面長時間卡住且已確認沒有其他人正在更新時使用。"):
        removed = []
        for lock_name in [".godpick_global_update.lock", "macro_startup_update.lock"]:
            lock_path = Path(__file__).resolve().parents[1] / lock_name
            try:
                if lock_path.exists():
                    _age = max(0.0, time.time() - lock_path.stat().st_mtime)
                    _ttl = 15 * 60 if lock_name == ".godpick_global_update.lock" else 30 * 60
                    if _age < _ttl:
                        st.warning(f"{lock_name} 才存在 {_age/60:.1f} 分鐘，可能仍在執行；拒絕解除活躍鎖定。")
                        continue
                    lock_path.unlink()
                    removed.append(lock_name)
            except Exception as exc:
                st.warning(f"無法移除 {lock_name}：{exc}")
        if removed:
            st.success("已解除逾時鎖定：" + "、".join(removed))
        else:
            st.info("目前沒有殘留更新鎖定。")

# V183｜核心資料永久化與SuperAI市場情境。
if 'do_super_context' in locals() and do_super_context:
    if callable(refresh_super_ai_market_context):
        with st.spinner("正在更新 TWSE/TPEx 融資券、TAIFEX 期貨/PCR 與 ETF 情境..."):
            _ctx, _ctx_msgs = refresh_super_ai_market_context(fetch_etf=True)
        _margin_n = len((_ctx or {}).get("margin_by_stock", {}))
        _taifex_ready = bool((_ctx or {}).get("taifex"))
        if _margin_n and _taifex_ready:
            st.success(f"SuperAI融資券及期貨/PCR皆有有效資料｜融資個股 {_margin_n} 筆")
        elif _margin_n or _taifex_ready:
            st.warning(f"SuperAI僅部分更新｜融資個股 {_margin_n} 筆／期貨資料 {'有' if _taifex_ready else '無'}；不得當作完整成功。")
        else:
            st.error("SuperAI來源未取得有效融資券及期貨/PCR資料；本次更新不能視為成功。")
        for _m in (_ctx_msgs or [])[:12]: st.caption(str(_m))
    else:
        st.error("SuperAI市場情境服務未載入。")

if 'do_migrate_durable' in locals() and do_migrate_durable:
    if callable(queue_existing_critical_for_migration):
        _mig_msgs = queue_existing_critical_for_migration(base_dir=Path(__file__).resolve().parents[1], critical_only=True)
        _queued = sum('queued' in str(x) for x in _mig_msgs)
        st.info(f"既有核心權威資料已排入永久化：{_queued} 項。遠端以Hash完成確認前仍標示待同步。")
        for _m in _mig_msgs[:24]: st.caption(str(_m))
    else:
        st.error("永久化遷移服務未載入。")

if 'do_retry_durable' in locals() and do_retry_durable:
    if callable(retry_failed_durability):
        _retry_msgs = retry_failed_durability(base_dir=Path(__file__).resolve().parents[1])
        st.info(f"已重新排程 {len(_retry_msgs)} 個待同步/失敗項目。")
        for _m in _retry_msgs[:20]: st.caption(_m)
    else:
        st.error("永久化服務未載入。")

if callable(audit_core_durability):
    _durability_audit = audit_core_durability(base_dir=Path(__file__).resolve().parents[1], write_audit=True, verify_remote_states=True)
    with st.expander("V183｜核心資料永久保存稽核", expanded=bool('do_durability' in locals() and do_durability)):
        _d1, _d2, _d3 = st.columns(3)
        _d1.metric("核心資料本機存在", f"{_durability_audit.get('critical_local', 0)}/{_durability_audit.get('critical_total', 0)}")
        _d2.metric("遠端Hash已確認", f"{_durability_audit.get('critical_remote_confirmed', 0)}/{_durability_audit.get('critical_total', 0)}")
        _d3.metric("遠端確認率", f"{_durability_audit.get('critical_remote_confirmed_rate_pct', 0):.1f}%")
        _audit_df = pd.DataFrame(_durability_audit.get('rows', []))
        if not _audit_df.empty:
            st.dataframe(_audit_df[[c for c in ['file','critical','purpose','status','remote_status','bytes'] if c in _audit_df.columns]], use_container_width=True, hide_index=True)
        st.caption("只有本機 payload hash 與成功遠端同步 hash 一致才標示 REMOTE_CONFIRMED；不再把『檔案存在』冒充永久保存。")

if 'run_global_update_now' in locals() and run_global_update_now:
    global_settings = {
        "update_stock_master": g_update_stock_master,
        "update_macro": g_update_macro,
        "update_official_factors": g_update_official,
        "update_watchlist_runtime": g_update_watchlist,
        "update_performance": g_update_perf,
        "repair_schema": g_repair_schema,
        "process_all_performance": g_process_all_perf,
        "max_records": g_max_records,
        "batch_limit": g_batch_limit,
        "stale_minutes": g_stale_minutes,
        "force_source_refresh": g_force_source_refresh,
        "rebuild_feedback_profile": g_rebuild_feedback,
        "invalidate_runtime_caches": g_invalidate_cache,
        "push_github": g_push_github,
        "macro_max_runtime_seconds": g_macro_timeout,
        "official_max_runtime_seconds": g_official_timeout,
        "official_max_requests": g_official_requests,
        "official_quick_mode": g_official_quick,
    }
    progress_box = st.empty()
    progress_table = st.empty()
    def _on_global_progress(row, all_rows):
        progress_box.info(f"{row.get('步驟')}｜{row.get('狀態')}｜{row.get('說明')}｜{row.get('耗時秒', 0)} 秒")
        progress_table.dataframe(pd.DataFrame(all_rows).drop(columns=["明細"], errors="ignore"), use_container_width=True, hide_index=True)
    with st.status("正在更新全模組資料；大盤與官方因子均有硬性逾時保護，不會無限運轉...", expanded=True) as update_status:
        global_result = run_global_update(Path(__file__).resolve().parents[1], global_settings, progress_callback=_on_global_progress)
        if not global_result.get("ok") or not global_result.get("steps"):
            update_status.update(label=global_result.get("message") or "快速更新失敗或沒有執行任何步驟", state="error", expanded=True)
        else:
            update_status.update(label="快速全域更新步驟已執行；請依下方資料鏈檢查確認", state="complete", expanded=False)
    if g_invalidate_cache:
        try:
            st.cache_data.clear()
        except Exception:
            pass
    steps_df = pd.DataFrame(global_result.get("steps", []))
    ok_count = int((steps_df.get("狀態") == "OK").sum()) if not steps_df.empty and "狀態" in steps_df.columns else 0
    fail_count = int((steps_df.get("狀態") != "OK").sum()) if not steps_df.empty and "狀態" in steps_df.columns else 0
    if not global_result.get("ok") or not ok_count:
        st.error(f"快速更新未達成功標準：{ok_count} 個步驟成功、{fail_count} 項需檢查。{global_result.get('message') or ''}")
    elif fail_count:
        st.warning(f"快速更新部分完成：{ok_count} 個步驟成功，{fail_count} 個步驟需檢查；不代表所有資料完整更新。")
    else:
        st.success(f"快速更新流程 {ok_count} 個步驟成功；此模式不包含完整01及07重新推薦。")
    st.dataframe(steps_df.drop(columns=["明細"], errors="ignore"), use_container_width=True, hide_index=True)
    try:
        audit_step = next((x for x in global_result.get("steps", []) if "資料鏈完整性檢查" in str(x.get("步驟", ""))), {})
        audit_detail = audit_step.get("明細", {}) if isinstance(audit_step, dict) else {}
        audit_rows = audit_detail.get("audit_rows", []) if isinstance(audit_detail, dict) else []
        if audit_rows:
            st.subheader("7／8 股神推薦資料鏈實際更新檢查")
            st.dataframe(pd.DataFrame(audit_rows), use_container_width=True, hide_index=True)
    except Exception:
        pass
    with st.expander("全域更新詳細明細", expanded=False):
        st.json(global_result)
    readiness = global_result.get("recommendation_readiness", {}) if isinstance(global_result, dict) else {}
    if readiness:
        st.subheader("股神推薦資料就緒度")
        r1, r2, r3 = st.columns(3)
        r1.metric("就緒度", f"{readiness.get('score', 0)}/{readiness.get('full_score', 100)}")
        r2.metric("狀態", readiness.get("status", ""))
        r3.metric("建議", readiness.get("recommended_action", ""))
        st.dataframe(pd.DataFrame(readiness.get("checks", [])), use_container_width=True, hide_index=True)

if do_repair:
    with st.spinner("正在備份並安全修復..."):
        repair = full_safe_repair(Path(__file__).resolve().parents[1])
    st.success("一鍵安全修復完成。")
    with st.expander("修復明細", expanded=True):
        st.write("備份")
        st.dataframe(pd.DataFrame(repair.get("backup_rows", [])), use_container_width=True)
        st.write("核心檔案")
        st.dataframe(pd.DataFrame(repair.get("core_rows", [])), use_container_width=True)
        st.write("欄位修復")
        st.dataframe(pd.DataFrame(repair.get("schema_rows", [])), use_container_width=True)

if do_compile:
    with st.spinner("正在執行編譯煙霧測試..."):
        comp = run_compile_smoke_test(Path(__file__).resolve().parents[1])
    if comp.get("ok"):
        st.success("編譯煙霧測試通過。")
    else:
        st.error("編譯煙霧測試失敗。")
        st.code(comp.get("stderr", ""))

health = run_health_check(Path(__file__).resolve().parents[1])
summary = health.get("summary", {})
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("整體狀態", summary.get("整體狀態", ""))
c2.metric("正常", summary.get("正常", 0))
c3.metric("注意", summary.get("注意", 0))
c4.metric("異常", summary.get("異常", 0))
c5.metric("檢查時間", summary.get("檢查時間", ""))

rows = pd.DataFrame(health.get("rows", []))
if not rows.empty:
    status_filter = st.multiselect("狀態篩選", sorted(rows["狀態"].dropna().unique().tolist()), default=sorted(rows["狀態"].dropna().unique().tolist()))
    group_filter = st.multiselect("群組篩選", sorted(rows["群組"].dropna().unique().tolist()), default=sorted(rows["群組"].dropna().unique().tolist()))
    view = rows[rows["狀態"].isin(status_filter) & rows["群組"].isin(group_filter)].copy()
    st.dataframe(view, use_container_width=True, hide_index=True)
else:
    st.info("尚無健康檢查資料。")

st.divider()
st.subheader("V171 全模組資料填入 / 更新方式 / 永久設定檢查")
all_status = check_all_module_data_status(Path(__file__).resolve().parents[1])
asum = all_status.get("summary", {})
a1, a2, a3, a4 = st.columns(4)
a1.metric("資料檔案", asum.get("資料檔案數", 0))
a2.metric("正常", asum.get("正常", 0))
a3.metric("注意", asum.get("注意", 0))
a4.metric("異常", asum.get("異常", 0))

file_status_df = pd.DataFrame(all_status.get("file_rows", []))
module_plan_df = pd.DataFrame(all_status.get("module_rows", []))
setting_status_df = pd.DataFrame(all_status.get("setting_rows", []))

with st.expander("一、哪些資料沒有填入 / 為什麼 / 怎麼更新", expanded=True):
    st.dataframe(file_status_df, use_container_width=True, hide_index=True)

with st.expander("二、每個模組哪些資訊會由全域更新、哪些仍需手動", expanded=True):
    st.dataframe(module_plan_df, use_container_width=True, hide_index=True)

with st.expander("三、每個模組參數永久保存檢查", expanded=True):
    st.dataframe(setting_status_df, use_container_width=True, hide_index=True)

with st.expander("V191 無人值守排程架構說明", expanded=False):
    st.markdown("""
- 正式模式採「Windows Task Scheduler 每10分鐘 workflow_dispatch」作主要喚醒；GitHub `schedule` 每10分鐘錯峰備援（02/12/22/32/42/52分）。中央 due-check 仍具同交易日漏點補跑。
- 所有更新結果與成功/失敗訊息寫入 `godpick_auto_scheduler_status.json` / `godpick_auto_scheduler_history.json`，並同步 `runtime-data`。
- 舊 `.github/workflows/update_official_factors_v112.yml` 已改為 **只保留手動 emergency dispatch**，避免和中央排程重複抓官方因子。
- 自動股神推薦不是固定時間硬跑：只有股票主檔、大盤、官方因子、SuperAI 市場情境等前置工作於同日成功後才會執行。
- 清除快取、刪除紀錄、恢復預設、編譯/修復等維護性或破壞性動作不會被自動排程。
""")
    if callable(load_auto_scheduler_settings):
        st.code(json.dumps(load_auto_scheduler_settings(), ensure_ascii=False, indent=2), language="json")
