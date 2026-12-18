"""Local release consistency check for the fixed manual pipeline.
No network, secrets, data access, writes or scheduler reads.
"""
from pathlib import Path
import hashlib
import inspect
import json

VERSION='V191-H258-R30'
ROOT=Path(__file__).resolve().parent
# Include the full launch chain, not data or user settings. Other release files
# can be checked separately using the existing complete manifest verifier.
REQUIRED=frozenset({
    'godpick_h258r23_deploy_guard.py', 'godpick_h249_queue.py',
    'godpick_h259_r8_completion.py','godpick_h248_retry_policy.py','godpick_h166_operational_readiness.py',
    'godpick_h168_worker_live.py','stock_master_service.py','pages/9_股票主檔更新.py','godpick_h258r9_execution.py',
    'godpick_h258r13_direct.py','godpick_h250r5_manual.py',
    'godpick_h250r6_monitor.py','godpick_h258r21_full_scope.py',
    'godpick_auto_update_tasks.py','godpick_auto_scheduler.py',
    'godpick_global_update_service.py','godpick_performance_feedback.py','godpick_learning_system.py',
    'pages/17_系統健康檢查.py','tools/restore_runtime_data_v191.py',
    '.github/workflows/godpick_manual_force_v191.yml',
    'godpick_h250r7_tracking.py','godpick_h250r10_recovery.py',
    'tools/h258r22_publish_archive.py','tools/h258r24_prefetch.py',
    'godpick_h258r24_activity.py','godpick_h258_calendar.py',
    'godpick_h258r8_credentials.py','godpick_h162_github_auth_diagnostic.py',
    'runtime_branch_bootstrap.py','godpick_headless_page_loader.py',
    '.github/workflows/godpick_auto_scheduler_v191.yml',
    'pages/8_股神推薦紀錄.py','pages/7_股神推薦.py',
    'godpick_h258r26_quote_truth.py','godpick_h258r27_evidence.py','godpick_h258r28_actions.py','godpick_h138_unattended_bridge.py',
    'godpick_h97_audit_authority_guard.py','godpick_h134_decision_vault.py','godpick_h135_signal_governance.py','godpick_h138_daily_brief.py',
    'tools/h137_ops_audit.py','tools/h258r29_prepare.py',
    'godpick_h258r30_reconcile.py','godpick_h258r30_quote.py',
    'tools/h195_daily_command.py','.github/workflows/h195_daily_command.yml',
    'godpick_h258r34_retry.py','godpick_h213_quality_gate.py','tools/h250r10_gap_repair.py','pages/10_推薦清單.py','godpick_h258r31_page10.py','godpick_persistence_service.py','godpick_h258r32_archive.py','godpick_h259_period.py','godpick_h259_evidence_audit.py',
    'godpick_h117_official_market_closure.py','godpick_h190_market_archive.py',
    'godpick_h191_opportunity_engine.py','godpick_h194_performance.py',
    'tools/h117_official_eod_cli.py','tools/h259_r4_research_eod.py','tools/h136_nightly_sync.py',
    'godpick_h243_taifex_web.py','godpick_h259r14_closed_loop.py','godpick_super_ai_market_context.py','godpick_h158_taifex_openapi.py',
    'godpick_h105_future_blackhorse_engine.py','godpick_h110_evidence_integrity.py',
    'godpick_h126_authority_report.py','godpick_h94_research_selection_intelligence.py','godpick_h260_frame_contract.py','godpick_h260_r5_completion.py',
    'godpick_h241_github_records.py','godpick_h260_r9_quote_receipt.py',
})

def check_release(root=ROOT, *, enqueue=None):
    root=Path(root).resolve()
    try:
        manifest=json.loads((root/'h250_release_manifest.json').read_text('utf-8'))
        files=manifest['files']
        if manifest.get('release')!=VERSION or not isinstance(files,dict):
            return ['h250_release_manifest.json']
    except (OSError,ValueError,TypeError,KeyError):
        return ['h250_release_manifest.json']
    errors=[]
    for name in sorted(REQUIRED):
        p=root/name
        try:
            if p.is_symlink() or not p.resolve().is_relative_to(root):raise ValueError()
            raw=p.read_bytes();expected=files[name]['sha256']
            if not any(hashlib.sha256(v).hexdigest()==expected for v in (raw,raw.replace(b'\r\n',b'\n'))):raise ValueError()
        except (OSError,ValueError,TypeError,KeyError):errors.append(name)
    if enqueue is not None:
        try:
            # Catch a stale imported module even when on-disk files are correct.
            inspect.signature(enqueue).bind(None,'force_enabled_jobs',route='direct_r13',full_scope=True,coalesce_pending=True,active_pending=())
        except (TypeError,ValueError):
            errors.append('godpick_h249_queue.py（執行中模組介面；須 Reboot APP）')
    return errors

if __name__=='__main__':
    import sys
    errors=check_release()
    print(VERSION+' manual release '+('PASS' if not errors else 'MISMATCH: '+', '.join(errors)))
    sys.exit(bool(errors))
