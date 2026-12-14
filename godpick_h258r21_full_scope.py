"""R21 fixed 14-job manual scope. No scheduler configuration authority dependency."""
from __future__ import annotations
import copy


def full_plan():
    from godpick_auto_scheduler import DEFAULT_EXECUTION_ORDER, JOB_LABELS
    plan=list(DEFAULT_EXECUTION_ORDER)
    if len(plan)!=14 or len(set(plan))!=14 or set(plan)!=set(JOB_LABELS) or plan[-1]!='godpick_recommendation':
        raise ValueError('R21 fixed full scope invalid')
    return plan


def full_config():
    from godpick_auto_scheduler import DEFAULT_SETTINGS
    cfg=copy.deepcopy(DEFAULT_SETTINGS)
    cfg['execution_order']=full_plan()
    return cfg


def manual_options(job, options):
    out=copy.deepcopy(options or {})
    out['h258r21_full_scope']=True
    overrides={
        'official_factors':{'official_options':{'enabled':True,'market_filter':'全部','limit':0,'include_institutional':True,'include_revenue':True,'include_valuation':True}},
        'super_ai_context':{'fetch_etf':True},
        'record_latest_price':{'only_active':False},
        'record_performance':{'process_all':True,'stale_minutes':0},
        'recommend_list_performance':{'process_all':True,'archive_max_rows':5000,'official_gap_preflight':True,'h258r17_full_scan':True,'h258r22_reprobe':True,'adjusted_max_symbols':768,'adjusted_query_seconds':360},
        'recommend_list_n_day':{'h258r22_reprobe':True,'archive_max_rows':5000,'official_gap_preflight':True},
        'recommend_list_hits':{'h258r22_reprobe':True,'archive_max_rows':5000,'official_gap_preflight':True},
        't1_truth':{'max_records':5000},
        'durability_retry':{'max_sync_per_run':12,'time_budget_seconds':90},
    }
    out.update(overrides.get(job,{}))
    return out


def auxiliary_settings(settings, *, refresh):
    # The fixed plan already invokes the shared core handlers; H83 must not
    # invoke them again. It still audits/repairs and evaluates formal readiness.
    cfg=copy.deepcopy(settings)
    cfg['refresh']={k:False for k in cfg['refresh']}
    cfg['auto_refresh_news']=bool(refresh)
    cfg['auto_refresh_h82_learning']=bool(refresh)
    return cfg


AUX_KEYS = ('h83_news', 'h82_adaptive_learning', 'h89_selection_execution')


def refresh_auxiliary(rows, *, selected=None):
    """Independent stages, same verified snapshot and original strict save gates."""
    from godpick_h258r9_execution import stage
    import time
    keys = tuple(AUX_KEYS if selected is None else selected)
    if not keys or not set(keys).issubset(AUX_KEYS):
        raise ValueError('invalid auxiliary selection')
    results, details = {}, {}
    for key in AUX_KEYS:
        if key not in keys:
            continue
        started = time.perf_counter()
        stage('R21 '+key)
        detail = {}
        try:
            if key == 'h83_news':
                from godpick_h83_autofresh import refresh_news_cache
                news = refresh_news_cache(force=True, strict_remote=True)
                results[key] = bool(news.get('ok'))
                detail = {'message': news.get('message', ''), 'source_errors': news.get('source_errors', []), 'persistence': news.get('persistence', {})}
            elif not rows:
                results[key] = False
                detail = {'reason': '權威未核實或無紀錄；未執行學習'}
            else:
                import importlib
                from godpick_persistence_service import save_named_json_permanent
                module = 'godpick_h82_adaptive_learning' if key == 'h82_adaptive_learning' else 'godpick_h89_selection_execution_core'
                svc = importlib.import_module(module)
                state = svc.build_learning_state(rows, source_signature=svc.records_source_signature()) if key == 'h82_adaptive_learning' else svc.build_learning_state(rows)
                if not isinstance(state, dict) or not state:
                    raise ValueError('empty learning state')
                doc = getattr(svc, 'STATE_FIRESTORE_DOC', None) or getattr(svc, 'STATE_DOC', None)
                report = save_named_json_permanent(svc.STATE_FILE, state, firestore_doc=doc, require_remote=True)
                results[key] = bool(report.local_ok and report.github_ok and report.permanent_ok)
                detail = {'model': {k:state[k] for k in ('available','frozen','freeze_reasons','reason','clean_samples','data_quality','excluded_suspicious_proxy','excluded_stale_reference') if k in state},
                          'persistence': {k:getattr(report,k,None) for k in ('local_ok','github_ok','permanent_ok','payload_hash')},
                          'file':svc.STATE_FILE}
        except Exception as exc:
            results[key] = False
            detail = {'error_type':type(exc).__name__}
        details[key] = {**detail, 'duration_seconds':round(time.perf_counter()-started,3)}
    return {'ok':all(results.values()), 'results':results, 'details':details}
