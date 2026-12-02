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


def refresh_auxiliary(rows):
    """Use one verified authority snapshot; each independent auxiliary returns
    separately. Synchronous saves prevent a runner exit losing a queued write.
    Existing H82/H89 sample criteria are unchanged.
    """
    from godpick_h258r9_execution import stage
    results={}
    stage('R21 h83_news')
    try:
        from godpick_h83_autofresh import refresh_news_cache
        news=refresh_news_cache(force=True,strict_remote=True)
        results['h83_news']=bool(news.get('ok'))
    except Exception:
        results['h83_news']=False
    if not rows:
        results.update(h82_adaptive_learning=False,h89_selection_execution=False)
        return {'ok':False,'results':results}
    from godpick_persistence_service import save_named_json_permanent
    for key,module in (('h82_adaptive_learning','godpick_h82_adaptive_learning'),('h89_selection_execution','godpick_h89_selection_execution_core')):
        stage('R21 '+key)
        try:
            import importlib
            svc=importlib.import_module(module)
            if key=='h82_adaptive_learning':
                state=svc.build_learning_state(rows,source_signature=svc.records_source_signature())
            else:
                state=svc.build_learning_state(rows)
            if not isinstance(state,dict) or not state:raise ValueError('empty learning state')
            doc=getattr(svc,'STATE_FIRESTORE_DOC',None) or getattr(svc,'STATE_DOC',None)
            report=save_named_json_permanent(svc.STATE_FILE,state,firestore_doc=doc,require_remote=True)
            results[key]=bool(report.local_ok and report.github_ok and report.permanent_ok)
        except Exception:
            results[key]=False
    return {'ok':all(results.values()),'results':results}
