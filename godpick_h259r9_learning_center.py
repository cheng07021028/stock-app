"""Page08 isolated diagnostics; no scheduler completion or recommendation authority."""
from __future__ import annotations
import json
import math
from numbers import Integral, Real
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

VERSION = 'H259-R30'
LABELS = {
    'authority': '01｜核實 GitHub 權威推薦紀錄',
    'feedback': '02｜重建 AI 績效回饋',
    'learning': '03｜重建每日 AI 學習狀態',
    'h83_news': '04｜更新 H83 新聞資料',
    'h82_adaptive_learning': '05｜重建 H82 自適應學習',
    'h89_selection_execution': '06｜重建 H89 交易執行學習',
    'verify': '07｜核實 GitHub 永久保存',
    'sample_audit': '08｜深入檢查樣本為何是0（不寫模型）',
    'current_audit': '09｜即時到期與官方證據核對（唯讀）',
    'archive_refresh': '10｜更新官方交易日曆及雙市場行情（本機）',
    'remote_sync': '12｜核對遠端行情＋H206／必要時派送公共更新',
    'remote_check': '13｜唯讀核對遠端行情與 H206（不派工）',
    'closed_loop': '11｜一鍵官方核實＋三項績效回補＋AI學習（依現行統計週期）',
    'full': '一鍵執行 AI 績效回饋＋每日學習重建（完整範圍）',
}
REMOTE_FILES = ('godpick_learning_state.json', 'godpick_h83_news_cache.json',
                'godpick_adaptive_learning_state.json', 'godpick_h89_selection_execution_state.json')


def verify_saved_models():
    """Read-only comparison of local data, remote data and remote state hash.
    A local-only feedback cache has no remote requirement in the central task.
    This is an additional check, not proof that today's schedule ran.
    """
    from godpick_persistence_service import read_local_json, read_github_json, _json_hash, _state_file_for
    results = {}
    for path in REMOTE_FILES:
        try:
            local, _, _ = read_local_json(path, None)
            remote, _ = read_github_json(path, None)
            state, _ = read_github_json(_state_file_for(path), None)
            valid = bool(isinstance(remote, dict) and remote and isinstance(state, dict)
                         and state.get('payload_hash') == _json_hash(remote))
            same = bool(valid and isinstance(local, dict) and _json_hash(local) == _json_hash(remote))
            results[path] = {'remote_hash_verified':valid, 'local_matches_remote':same,
                             'remote_updated_at':str(state.get('updated_at','')) if isinstance(state,dict) else '',
                             'status':'VERIFIED' if same else 'PENDING'}
        except Exception as exc:
            results[path] = {'status':'PENDING','error_type':type(exc).__name__}
    return {'ok':True, 'warning':not all(r['status']=='VERIFIED' for r in results.values()),
            'message':'GitHub 資料與狀態 Hash 回讀（不寫入、不代表本日排程成功）', 'details':results}


def execute(action, *, maintenance_confirmed=False):
    if action not in LABELS:
        raise ValueError('unknown action')
    started = time.perf_counter()
    def finish(result):
        return {**result,'action':action,'version':VERSION,'source':'PAGE08_MANUAL',
                'finished_at':datetime.now(ZoneInfo('Asia/Taipei')).isoformat(timespec='seconds'),
                'duration_seconds':round(time.perf_counter()-started,3)}
    if action == 'verify':
        try:
            return finish(verify_saved_models())
        except Exception as exc:
            return finish({'ok':False,'message':'回讀失敗','details':{'error_type':type(exc).__name__}})
    if action == 'remote_check':
        from godpick_auto_update_tasks import BASE_DIR
        from godpick_h259r30_remote_sync import synchronize
        result=synchronize(BASE_DIR,submit=False)
        return finish({'ok':True,'warning':result['status']!='READY','message':'R30 遠端唯讀核對：'+result['status'],'details':{'r30_remote_sync':result}})
    if not maintenance_confirmed:
        return finish({'ok':False,'blocked':True,'message':'請先確認雲端及其他模組更新已暫停。'})
    from godpick_auto_scheduler import _acquire_lock, _touch_lock, _release_lock
    acquired, reason = _acquire_lock()
    if not acquired:
        return finish({'ok':False,'blocked':True,'message':reason})
    try:
        _touch_lock('feedback_learning')
        from godpick_auto_update_tasks import _ensure_records_authority_safe, task_feedback_learning, BASE_DIR
        if action == 'remote_sync':
            from godpick_h259r30_remote_sync import synchronize
            result=synchronize(BASE_DIR,submit=True)
            return finish({'ok':True,'warning':result['status']!='READY','message':'R30 遠端公共行情同步：'+result['status']+'；派送受理不等於完成','details':{'r30_remote_sync':result}})
        if action == 'archive_refresh':
            # Public market data only. No recommendation authority reads or model writes.
            from godpick_h258_calendar import latest_quote_status, refresh
            from godpick_h190_market_archive import TZ
            before=latest_quote_status(BASE_DIR/'data/h190',datetime.now(TZ))
            result=refresh(BASE_DIR,timeout=10,parallel_markets=True)
            ready=result.get('paired_ready') is True and not result.get('errors')
            return finish({'ok':True,'warning':not ready,
                'message':'官方日曆與上市櫃封存'+('本機已核實' if ready else '尚待核實')+'；不寫模型、不補推薦績效、不宣稱遠端已保存。',
                'details':{'archive_refresh':{'before':before,'after':result,'scope':'LOCAL_PUBLIC_ARCHIVE_ONLY','remote_persistence':'NOT_ATTEMPTED'}}})
        if action == 'closed_loop':
            from godpick_h259r14_closed_loop import run_local
            return finish(run_local(BASE_DIR))
        if action == 'full':
            # Exact central full-scope adapter; never forge Page17 completion keys.
            return finish(task_feedback_learning({'h258r21_full_scope':True}))
        if action == 'h83_news':
            from godpick_h258r21_full_scope import refresh_auxiliary
            aux = refresh_auxiliary([], selected=(action,))
            return finish({'ok':aux['ok'],'message':'H83 新聞更新及永久保存','details':aux})
        rows, messages, restored = _ensure_records_authority_safe()
        # Explicitly reject the headless smoke fallback for interactive writes.
        from godpick_persistence_service import records_authority_verification_h240
        proof = records_authority_verification_h240()
        authority = {'authority_count':len(rows) if proof.get('status')=='VERIFIED' else None,
                     'authority_status':proof.get('status','UNPROVEN'), 'restored':restored,
                     'authority_messages':messages[-20:]}
        if not rows or proof.get('status')!='VERIFIED':
            return finish({'ok':False,'blocked':True,'message':'權威未核實或無紀錄；未執行模型寫入','details':authority})
        if action == 'current_audit':
            from godpick_h259r12_research_audit import current_audit, market_review
            current = current_audit(rows, BASE_DIR)
            market = market_review(BASE_DIR, latest=current.get('calendar',{}).get('latest') if current.get('status')=='AUDITED' else None)
            from godpick_h260_r19_evidence import raw_evidence_resolved
            return finish({'ok':True,'warning':not raw_evidence_resolved(current,current.get('calendar',{}).get('latest')) or market.get('status')!='SEALED_RESEARCH_ONLY',
                'message':'R12 本機官方封存即時核對；不重新抓行情、不寫模型、不補績效。權威核實仍依原流程。行情缺口請至10模組回補。',
                'details':{**authority,'current_audit':current,'market_review':market}})
        if action == 'sample_audit':
            from godpick_learning_system import build_experience_profile
            profile = build_experience_profile(rows)
            from godpick_h259r11_evidence_audit import audit
            evidence_audit = audit(rows)
            return finish({'ok':True,'warning':not bool(profile.get('eligible_samples')),
                'message':'樣本鑑識完成（不重建、不寫模型；GitHub權威可能已依原流程修復本機）',
                'details':{**authority, 'evidence_audit':evidence_audit, 'learning':{'learning_summary':{'可驗證樣本':profile.get('eligible_samples'), '樣本診斷':profile.get('sample_diagnostics',{}),'研究樣本分流':profile.get('research_profile',{})}}}})
        if action == 'authority':
            return finish({'ok':True,'message':'GitHub 推薦權威已核實','details':authority})
        if action in ('feedback','learning'):
            from godpick_global_update_service import step_feedback_profile, step_learning_profile
            fn = step_feedback_profile if action=='feedback' else step_learning_profile
            result = fn(BASE_DIR, records=rows)
            return finish({'ok':result.get('ok') is True,'warning':bool(result.get('warning')),
                           'message':result.get('message',''),'details':{**authority,action:result}})
        from godpick_h258r21_full_scope import refresh_auxiliary
        aux = refresh_auxiliary(rows, selected=(action,))
        return finish({'ok':aux['ok'],'message':LABELS[action]+'｜重建及保存','details':{**authority,'r21_auxiliary':aux}})
    except Exception as exc:
        return finish({'ok':False,'message':'執行例外；未宣稱成功','details':{'error_type':type(exc).__name__}})
    finally:
        _release_lock()


def status(result):
    if result.get('blocked'): return 'BLOCKED'
    if result.get('ok') is not True: return 'FAILED'
    return 'WARNING' if result.get('warning') else 'SUCCESS'


def public_report(value):
    # Diagnostic export is not a record or secret dump. Mask common credential
    # formats and cap text; don't include arbitrary exception payloads in new code.
    if isinstance(value, dict):
        return {str(k):public_report(v) for k,v in value.items() if not re.search(r'token|authorization|password|secret|api_key',str(k),re.I)}
    if isinstance(value, (list,tuple)): return [public_report(v) for v in value]
    if isinstance(value, str):
        value=re.sub(r'(?i)(bearer\s+)[^\s,;]+',r'\1[REDACTED]',value)
        value=re.sub(r'(?i)(github_pat_[a-z0-9_]+|gh[pousr]_[a-z0-9]+)', '[REDACTED]',value)
        value=re.sub(r'(?i)((?:token|password|api[_-]?key|secret)\s*[=:]\s*)[^\s,;&]+',r'\1[REDACTED]',value)
        return value[:1800]
    return value



def _display_text(value):
    """Only used on display copies. Keep nested diagnostics in original JSON."""
    if isinstance(value, str):
        return value
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(value, ensure_ascii=False, default=str)
    return str(value)


def _freeze_reason_text(value):
    if isinstance(value, (list, tuple)):
        return '；'.join(_display_text(item) for item in value) or '—'
    return _display_text(value) if value is not None and value != '' else '—'


def _diagnostic_frame(rows):
    """Arrow-safe homogeneous display columns; numeric zero is never missing.

    Preserve nullable numbers/booleans if homogeneous; serialize heterogeneous
    or nested data as text. No change to execution receipts or session state.
    """
    import pandas as pd
    import numpy as np
    def missing(v):
        if v is None or v is pd.NA or v is pd.NaT:
            return True
        if isinstance(v, (float, np.floating)):
            return math.isnan(v)
        return False
    columns = dict.fromkeys(key for row in rows for key in row)
    out = {}
    for key in columns:
        values = [row.get(key) for row in rows]
        present = [v for v in values if not missing(v)]
        is_bool = lambda v: isinstance(v, (bool, np.bool_))
        is_int = lambda v: isinstance(v, Integral) and not is_bool(v)
        is_real = lambda v: isinstance(v, Real) and not is_bool(v)
        if present and all(is_bool(v) for v in present):
            dtype = 'boolean'; convert = bool
        elif present and all(is_int(v) and -(2**63) <= int(v) < 2**63 for v in present):
            dtype = 'Int64'; convert = int
        elif present and all(is_real(v) and (not is_int(v) or abs(int(v)) <= 2**53) for v in present) and all(math.isfinite(float(v)) for v in present):
            dtype = 'Float64'; convert = float
        else:
            dtype = 'string[python]'; convert = _display_text
        out[key] = pd.Series([pd.NA if missing(v) else convert(v) for v in values], dtype=dtype)
    return pd.DataFrame(out)


def _diagnostic_table(st, rows):
    """Keep Page08 usable even if a future Arrow version rejects a table."""
    frame = _diagnostic_frame(rows)
    try:
        st.table(frame)
    except Exception as exc:
        # Do not conceal business errors or arbitrary Streamlit exceptions.
        if not (type(exc).__module__.startswith('pyarrow.') and type(exc).__name__.startswith('Arrow')):
            raise
        st.warning('診斷表格序列化失敗；改用文字明細顯示。原始執行回執及 JSON 下載仍保留。')
        st.json([{str(k): None if v is None else _display_text(v) for k, v in row.items()} for row in rows])


def render(st):
    with st.expander('H259-R30｜AI 績效回饋與每日學習獨立執行中心', expanded=True):
        st.caption('08 模組專用｜共用中央執行核心；不修改 17 排程紀錄，不觸發 07 推薦。完整範圍對應 R21 五項工作，例行排程仍依原設定。')
        st.warning('寫入前須確認 GitHub Actions 及其他模組更新已結束，並暫停會重疊的排程。此頁只有本機排程鎖，不能跨雲端互斥。回讀核實不需暫停。')
        confirmed = st.checkbox('我已確認無其他更新執行中，且暫停重疊的雲端排程', key='h259r9_maintenance')
        results = st.session_state.get('h259r9_results', {})
        columns = st.columns(2)
        action = None
        for i,key in enumerate(k for k in LABELS if k!='full'):
            if columns[i%2].button(LABELS[key], key='h259r9_'+key, use_container_width=True, disabled=key not in ('verify','remote_check') and not confirmed):
                action = key
        if st.button(LABELS['full'], key='h259r9_full', type='primary', use_container_width=True, disabled=not confirmed):
            action = 'full'
        if action:
            with st.spinner('執行 '+LABELS[action]+'，正在核實實際回執…'):
                result = public_report(execute(action, maintenance_confirmed=confirmed))
            results = {**results, action:result}
            st.session_state['h259r9_results'] = results
            st.session_state['h259r9_last'] = action
        last = results.get(st.session_state.get('h259r9_last',''),{})
        if not last:
            st.info('尚未執行本頁診斷；先核實權威紀錄，再分項重建。')
            return
        verdict=status(last)
        getattr(st, {'SUCCESS':'success','WARNING':'warning','BLOCKED':'warning','FAILED':'error'}[verdict])(verdict+'｜'+str(last.get('message','')))
        details=last.get('details') or {}
        f=details.get('feedback') or {}; l=details.get('learning') or {}
        aux=details.get('r21_auxiliary') or (details if 'results' in details else {})
        cols=st.columns(4)
        for col,label,value in zip(cols,('權威紀錄','交易／歷史可信回饋','交易／歷史經驗','學習 GitHub 保存'),(details.get('authority_count'),(f.get('profile_summary') or {}).get('可信樣本'),(l.get('learning_summary') or {}).get('可驗證樣本'),l.get('persistence_status'))):
            col.metric(label,'—' if value is None else value)
        names = {'total_records':'輸入總筆數','invalid_rows':'無效紀錄','excluded_stale_reference':'舊參考價異常隔離','excluded_no_return':'沒有合格報酬','excluded_no_outcome':'沒有可驗證結果','excluded_ineligible':'不符合納入條件','excluded_nonpositive_weight':'權重不大於零','trusted_records':'可信回饋樣本','eligible_samples':'可驗證經驗樣本'}
        def sample_table(title, values):
            st.markdown('**'+title+'**')
            _diagnostic_table(st, [{'判定原因':label,'筆數':values[k]} for k,label in names.items() if k in values])
        if f: sample_table('績效回饋樣本（含獨立研究樣本）', (f.get('profile_summary') or {}).get('資料品質',{}))
        if l: sample_table('每日 AI 學習樣本', (l.get('learning_summary') or {}).get('樣本診斷',{}))
        ls = l.get('learning_summary') or {}
        diag = ls.get('樣本診斷') or {}; research = ls.get('研究樣本分流') or {}
        if l and (details.get('h259r29_learning_tracks') or ls.get('R29研究成熟度') or research.get('version') == 'H259-R10'):
            from godpick_h259_r8_completion import research_tracks
            tracks = details.get('h259r29_learning_tracks') or research_tracks({'sample_diagnostics':diag,'research_profile':research,'eligible_samples':ls.get('可驗證樣本')})
            st.markdown('**R29｜執行成果與模型成熟度（獨立口徑）**')
            st.caption('研究完成不等於正式交易模型訓練完成；H103 回放不是券商成交。單項重建保留自己的樣本提示，完整執行才核實所有保存及前置條件。')
            _diagnostic_table(st,[{'項目':'本次任務','狀態':tracks.get('task_status',verdict),'樣本':None},
                                  {'項目':'官方原價研究','狀態':tracks.get('status'),'樣本':None},
                                  *[{'項目':'T+'+n+' 原價研究','狀態':'獨立週期','樣本':v} for n,v in (tracks.get('official_raw_by_horizon') or {}).items()],
                                  {'項目':'H103 模擬研究','狀態':'研究專用','樣本':tracks.get('h103_simulation_samples')},
                                  {'項目':'影子模型','狀態':tracks.get('shadow_state'),'樣本':(tracks.get('shadow_progress') or {}).get('valid_samples')},
                                  {'項目':'正式／歷史經驗模型','狀態':tracks.get('formal_readiness'),'樣本':tracks.get('formal_experience_samples')},
                                  {'項目':'GitHub 保存','狀態':l.get('persistence_status','未在此步驟核實'),'樣本':None}])
            if tracks.get('issues'): st.warning('R29 研究回執待核：'+'、'.join(tracks['issues']))
            if tracks.get('formal_readiness')=='WAIT_FORMAL_SAMPLES': st.info('正式／歷史經驗仍為 0；保留所有既有交易資格、權重及模型訓練門檻。')

        if diag.get('reason_counts'):
            reasons = {'DUPLICATE_RECORD_ID':'重複紀錄ID','PROJECTION_EXCLUDED':'推薦快照非歷史權威','WEIGHT_EXCLUDED':'明確禁止權重校正','NOT_EXECUTABLE':'未成交／不可執行','H103_SIMULATION_ONLY':'H103僅模擬','FILL_RECEIPT_MISSING':'缺成交回報識別碼或成交驗證','EXECUTION_HORIZON_PENDING':'成交後週期未成熟或缺值','EXECUTION_PROXY':'成交績效來源為代理','LEGACY_PROXY':'歷史代理績效隔離','LEGACY_HORIZON_PENDING':'歷史日期或績效未成熟','USER_RECORDED_REALIZED':'使用者登錄已實現報酬','RECEIPT_EXECUTION':'具成交回報的週期報酬','LEGACY_COMPATIBLE':'歷史相容樣本（非官方成交證明）'}
            st.markdown('**樣本納入／排除的實際原因**')
            _diagnostic_table(st, [{'原因':reasons.get(k,k),'筆數':v} for k,v in diag['reason_counts'].items()])
        if research:
            st.markdown('**獨立研究樣本｜不進入正式交易權重**')
            st.caption(f"權威來源期間：{research.get('first_record_day') or '未知'} ～ {research.get('last_record_day') or '未知'}；各週期獨立，不可相加。原價證據為保存回執驗證，非重新查核完整行情；H103為保存回放，非券商成交。")
            _diagnostic_table(st, [{'樣本口徑':f'官方原價 {n} 日','樣本數':v.get('samples'),'平均原價報酬%':v.get('mean_pct'),'正報酬率%':v.get('positive_rate_pct'),'衝突組數':v.get('conflicts'),'無保存證據':(v.get('proof_row_status') or {}).get('NO_SAVED_PROOF',0),'證據待核／無效':(v.get('proof_row_status') or {}).get('PROOF_PENDING_OR_INVALID',0),'身分待核':(v.get('proof_row_status') or {}).get('IDENTITY_PENDING',0)} for n,v in (research.get('official_raw_by_horizon') or {}).items()])
            st.write({'H103 已保存非歧義回放':(research.get('stored_h103_t1') or {}).get('samples',0),'研究排除原因':research.get('exclusions',{})})
        study = research.get('independent_day_study') or {}
        if study:
            st.markdown('**R12｜獨立研究日窗（描述統計，非正式交易學習）**')
            st.caption('按行情基準交易日分組；H103按模擬目標日分組。日均值等權，重複股票日不重計；不同週期不可相加。未做樣本外驗證，不調整權重。')
            studies = [(f'T+{n} 官方原價',v) for n,v in (study.get('official_raw_by_horizon') or {}).items()] + [('H103 回放',study.get('stored_h103_t1') or {})]
            _diagnostic_table(st,[{'研究口徑':name,'樣本數':v.get('samples'),'有效日期數':v.get('distinct_anchor_days'),'等權日均報酬%':v.get('equal_day_mean_pct'),'正報酬日比例%':v.get('positive_day_pct'),'最大單日樣本占比%':v.get('max_day_share_pct')} for name,v in studies])
        shadow=research.get('shadow_baseline') or {}
        if shadow:
            st.markdown('**R15｜獨立選股影子基準模型（不調整正式權重）**')
            st.caption(shadow.get('notice',''))
            st.write({k:v for k,v in shadow.items() if k!='daily'})
            if shadow.get('daily'):_diagnostic_table(st,shadow['daily'])
        if details.get('r14_steps'):
            st.markdown('**R14｜一鍵閉環逐項回執**')
            st.caption('使用10既有歷史權威引擎；不修改17時段紀錄、不啟動07；H206由GitHub工作流程更新。')
            _diagnostic_table(st,details['r14_steps'])
        if details.get('h259r14_dependencies'):
            dep=details['h259r14_dependencies']
            st.write({'R14依賴狀態':dep.get('status'),'統計範圍':dep.get('scope'),'原價證據核實':dep.get('raw_ready'),'H206同日核實':dep.get('market_ready'),'待核原因':dep.get('issues')})
        remote_sync=details.get('r30_remote_sync')
        if remote_sync:
            st.markdown('**R30｜GitHub 遠端公共行情核對與派送回執**')
            st.caption('只在遠端雙市場原始封存核實且 H206 通過原門檻時匯入；派送成功不是研究成功。未修改模型或推薦權重。')
            st.json(remote_sync)
        if details.get('h259r7_readiness'):
            st.write({'本次警示類型':details['h259r7_readiness'].get('warning_kind')})
        refresh_result=details.get('archive_refresh') or {}
        if refresh_result:
            st.markdown('**R13｜官方封存更新回執（本機）**')
            before=refresh_result.get('before') or {}; after=refresh_result.get('after') or {}
            st.write({'更新前交易日':before.get('latest'),'更新後交易日':after.get('latest'),'截止日':after.get('cutoff'),'日曆判定':after.get('reason'),'更新狀態':after.get('refresh'),'官方請求次數':after.get('requests'),'雙市場核實':after.get('paired_ready'),'來源錯誤':after.get('errors')})
            _diagnostic_table(st,[{'市場':k,'狀態':v.get('status'),'行情筆數':v.get('rows'),'錯誤':v.get('error_type')} for k,v in (after.get('markets') or {}).items()])
            st.caption('本機封存更新非 GitHub 永久保存；如需跨重啟保存請執行 H190 GitHub Actions，並確認發布成功。接續執行 09 與 10 模組正式 N 日績效。COOLDOWN 表示 20 分鐘內已嘗試，非新請求成功。')
        current = details.get('current_audit') or {}
        if current:
            st.markdown('**R12｜目前到期及證據核對**')
            st.write({'核對狀態':current.get('status'),'日曆':current.get('calendar'),'已到期無完整價格週期':current.get('due_missing_periods'),'歷史無價格已核實（不可計算）':current.get('due_reviewed_no_price_periods'),'真正待補週期':current.get('unresolved_due_periods'),'尚未到期週期':current.get('not_due_periods'),'其他待核週期':current.get('unknown_periods')})
            if current.get('counts'):
                st.caption('VERIFIED＝當前封存已核；NOT_DUE＝未到期；QUOTE_PENDING＝缺原始行情；PROOF_PENDING＝已到期待補證；BASE_PENDING＝缺基準價；其他狀態須先核實身分／日曆。週期筆數非獨立股票數。')
                _diagnostic_table(st,[{'週期':n,'狀態':k,'筆數':v} for n,c in current['counts'].items() for k,v in c.items()])
                with st.expander('最新逐筆基準日與到期日',expanded=False):
                    _diagnostic_table(st,current.get('rows',[]))
            else: st.warning('官方交易日曆／行情封存尚未核實；不判定未到期或缺失。請先執行本中心 10 官方封存更新，或至 10 模組回補。')
            st.markdown('**H206／H251 封存研究對帳（非正式漏選）**')
            st.json(details.get('market_review') or {})
        evidence = details.get('evidence_audit') or {}
        if evidence:
            st.markdown('**R11｜逐筆證據缺口與推薦日覆蓋**')
            st.caption(evidence.get('notice',''))
            _diagnostic_table(st, [{'推薦日期':k,'權威筆數':v} for k,v in evidence.get('publication_day_counts',{}).items()])
            _diagnostic_table(st, [{'週期':n,'狀態':k,'筆數':v} for n,counts in evidence.get('row_status_by_horizon',{}).items() for k,v in counts.items()])
            st.caption(f"顯示 {evidence.get('displayed_rows',0)} / {evidence.get('input_count',0)} 筆；未顯示的紀錄仍納入上方統計。")
            with st.expander('逐筆推薦與 N 日證據狀態',expanded=False):
                _diagnostic_table(st,evidence.get('rows',[]))
        if last.get('action')=='verify':
            _diagnostic_table(st, [{'檔案':k,'遠端 Hash 正確':v.get('remote_hash_verified'),'本機一致':v.get('local_matches_remote'),'遠端時間':v.get('remote_updated_at'),'判定':v.get('status')} for k,v in details.items() if isinstance(v,dict)])
        if aux:
            _diagnostic_table(st, [{'輔助工作':LABELS.get(k,k),'執行／保存':'SUCCESS' if v is True else 'PENDING'} for k,v in (aux.get('results') or {}).items()])
            st.caption('輔助工作保存成功不等於模型具備足夠成熟樣本。')
            models=[]
            for k,v in (aux.get('details') or {}).items():
                model=(v.get('model') or {}) if isinstance(v,dict) else {}
                if model:
                    n=model.get('clean_samples',(model.get('data_quality') or {}).get('mature_samples'))
                    models.append({'模型':LABELS.get(k,k),'成熟樣本':n,'模型可用':model.get('available'),'凍結原因':_freeze_reason_text(model.get('freeze_reasons') or model.get('reason') or '—')})
            if models:_diagnostic_table(st, models)
        st.caption('本頁各操作最新結果（本瀏覽工作階段；不是同一批次或排程回執）')
        _diagnostic_table(st, [{'工作':LABELS[k],'結果':status(v),'完成時間':v.get('finished_at'),'秒數':v.get('duration_seconds')} for k,v in results.items() if k in LABELS])
        if st.checkbox('顯示最近操作詳細回執', key='h259r9_show_detail'): st.json(last)
        st.download_button('下載 AI 學習診斷 JSON', data=json.dumps({'version':VERSION,'results':results},ensure_ascii=False,indent=2,default=str), file_name='H259R30_AI_Learning_Diag.json',mime='application/json',key='h259r9_download')
