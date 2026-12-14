"""Page08 isolated diagnostics; no scheduler completion or recommendation authority."""
from __future__ import annotations
import json
import re
import time
from datetime import datetime
from zoneinfo import ZoneInfo

VERSION = 'H259-R9'
LABELS = {
    'authority': '01｜核實 GitHub 權威推薦紀錄',
    'feedback': '02｜重建 AI 績效回饋',
    'learning': '03｜重建每日 AI 學習狀態',
    'h83_news': '04｜更新 H83 新聞資料',
    'h82_adaptive_learning': '05｜重建 H82 自適應學習',
    'h89_selection_execution': '06｜重建 H89 交易執行學習',
    'verify': '07｜核實 GitHub 永久保存',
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
    if not maintenance_confirmed:
        return finish({'ok':False,'blocked':True,'message':'請先確認雲端及其他模組更新已暫停。'})
    from godpick_auto_scheduler import _acquire_lock, _touch_lock, _release_lock
    acquired, reason = _acquire_lock()
    if not acquired:
        return finish({'ok':False,'blocked':True,'message':reason})
    try:
        _touch_lock('feedback_learning')
        from godpick_auto_update_tasks import _ensure_records_authority_safe, task_feedback_learning, BASE_DIR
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


def render(st):
    with st.expander('H259-R9｜AI 績效回饋與每日學習獨立執行中心', expanded=True):
        st.caption('08 模組專用｜共用中央執行核心；不修改 17 排程紀錄，不觸發 07 推薦。完整範圍對應 R21 五項工作，例行排程仍依原設定。')
        st.warning('寫入前須確認 GitHub Actions 及其他模組更新已結束，並暫停會重疊的排程。此頁只有本機排程鎖，不能跨雲端互斥。回讀核實不需暫停。')
        confirmed = st.checkbox('我已確認無其他更新執行中，且暫停重疊的雲端排程', key='h259r9_maintenance')
        results = st.session_state.get('h259r9_results', {})
        columns = st.columns(2)
        action = None
        for i,key in enumerate(k for k in LABELS if k!='full'):
            if columns[i%2].button(LABELS[key], key='h259r9_'+key, use_container_width=True, disabled=key!='verify' and not confirmed):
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
        for col,label,value in zip(cols,('權威紀錄','可信回饋','可驗證經驗','學習 GitHub 保存'),(details.get('authority_count'),(f.get('profile_summary') or {}).get('可信樣本'),(l.get('learning_summary') or {}).get('可驗證樣本'),l.get('persistence_status'))):
            col.metric(label,'—' if value is None else value)
        names = {'total_records':'輸入總筆數','invalid_rows':'無效紀錄','excluded_stale_reference':'舊參考價異常隔離','excluded_no_return':'沒有合格報酬','excluded_no_outcome':'沒有可驗證結果','excluded_ineligible':'不符合納入條件','excluded_nonpositive_weight':'權重不大於零','trusted_records':'可信回饋樣本','eligible_samples':'可驗證經驗樣本'}
        def sample_table(title, values):
            st.markdown('**'+title+'**')
            st.table([{'判定原因':label,'筆數':values[k]} for k,label in names.items() if k in values])
        if f: sample_table('績效回饋樣本（含獨立研究樣本）', (f.get('profile_summary') or {}).get('資料品質',{}))
        if l: sample_table('每日 AI 學習樣本', (l.get('learning_summary') or {}).get('樣本診斷',{}))
        if last.get('action')=='verify':
            st.table([{'檔案':k,'遠端 Hash 正確':v.get('remote_hash_verified'),'本機一致':v.get('local_matches_remote'),'遠端時間':v.get('remote_updated_at'),'判定':v.get('status')} for k,v in details.items() if isinstance(v,dict)])
        if aux:
            st.table([{'輔助工作':LABELS.get(k,k),'執行／保存':'SUCCESS' if v is True else 'PENDING'} for k,v in (aux.get('results') or {}).items()])
            st.caption('輔助工作保存成功不等於模型具備足夠成熟樣本；請查看 available / frozen / reason。')
        st.caption('本頁各操作最新結果（本瀏覽工作階段；不是同一批次或排程回執）')
        st.table([{'工作':LABELS[k],'結果':status(v),'完成時間':v.get('finished_at'),'秒數':v.get('duration_seconds')} for k,v in results.items() if k in LABELS])
        if st.checkbox('顯示最近操作詳細回執', key='h259r9_show_detail'): st.json(last)
        st.download_button('下載 AI 學習診斷 JSON', data=json.dumps({'version':VERSION,'results':results},ensure_ascii=False,indent=2,default=str), file_name='H259R9_AI_Learning_Diag.json',mime='application/json',key='h259r9_download')
