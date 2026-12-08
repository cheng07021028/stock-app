# -*- coding: utf-8 -*-
"""Page10 interactive, synchronous history updates. No scheduler/Actions dispatch.
Use the existing R30 exact-ID evidence engine and H241 remote CAS; do not write
projected list rows, alter recommendations, or bypass missing credentials.
"""
from __future__ import annotations
import threading
import time
import re
from datetime import datetime
from zoneinfo import ZoneInfo

VERSION = 'H259-R3'
TASK_LABELS = {
    'recommend_list_performance': '更新推薦後績效',
    'recommend_list_n_day': '正式N日績效回補',
    'recommend_list_hits': '更新隔日命中追蹤',
}
_LOCK = threading.Lock()


def options(progress=None):
    # Explicit page-local options, independent of central scheduler settings.
    return dict(archive_max_rows=5000, process_all=True,
                official_gap_preflight=True, official_gap_days=4,
                h258r17_gap_review=True, h258r17_full_scan=True,
                h258r22_reprobe=True, h258r27_evidence=True,
                h258r28_actions=True, h258r30_reconcile=True,
                adjusted_max_symbols=768, adjusted_query_seconds=90,
                _h258r31_page_local=True, _h258r31_progress=progress, _h258r32_persist=True)


def _receipt(kind, *, status, message, started, **details):
    return dict(kind=kind, label=TASK_LABELS[kind], status=status, message=message,
                duration_seconds=round(time.monotonic()-started, 2),
                finished_at=datetime.now(ZoneInfo('Asia/Taipei')).isoformat(timespec='seconds'),
                **details)


def _safe_message(value, token):
    s=str(value or '')
    if token: s=s.replace(token, '[REDACTED]')
    return re.sub(r'(?i)(?:github_pat_|gh[pousr]_)[A-Za-z0-9_]+', '[REDACTED]', s)[:2400]


def _public_details(value,depth=0):
    # Strictly limited diagnostics, no raw exception bodies, tokens or URLs.
    if depth>3 or not isinstance(value,dict):return {}
    out={}
    for k,v in value.items():
        if not isinstance(k,str) or not re.fullmatch(r'[A-Za-z0-9_]{1,100}',k):continue
        if isinstance(v,dict):out[k]=_public_details(v,depth+1)
        elif isinstance(v,(int,float,bool)):out[k]=v
        elif isinstance(v,str) and re.fullmatch(r'[A-Za-z0-9_]{1,100}',v) and not re.search(r'(?i)(?:github_pat_|gh[pousr]_)',v):out[k]=v
    return out



def _auth_summary(auth):
    # Fixed fields only; never copy the resolver object or token to session state.
    structure=auth.get('structure') or {}
    return dict(state=auth.get('state','UNKNOWN'),
                read_attempts=auth.get('read_attempts',1),
                secret_location=auth.get('secret_location',''),
                secrets_present=bool(auth.get('secrets_present')),
                env_present=bool(auth.get('env_present')),
                secret_access_error=bool(auth.get('secret_access_error')),
                structure={k:structure[k] for k in ('root_keys','github_section','github_keys',
                    'known_config_keys','misplaced_token_keys','spelling_variants',
                    'structure_error','headless_proxy','postgres_only') if k in structure})


def render_deployment_hint(st):
    """Read-only local diagnosis. Never request, retain or display a token."""
    from godpick_h162_github_auth_diagnostic import resolve_config
    from godpick_h258r8_credentials import diagnostic_message
    auth=resolve_config(st=st)
    if auth.get('token'):
        return
    st.warning(diagnostic_message(auth.get('state'),auth.get('structure')))
    st.caption('雲端 Secrets 必須由 APP 管理者設定；本頁不接受輸入或保存 Token。'
               '請先完成左側 GitHub 權威唯讀診斷，再重新載入權威資料。')


def render_auth_check(st):
    # Read-only, independent of the three business jobs and central dispatch.
    if st.button('GitHub 權威唯讀診斷（不派工、不寫入）',key='h258r37_auth_probe',use_container_width=True):
        from godpick_h162_github_auth_diagnostic import run_readonly_probe
        try:
            report=run_readonly_probe(st=st)
            # Existing probe exposes no tokens. Omit repository/config free text.
            config={k:v for k,v in report.get('config',{}).items() if k not in ('儲存庫','資料分支')}
            st.session_state['_h258r37_auth_probe']={'ok':bool(report.get('ok')), 'config':config,
                'steps':report.get('steps',[]),'message':report.get('message','')}
        except Exception as exc:
            st.session_state['_h258r37_auth_probe']={'ok':False,'message':'唯讀診斷例外：'+type(exc).__name__}
    report=st.session_state.get('_h258r37_auth_probe')
    if report:
        st.caption('最近一次唯讀診斷（非即時狀態）')
        (st.success if report.get('ok') else st.warning)(report.get('message',''))
        st.json(report.get('config',{}))
        if report.get('steps'):st.json(report['steps'])
        if st.button('重新載入權威資料',key='h258r37_reload_authority',use_container_width=True):
            st.session_state['_h258r31_page10_reload']=True
            st.rerun()

def run(kind, *, st=None, progress=None, task_fn=None, auth_fn=None):
    if kind not in TASK_LABELS: raise ValueError('Unknown Page10 tracking task')
    started=time.monotonic()
    if not _LOCK.acquire(blocking=False):
        return _receipt(kind,status='BUSY',message='第10頁已有獨立工作執行中；未重複啟動。',started=started)
    last_phase=0
    def step(n,label):
        nonlocal last_phase
        last_phase=n
        if progress:
            try: progress(n,label)
            except Exception: pass  # UI disconnected; safety of write is unchanged.
    auth={}
    try:
        from godpick_h258r8_credentials import diagnostic_message
        from godpick_h162_github_auth_diagnostic import resolve_config
        step(1,'核對本 APP 的 GitHub 權威憑證')
        auth=(auth_fn or resolve_config)(st=st,retry=True)
        if not auth.get('token'):
            return _receipt(kind,status='BLOCKED',message=diagnostic_message(auth.get('state'),auth.get('structure')),started=started,credential_state=auth.get('state','UNKNOWN'),failed_phase=last_phase,error_type='CREDENTIAL_PREFLIGHT',credential_diagnostic=_auth_summary(auth))
        if auth.get('branch')!='runtime-data':
            return _receipt(kind,status='BLOCKED',message='資料分支非 runtime-data；未啟動，禁止寫入。',started=started,credential_state=auth.get('state','UNKNOWN'))
        if task_fn is None:
            from godpick_h250r7_tracking import task as task_fn
        cfg=options(step)
        if st is not None:
            if '_h259_task_scope' in st.session_state:
                cfg['_h259_scope']=st.session_state['_h259_task_scope']
                cfg['_h259_expected_policy']=st.session_state.get('_h259_expected_policy')
            route=str(st.session_state.get('_h258r36_esb_endpoint','') or '').strip()
            if route:
                from godpick_h258r27_evidence import _api_url
                try:cfg['_h258r36_esb_endpoint']=_api_url(route)
                except ValueError:
                    return _receipt(kind,status='BLOCKED',message='興櫃資料接口非有效櫃買中心同源資料路徑；請清空設定或確認網址。',started=started,failed_phase=last_phase,error_type='ESB_ENDPOINT_INVALID')
        result=task_fn(kind,cfg,r10=True)
        if not isinstance(result,dict): raise ValueError('Invalid task result')
        d=result.get('details') or {}; d=d if isinstance(d,dict) else {}
        stats=d.get('diagnostics') or {};stats=stats if isinstance(stats,dict) else {}
        # Store only numeric diagnostics and public status text, never credential objects.
        numeric={str(k):v for k,v in stats.items() if isinstance(v,(int,float)) and not isinstance(v,bool) and re.fullmatch(r'[A-Z0-9_]{1,100}',str(k))}
        outcome=d.get('outcome','')
        status=('WARNING' if result.get('warning') else 'SUCCESS') if result.get('ok') else ('BLOCKED' if outcome in ('AUTHORITY_PENDING','CALENDAR_PENDING','REMOTE_PENDING') else 'FAILED')
        if result.get('ok'):step(100,'已返回結果；核對永久保存及剩餘待證')
        return _receipt(kind,status=status,message=_safe_message(result.get('message'),auth.get('token')),started=started,
                        credential_state=auth.get('state','UNKNOWN'),outcome=_safe_message(outcome,auth.get('token')),
                        authority_count=d.get('authority_count',0),confirmed=d.get('confirmed',0),
                        official_day=d.get('latest_official_day',''),stats=numeric,
                        retry_pending=bool(result.get('retry_pending')),
                        failed_phase=d.get('failed_phase',last_phase if not result.get('ok') else 0),
                        error_type=_safe_message(d.get('error_type',''),auth.get('token')),
                        gaps={str(k):v for k,v in (d.get('gap_breakdown') or {}).items() if isinstance(v,int) and re.fullmatch(r'[A-Z0-9_]{1,100}',str(k))},
                        recovery=_public_details(d.get('official_gap_recovery')),
                        public_evidence=_public_details(d.get('public_evidence')),period={**_public_details(d.get('period')), **({'start_date':d['period']['start_date']} if isinstance(d.get('period'),dict) and re.fullmatch(r'\d{4}-\d{2}-\d{2}',str(d['period'].get('start_date',''))) else {})})

    except Exception as exc:
        return _receipt(kind,status='FAILED',message='第10頁獨立工作未確認：'+type(exc).__name__,started=started,failed_phase=last_phase,error_type=type(exc).__name__)
    finally:
        _LOCK.release()


def render_run(st,kind):
    bar=st.progress(0,text='第10頁獨立執行：'+TASK_LABELS[kind])
    result=run(kind,st=st,progress=lambda n,label:bar.progress(n,text=label))
    if result['status'] in ('BLOCKED','FAILED','BUSY'):
        bar.empty()
    else:
        bar.progress(100,text='本輪已返回；請查核下方永久確認與待證狀態')
    st.session_state['_h258r31_page10_receipt']=result
    history=dict(st.session_state.get('_h258r32_receipts') or {})
    history[kind]=result
    st.session_state['_h258r32_receipts']=history
    # A rerun refreshes the source table, including the main-area buttons.
    # The receipt contains no secrets; all source data is read from authority again.
    st.session_state['_h258r31_page10_reload']=True
    st.rerun()


def render_receipt(st):
    history=st.session_state.get('_h258r32_receipts') or {}
    for k,label in TASK_LABELS.items():
        r=history.get(k)
        if not isinstance(r,dict):continue
        status=r.get('status','UNKNOWN')
        fn=st.success if status=='SUCCESS' else st.warning if status in ('WARNING','BUSY') else st.error
        fn(f"{VERSION}｜{label}｜{status}｜{r.get('duration_seconds',0)}秒")
        if status in ('FAILED','BLOCKED','BUSY'):
            st.caption(f"中止階段 {r.get('failed_phase',0)}｜{r.get('error_type','')}｜{r.get('message','')}")
        if status=='BLOCKED' and r.get('credential_diagnostic'):
            st.caption('憑證檢查：'+str(r.get('credential_state','UNKNOWN'))+'｜讀取 '+str(r['credential_diagnostic'].get('read_attempts',1))+' 次')
            st.json(r['credential_diagnostic'])
        period=r.get('period',{})
        if period:st.caption(f"H259 執行範圍：{period.get('scope')}｜起始日 {period.get('start_date') or '原口徑'}｜本輪 {r.get('stats',{}).get('PERIOD_SELECTED',0)}／全權威 {r.get('authority_count',0)}；範圍外保留")
        public=r.get('public_evidence',{})
        if public:
            pub=public.get('publish',{});res=public.get('restore',{})
            st.caption(f"公開證據保存：{pub.get('status','NOT_REPORTED')}｜永久核實 {pub.get('published',0)} 份／待保存 {pub.get('remaining',0)} 份／遺漏對帳 {pub.get('reconciled',0)} 份／讀回重試 {pub.get('readback_retries',0)} 次｜遠端還原 {res.get('restored',0)} 份")
            if pub.get('errors'):st.caption('公開證據保存異常：'+'、'.join(f'{k} {v}' for k,v in sorted(pub['errors'].items())))
        if status=='WARNING':
            stats=r.get('stats',{})
            active=['QUOTE_PENDING','CALENDAR_GAP','IDENTITY_PENDING','BASE_PENDING','PLAN_PENDING','ADJUSTED_PENDING','DEFERRED','PUBLIC_EVIDENCE_PENDING']
            st.caption('剩餘：'+('、'.join(f'{x} {stats[x]}' for x in active if stats.get(x)) or '請查核明細'))
            recovery=r.get('recovery',{})
            st.caption(f"補證：查詢 {recovery.get('requests',0)}／新增核實 {recovery.get('verified',0)}／月報 {recovery.get('monthly_requests',0)}／興櫃 {recovery.get('esb_requests',0)}／興櫃最後成交核實 {recovery.get('esb_verified_targets',0)}／興櫃均價獨立核實 {recovery.get('esb_average_verified_targets',0)}")
            st.caption('行情待證分流：原始基準衝突 '+str(stats.get('QUOTE_REFERENCE_CONFLICT',0))+'／市場範圍 '+str(stats.get('QUOTE_SCOPE_REVIEW',0))+'／其他 '+str(stats.get('QUOTE_OTHER_PENDING',0)))
            st.caption(f"補證狀態：{recovery.get('status','NOT_REPORTED')}｜精確目標 {recovery.get('exact_gap_targets',0)}｜每日冷卻目標 {recovery.get('daily_cooled_quotes',0)}｜月報冷卻組 {recovery.get('monthly_cooldown_groups',0)}｜興櫃冷卻組 {recovery.get('esb_cooldown_groups',0)}｜興櫃已存證組 {recovery.get('esb_cached_groups',0)}｜興櫃接口探索 {recovery.get('esb_discovery_requests',0)}")
            for key,label in (('counts','每日查詢分流'),('source_reasons','每日來源結果'),('monthly_reasons','月報來源結果'),('scope_reasons','市場生命週期'),('esb_source_reasons','興櫃來源結果'),('esb_group_results','興櫃股票月份結果')):
                counts=recovery.get(key,{})
                if counts:st.caption(label+'：'+'、'.join(f'{k} {v}' for k,v in sorted(counts.items())))
            for key in ('error_type','monthly_error','esb_error','esb_discovery_error'):
                if recovery.get(key):st.caption('補證錯誤：'+key+'／'+str(recovery[key]))
            if stats.get('ADJUSTED_PENDING'):
                st.caption('除權息事件：報表查詢 '+str(stats.get('ACTION_REPORT_REQUESTS',0))+'／核實報表 '+str(stats.get('ACTION_REPORTS_VERIFIED',0))+'／待證月份 '+str(stats.get('ACTION_WINDOWS_PENDING',0)))
                st.caption(f"新公司事件重查：符合 {stats.get('ADJUSTED_EVENT_RETRY_ELIGIBLE',0)} 筆／實查 {stats.get('ADJUSTED_EVENT_RETRY_ATTEMPTED',0)} 筆／優先事件月份查詢 {stats.get('ACTION_CONFLICT_WINDOWS_QUERIED',0)}／事件支持還原核實 {stats.get('ADJUSTED_EVENT_SCALE_VERIFIED',0)}")
                action_errors={k:v for k,v in stats.items() if k.startswith('ACTION_ERROR_') and v}
                if action_errors:st.caption('公司事件來源：'+'、'.join(f'{k} {v}' for k,v in sorted(action_errors.items())))
                windows=[k.removeprefix('ACTION_WINDOW_') for k,v in stats.items() if k.startswith('ACTION_WINDOW_') and v and k not in ('ACTION_WINDOWS_PENDING','ACTION_WINDOWS_REQUESTED','ACTION_WINDOWS_COOLDOWN')]
                if windows:st.caption('公司事件失敗市場月份：'+'、'.join(sorted(windows)))
                st.caption(f"還原查詢：可查股票 {stats.get('ADJUSTED_SYMBOLS_ELIGIBLE',0)}／實查股票 {stats.get('ADJUSTED_SYMBOLS_ATTEMPTED',0)}／冷卻紀錄 {stats.get('ADJUSTED_COOLDOWN',0)}")
            for key,label,source in (('daily_next_retry_epoch','每日',recovery),('monthly_next_retry_epoch','月報',recovery),('esb_next_retry_epoch','興櫃',recovery),('ADJUSTED_NEXT_RETRY_EPOCH','還原價',stats)):
                epoch=source.get(key,0)
                if isinstance(epoch,(int,float)) and 0<epoch<4102444800:
                    st.caption(label+'最早冷卻到期（台灣）：'+datetime.fromtimestamp(epoch,ZoneInfo('Asia/Taipei')).strftime('%m/%d %H:%M:%S'))
            if r.get('gaps'):st.caption('原因：'+'、'.join(f'{k} {v}' for k,v in sorted(r['gaps'].items(),key=lambda x:-x[1])[:5]))



def source_probe(*, http=None, now=None):
    """Four fixed official public requests, no authority or evidence writes.

    Preserve the actual JSON table shapes for diagnosis; never promote as evidence.
    Reject redirects, avoid credentials, and cap the exported payload.
    """
    import json
    from godpick_h258r28_actions import URLS, TPEX_ACTION_API, parse_report
    from godpick_h258r27_evidence import discover_esb_endpoint, _api_url, receipt as esb_receipt
    if http is None:
        import requests
        http=requests.Session()
    now=now or datetime.now(ZoneInfo('Asia/Taipei'))
    report={'version':VERSION,'observed_at':now.isoformat(),'diagnostic_only':True,'samples':{}}
    def fetch(key,url,params,validate):
        item={'source':url,'params':params}
        try:
            response=http.get(url,params=params,headers={'Accept':'application/json','User-Agent':'StockApp-H259R2/1.0'},timeout=8,allow_redirects=False)
            item['http_status']=response.status_code
            if response.status_code!=200:raise ValueError('HTTP_'+str(response.status_code))
            raw=response.json()
            if not isinstance(raw,dict):raise ValueError('JSON_SHAPE_UNPROVEN')
            if len(json.dumps(raw,ensure_ascii=False).encode('utf-8'))>1_000_000:raise ValueError('JSON_SIZE_LIMIT')
            # No request/response headers, cookies, session state, exception body or credentials.
            # Only public table contents and report metadata; exclude unrelated response keys.
            keys=('title','subtitle','name','code','stockNo','stockCode','股票代號','證券代號','stat','fields','headers','data','date','startDate','endDate','total','totalCount')
            def table(obj):return {k:obj[k] for k in keys if k in obj}
            sample=table(raw)
            if isinstance(raw.get('tables'),list):sample['tables']=[table(t) for t in raw['tables'] if isinstance(t,dict)]
            item['public_json']=sample
            try:item['validated_rows']=len(validate(raw));item['parser_status']='VERIFIED_SAMPLE_ONLY'
            except Exception as exc:
                msg=str(exc)
                item['parser_status']=msg if re.fullmatch(r'(?:ACTION|ESB)_[A-Z0-9_]{1,90}',msg) else type(exc).__name__
        except Exception as exc:
            msg=str(exc)
            item['error']=msg if re.fullmatch(r'(?:HTTP_[0-9]{3}|JSON_SHAPE_UNPROVEN|JSON_SIZE_LIMIT)',msg) else type(exc).__name__
        report['samples'][key]=item
        return item.get('http_status')!=429
    for m in ('TWSE','TPEX'):
        url=URLS[m] if m=='TWSE' else TPEX_ACTION_API
        params={'startDate':'20260401','endDate':'20260430','response':'json'} if m=='TWSE' else {'startDate':'2026/04/01','endDate':'2026/04/30','response':'json'}
        fetch(m+'_2026_04',url,params,lambda raw,m=m:parse_report(raw,m,'2026-04-01','2026-04-30',now,source_url=URLS[m] if m=='TWSE' else TPEX_ACTION_API))
    try:
        endpoint=_api_url(discover_esb_endpoint(http))
    except Exception as exc:
        msg=str(exc);report['esb_discovery_error']=msg if re.fullmatch(r'ESB_[A-Z0-9_]{1,90}',msg) else type(exc).__name__
        return report
    def esb_probe_rows(raw,c,m,now,endpoint):
        doc=esb_receipt(raw,c,m,now,endpoint=endpoint)
        return doc.get('average_rows',doc['rows'])
    for code,month in (('3585','2026-07'),('7853','2026-09')):
        if not fetch('ESB_'+code+'_'+month,endpoint,{'code':code,'date':month.replace('-','/')+'/01','response':'json'},lambda raw,c=code,m=month:esb_probe_rows(raw,c,m,now,endpoint)):
            break
    return report


def render_source_probe(st):
    import json
    st.markdown('**H259-R3 官方原始回應診斷（唯讀、不派工、不保存績效）**')
    st.caption('針對已失敗的 2026年4月上市／上櫃除權息、3585 2026年7月及7853 2026年9月興櫃報表，各取一次公開 JSON。僅供解析查核，非正式證據，不讀取或輸出 Token。')
    if st.button('取得官方原始報表診斷',key='h258r40_source_probe'):
        with st.spinner('讀取指定官方公開報表…'):
            st.session_state['_h258r40_source_probe']=source_probe()
    r=st.session_state.get('_h258r40_source_probe')
    if r:
        for key,item in r.get('samples',{}).items():
            st.caption(key+'｜'+str(item.get('parser_status',item.get('error','UNKNOWN'))))
        if r.get('esb_discovery_error'):st.caption('興櫃接口：'+r['esb_discovery_error'])
        st.download_button('下載官方原始回應診斷（JSON）',json.dumps(r,ensure_ascii=False,indent=2).encode('utf-8'),file_name='H259R2_SourceProbe.json',mime='application/json',key='h258r40_source_probe_download')

def render_center(st,df,verified=False):
    import json
    from godpick_h250r10_recovery import diagnostics_table, diagnostic_details, queue_from_rows
    with st.expander('H259-R3｜歷史績效異常修復中心（本頁獨立）',expanded=True):
        st.caption('逐項執行仍使用上方三個按鈕；無中央派送。未到期不等於異常，公開證據未永久確認不冒充成功。')
        st.markdown('**興櫃官方接口診斷／手動指定（選用）**')
        st.caption('若官方表單接口探索失敗，可從官方網站瀏覽器開發者工具 Network 的 Fetch/XHR 取得實際資料 Request URL，只填 HTTPS 網址至路徑（不含 ? 及其後參數）。不填則自動探索。不要貼 Cookie、Header 或 Token。')
        st.text_input('櫃買中心官方資料路徑（選用）',key='_h258r36_esb_endpoint')
        st.caption('僅接受 https://www.tpex.org.tw/www/zh-tw/ 下的資料路徑。指定接口不代表驗證成功，仍需逐日、代號及欄位核對。')
        render_source_probe(st)
        if not verified:st.warning('目前僅為待核實快照；以下不能當作正式權威驗收。')
        if not df.empty:
            st.dataframe(diagnostics_table(df),hide_index=True,use_container_width=True)
            detail=diagnostic_details(df)
            if not detail.empty:
                st.dataframe(detail,hide_index=True,use_container_width=True)
                safe=detail.copy()
                for c in safe.columns:
                    safe[c]=safe[c].map(lambda v: "'"+v if isinstance(v,str) and v.lstrip().startswith(('=','+','-','@','\t','\r')) else v)
                st.download_button('下載逐筆 WARNING 明細（CSV）',safe.to_csv(index=False).encode('utf-8-sig'),file_name='H259R2_Warnings.csv',mime='text/csv',key='h258r32_warning_csv')
            queue=queue_from_rows(df.to_dict('records'))
            st.caption(f'精確行情缺口（去重市場／日期／股票／原因） {len(queue)}；非異常推薦筆數。')
        st.caption('處理指引：QUOTE_PENDING＝核對交易日原價；OFFICIAL_RAW_MISMATCH＝原價與還原來源不一致；COOLDOWN＝等待該來源重查條件；CLOSED_REFERENCE_PRICE_UNCORROBORATED＝須查核原始休市基準；PUBLIC_EVIDENCE_PENDING＝公開證據遠端保存或還原尚未確認。')
        history=st.session_state.get('_h258r32_receipts') or {}
        for k,label in TASK_LABELS.items():
            r=history.get(k)
            if not r:st.caption(label+'：本 session 尚未執行');continue
            st.markdown('**'+label+'｜'+r['status']+'**')
            st.caption(f"{r.get('finished_at','')}｜權威 {r.get('authority_count',0)}｜永久確認 {r.get('confirmed',0)}｜{r.get('outcome','')}")
            st.caption(r.get('message',''))
            if r.get('period'):st.caption("本回執範圍："+str(r['period'].get('scope',''))+"；非其他週期的驗收")
            st.json({x:r.get(x,{}) for x in ('failed_phase','error_type','stats','gaps','recovery','public_evidence','period')})
        if history:
            st.download_button('下載本 session 三項完整診斷（JSON）',json.dumps(history,ensure_ascii=False,indent=2).encode(),file_name='H259R2_Receipts.json',mime='application/json',key='h258r32_receipts')
        st.caption('逐筆證據及核實績效依原 H241 權威保存；按鈕回執僅保留於本 session，請下載留存。')
