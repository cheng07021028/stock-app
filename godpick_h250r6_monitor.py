# -*- coding: utf-8 -*-
"""R6 observational progress. Never grants trading authority or changes schedule state."""
from __future__ import annotations
from godpick_h258r8_credentials import setting as _r8_setting
import base64
import json
import os
import re
import time
from datetime import datetime, timezone, timedelta
import requests

MODE = 'force_enabled_jobs'
WORKFLOW = '.github/workflows/godpick_auto_scheduler_v191.yml'
DIRECT_WORKFLOW = '.github/workflows/godpick_manual_force_v191.yml'
ACTIVE = {'queued','pending','requested','waiting','in_progress'}
RESULTS = {'SUCCESS','WARNING','FAILED','BLOCKED'}

def part(v): return bool(re.fullmatch(r'[A-Za-z0-9_.-]{1,100}', str(v or '')))
def number(v): return bool(re.fullmatch(r'[1-9][0-9]{0,19}', str(v or '')))
def path_for(run, attempt):
    if not number(run) or not number(attempt): raise ValueError('invalid identity')
    return f'data/h250r6/progress/{run}.{attempt}.json'

def now(): return datetime.now(timezone.utc).isoformat(timespec='seconds')
def obj(v): return v if isinstance(v,dict) else {}
def arr(v): return v if isinstance(v,list) else []

class API:
    def __init__(self, token, owner, repo, http=None):
        if not token or not part(owner) or not part(repo): raise ValueError('GitHub configuration unavailable')
        self.base=f'https://api.github.com/repos/{owner}/{repo}'
        self.headers={'Accept':'application/vnd.github+json','Authorization':'Bearer '+token,'X-GitHub-Api-Version':'2022-11-28','Cache-Control':'no-cache'}
        self.http=http or requests
    def get(self, path, **kw):
        r=self.http.get(self.base+path,headers=self.headers,timeout=(2,5),**kw)
        if r.status_code!=200: return None, f'HTTP {r.status_code}'
        d=r.json()
        return (d,'') if isinstance(d,dict) else (None,'invalid response')
    def read_json(self,path):
        d,msg=self.get('/contents/'+path,params={'ref':'runtime-data','_':time.time_ns()})
        if d is None:return None,msg
        if d.get('encoding')!='base64':return None,'invalid encoding'
        raw=base64.b64decode(d.get('content',''))
        if len(raw)>2_000_000:return None,'response too large'
        v=json.loads(raw)
        return (v,'') if isinstance(v,dict) else (None,'invalid document')
    def progress_cursor(self,path,expected):
        """Recover the CAS cursor for only this run's telemetry, never a business file."""
        d,msg=self.get('/contents/'+path,params={'ref':'runtime-data','_':time.time_ns()})
        if d is None:
            if msg=='HTTP 404':return None
            raise RuntimeError('progress read unavailable')
        sha=d.get('sha');raw=base64.b64decode(d.get('content',''),validate=False)
        if d.get('encoding')!='base64' or not re.fullmatch(r'[0-9a-f]{40}',str(sha or '')) or len(raw)>2_000_000:raise ValueError('invalid progress cursor')
        import hashlib
        if hashlib.sha1(b'blob '+str(len(raw)).encode()+b'\0'+raw).hexdigest()!=sha:raise ValueError('progress blob mismatch')
        remote=json.loads(raw)
        if not isinstance(remote,dict) or any(remote.get(k)!=expected.get(k) for k in ('version','batch_id','mode','plan')):raise ValueError('progress identity mismatch')
        if remote==expected:return sha
        if type(remote.get('seq')) is not int or remote['seq']>=expected['seq'] or remote.get('phase')=='BUSINESS_RETURNED':raise ValueError('progress newer or conflicting')
        for k,v in obj(remote.get('rows')).items():
            local=obj(obj(expected.get('rows')).get(k))
            if not local or (obj(v).get('status') in RESULTS and v!=local):raise ValueError('progress terminal row conflict')
        return sha

    def write(self,path,value,sha):
        body={'message':'H250-R6 manual progress '+value['batch_id'],'branch':'runtime-data','content':base64.b64encode(json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()).decode()}
        if sha:body['sha']=sha
        r=self.http.put(self.base+'/contents/'+path,headers=self.headers,json=body,timeout=(2,5))
        if r.status_code not in (200,201):raise RuntimeError(f'HTTP {r.status_code}')
        new=obj(r.json().get('content')).get('sha')
        if not re.fullmatch(r'[0-9a-f]{40}',str(new or '')):raise RuntimeError('write confirmation unavailable')
        return new

_MASTER_SOURCE_CODE = r"VERIFIED|NOT_RUN|HTTP_[1-5][0-9]{2}|EMPTY_OR_OVERSIZE|ENCODING|SCHEMA|BAD_ROWS|DUPLICATE|DATE_MISSING|DATE_INVALID|DATE_STALE|DATE_FUTURE|MARKET_MISMATCH|LOW_COUNT|PARSE|TLS_ERROR|TIMEOUT|CONNECTION"
_MASTER_SOURCE_PATTERN = r"｜H260R6 (TPEX|ESB) (OPENAPI|MOPS_CSV|NONE) ([0-9]{4}-[0-9]{2}-[0-9]{2}|UNKNOWN) (" + _MASTER_SOURCE_CODE + r") (" + _MASTER_SOURCE_CODE + r")(?=｜|$)"


def master_source_suffix(sources):
    text = ""
    for market in ("TPEX", "ESB"):
        info = obj(obj(sources).get(market)); attempts = obj(info.get("attempts"))
        if not info: continue
        candidate = "｜H260R6 " + " ".join(str(v) for v in (market, info.get("selected"), info.get("report_day"), attempts.get("OPENAPI", "NOT_RUN"), attempts.get("MOPS_CSV", "NOT_RUN")))
        if re.fullmatch(_MASTER_SOURCE_PATTERN, candidate): text += candidate
    return text


_IDENTITY_STATUS = r"VERIFIED|UNRESOLVED|PRIMARY_INCOMPLETE|EVIDENCE_PENDING|PROOF_CONFLICT"
_IDENTITY_SOURCE = _MASTER_SOURCE_CODE + r"|DATE_NOT_CURRENT|COUNT_MISMATCH"
_IDENTITY_PATTERN = r"｜H260R7 ID (BASE|ENRICHMENT) (" + _IDENTITY_STATUS + r") count [0-9]{1,5} resolved [0-9]{1,5} codes (?:NONE|[0-9]{4}(?:,[0-9]{4}){0,19}) day (?:[0-9]{4}-[0-9]{2}-[0-9]{2}|UNKNOWN) TWSE (?:"+_IDENTITY_SOURCE+r") TPEX (?:"+_IDENTITY_SOURCE+r") ESB (?:"+_IDENTITY_SOURCE+r")(?=｜|$)"


def master_identity_suffix(identity):
    info=obj(identity); sources=obj(info.get('sources'))
    if not info:return ''
    codes=info.get('codes')
    if not isinstance(codes,list) or any(not isinstance(c,str) or not re.fullmatch(r'[0-9]{4}',c) for c in codes):return ''
    if any(type(info.get(k)) is not int or not 0<=info[k]<=99999 for k in ('count','resolved')):return ''
    msg=f"｜H260R7 ID {info.get('stage')} {info.get('status')} count {info['count']} resolved {info['resolved']} codes {','.join(codes[:20]) or 'NONE'} day {info.get('day','UNKNOWN')} TWSE {sources.get('上市','NOT_RUN')} TPEX {sources.get('上櫃','NOT_RUN')} ESB {sources.get('興櫃','NOT_RUN')}"
    return msg if re.fullmatch(_IDENTITY_PATTERN,msg) else ''


# Effective-dated upcoming listings: only whitelisted codes and dates.
_TRANSITION_PATTERN = r"｜H260R8 EFFECTIVE (TWSE|TPEX) future [0-9]{1,5} (?:[0-9]{4}@[0-9]{4}-[0-9]{2}-[0-9]{2})(?:,[0-9]{4}@[0-9]{4}-[0-9]{2}-[0-9]{2}){0,19}(?=｜|$)"


_MASTER_CLOCK_PATTERN = r"｜H260R13 CLOCK as_of [0-9]{4}-[0-9]{2}-[0-9]{2} quote_day [0-9]{4}-[0-9]{2}-[0-9]{2}(?=｜|$)"
_TIB_COVERAGE_PATTERN = r"｜H260R11 TIB (?:VERIFIED|PENDING|CONFLICT) official [0-9]{1,5} restored [0-9]{1,5} prior_missing [0-9]{1,5} source (?:" + _MASTER_SOURCE_CODE + r")(?=｜|$)"
_TIB_PUBLICATION_PATTERN = r"｜H260R14 TIB_REPORT (?:[0-9]{4}-[0-9]{2}-[0-9]{2}|UNKNOWN) as_of [0-9]{4}-[0-9]{2}-[0-9]{2} remaining [0-9]{1,5}(?=｜|$)"
_TIB_PATTERN = r"｜H260R10 TIB listed [0-9]{1,5}(?=｜|$)"
_LIFECYCLE_PATTERN = r"｜H260R10 LIFE restored (?:NONE|[0-9]{4}(?:,[0-9]{4}){0,19}) pending (?:NONE|[0-9]{4}(?:,[0-9]{4}){0,19}) excluded (?:NONE|[0-9]{4}(?:,[0-9]{4}){0,19}) TWSE (?:" + _MASTER_SOURCE_CODE + r") TPEX (?:" + _MASTER_SOURCE_CODE + r")(?=｜|$)"


def master_transition_suffix(transitions):
    result = ""
    clock = obj(obj(transitions).get("date_context"))
    msg = f"｜H260R13 CLOCK as_of {clock.get('as_of')} quote_day {clock.get('quote_day')}"
    if re.fullmatch(_MASTER_CLOCK_PATTERN, msg): result += msg
    for market in ("TWSE", "TPEX"):
        info = obj(obj(transitions).get(market))
        if not info: continue
        rows = info.get("rows")
        count = info.get("count")
        if not isinstance(rows, list) or type(count) is not int or not 1 <= count <= 99999 or len(rows) != min(count, 20): continue
        if not all(isinstance(r, dict) for r in rows): continue
        msg = f"｜H260R8 EFFECTIVE {market} future {count} " + ",".join(f"{r.get('code')}@{r.get('effective_day')}" for r in rows)
        if re.fullmatch(_TRANSITION_PATTERN, msg): result += msg
    tib = obj(transitions).get("innovation_rows")
    if type(tib) is int and 0 <= tib <= 99999:
        result += f"｜H260R10 TIB listed {tib}"
    coverage = obj(obj(transitions).get("tib_coverage"))
    if coverage and all(type(coverage.get(k)) is int and 0<=coverage[k]<=99999 for k in ('official_count','restored','prior_missing')):
        text = f"｜H260R11 TIB {coverage.get('status')} official {coverage['official_count']} restored {coverage['restored']} prior_missing {coverage['prior_missing']} source {coverage.get('source')}"
        if re.fullmatch(_TIB_COVERAGE_PATTERN,text): result += text
        text = f"｜H260R14 TIB_REPORT {coverage.get('report_day')} as_of {coverage.get('as_of')} remaining {coverage.get('remaining')}"
        if re.fullmatch(_TIB_PUBLICATION_PATTERN,text): result += text
    lifecycle = obj(obj(transitions).get("lifecycle"))
    if lifecycle:
        def codes(key):
            items = lifecycle.get(key)
            if not isinstance(items, list) or any(not isinstance(c, str) or not re.fullmatch(r"[0-9]{4}", c) for c in items):
                return "INVALID"
            return ",".join(items[:20]) or "NONE"
        sources = obj(lifecycle.get("sources"))
        msg = f"｜H260R10 LIFE restored {codes('restored')} pending {codes('pending')} excluded {codes('excluded')} TWSE {sources.get('上市','NOT_RUN')} TPEX {sources.get('上櫃','NOT_RUN')}"
        if re.fullmatch(_LIFECYCLE_PATTERN, msg): result += msg
    return result


_SUPERAI_DAY=r"(?:[0-9]{4}-[0-9]{2}-[0-9]{2}|UNKNOWN)"
_SUPERAI_ERROR=r"(?:HTTP_[1-5][0-9]{2}|HTTPError|Timeout|ReadTimeout|ConnectTimeout|ConnectionError|TLS_ERROR|DATE_UNVERIFIED|SCHEMA|MISSING|NONE|RATE_LIMIT|PARSE)"
_SUPERAI_PATTERN=(r"｜H260R7 SUPERAI (?:VERIFIED|PENDING) persist (?:REMOTE_CONFIRMED|REMOTE_UNCONFIRMED|FAILED|UNCHANGED|NOT_SAVED|UNKNOWN) retained [01] stocks [0-9]{1,7} tpex [0-9]{1,7} margin "+_SUPERAI_DAY+r" tpexday "+_SUPERAI_DAY+r" expected "+_SUPERAI_DAY+r" pcr "+_SUPERAI_DAY+r" futures "+_SUPERAI_DAY+r" taiexpected "+_SUPERAI_DAY+r" reasons (?:NONE|(?:MARGIN_COVERAGE|TPEX_COVERAGE|MARGIN_ALIGNMENT|TAIFEX_PROOF|MARGIN_DATE|PCR_DATE|FUTURES_DATE|OTHER)(?:,(?:MARGIN_COVERAGE|TPEX_COVERAGE|MARGIN_ALIGNMENT|TAIFEX_PROOF|MARGIN_DATE|PCR_DATE|FUTURES_DATE|OTHER)){0,7}) errors "+_SUPERAI_ERROR+r"(?:,"+_SUPERAI_ERROR+r"){0,7}(?=｜|$)")


def superai_evidence_suffix(evidence, refresh, diagnostics):
    e=obj(evidence);r=obj(refresh)
    def day(k):
        v=str(e.get(k) or '')
        return v if re.fullmatch(_SUPERAI_DAY,v) else 'UNKNOWN'
    def n(k):
        v=e.get(k);return v if type(v) is int and 0<=v<=9999999 else 0
    persist=r.get('persistence')
    if persist not in ('REMOTE_CONFIRMED','REMOTE_UNCONFIRMED','FAILED','UNCHANGED','NOT_SAVED'):persist='UNKNOWN'
    reasons=[]
    for reason in e.get('reasons') or []:
        text=str(reason)
        key=next((v for k,v in [('融資券個股樣本','MARGIN_COVERAGE'),('TPEx上櫃融資券覆蓋不足','TPEX_COVERAGE'),('TPEx／TWSE融資券日期未對齊','MARGIN_ALIGNMENT'),('TAIFEX官方PCR','TAIFEX_PROOF'),('融資券資料日','MARGIN_DATE'),('PCR資料日','PCR_DATE'),('外資臺指期資料日','FUTURES_DATE')] if text.startswith(k)),'OTHER')
        if key not in reasons:reasons.append(key)
    errors=[]
    # Only fixed machine codes, not arbitrary provider strings or URLs.
    for line in (diagnostics or []):
        text=str(line)
        if not any(k in text for k in ('TWSE margin','TPEx','TAIFEX','H258R4')):continue
        for token in re.findall(r'(?<![A-Za-z0-9_])'+_SUPERAI_ERROR+r'(?![A-Za-z0-9_])',text):
            if token not in errors:errors.append(token)
    msg=f"｜H260R7 SUPERAI {'VERIFIED' if e.get('verified') is True else 'PENDING'} persist {persist} retained {int(r.get('status')=='RETAINED_PREVIOUS')} stocks {n('stock_count')} tpex {n('tpex_count')} margin {day('margin_day')} tpexday {day('tpex_margin_day')} expected {day('margin_expected_day')} pcr {day('pcr_day')} futures {day('futures_day')} taiexpected {day('taifex_expected_day')} reasons {','.join(reasons[:8]) or 'NONE'} errors {','.join(errors[:8]) or 'NONE'}"
    if not re.fullmatch(_SUPERAI_PATTERN,msg):return ''
    # Preserve only the fixed machine receipt of the successful extra probe.
    for line in diagnostics or []:
        probe=re.fullmatch(r'H260R21 TPEx官方限次恢復成功 (\d{1,7})檔／(\d{4}-\d{2}-\d{2})',str(line))
        if probe and e.get('verified') is True and int(probe[1])==n('tpex_count') and probe[2]==day('tpex_margin_day')==day('margin_expected_day'):
            msg+=f'｜H260R21 TPEX_RECOVERY_PROBE rows {probe[1]} day {probe[2]}'
            break
    return msg


def safe_tracking_message(job,message):
    # Only emit whitelisted numeric counters generated by our tracking engine.
    # Never forward exception text, provider URLs, credentials or row identities.
    if job == 'macro_full' and str(message or '').startswith('H258R10_MACRO_BUDGET：'):
        return '大盤時間預算已達；部分未完成，保留既有資料'
    if job=='super_ai_context':
        match=re.search(_SUPERAI_PATTERN,str(message or ''))
        recovery=re.search(r'｜H260R16 SUPERAI_RECOVERY (CURRENT|HISTORY|NO_AUTHORITY|HISTORY_UNAVAILABLE|NO_CURRENT_PROOF|READ_UNAVAILABLE|CLOCK_CHANGED)(?=｜|$)',str(message or ''))
        probe=re.search(r'｜H260R21 TPEX_RECOVERY_PROBE rows \d{1,7} day \d{4}-\d{2}-\d{2}(?=｜|$)',str(message or ''))
        return (match.group(0).lstrip('｜')+(recovery.group(0) if recovery else '')+(probe.group(0) if probe else '')) if match else ''
    if job=='stock_master':
        match=re.match(r'^H259R7H2 MASTER (VERIFIED|OFFICIAL_MARKET_MISSING|OFFICIAL_BASE_INCOMPLETE|OFFICIAL_BASE_ERROR|NAME_MARKET_ERROR|SEED_REVIEW_ERROR|YAHOO_CLASSIFY_ERROR|OVERRIDE_REVIEW_ERROR|DIAGNOSTICS_ERROR|IDENTITY_CONFLICT|LOCAL_SAVE_FAILED|REMOTE_UNVERIFIED|SAVE_ERROR|ADAPTER_ERROR|LOCAL_OR_QUEUED|UNPROVEN)｜rows (\d{1,7})｜TWSE (\d{1,7})｜TPEX (\d{1,7})｜ESB (\d{1,7})(?=｜|$)',str(message or ''))
        if not match:return ''
        return 'H259-R7-H2｜主檔 '+match[1]+'｜筆數 '+match[2]+'｜上市 '+match[3]+'｜上櫃 '+match[4]+'｜興櫃 '+match[5]+''.join(m.group(0) for m in re.finditer(_MASTER_SOURCE_PATTERN,str(message or '')) )+''.join(m.group(0) for m in re.finditer(_IDENTITY_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_TRANSITION_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_LIFECYCLE_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_TIB_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_TIB_COVERAGE_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_MASTER_CLOCK_PATTERN,str(message or '')))+''.join(m.group(0) for m in re.finditer(_TIB_PUBLICATION_PATTERN,str(message or '')))
    if job=='feedback_learning':
        text=str(message or '')
        core=re.search(r'｜H259-R7 可信回饋 (\d{1,7}) 筆／經驗樣本 (\d{1,7}) 筆／GitHub保存 (VERIFIED|PENDING|UNPROVEN)(?=｜|$)',text)
        result=('H259-R7｜可信回饋 '+core[1]+' 筆／經驗樣本 '+core[2]+' 筆／GitHub保存 '+core[3]) if core else ''
        m=re.search(r'｜H258R21新聞及H82/H89 (完成|待核)',text)
        if m:
            extra=re.findall(r'｜(H83新聞|H82學習|H89學習) (SUCCESS|PENDING)(?=｜|$)',text)
            result=(result+'｜' if result else '')+'H258R21｜新聞及H82/H89 '+m.group(1)+''.join('｜'+a+' '+b for a,b in extra)
        r14=re.search(r'｜H259R14 DEP (READY|PENDING)／N日待補 (\d{1,8}|UNKNOWN)／H206 (VERIFIED|PENDING)(?=｜|$)',text)
        if r14:result+=(('｜' if result else '')+'H259R14｜前置 '+r14[1]+'／N日待補 '+r14[2]+'／H206 '+r14[3])
        h206=re.search(r'｜H260R17 H206 snapshot (?:\d{4}-\d{2}-\d{2}|UNKNOWN) expected (?:\d{4}-\d{2}-\d{2}|UNKNOWN) TWSE (?:\d{1,6}/\d{1,6} need \d{1,6}|UNKNOWN) TPEX (?:\d{1,6}/\d{1,6} need \d{1,6}|UNKNOWN)(?=｜|$)',text)
        if h206:result+=h206.group(0)
        reason=re.search(r'｜H260R22 H206_REASON REMOTE_[A-Z0-9_]{1,40}(?=｜|$)',text)
        if reason:result+=reason[0]
        reviewed=re.search(r'｜H260R22 NDAY reviewed_no_price \d{1,7} unresolved \d{1,7}(?=｜|$)',text)
        if reviewed:result+=reviewed[0]
        proof=re.search(r'｜H260R20 NDAY zero_no_price \d{1,7} other_pending \d{1,7}(?=｜|$)',text)
        if proof:result+=proof.group(0)
        source=re.search(r'｜H260R20 H206_SOURCE (?:LOCAL_NEWER|LOCAL|REMOTE_MAIN_VERIFIED|REMOTE_UNAVAILABLE|REMOTE_UNVERIFIED)(?=｜|$)',text)
        if source:result+=source.group(0)
        health=re.search(r'｜H260R18 AI process (?:VERIFIED|UNPROVEN) H206 (?:VERIFIED|PENDING|UNPROVEN) research (?:AVAILABLE|NO_EVIDENCE|PENDING|UNPROVEN) model (?:WAIT|SAMPLES_AVAILABLE|UNPROVEN) recheck [01](?=｜|$)',text)
        if health:result+=health.group(0)
        r29=re.search(r'｜H259R29 RESULT (SUCCESS|WARNING|FAILED|BLOCKED)／RESEARCH (AVAILABLE|NO_EVIDENCE)／T1 (\d{1,8})／T3 (\d{1,8})／T5 (\d{1,8})／T10 (\d{1,8})／T20 (\d{1,8})／H103 (\d{1,8})／SHADOW (WAIT_TRAINING_EVIDENCE|WAIT_WALK_FORWARD_EVIDENCE|SHADOW_BEATS_BASELINE|SHADOW_NOT_BETTER)／FORMAL (WAIT|SAMPLES_AVAILABLE)(?=｜|$)',text)
        if r29:
            result+=('｜' if result else '')+'R29｜執行 '+r29[1]+'／研究 '+r29[2]+'／T+1 '+r29[3]+'／T+3 '+r29[4]+'／T+5 '+r29[5]+'／T+10 '+r29[6]+'／T+20 '+r29[7]+'／H103 '+r29[8]+'／影子 '+r29[9]+'／正式模型 '+('等待樣本' if r29[10]=='WAIT' else '有樣本')
        else:
            pending=re.search(r'｜H259R29 RESULT (SUCCESS|WARNING|FAILED|BLOCKED)／RESEARCH PENDING(?=｜|$)',text)
            if pending:result+=('｜' if result else '')+'R29｜執行 '+pending[1]+'／研究回執待核'
            issue=re.search(r'｜H260R16 R29_ISSUES ([A-Z0-9_,]{1,600})(?=｜|$)',text)
            if pending and issue:
                allowed=r'(?:UNKNOWN|RESEARCH_RECEIPT_UNVERIFIED|SAMPLE_ACCOUNTING_MISMATCH|INVALID_OR_DUPLICATE_AUTHORITY_ROWS|RAW_HORIZON_RECEIPT_INVALID_(?:1|3|5|10|20)|RAW_RETURN_CONFLICT_(?:1|3|5|10|20)|H103_RECEIPT_INVALID|H103_RETURN_CONFLICT|SHADOW_RECEIPT_INVALID|SHADOW_EVIDENCE_CONFLICT|SHADOW_MATURITY_MISMATCH)'
                if all(re.fullmatch(allowed,v) for v in issue[1].split(',')):result+=issue.group(0)
        return result
    if job not in ('recommend_list_performance','recommend_list_n_day','recommend_list_hits'):
        return ''
    text=str(message or '')
    blocked=re.search(r'｜H258R28 本機參考ID衝突組 (\d{1,7})／涉及 (\d{1,7})／人工核對 (\d{1,7})',text)
    if blocked and '禁止回寫' in text:return 'H258R28｜本機參考ID衝突組 '+blocked[1]+'｜涉及 '+blocked[2]+'｜人工核對 '+blocked[3]+'｜權威未核實，禁止回寫'
    if not re.match(r'^R(?:[789]|10) (?:推薦後績效|正式N日績效|隔日命中追蹤)｜',text):return ''
    labels={'IDENTITY_PENDING':'原始身分待證','CALENDAR_GAP':'交易日曆缺口','QUOTE_PENDING':'行情待證','ADJUSTED_PENDING':'還原價待證','DEFERRED':'待分批','CLOSED_PUBLICATION_RESOLVED':'休市推薦已對應','OFFICIAL_MARKET_RESOLVED':'市場已對應','ADJUSTED_NEW_CONFIRMED':'新增還原確認','ADJUSTED_CORROBORATED':'還原已核對','ADJUSTED_PROVIDER_DEFERRED':'還原待查詢','ADJUSTED_COOLDOWN':'還原冷卻','ADJUSTED_ATTEMPT_FAILED':'還原查詢未證','DIAGNOSTICS_CONFIRMED':'診斷已保存','WORK_VERIFIED':'執行已確認','ADJUSTED_RATE_LIMITED':'來源限流','ADJUSTED_ATTEMPTS_CONFIRMED':'還原查詢履歷已保存','ADJUSTED_SYMBOL_CAP':'單輪股票查詢上限','ADJUSTED_SYMBOLS_ATTEMPTED':'實查股票','ADJUSTED_SYMBOLS_DEFERRED':'待查股票','ADJUSTED_HISTORICAL_VERIFIED':'歷史還原已核實（非當日）','ADJUSTED_QUERY_BUDGET_REACHED':'查詢預算已達','ADJUSTED_SHARED_REUSED':'同股證據重用','ADJUSTED_FULL_SCAN':'手動完整查詢模式','MARKET_SCOPE_REVIEW':'市場身分待核紀錄','ADJUSTED_CROSS_MARKET_REVIEW':'跨市場還原待核'}
    labels.update({'ADJUSTED_LEGACY_REPROBED':'舊衝突重新核查','ADJUSTED_ALTERNATE_QUERIES':'第二端點查詢','ADJUSTED_ALTERNATE_VERIFIED':'第二端點核實','STALE_REFERENCE_COHORT':'舊參考價群組隔離'})
    labels.update({'ACTION_REPORT_REQUESTS':'除權息報表查詢','ACTION_REPORTS_VERIFIED':'新核實事件報表','ACTION_SOURCE_PENDING':'事件來源待證','ACTION_WINDOWS_PENDING':'事件月份待核','ACTION_EVENT_CORROBORATED':'事件核對紀錄','ACTION_REVIEW_PENDING':'事件錨點待核','ACTION_INVALID_RECEIPT':'事件回執異常'})
    result=['H258R30'] if '｜H258R30' in text else ['H258R28'] if '｜H258R28' in text else ['H258R27'] if '｜H258R27' in text else ['H258R22'] if '｜H258R22' in text else ['H258R19'] if '｜H258R19' in text else ['H258R17'] if '｜H258R17' in text else ['H258R15'] if '｜H258R15' in text else []
    for pat,label in [(r'08權威 (\d{1,7}) 筆','歷史'),(r'永久確認 (\d{1,7}) 筆','永久確認'),(r'官方補證查詢 (\d{1,7})','官方補證查詢'),(r'核實行情 (\d{1,7})','新增核實行情'),(r'個股月報查詢 (\d{1,7})','個股月報查詢'),(r'月報診斷 (\d{1,7})','月報待核診斷'),(r'市場範圍待核 (\d{1,7})','市場範圍待核行情')]:
        m=re.search(pat,text)
        if m:result.append(label+' '+m.group(1)+' 筆')
    day=re.search(r'官方至 (\d{4}-\d{2}-\d{2})',text)
    if day:result.append('官方至 '+day.group(1))
    labels['ADJUSTED_EVENT_SCALE_VERIFIED']='事件支持還原已核實'
    labels={'R22_REVIEWED_NO_PRICE':'已核實歷史無價格（不可計算）','R19_DUAL_ZERO_NO_PRICE':'雙官方報表零活動（無有效價格）','R19_ZERO_ACTIVITY_REVIEW':'月報零成交／日報待核',**labels}
    for k,label in labels.items():
        m=re.search(r'(?<![A-Z_])'+k+r' (\d{1,7})(?!\d)',text)
        if m:result.append(label+' '+m.group(1))
    for key,n in re.findall(r'(?<![A-Z_])ACTION_ERROR_([A-Z0-9_]{1,70}) (\d{1,7})(?!\d)',text)[:8]:
        result.append('事件來源 '+key+' '+n)
    return '｜'.join(result)


class ProgressPublisher:
    """A single writer for one run attempt. On conflict/timeout stop telemetry only."""
    def __init__(self, api, run, attempt, labels):
        self.api=api; self.path=path_for(run,attempt); self.labels=set(labels); self.sha=None; self.enabled=True; self.recovering=False
        self.doc={'version':'H250-R6','batch_id':f'{run}.{attempt}','mode':MODE,'plan':[],'rows':{},'phase':'NOT_STARTED','updated_at':now(),'seq':0}
    @classmethod
    def worker(cls,labels):
        if os.getenv('GITHUB_ACTIONS')!='true':return None
        try:return cls(API(os.getenv('GITHUB_TOKEN'),os.getenv('GITHUB_REPO_OWNER'),os.getenv('GITHUB_REPO_NAME')),os.getenv('GITHUB_RUN_ID'),os.getenv('GITHUB_RUN_ATTEMPT','1'),labels)
        except Exception as exc:
            print('H250-R6 telemetry unavailable: '+type(exc).__name__,flush=True);return None
    def __call__(self,event):
        if event.get('simulate'):return
        # Actions log is an independent progress channel if Contents telemetry
        # temporarily fails. Only known job IDs and numeric/status fields.
        kind=event.get('event');job=event.get('job')
        from godpick_h258r9_execution import valid_stage
        if kind=='job_stage' and not valid_stage(job,event.get('stage')):return
        if kind in ('run_start','run_complete') or (kind in ('job_start','job_complete','job_stage') and job in self.labels):
            print('H258-R5 progress '+json.dumps({'event':kind,'job':job if job in self.labels else None,'status':event.get('status') if event.get('status') in RESULTS else None,'returned':event.get('completed_jobs'),'total':event.get('total_jobs')},ensure_ascii=False),flush=True)
        if not self.enabled:return
        try:
            kind=event.get('event');job=event.get('job');doc=self.doc; rows=doc['rows']
            if kind=='run_start':
                plan=event.get('pending_jobs')
                if doc['phase']!='NOT_STARTED' or not isinstance(plan,list) or not plan or len(plan)!=len(set(plan)) or not set(plan)<=self.labels:raise ValueError('invalid plan')
                doc['plan']=list(plan);doc['phase']='EXECUTING'
            elif kind=='job_start':
                if doc['phase']!='EXECUTING' or job not in doc['plan'] or job in rows:raise ValueError('invalid start')
                rows[job]={'status':'RUNNING','started_at':str(event.get('started_at',''))[:40]}
            elif kind=='job_stage':
                if doc['phase']!='EXECUTING' or obj(rows.get(job)).get('status')!='RUNNING':return
                if rows[job].get('stage')==event['stage']:return
                rows[job]['stage']=event['stage'];rows[job]['stage_at']=now()
            elif kind=='job_complete':
                if doc['phase']!='EXECUTING' or obj(rows.get(job)).get('status')!='RUNNING' or event.get('status') not in RESULTS:raise ValueError('invalid result')
                rows[job]['status']=event['status'];rows[job]['finished_at']=str(event.get('finished_at',''))[:40]
                duration=event.get('duration_seconds')
                if type(duration) in (int,float) and 0<=duration<86400:rows[job]['seconds']=round(duration,1)
                # Provider messages can contain credentials. Do not copy raw messages to a public telemetry file.
                safe=safe_tracking_message(job,event.get('message'))
                if not safe and isinstance(event.get('direct_message'),str):safe=event['direct_message'][:500]
                if safe:rows[job]['message']=safe
            elif kind=='run_complete':
                if doc['phase']!='EXECUTING':raise ValueError('invalid end')
                doc['phase']='BUSINESS_RETURNED'
            else:return
            doc['seq']+=1;doc['updated_at']=now()
        except Exception as exc:
            self.enabled=False;print('H250-R6 telemetry stopped (business continues): '+type(exc).__name__,flush=True);return
        try:
            if self.recovering:self.sha=self.api.progress_cursor(self.path,doc)
            self.sha=self.api.write(self.path,doc,self.sha)
            if self.recovering:print('H258-R16 telemetry recovered',flush=True)
            self.recovering=False
        except Exception as exc:
            # Only real API implementations with a verified cursor can recover.
            # Keep collecting events locally; retry once at the next event.
            if callable(getattr(self.api,'progress_cursor',None)):
                self.recovering=True;print('H258-R16 telemetry pending (business continues): '+type(exc).__name__,flush=True)
            else:
                self.enabled=False;print('H250-R6 telemetry stopped (business continues): '+type(exc).__name__,flush=True)

def matches_run(d,run):
    path=str(d.get('path') or '').split('@')[0]
    prefix='Central' if path==WORKFLOW else 'Direct' if path==DIRECT_WORKFLOW else ''
    return bool(prefix and str(d.get('id'))==str(run) and d.get('event')=='workflow_dispatch' and str(d.get('display_title') or d.get('name') or '').startswith(prefix+' | '+MODE+' | ') and number(d.get('run_attempt')))

def request_from_title(d):
    from godpick_h249_queue import ID_RE
    title=str(d.get('display_title') or '')
    prefix='Central | '+MODE+' | h249_'
    direct='Direct | '+MODE+' | '
    rid=title[len(prefix):] if title.startswith(prefix) else title[len(direct):] if title.startswith(direct) else ''
    return rid if ID_RE.fullmatch(rid) else ''


def snapshot(api,run,*,queue_owner=None):
    try:
        if not number(run):return {'available':False,'error':'invalid Run ID'}
        if queue_owner is not None:
            # Only a validated H249 request may authorize a routine wake as the
            # owner of a manual batch. Fetch the exact attempt, never latest.
            parts=str(queue_owner).split('.')
            if len(parts)!=2 or parts[0]!=str(run) or not number(parts[1]):return {'available':False,'error':'Queue owner mismatch'}
            d,msg=api.get(f'/actions/runs/{run}/attempts/{parts[1]}')
            if not isinstance(d,dict) or str(d.get('id'))!=str(run) or str(d.get('run_attempt'))!=parts[1] or str(d.get('path','')).split('@')[0] not in (WORKFLOW,DIRECT_WORKFLOW) or d.get('event') not in ('schedule','workflow_dispatch'):
                return {'available':False,'error':msg or 'Queue run identity mismatch'}
        else:
            d,msg=api.get('/actions/runs/'+str(run))
            if d is None or not matches_run(d,run):return {'available':False,'error':msg or 'Run identity mismatch'}
        attempt=str(d['run_attempt']); phase=''; failed_phase=''; progress=None; error=''; prep_status=''; writer_status=''; phase_started=''; phase_job=''; step_done=0; step_total=0; jobs_known=False
        # Pending jobs are not started. No unnecessary contents request until running.
        if d.get('status') in {'in_progress','completed'}:
            try:
                j,_=api.get(f'/actions/runs/{run}/attempts/{attempt}/jobs',params={'per_page':20})
                jobs=arr(obj(j).get('jobs'));jobs_known=isinstance(obj(j).get('jobs'),list)
                for job in jobs:
                    name=str(job.get('name') or '')
                    if name=='R24 public prefetch (no business write lock)':prep_status=str(job.get('status') or '')
                    elif name=='direct':writer_status=str(job.get('status') or '')
                # Prefer the actual writer over an overlapping optional prepare
                # step or stale list ordering. Never borrow another Run's steps.
                ordered=sorted(jobs,key=lambda job: 0 if job.get('name')=='direct' else 1)
                for job in ordered:
                    steps=[obj(x) for x in arr(obj(job).get('steps'))]
                    for step in steps:
                        if step.get('conclusion') in ('failure','timed_out','cancelled') and not failed_phase:failed_phase=str(step.get('name',''))[:150]
                    active=next((step for step in steps if step.get('status')=='in_progress'),None)
                    if active is not None and not phase:
                        phase=str(active.get('name',''))[:150];phase_started=str(active.get('started_at') or '')[:40];phase_job=str(job.get('name') or '')[:100]
                        step_done=sum(step.get('status')=='completed' for step in steps);step_total=len(steps)
            except Exception:pass
            try:progress,error=api.read_json(path_for(run,attempt))
            except Exception as exc:error=type(exc).__name__
        return {'available':True,'run_id':str(run),'attempt':attempt,'status':d.get('status'),'conclusion':d.get('conclusion'),'phase':phase,'failed_phase':failed_phase,'workflow':str(d.get('path','')).split('@')[0],'progress':progress,'progress_error':error,'prep_status':prep_status,'writer_status':writer_status,'phase_started':phase_started,'phase_job':phase_job,'step_done':step_done,'step_total':step_total,'jobs_known':jobs_known,'run_created':str(d.get('created_at') or '')[:40],'request_id':request_from_title(d) if not queue_owner or str(d.get('path','')).split('@')[0]==DIRECT_WORKFLOW else ''}
    except Exception as exc:return {'available':False,'error':type(exc).__name__}

def elapsed_seconds(value, current=None):
    try:
        start=datetime.fromisoformat(str(value).replace('Z','+00:00'))
        if start.tzinfo is None:return None
        delta=((current or datetime.now(timezone.utc))-start).total_seconds()
        return int(delta) if delta>=0 else None
    except (ValueError,TypeError,OverflowError):return None


def startup_detail(snap, current=None):
    if not snap.get('available') or snap.get('status') not in ACTIVE:return ''
    parts=[]
    total=elapsed_seconds(snap.get('run_created'),current)
    phase=elapsed_seconds(snap.get('phase_started'),current)
    if total is not None:parts.append(f'Run 建立至今 {total//60}分{total%60}秒')
    if snap.get('phase_job'):parts.append('Runner：'+str(snap['phase_job']))
    if phase is not None:parts.append(f'本階段已經過 {phase//60}分{phase%60}秒')
    if snap.get('step_total'):parts.append(f"Actions 步驟 {snap['step_done']}/{snap['step_total']} 已結束（非14項業務進度）")
    if snap.get('status') in ACTIVE-{'in_progress'}:parts.append('等待 GitHub Runner／共用寫入鎖，未證明業務開始')
    elif snap.get('phase','').startswith('Execute exact direct request'):parts.append('已進入業務入口，仍須永久認領與逐項 STARTED 證據')
    elif phase is not None and phase>=120:parts.append('啟動階段延遲；請檢查本次 Actions，勿重複派工')
    return '｜'.join(parts)


def discover_direct_run(api, request_id):
    """Find an exact dispatch title, never use a nearby/other active run.
    Before claim this is only Actions startup evidence, not business ownership.
    Multiple matches remain ambiguous until the permanent owner is known.
    """
    from godpick_h249_queue import ID_RE
    if not ID_RE.fullmatch(str(request_id or '')):return '', '無效派工 ID'
    try:
        doc,msg=api.get('/actions/workflows/godpick_manual_force_v191.yml/runs',params={'event':'workflow_dispatch','branch':'main','per_page':100})
        if not isinstance(doc,dict) or not isinstance(doc.get('workflow_runs'),list):return '',msg or 'Actions 清單未取得'
        matches={str(r.get('id')) for r in doc['workflow_runs'] if isinstance(r,dict)
                 and matches_run(r,str(r.get('id'))) and str(r.get('path','')).split('@')[0]==DIRECT_WORKFLOW
                 and request_from_title(r)==request_id and r.get('head_branch')=='main'}
        if len(matches)==1:return next(iter(matches)),''
        if matches:return '', '同一派工有多個 Run，等待永久認領確認'
        return '', '尚未找到本次專用 Run（可能尚未建立／API 尚未同步）'
    except Exception as exc:return '',type(exc).__name__


def preclaim_snapshot(st,api,request_id):
    cache=obj(st.session_state.get('_r14_discovery'));t=time.monotonic();key=(api.base,request_id)
    if cache.get('key')==key and t-cache.get('at',-1000)<8:return cache['value']
    run,msg=discover_direct_run(api,request_id)
    snap=get_snapshot(st,api,run) if run else {}
    # Recheck identity after list lookup. Even exact unclaimed Run only supplies
    # workflow phase; business rows must come from the durable owner.
    if snap.get('available') and snap.get('workflow')==DIRECT_WORKFLOW and snap.get('request_id')==request_id:
        snap={**snap,'progress':None,'preclaim':True};value=(run,snap,'')
    else:value=('',{},msg or str(snap.get('error') or 'Run 身分尚未核實'))
    st.session_state['_r14_discovery']={'key':key,'at':t,'value':value}
    return value


def progress_text(m,receipt,queue_state):
    total=len(m['plan']);done=m['finished']
    if not receipt:return f'尚未派工｜0 / {total} 項（設定預覽）'
    if receipt.get('not_started'):return f'未派工｜0 / {total} 項（本次未啟動）'
    if m['origin']=='設定預覽':return f'0 / {total} 項已確認返回（設定預覽；實際計畫待 Worker）'
    return f'{done} / {total} 項已返回結果（{done/max(1,total):.1%}；非全部成功）'


def valid_plan(p,labels):
    return isinstance(p,list) and bool(p) and all(isinstance(k,str) and k in labels for k in p) and len(set(p))==len(p) and 'godpick_recommendation' not in p[:-1]

def model(snap,status,preview,labels,*,queue_row=None,queue_owner=None):
    """Only identical Run+Attempt can supply progress. Preview is never actual plan."""
    snap=obj(snap);status=obj(status); rid=str(snap.get('run_id') or ''); att=str(snap.get('attempt') or ''); ident=rid+'.'+att
    plan=list(preview) if valid_plan(preview,labels) else []; origin='設定預覽'; rows={}; batch=None
    known=bool(snap.get('available') and number(rid) and number(att)); state=snap.get('status') if known else 'unknown'
    p=obj(snap.get('progress'))
    if known and p.get('batch_id')==ident and p.get('mode')==MODE and p.get('version')=='H250-R6' and valid_plan(p.get('plan'),labels):
        plan=p['plan'];origin='本輪遠端進度';rows={k:obj(v) for k,v in obj(p.get('rows')).items() if k in plan and obj(v).get('status') in RESULTS|{'RUNNING'}}
    for candidate in [status.get('last_force_enabled_batch'),status.get('last_manual_batch')]:
        b=obj(candidate)
        if known and b.get('batch_id')==ident and b.get('batch_mode')==MODE and valid_plan(b.get('planned_jobs'),labels):
            results=arr(obj(b.get('validation')).get('job_results'))
            if all(isinstance(r,dict) for r in results) and [r.get('job') for r in results]==b['planned_jobs'] and all(r.get('status') in RESULTS and str(r.get('run_key') or '').startswith(r['job']+'|FORCE|') and str(r.get('run_key') or '').endswith('|'+ident) for r in results):
                batch=b;plan=b['planned_jobs'];origin='本輪遠端終端回執';rows={r['job']:{**rows.get(r['job'],{}),**r} for r in results};break
    # R6: exact permanent request + owner plan are an independent progress
    # channel. Never let a queue-only receipt grant final trading/batch success.
    q=obj(queue_row);qp=q.get('planned_jobs');qo=str(queue_owner or '')
    qparts=qo.split('.')
    if (q.get('mode')==MODE and q.get('owner')==qo and q.get('plan_owner')==qo
            and len(qparts)==2 and all(number(v) for v in qparts)
            and (not known or ident==qo) and valid_plan(qp,labels)
            and (origin=='設定預覽' or plan==qp)):
        if not batch:
            plan=list(qp)
            if origin=='設定預覽':origin='本輪永久計畫／回執'
            for k,v in obj(q.get('jobs')).items():
                v=obj(v)
                if k not in plan:continue
                prior=obj(rows.get(k)).get('status')
                # A returned exact R6 journal can fill missing telemetry, not
                # replace conflicting terminal data (e.g. later quality warning).
                if prior in RESULTS:continue
                if v.get('state')=='RETURNED' and v.get('status') in RESULTS:
                    rows[k]={'status':v['status'],'seconds':v.get('seconds'),'finished_at':v.get('at',''),
                             'message':{'DEPENDENCY':'前置資料未通過，未執行','REMOTE_WRITE_BREAKER':'遠端寫入安全阻擋，未執行'}.get(v.get('reason'),'永久處理器回報；非最終驗收')}
                elif v.get('state')=='STARTED' and not prior:
                    rows[k]={'status':'RUNNING','started_at':v.get('at',''),'message':'已開始，尚無返回證據'}
    if q.get('route')=='direct_r13' and q.get('owner')==qo and q.get('plan_owner')==qo and valid_plan(qp,labels) and (not known or ident==qo):
        if q.get('state') in ('VERIFIED','INCOMPLETE') and [x.get('job') for x in arr(q.get('result')) if isinstance(x,dict)]==qp:
            plan=list(qp);origin='本輪永久計畫／回執'
            for v in q['result']:
                j=v['job'];entry=obj(obj(q.get('jobs')).get(j))
                if entry.get('state')=='RETURNED' and entry.get('status')==v.get('status'):
                    detail=next((x for x in arr(obj(q.get('_direct_result')).get('results')) if isinstance(x,dict) and x.get('job')==j and x.get('status')==v['status']),{})
                    rows[j]={**rows.get(j,{}),'status':v['status'],'seconds':entry.get('seconds'),'finished_at':entry.get('at'),'message':str(detail.get('message') or rows.get(j,{}).get('message') or '永久回執已返回')[:500]}
    # A terminal Actions run is not a running business job. Preserve the
    # returned count; an interrupted invocation is not a returned failure.
    terminal_partial=bool(known and state=='completed' and snap.get('conclusion') in ('failure','cancelled','timed_out','success','startup_failure','action_required','neutral','skipped','stale'))
    if terminal_partial:
        for k,v in list(rows.items()):
            if v.get('status')=='RUNNING':
                rows[k]={**v,'status':'INTERRUPTED','message':'Run 已終止；已開始但無返回證據，結果待查核'}
    counts={k:sum(v.get('status')==k for v in rows.values()) for k in RESULTS}; finished=sum(counts.values())
    all_ok=bool(batch and state=='completed' and snap.get('conclusion')=='success' and obj(batch.get('validation')).get('all_success') is True and counts['SUCCESS']==len(plan) and len(plan)>0 and obj(batch.get('summary')).get('executed')==len(plan) and obj(batch.get('summary')).get('success')==len(plan) and obj(batch.get('summary')).get('in_progress') is False and all(obj(batch.get('summary')).get(k)==0 for k in ('warning','failed','blocked')))
    quality_pending=bool(batch and state=='completed' and snap.get('conclusion') in ('failure','success') and finished==len(plan)>0 and counts['WARNING']>0 and counts['FAILED']==counts['BLOCKED']==0 and obj(batch.get('summary')).get('in_progress') is False and obj(batch.get('summary')).get('executed')==len(plan) and all(obj(batch.get('summary')).get(k.lower())==v for k,v in counts.items()))
    if q.get('route')=='direct_r13' and q.get('owner')==ident and q.get('plan_owner')==ident and q.get('state')=='VERIFIED' and q.get('verification')=='DIRECT_REMOTE_VERIFIER_PASS' and q.get('_direct_verified') is True and q.get('execution_ok') is True and known and state=='completed' and snap.get('conclusion')=='success' and valid_plan(qp,labels) and plan==qp and counts['SUCCESS']==len(plan):all_ok=True
    # Only use the verified current direct receipt, not stale progress text.
    formal_seal_status='UNKNOWN'
    if (q.get('_direct_verified') is True or q.get('_direct_returned_verified') is True) and q.get('owner')==ident:
        for item in arr(obj(q.get('_direct_result')).get('results')):
            if isinstance(item,dict) and item.get('job')=='godpick_recommendation' and item.get('formal_seal_status') in ('NOT_DUE','CONFIRMED','UNCONFIRMED'):
                formal_seal_status=item['formal_seal_status']
    if state in ACTIVE-{'in_progress'}: title='排隊中：等待專用 Worker 或安全寫入鎖，不代表已執行'
    elif state=='in_progress' and not rows and snap.get('prep_status') in ACTIVE and snap.get('writer_status')!='in_progress':title='R24 公開行情預抓／初始化中；14項尚未開始'
    elif state=='in_progress' and not rows and snap.get('prep_status')=='completed' and snap.get('writer_status')!='in_progress':title='R24 預抓階段已結束；正式 Worker 等待啟動／安全寫入鎖（0項已返回）'
    elif state=='in_progress':title='執行中：'+(snap.get('phase') or ('逐項回報中' if rows else '等待本輪進度'))
    elif quality_pending:title='本輪工作皆已返回，品質證據仍待補；嚴格批次驗收未通過（非全部執行失敗）'
    elif terminal_partial and finished<len(plan):title=f'批次已終止（{snap.get("conclusion")}）；{finished}/{len(plan)} 項已返回，未返回工作待查核，不再執行'
    elif state=='completed' and all_ok and formal_seal_status=='NOT_DUE':title=f'本輪{len(plan)}項執行驗收通過；07研究完成，正式盤後封存尚未到期（非交易授權）'
    elif state=='completed':title='全部工作已通過遠端驗收' if all_ok else ('批次已結束，存在警示／失敗或未取得完整遠端驗收' if snap.get('conclusion')=='success' else '批次未通過：'+str(snap.get('conclusion') or 'unknown'))
    else:title='已取得本輪永久回執；Actions 狀態未核實' if origin=='本輪永久計畫／回執' else '尚無可確認的本輪狀態'
    updated=q.get('updated_at') if origin=='本輪永久計畫／回執' else p.get('updated_at') if origin=='本輪遠端進度' else obj(batch).get('finished_at')
    if origin=='本輪遠端進度' and q.get('owner')==ident and q.get('plan_owner')==ident and q.get('planned_jobs')==plan:
        try:
            a=datetime.fromisoformat(str(updated).replace('Z','+00:00'));b=datetime.fromisoformat(str(q.get('updated_at')).replace('Z','+00:00'))
            if b>a:updated=q['updated_at'];origin='本輪遠端進度＋永久履歷'
        except (TypeError,ValueError):pass
    return {'title':title,'plan':plan,'origin':origin,'rows':rows,'counts':counts,'finished':finished,'all_ok':all_ok,'quality_pending':quality_pending,'formal_seal_status':formal_seal_status,'state':state,'batch':batch,'updated':updated}

def credential_config(st, *, retry=False):
    # Same resolver as H162, against the actual page's live Secrets object.
    # Re-resolve on every explicit action; never persist the token in UI state.
    from godpick_h162_github_auth_diagnostic import resolve_config
    return resolve_config(st=st, retry=retry)


def credentials(st):
    cfg=credential_config(st)
    return cfg['token'],cfg['owner'],cfg['repo']


def dispatch_credentials(st):
    cfg=credential_config(st,retry=True)
    state=cfg.get('state','UNKNOWN')
    attempts=int(cfg.get('read_attempts',1))
    summary=f'憑證狀態 {state}｜本次讀取 {attempts} 次'
    if not cfg.get('token'):
        from godpick_h258r8_credentials import diagnostic_message
        return cfg,summary,diagnostic_message(state)
    if not part(cfg.get('owner')) or not part(cfg.get('repo')):
        return cfg,summary,'儲存庫名稱格式異常；請核對 H162。'
    if cfg.get('code_branch')!='main':
        return cfg,summary,'程式分支不是 main；未送出 Actions。'
    if cfg.get('branch')!='runtime-data':
        return cfg,summary,'資料分支不是 runtime-data；為保護權威資料，未派工。'
    return cfg,summary,''


def mark_local_failure(st, message, summary):
    # No request ID was created; this is a known local failure, not uncertainty.
    st.session_state['_r5_receipt']={'ok':False,'not_started':True,'uncertain':False,
        'manual_job':MODE,'message':message,'auth_check':summary,'local_preflight':True}
    clear_poll(st)


def get_snapshot(st,api,run,*,queue_owner=None):
    cache=st.session_state.get('_r6_poll') or {}; t=time.monotonic()
    key=(api.base,run,queue_owner)
    if cache.get('key')==key and t-cache.get('at',-1000)<8:return cache['value']
    v=snapshot(api,run,queue_owner=queue_owner);st.session_state['_r6_poll']={'key':key,'at':t,'value':v};return v


def get_queue_snapshot(st,token,owner,repo,request_id):
    from godpick_h249_queue import Store,request_view
    cache=obj(st.session_state.get('_r15_manual_queue_poll'));t=time.monotonic()
    key=(owner,repo,request_id)
    if cache.get('key')==key and t-cache.get('at',-1000)<8:return cache['value']
    try:
        store=Store(token,owner,repo)
        r=request_view(store,request_id)
        if r.get('route')=='direct_r13' and r.get('state') in ('VERIFIED','INCOMPLETE') and r.get('owner'):
            from godpick_h258r13_direct import result_path,validate_result,validate_returned_result
            try:
                doc,_=store.read(result_path(request_id,r['owner']))
                if isinstance(doc,dict) and doc.get('request_id')==request_id and doc.get('batch_id')==r['owner'] and doc.get('planned_jobs')==r.get('planned_jobs'):
                    success_verified=validate_result(doc,r)
                    returned_verified=validate_returned_result(doc,r)
                    r={**r,'_direct_result':doc if (success_verified or returned_verified) else {},'_direct_verified':success_verified,'_direct_returned_verified':returned_verified}
            except Exception:
                # Final receipt may be temporarily inaccessible. Keep the exact
                # verified request journal, but never grant all-success from it.
                r={**r,'_direct_verified':False}
        if r.get('mode')!=MODE:raise ValueError('mode mismatch')
        value={'available':True,'row':r}
    except Exception as e:value={'available':False,'error':type(e).__name__}
    st.session_state['_r15_manual_queue_poll']={'key':key,'at':t,'value':value}
    return value


def recent_requests(st,token,owner,repo):
    """Read-only recovery, not a replacement for exact request_view."""
    from godpick_h249_queue import Store,queue_candidates
    cache=obj(st.session_state.get('_r1_recovery_poll'));t=time.monotonic();key=(owner,repo)
    if cache.get('key')==key and t-cache.get('at',-1000)<12:return cache['value']
    try:
        rows=[r for r in queue_candidates(Store(token,owner,repo)) if r.get('mode')==MODE]
        value={'available':True,'rows':rows}
    except Exception as exc:value={'available':False,'error':type(exc).__name__,'rows':[]}
    st.session_state['_r1_recovery_poll']={'key':key,'at':t,'value':value}
    return value


def exact_recovery(rows,run):
    """An old Run may be recovered only by an exact, unique durable owner.
    Never select the latest request or substitute a due_only wake by guesswork.
    """
    from godpick_h249_queue import ID_RE,RUN_RE
    if not number(run):return None
    matches=[r for r in rows if r.get('mode')==MODE and ID_RE.fullmatch(str(r.get('id') or '')) and RUN_RE.fullmatch(str(r.get('owner') or '')) and r['owner'].split('.')[0]==str(run)]
    return matches[0] if len(matches)==1 else None


def may_release_legacy(receipt,snap,probe,recovery):
    """Release only the local view, never a durable claim or a live run."""
    from godpick_h249_queue import ACTIVE as QUEUE_ACTIVE
    return bool(receipt and not receipt.get('request_id') and not snap.get('available') and probe=='' and recovery.get('available') and not any(r.get('state') in QUEUE_ACTIVE for r in recovery.get('rows',[])))


def verified_run_url(api,snap,run):
    if not api or not snap.get('available') or not number(run) or str(snap.get('run_id'))!=str(run) or not number(snap.get('attempt')):return ''
    return api.base.replace('https://api.github.com/repos/','https://github.com/',1)+'/actions/runs/'+str(run)


def clear_poll(st):
    for k in ('_r6_active_probe','_r6_poll','_r15_manual_queue_poll','_r1_recovery_poll','_r14_discovery','_r24_overview'):
        st.session_state.pop(k,None)


def render_panel(st,config,labels,dispatch,plan_enabled,active_manual,*,full_scope=False):
    """Own fragment: button and progress update together, not just after page rerun."""
    def body():
        st.markdown('#### H258-R30｜隨時一鍵強制更新14項（獨立執行）' if full_scope else '#### H258-R16｜手動強制執行即時戰情中心（獨立執行）')
        if full_scope:
            from godpick_h258r21_full_scope import full_plan
            plan=full_plan()
            st.caption('H260-R5：正常等待新交易與真實行情故障分開；07研究執行成功不代表正式盤後封存。中央晚間正式排程仍須啟用並獨立核實。')
            st.caption('固定14項，不依中央設定、啟用勾選、日期、時段、例行冷卻或舊批次狀態。公開行情先行預抓；若已有未認領的完整派工，預設合併追蹤，仍可明確新增批次。正式寫入安全排隊。07保留核心資料及正式交易品質門檻。')
        else:
            try:plan=plan_enabled(config,labels)
            except Exception:plan=[]
            st.caption(f'已保存設定預覽：{len(plan)} 項；忽略排程時間、日期、總開關及例行完成/冷卻紀錄；直接啟動專用 Worker，不經中央到期判斷；共用資料寫入須安全序列化。07固定最後且保留資料前置條件。實際計畫以Worker回報為準。')
        token=owner=repo=''
        receipt=obj(st.session_state.get('_r5_receipt'));rid=str(receipt.get('run_id') or '');api=None;probe=None;probe_msg='';snap={};status=obj(st.session_state.get('_r6_runtime_status'));request_id=str(receipt.get('request_id') or '');queue={};queue_owner=None;queue_state='';recovery={};discovery_msg=''
        try:
            token,owner,repo=credentials(st);api=API(token,owner,repo)
            cached=obj(st.session_state.get('_r6_active_probe'));t=time.monotonic()
            if cached.get('repo')!=(owner,repo) or t-cached.get('at',-1000)>=15:
                probe,probe_msg=active_manual(token=token,owner=owner,repo=repo)
                st.session_state['_r6_active_probe']={'repo':(owner,repo),'at':t,'run':probe,'msg':probe_msg}
            else:probe,probe_msg=cached.get('run'),cached.get('msg','')
            if number(probe) and not number(rid) and not receipt:
                if str(probe)!=rid:
                    rid=str(probe);receipt={'ok':True,'run_id':rid,'manual_job':MODE,'message':'重新辨識活動人工批次'};st.session_state['_r5_receipt']=receipt
            # Historical shared status is not a current dispatch receipt.
            # Do not reattach an inaccessible old batch after the operator clears it.
            if request_id:
                queue=get_queue_snapshot(st,token,owner,repo,request_id)
                row=obj(queue.get('row'));queue_state=str(row.get('state') or '')
                # Dispatch response Run ID is only a wake; use the claimed owner.
                queue_owner=str(row.get('owner') or '') or None
                rid=queue_owner.split('.')[0] if queue_owner else ''
            if number(rid):snap=get_snapshot(st,api,rid,queue_owner=queue_owner)
            elif request_id and queue_state=='QUEUED' and row.get('route')=='direct_r13':
                rid,snap,discovery_msg=preclaim_snapshot(st,api,request_id)
            # A 404 can also mean missing authorization. Never infer cancellation.
            # Recover an exact existing owner, or let the operator explicitly select
            # a durable request. Do not dispatch anything from the monitor.
            if not request_id:
                recovery=recent_requests(st,token,owner,repo) if not snap.get('available') or not receipt else {}
                matched=exact_recovery(recovery.get('rows',[]),rid)
                exact_request=str(snap.get('request_id') or '') or (matched['id'] if matched else '')
                if not receipt and recovery.get('available'):
                    pending=[r for r in recovery.get('rows',[]) if r.get('route')=='direct_r13' and r.get('state') in ('QUEUED','CLAIMED','REVIEW_REQUIRED','EXECUTION_RECORDED')]
                    if len(pending)==1:
                        exact_request=pending[0]['id'];receipt={'ok':True,'manual_job':MODE,'message':'重新載入唯一未完成專用派工，非新派送'}
                if exact_request and receipt:
                    request_id=exact_request;receipt={**receipt,'request_id':request_id}
                    st.session_state['_r5_receipt']=receipt
                    queue=get_queue_snapshot(st,token,owner,repo,request_id)
                    row=obj(queue.get('row'));queue_state=str(row.get('state') or '')
                    queue_owner=str(row.get('owner') or '') or None
                    rid=queue_owner.split('.')[0] if queue_owner else ''
                    snap=get_snapshot(st,api,rid,queue_owner=queue_owner) if number(rid) else {}
                    if not queue_owner and queue_state=='QUEUED' and row.get('route')=='direct_r13':
                        rid,snap,discovery_msg=preclaim_snapshot(st,api,request_id)
        except Exception as exc:probe=None;probe_msg=type(exc).__name__
        direct_request=obj(queue.get('row')).get('route')=='direct_r13'
        if direct_request and snap.get('available') and (snap.get('workflow')!=DIRECT_WORKFLOW or snap.get('request_id')!=request_id):
            snap={'available':False,'error':'專用 Run 與永久派工身分不一致'}
        m=model(snap,{} if direct_request else status,plan,labels,queue_row=queue.get('row') if queue.get('available') else None,queue_owner=queue_owner)
        # No fixed 120s lock after a verified terminal manual batch. Durable
        # CAS dedup and live-run checks prevent double clicks across sessions.
        cool=False
        unknown_receipt=bool(not request_id and receipt and not snap.get('available'))
        queue_locked=bool(request_id and (not queue.get('available') or queue_state not in ('VERIFIED','INCOMPLETE','EXPIRED')))
        busy=bool(number(probe) or m['state'] in ACTIVE or queue_locked)
        disabled=bool(not plan or cool or probe is None or busy or unknown_receipt or (not request_id and number(rid) and not snap.get('available')) or not callable(dispatch))
        if full_scope:disabled=not callable(dispatch)
        explicit_new=False
        if full_scope:
            explicit_new=st.checkbox('另外建立新批次（即使已有等待中的完整派工）',key='h258r24_explicit_new',value=False)
        if st.button('🚀 隨時一鍵強制更新全部14項' if full_scope else f'🚀 手動強制執行全部已啟用工作（{len(plan)}項）',key='h250r5_force_enabled',type='primary',disabled=disabled,use_container_width=True):
            st.session_state['_r5_click_epoch']=time.time();st.session_state['_v191_h19_autocatchup_try_epoch']=time.time()
            st.info('正在受理手動強制更新：核對專用工作流程及建立永久派工，尚未開始業務更新。')
            st.progress(0.,text=f'派工中｜0 / {len(plan)} 項已返回')
            try:
                cfg,auth_check,reason=dispatch_credentials(st)
                if reason:
                    message='未派工：'+reason+'；'+auth_check+'；未啟動任何工作。'
                    mark_local_failure(st,message,auth_check);st.error(message);st.rerun();return
                token,owner,repo,branch=(cfg[k] for k in ('token','owner','repo','code_branch'))
                st.caption('本次派工憑證核對：'+auth_check)
                if full_scope:active,msg='', ''
                else:active,msg=active_manual(token=token,owner=owner,repo=repo)
                if active is None:st.warning('未派送：'+msg);return
                if active:st.session_state['_r5_receipt']={'ok':True,'run_id':active,'manual_job':MODE,'message':msg}
                else:
                    details={};ok,msg=dispatch(token=token,owner=owner,repo=repo,branch=branch,wakeup_source='page17_h250r5_force_enabled',manual_job=MODE,receipt=details,**({'full_scope':True,'coalesce_pending':not explicit_new} if full_scope else {}))
                    # Any ambiguous response is held until user confirms Actions; never auto-resend.
                    st.session_state['_r5_receipt']={'ok':bool(ok),'manual_job':MODE,'message':str(msg),'auth_check':auth_check,**details}
                    if not ok:st.session_state['_r5_receipt']['uncertain']=not bool(details.get('not_started'));st.error(str(msg))
                    else:st.info('已加入同一等待批次；沒有新增 Run。' if details.get('coalesced') else '永久派工已受理；專用 Run 啟動狀態請看本次回執。')
                clear_poll(st)
                st.rerun()
            except Exception as exc:
                st.session_state['_r5_receipt']={'ok':False,'uncertain':True,'manual_job':MODE,'message':type(exc).__name__}
                st.error('派送未確認：'+type(exc).__name__+'；請查Actions，不要直接重送。')
        total=len(m['plan']);done=m['finished']
        st.progress(min(1.,done/max(1,total)),text=progress_text(m,receipt,queue_state))
        cols=st.columns(5)
        for c,(label,val) in zip(cols,[('成功',m['counts']['SUCCESS']),('警示',m['counts']['WARNING']),('失敗',m['counts']['FAILED']),('阻擋',m['counts']['BLOCKED']),('未返回',max(0,total-done))]):c.metric(label,val)
        st.caption('本頁查核時間（台灣）：'+datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M:%S')+'；非 Worker 最後回報。')
        if st.button('立即重新核對遠端狀態（不派工）',key='h258r1_refresh'):
            clear_poll(st);st.rerun()
        if receipt:
            st.caption('本次派送：'+str(receipt.get('message') or '待核對')[:500])
            if receipt.get('auth_check'):st.caption('本次派工憑證核對：'+str(receipt['auth_check'])[:150])
        if request_id:
            st.caption('永久派工 ID：'+request_id)
            if discovery_msg:st.caption('專用 Run 定位：'+discovery_msg)
        if request_id:
            if receipt.get('message')=='使用者選擇歷史／待執行永久派工，非新派送':st.caption('目前檢視使用者選定的永久派工；未重新派送。')
            if not queue.get('available'):st.warning('永久派工回執目前無法查核；不以其他 Run 代替本次。')
            elif queue_state=='VERIFIED' and (not direct_request or row.get('_direct_verified') is True):st.success('永久派工已通過遠端工作回執驗收：'+str(queue_owner))
            elif queue_state=='VERIFIED':st.warning('永久派工紀錄為 VERIFIED，但本次最終回執尚未重新核實。')
            elif queue_state in ('INCOMPLETE','REVIEW_REQUIRED','EXPIRED'):st.warning('永久派工狀態：'+queue_state+'；未通過驗收或需查核。')
            else:st.info('永久派工狀態：'+queue_state+'；尚未完成遠端驗收。')
            if queue.get('available'):
                row=obj(queue.get('row'));journal=obj(row.get('jobs'))
                returned=sum(obj(v).get('state')=='RETURNED' for v in journal.values());started=sum(obj(v).get('state')=='STARTED' for v in journal.values())
                st.caption(f"永久工作履歷：已返回 {returned} 項／已開始未返回 {started} 項｜最後更新 {row.get('updated_at','—')}；返回不等於成功。")
                if not queue_owner and number(receipt.get('run_id')):st.caption('喚醒回應 ID：'+str(receipt['run_id'])+'（非已認領 Run）')
                if queue_state=='QUEUED':
                    if row.get('route')=='direct_r13':
                        if snap.get('status')=='completed':st.warning('本次專用 Run 已結束，但尚無認領證據；請核對啟動階段及日誌。')
                        elif snap.get('status')=='in_progress':st.info(m['title']+'；尚未確認業務工作已開始。')
                        else:st.info('專用人工派工已受理，等待 Actions 啟動／安全寫入鎖。中央例行 Worker 不會認領。')
                        if st.button('重新送出同一尚未認領派工（不新增批次）',key='h258r13_resubmit',disabled=bool(snap.get('status') in ACTIVE or ((number(probe) or probe is None) and not (full_scope and snap.get('available') and snap.get('status')=='completed')))):
                            from godpick_h258r13_direct import submit
                            from godpick_h249_queue import Store
                            cfg,auth_check,reason=dispatch_credentials(st)
                            if reason:
                                st.error('未重新送出：'+reason+'；'+auth_check);return
                            if (cfg['owner'],cfg['repo'])!=(owner,repo):
                                st.error('儲存庫已變更，請重新核對原永久派工。');return
                            ok,msg,details=submit(Store(cfg['token'],owner,repo),request_id);st.session_state['_r5_receipt']={**receipt,**details,'message':msg};st.info(msg);clear_poll(st);st.rerun()
                    else:st.info('舊版人工派工：等待原中央 Worker；不會中斷正在寫入的批次。')
                if direct_request and queue_state in ('CLAIMED','REVIEW_REQUIRED','EXECUTION_RECORDED') and m['state']=='completed':
                    st.warning(('本次專用 Run 已結束；舊回執仍待查核，但不阻擋新的固定14項派工。' if full_scope else '本次專用 Run 已結束；仍有未驗收的永久派工鎖。')+'已開始但未返回的工作可能有部分寫入，不會自動重跑。')
                    st.caption('請先在第08頁重新載入並核對 GitHub 權威紀錄（不要按儲存或刪除），再關閉本次未完成回執。此操作不執行股票更新。')
                    ack=st.checkbox('已查核本次 GitHub 日誌與權威資料，接受保留未返回項目為待查；僅關閉舊批次，不重跑',key='h258r16_close_ack_'+request_id)
                    if st.button('核對並關閉已終止的人工批次（解除舊鎖）',key='h258r16_close_'+request_id,disabled=not ack):
                        try:
                            from godpick_h258r13_direct import close_interrupted
                            from godpick_h249_queue import Store
                            if close_interrupted(Store(token,owner,repo),request_id,queue_owner,acknowledged=ack):
                                clear_poll(st);st.rerun()
                            else:st.warning('尚未確認同一 Run 最新 Attempt 已終止；保留安全鎖。')
                        except Exception as exc:st.warning('終止回執未確認：'+type(exc).__name__)
                elif not direct_request and queue_state in ('CLAIMED','REVIEW_REQUIRED','EXECUTION_RECORDED') and journal and all(obj(v).get('state')=='RETURNED' for v in journal.values()):
                    if st.button('核對前次已終止批次，結束未驗收回執（不重跑）',key='h258r5_close_returned'):
                        try:
                            from godpick_h249_queue import Store,close_returned_force
                            closed=close_returned_force(Store(token,owner,repo),request_id)
                            if closed:clear_poll(st);st.rerun()
                            else:st.warning('前次尚未確認終止；保留安全鎖。')
                        except Exception as exc:st.warning('前次回執未確認：'+type(exc).__name__)
                if (journal or row.get('result')) and (not snap.get('available') or not snap.get('progress')):
                    with st.expander('永久履歷（僅顯示本次回執，非最終驗收）',expanded=True):
                        results={v['job']:v['status'] for v in arr(row.get('result')) if isinstance(v,dict) and v.get('job') in labels and v.get('status') in RESULTS}
                        keys=list(dict.fromkeys([*journal,*results]))
                        st.dataframe([{'工作':labels.get(k,k),'永久履歷':obj(journal.get(k)).get('state','未進入處理器'),'工作回報':results.get(k,obj(journal.get(k)).get('status','執行中／未核實')),'耗時（秒）':obj(journal.get(k)).get('seconds','—'),'回執時間':obj(journal.get(k)).get('at','—')} for k in keys],hide_index=True,use_container_width=True)
        if number(rid):
            url=verified_run_url(api,snap,rid)
            if url:st.markdown(f'[本次 GitHub Run {rid}]({url})')
            else:
                st.warning('Run '+rid+' 尚未核實：'+str(snap.get('error') or '遠端查詢未確認')+'。404 不代表已取消或可安全重跑。')
                if api:st.markdown(f'[查看專用人工 Actions 清單](https://github.com/{owner}/{repo}/actions/workflows/godpick_manual_force_v191.yml)')
            if m['all_ok'] and (not request_id or queue_state=='VERIFIED'):st.success(m['title'])
            elif m['all_ok']:st.warning('本輪工作已返回，永久派工最終驗收尚未確認。')
            elif m['state']=='completed' or m['state']=='unknown':st.warning(m['title'])
            else:st.info(m['title'])
            if snap.get('preclaim'):st.caption('已核對本次專用 Run；尚未認領，不計為業務工作已執行。')
            detail=startup_detail(snap)
            if detail:st.caption(detail)
            if snap.get('failed_phase'):st.warning('Actions 未通過階段：'+snap['failed_phase'])
            st.caption(f"Attempt {snap.get('attempt','待確認')}｜{m['origin']}｜最後回報 {m['updated'] or '尚未取得'}")
            interrupted=[k for k,v in m['rows'].items() if v.get('status')=='INTERRUPTED']
            if interrupted:st.warning('已終止／返回待核：'+ '、'.join(labels.get(k,k) for k in interrupted)+'；停止執行計時，保留原回執。')
            running=[k for k,v in m['rows'].items() if v.get('status')=='RUNNING']
            if running:
                k=running[0];stamp=str(m['rows'][k].get('started_at') or '')
                try:
                    t=datetime.fromisoformat(stamp)
                    if t.tzinfo is None:t=t.replace(tzinfo=timezone(timedelta(hours=8)))
                    secs=max(0,int((datetime.now(timezone.utc)-t).total_seconds()))
                    elapsed=f'｜已執行 {secs//60} 分 {secs%60} 秒'
                except (ValueError,TypeError):elapsed=''
                st.info(('目前工作：'+labels.get(k,k)+elapsed) if m['state']=='in_progress' else ('最後開始但未返回：'+labels.get(k,k)+'｜遠端是否仍在執行尚未核實'))
                from godpick_h258r9_execution import valid_stage
                stage_name=m['rows'][k].get('stage')
                if valid_stage(k,stage_name):
                    st.caption('目前子任務：'+stage_name+'｜子任務開始 '+str(m['rows'][k].get('stage_at') or '未取得'))
                    if k=='macro_full':
                        from godpick_h258r9_execution import MACRO_BUDGET_SECONDS
                        st.caption(f'H258-R10 大盤共用查詢預算 {MACRO_BUDGET_SECONDS} 秒；只在安全階段停止新查詢，不強制終止寫入。')
                try:
                    last=datetime.fromisoformat(str(m['updated'] or '').replace('Z','+00:00'))
                    if last.tzinfo is None:last=last.replace(tzinfo=timezone(timedelta(hours=8)))
                    age=max(0,int((datetime.now(timezone.utc)-last).total_seconds()))
                    if age>=90 and m['state']=='in_progress':
                        st.warning(f'已 {age} 秒未取得新遠端階段回報；不等於 Worker 卡死。請核對本輪 Actions 日誌的 H258-R9 worker heartbeat（每15秒）及實際子任務。')
                except (ValueError,TypeError,NameError):pass
        else:
            if request_id:st.caption('等待永久佇列認領或核對回執，不使用其他批次代替。')
            elif receipt.get('not_started'):st.error('本次尚未派工：請依本次憑證或版本診斷修復後重新按下按鈕。')
            elif receipt.get('ok') or receipt.get('uncertain'):st.warning('派送狀態未取得確切Run ID；請查Actions，不會以其他批次冒充本次。')
            else:
                st.caption('目前未選取人工批次。')
                historical=obj(status.get('last_force_enabled_batch'))
                if historical.get('batch_mode')==MODE:
                    summary=obj(historical.get('summary'))
                    st.caption(f"最近共享歷史批次（非本次派工）：{historical.get('batch_id','—')}｜成功 {summary.get('success',0)}／警示 {summary.get('warning',0)}／失敗 {summary.get('failed',0)}／阻擋 {summary.get('blocked',0)}")
        # Always render, including dispatch/queue/preflight and temporarily
        # unavailable Actions. No completed work is inferred from elapsed time.
        total=len(m['plan']);done=m['finished']
        if receipt and not number(rid):
            if queue_state=='QUEUED':st.info('等待專用 Run 建立／啟動；尚未確認業務更新已開始。')
            elif queue_state=='CLAIMED':st.warning('已認領，但 Run 暫未核實；以同一永久回執為準。')
            elif not request_id and not receipt.get('not_started'):st.warning('派工未核實，尚未取得本次永久 ID。')
        with st.expander('本次逐項工作進度與結果',expanded=bool(receipt)):
            table=[]
            for i,k in enumerate(m['plan'],1):
                item=m['rows'].get(k,{});state=item.get('status')
                if not state:state='未派工' if not receipt or receipt.get('not_started') else '未開始／未回報' if m['state']=='completed' else '等待／未回報'
                if state=='INTERRUPTED':state='已中斷／待核'
                table.append({'順位':i,'工作':labels.get(k,k),'狀態':state,'秒數':item.get('seconds','—'),'訊息':str(item.get('message') or '')[:500]})
            if table:st.dataframe(table,hide_index=True,use_container_width=True,height=min(620,38*(len(table)+1)+8))
            row=obj(queue.get('row'))
            if queue.get('available') and row.get('_direct_returned_verified') is True:
                import pandas as pd
                doc=obj(row.get('_direct_result'));j=obj(row.get('jobs'))
                export=[{'回執通道':'獨立人工','永久派工ID':request_id,'Run_Attempt':doc.get('batch_id'),'本輪結束':doc.get('finished_at'),'整批驗收':row.get('state'),'工作ID':v['job'],'工作':labels.get(v['job'],v['job']),'最後執行':obj(j.get(v['job'])).get('at'),'最後狀態':v.get('status'),'正式封存':v.get('formal_seal_status',''),'最後訊息':v.get('message','')} for v in arr(doc.get('results'))]
                st.caption('H260-R17｜本次人工回執已逐項核對 Run／Attempt 及永久履歷；整批未通過不代表每項皆失敗。')
                if m.get('formal_seal_status')=='CONFIRMED':st.info('07 正式封存回執已確認（非交易授權）；其餘異常獨立保留。')
                st.download_button('下載本次人工14項完整回執 CSV',pd.DataFrame(export).to_csv(index=False).encode('utf-8-sig'),file_name='H260R17_manual_'+str(doc.get('batch_id','')).replace('.','_')+'.csv',mime='text/csv',key='h260r17_manual_export_'+request_id)

        if snap.get('progress_error') and not m['batch']:st.caption('尚未取得逐項遠端回報：'+str(snap['progress_error'])+'。若流程已完成，須核對永久履歷；不推測進度。')
        if busy:
            st.info(('可送出新的14項獨立派工並安全排隊；預設合併尚未認領的完整派工，舊批次保留查核。' if full_scope else ('已有人工批次排隊／執行中，已鎖定重複派送。' if number(probe) or m['state'] in ACTIVE else '本次永久派工尚未終結或遠端狀態未核實，已鎖定重複派送。'))+(f' 另有活動 Run {probe}。' if number(probe) and str(probe)!=rid else ''))
            if not request_id and number(probe) and str(probe)!=rid and st.button('切換查看目前活動人工批次',key='h250r6_follow_active'):
                st.session_state['_r5_receipt']={'ok':True,'run_id':str(probe),'manual_job':MODE,'message':'使用者選擇活動Run'};st.rerun()
        elif probe is None:st.warning(('活動批次未能查核；仍可嘗試建立新永久派工，須由GitHub確認：' if full_scope else '活動批次未能查核，暫停派送：')+str(probe_msg))

        if full_scope and token and part(owner) and part(repo):
            recovery=recent_requests(st,token,owner,repo)
        if full_scope and api:
            with st.expander('R24｜全部活動人工／中央批次（唯讀）',expanded=True):
                try:
                    from godpick_h258r24_activity import overview
                    cache=obj(st.session_state.get('_r24_overview'));tick=time.monotonic()
                    if cache.get('repo')!=(owner,repo) or tick-cache.get('at',-1000)>=15:
                        activity=overview(api,recovery.get('rows',[]));st.session_state['_r24_overview']={'repo':(owner,repo),'at':tick,'value':activity}
                    else:activity=cache['value']
                    table=[]
                    for x in activity['rows']:
                        status={'in_progress':'已啟動／階段待核','queued':'等待','pending':'等待','waiting':'等待','requested':'已請求'}.get(x['status'],x['status'])
                        if x['claimed']:status='已認領；業務回報'
                        if x['kind']=='人工' and not x['claimed'] and x['status']=='in_progress':status='預抓／初始化或寫入等待；未認領'
                        table.append({'通道':x['kind'],'Run ID':x['run'],'提交時間':x['created_at'],'狀態':status,'已返回':str(x['returned']) if x['returned'] is not None else '未核實','目前工作':'、'.join(labels.get(k,k) for k in x['running']) or '—','永久派工':x['request_id'] or '—'})
                    if table:st.dataframe(table,hide_index=True,use_container_width=True)
                    elif not activity['partial']:st.caption('未發現最近100筆清單中的活動批次。')
                    if activity['partial']:st.warning('部分活動清單未取得；不能據此判定無其他批次。')
                    st.caption('依實際建立時間顯示，非保證排隊順位。預抓不計入14項完成；未認領時不假設已執行。')
                    for x in activity['rows']:
                        if x['request_id'] and st.button('查看人工 Run '+x['run'],key='r24_follow_'+x['run']):
                            st.session_state['_r5_receipt']={'ok':True,'request_id':x['request_id'],'manual_job':MODE,'message':'使用者切換活動批次，非新派送'};clear_poll(st);st.rerun()
                except Exception as exc:st.caption('活動清單暫不可用：'+type(exc).__name__)
        if (full_scope or not request_id) and recovery.get('available'):
            # Explicit operator selection. The view is marked as historical/recovered
            # and no request is created, edited or claimed here.
            recent=list(reversed(recovery.get('rows',[])))[:10]
            if recent:
                with st.expander('查找最近永久派工（僅切換查看，不重新執行）',expanded=unknown_receipt):
                    for r in recent:
                        st.caption(f"{r['id']}｜{r['state']}｜認領 {r.get('owner') or '未認領'}｜{r['created_at']}")
                        if st.button('查看此永久派工',key='h258r1_view_'+r['id']):
                            st.session_state['_r5_receipt']={'ok':True,'request_id':r['id'],'manual_job':MODE,'message':'使用者選擇歷史／待執行永久派工，非新派送'}
                            clear_poll(st);st.rerun()
            if may_release_legacy(receipt,snap,probe,recovery):
                ack=st.checkbox('我已確認 Actions 沒有本次待執行工作，僅解除舊畫面追蹤（不會取消或重送工作）',key='h258r1_ack')
                if st.button('解除無法識別的舊 Run 追蹤',key='h250r6_ack_unknown',disabled=not ack):
                    st.session_state.pop('_r5_receipt',None);clear_poll(st);st.rerun()
        elif unknown_receipt and not recovery.get('available'):
            st.caption('永久佇列未確認；請查核遠端權限。' if full_scope else '永久佇列未確認，保留安全鎖；請查核遠端權限。')
        with st.expander('查看本次設定預計執行順序',expanded=False):
            for i,k in enumerate(plan,1):st.write(f'{i:02d}｜{labels.get(k,k)}')
        st.caption('人工進度每10秒自動核對；排隊與環境初始化也會顯示。遠端回報暫不可用時以同一派工永久工作履歷為準，或查看 GitHub Actions 逐項日誌。下方共用排程資訊不是本輪人工進度。')
    fragment=getattr(st,'fragment',None)
    if callable(fragment):fragment(run_every='10s')(body)()
    else:body()
