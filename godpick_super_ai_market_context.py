# -*- coding: utf-8 -*-
"""V183 Super-AI market/chip/ETF context service.

This module deliberately separates *data collection* from *trading inference*.
Missing/failed sources stay unknown; they are never converted to neutral zeroes.
Official sources are preferred:
- TWSE daily margin transactions (MI_MARGN)
- TPEx OpenAPI margin balance
- TAIFEX futures institutional positions and TXO Put/Call ratio
- Broad/technology ETF price breadth derived from normal market history service

The cache is persisted through the V183 durability coordinator.
"""
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure

from datetime import datetime, timedelta
from io import StringIO
import csv
from pathlib import Path
from typing import Any
import math
import re

import pandas as pd
import requests

try:
    from godpick_durability_service import persist_json_async
except Exception:
    persist_json_async = None

CONTEXT_VERSION = "super_ai_market_context_v183_20260811"
CACHE_FILE = "super_ai_market_context.json"
BASE_DIR = Path(__file__).resolve().parent

TWSE_MARGIN_URL = "https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN"
TPEX_MARGIN_URL = "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_margin_balance"
TPEX_MARGIN_REPORT_URL = "https://www.tpex.org.tw/web/stock/margin_trading/margin_balance/margin_bal_result.php"
TAIFEX_FUT_URL = "https://www.taifex.com.tw/cht/3/futContractsDateExcel"
TAIFEX_PC_URL = "https://www.taifex.com.tw/cht/3/pcRatioExcel"
ETF_CODES = ["0050", "006208", "0052", "00881"]


def _now() -> str:
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Taipei")).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _today() -> datetime:
    try:
        from zoneinfo import ZoneInfo
        return datetime.now(ZoneInfo("Asia/Taipei"))
    except Exception:
        return datetime.now()


def _safe_str(v: Any) -> str:
    if v is None:
        return ""
    try:
        if pd.isna(v):
            return ""
    except Exception:
        pass
    return str(v).strip()


def _num(v: Any, default: float | None = None) -> float | None:
    try:
        if v is None:
            return default
        s = str(v).strip().replace(",", "").replace("%", "")
        if not s or s.lower() in {"nan", "none", "null", "--", "-"}:
            return default
        x = float(s)
        return x if math.isfinite(x) else default
    except Exception:
        return default


def _find_key(row: dict[str, Any], aliases: list[str]) -> Any:
    for key in aliases:
        if key in row and _safe_str(row.get(key)):
            return row.get(key)
    norm = {re.sub(r"\s+", "", str(k)).lower(): v for k, v in row.items()}
    for alias in aliases:
        a = re.sub(r"\s+", "", alias).lower()
        for key, val in norm.items():
            if a == key or a in key:
                if _safe_str(val):
                    return val
    return None


def _last_completed_trade_date(now: datetime | None = None) -> datetime:
    dt = now or _today()
    d = dt
    # During a trading day use previous business day for end-of-day credit data;
    # after 21:30 allow today's margin publication to be attempted.
    if is_session(d) and (d.hour < 21 or (d.hour == 21 and d.minute < 30)):
        d -= timedelta(days=1)
    while not is_session(d):
        d -= timedelta(days=1)
    return d


def _parse_twse_margin_payload(payload: dict[str, Any]) -> tuple[dict[str, dict[str, Any]], dict[str, Any]]:
    stock_map: dict[str, dict[str, Any]] = {}
    market: dict[str, Any] = {}
    # New/legacy TWSE JSONs may expose creditList plus tables; support both.
    credit_fields = payload.get("creditFields") or []
    credit_list = payload.get("creditList") or []
    if credit_fields and credit_list:
        for values in credit_list:
            row = dict(zip(credit_fields, values))
            item = _safe_str(row.get("項目"))
            if "融資金額" in item:
                prev = _num(row.get("前日餘額")); cur = _num(row.get("今日餘額"))
                market["上市融資金額前日仟元"] = prev
                market["上市融資金額今日仟元"] = cur
                market["上市融資金額增減仟元"] = (cur-prev) if cur is not None and prev is not None else None
            elif item.startswith("融資"):
                prev = _num(row.get("前日餘額")); cur = _num(row.get("今日餘額"))
                market["上市融資張數前日"] = prev; market["上市融資張數今日"] = cur
                market["上市融資張數增減"] = (cur-prev) if cur is not None and prev is not None else None
            elif item.startswith("融券"):
                prev = _num(row.get("前日餘額")); cur = _num(row.get("今日餘額"))
                market["上市融券張數前日"] = prev; market["上市融券張數今日"] = cur
                market["上市融券張數增減"] = (cur-prev) if cur is not None and prev is not None else None
    for table in payload.get("tables") or []:
        fields = table.get("fields") or []
        data = table.get("data") or []
        if not fields or not data:
            continue
        if not any("代號" in _safe_str(x) or "證券代號" in _safe_str(x) for x in fields):
            continue
        # Duplicate Chinese labels occur for margin and short blocks. Position is
        # more stable than dict(zip(...)) in this official report.
        for values in data:
            if not values:
                continue
            code = _safe_str(values[0])
            if not re.fullmatch(r"\d{4,6}", code):
                continue
            vals = [_num(x) for x in values]
            # Typical order: code/name + 6 margin + 6 short + offset/note.
            margin_prev = vals[5] if len(vals) > 6 else None
            margin_cur = vals[6] if len(vals) > 6 else None
            short_prev = vals[11] if len(vals) > 12 else None
            short_cur = vals[12] if len(vals) > 12 else None
            stock_map[code] = {
                "市場別": "上市",
                "融資前日餘額張": margin_prev,
                "融資今日餘額張": margin_cur,
                "融資增減張": (margin_cur-margin_prev) if margin_cur is not None and margin_prev is not None else None,
                "融券前日餘額張": short_prev,
                "融券今日餘額張": short_cur,
                "融券增減張": (short_cur-short_prev) if short_cur is not None and short_prev is not None else None,
                "來源": "TWSE_MI_MARGN",
            }
    return stock_map, market


def _official_read_error(exc):
    status = getattr(getattr(exc, "response", None), "status_code", None)
    if type(status) is int and 100 <= status <= 599:
        return f"HTTP_{status}"
    if isinstance(exc, requests.exceptions.SSLError): return "TLS_ERROR"
    if isinstance(exc, (requests.exceptions.Timeout, TimeoutError)): return "Timeout"
    if isinstance(exc, requests.exceptions.ConnectionError): return "ConnectionError"
    return "PARSE"


def fetch_twse_margin(date: datetime | None = None, *, timeout: int = 12) -> tuple[dict[str, dict[str, Any]], dict[str, Any], str]:
    d = date or _last_completed_trade_date()
    for attempt in range(2):
        try:
            r = requests.get(TWSE_MARGIN_URL, params={"date": d.strftime("%Y%m%d"), "selectType": "STOCK", "response": "json"}, timeout=(5, timeout), headers={"User-Agent": "Mozilla/5.0"})
            r.raise_for_status()
            payload = r.json()
            stock_map, market = _parse_twse_margin_payload(payload if isinstance(payload, dict) else {})
            # Do not stamp a fresh market day on a source returning zero valid rows.
            if stock_map:
                from godpick_h190_market_archive import _date_evidence
                expected=d.strftime("%Y-%m-%d")
                seen=_date_evidence(payload,{})
                if not seen:
                    for table in payload.get('tables') or []:
                        if isinstance(table,dict):seen.update(_date_evidence(payload,table))
                if seen!={expected}:return {},{},'TWSE margin response DATE_UNVERIFIED'
                market["TWSE融資券資料日期"] = expected
            return stock_map, market, f"TWSE margin {len(stock_map)}"
        except Exception as exc:
            code = _official_read_error(exc)
            if attempt == 0 and code in {"Timeout", "ConnectionError", "HTTP_408", "HTTP_500", "HTTP_502", "HTTP_503", "HTTP_504"}:
                continue
            return {}, {}, f"TWSE margin failed: {code}"
    return {}, {}, "TWSE margin failed: MISSING"


def _parse_tpex_margin_rows(rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Exact official balance aliases; missing/duplicate/invalid rows never count as coverage."""
    from collections import Counter
    from godpick_h190_market_archive import _day
    def exact(row, aliases):
        norm = {re.sub(r"\s+", "", str(k)).lower(): v for k, v in row.items()}
        values = [norm[re.sub(r"\s+", "", k).lower()] for k in aliases
                  if re.sub(r"\s+", "", k).lower() in norm]
        if not values: return None
        # Conflicting aliases do not silently win by position.
        if any(_safe_str(v).replace(',', '') != _safe_str(values[0]).replace(',', '') for v in values[1:]): return None
        return values[0]
    out={}; seen=Counter()
    for row in rows:
        if not isinstance(row, dict): continue
        code=_safe_str(exact(row,["SecuritiesCompanyCode","股票代號","證券代號","代號","Code"]))
        if not re.fullmatch(r"\d{4,6}",code): continue
        seen[code]+=1
        if seen[code]>1: out.pop(code,None); continue
        aliases=(
            ["MarginPurchaseBalancePreviousDay","MarginPurchaseYesterdayBalance","融資前日餘額","融資前日餘額張","前資餘額"],
            ["MarginPurchaseBalance","MarginPurchaseTodayBalance","融資今日餘額","融資餘額","融資今日餘額張","資餘額"],
            ["ShortSaleBalancePreviousDay","ShortSaleYesterdayBalance","融券前日餘額","融券前日餘額張","前券餘額"],
            ["ShortSaleBalance","ShortSaleTodayBalance","融券今日餘額","融券餘額","融券今日餘額張","券餘額"])
        vals=[_num(exact(row,x)) for x in aliases]
        if any(v is None or v<0 or not v.is_integer() for v in vals): continue
        m_prev,m_cur,s_prev,s_cur=vals
        day_raw=exact(row,["Date","資料日期","日期","dataDate","reportDate"])
        try: day=_day(day_raw) if day_raw is not None else ''
        except ValueError: continue
        out[code]={"市場別":"上櫃","融資前日餘額張":m_prev,"融資今日餘額張":m_cur,"融資增減張":m_cur-m_prev,
                   "融券前日餘額張":s_prev,"融券今日餘額張":s_cur,"融券增減張":s_cur-s_prev,
                   "來源":"TPEX_OPENAPI_MARGIN","資料日期":day}
    return out


def _margin_date_bound_rows(rows, day, report_dates):
    """A report title can bind undated rows; explicit row dates must agree.
    Never overwrite a contradictory response date with the requested date.
    """
    from godpick_h190_market_archive import _day
    if report_dates and report_dates != {day}:return {}
    date_keys={'date','資料日期','日期','datadate','reportdate'}
    normalized=[]
    for row in rows:
        if not isinstance(row,dict):return {}
        # Ignore non-security totals; malformed securities still fail parser.
        code=_safe_str(next((row[k] for k in row if re.sub(r'\s+','',str(k)).lower() in {'securitiescompanycode','股票代號','證券代號','代號','code'}),''))
        if not re.fullmatch(r'\d{4,6}',code):continue
        ds=[]; clean={}
        for k,v in row.items():
            if re.sub(r'\s+','',str(k)).lower() in date_keys:
                try:ds.append(_day(v))
                except (ValueError,TypeError):return {}
            else:clean[k]=v
        if (ds and set(ds)!={day}) or (not ds and report_dates!={day}):return {}
        clean['Date']=day;normalized.append(clean)
    return _parse_tpex_margin_rows(normalized)


def _dated_tpex_report(payload, day):
    """Accept only named report columns and response-side date."""
    from godpick_h190_market_archive import _date_evidence
    if not isinstance(payload,dict) or str(payload.get('stat','')).lower() not in ('','ok'): return {}
    candidates=[]
    for table in payload.get('tables') or [payload]:
        if not isinstance(table,dict): continue
        fields=table.get('fields') or table.get('headers') or []
        data=table.get('data') or table.get('aaData') or []
        if not fields or not data or len(set(map(str,fields)))!=len(fields): continue
        try:dates=_date_evidence(payload,table)
        except (ValueError,TypeError):continue
        rows=[dict(zip(fields,v)) for v in data if isinstance(v,(list,tuple)) and len(v)==len(fields)]
        out=_margin_date_bound_rows(rows,day,dates)
        if out:candidates.append(out)
    if len(candidates)!=1:return {}
    return {k:dict(v,來源='TPEX_OFFICIAL_DATED_MARGIN_REPORT') for k,v in candidates[0].items()}


def _dated_tpex_csv(content,day):
    """Official CSV may carry the report date in a title rather than each row.
    Only a named header, an explicitly dated report or dated rows can bind it.
    Do not accept arbitrary footer dates, HTML error pages or a mixed-day report.
    """
    from godpick_h190_market_archive import _date_evidence
    if not isinstance(content,bytes) or not content or len(content)>8_000_000:return {}
    for encoding in ('utf-8-sig','cp950'):
        try:text=content.decode(encoding);break
        except UnicodeDecodeError:continue
    else:return {}
    try:
        rows=list(csv.reader(StringIO(text),strict=True))
        if len(rows)>20000:return {}
        headers=[]
        for i,row in enumerate(rows[:16]):
            fields=[re.sub(r'\s+','',str(x)).lower() for x in row]
            if any(x in fields for x in ('代號','股票代號','證券代號','securitiescompanycode','code')) and len(fields)>=5 and len(set(fields))==len(fields):headers.append(i)
        if len(headers)!=1:return {}
        i=headers[0];fields=rows[i];dates=set()
        for row in rows[:i]:
            line=' '.join(row).strip()
            if '上櫃' in line and '融資融券餘額' in line or re.match(r'^資料日期\s*[:：]?',line):
                dates.update(_date_evidence({'title':line},{}))
                # Some CSV exports use a compact date in the labelled date cell.
                if re.match(r'^資料日期',line):
                    from godpick_h190_market_archive import _day
                    for token in re.findall(r'(?<!\d)\d{7,8}(?!\d)',line):dates.add(_day(token))
        # Only structurally valid security rows are accepted. Footer lines do
        # not participate in date proof, and a conflicting row is never ignored.
        values=[dict(zip(fields,row)) for row in rows[i+1:] if len(row)==len(fields)]
        out=_margin_date_bound_rows(values,day,dates)
        return {k:dict(v,來源='TPEX_OFFICIAL_DATED_MARGIN_CSV') for k,v in out.items()}
    except (ValueError,TypeError,csv.Error):return {}


def _tpex_day(rows):
    days={r.get('資料日期') for r in rows.values()}
    return next(iter(days)) if len(days)==1 and None not in days and '' not in days else ''


def fetch_tpex_margin(*, timeout: int = 12, expected_day: str | None = None) -> tuple[dict[str, dict[str, Any]], str]:
    # Keep all production date and coverage gates. At most five HTTP requests;
    # a final recovery probe is allowed only after transport-only failures.
    headers={"User-Agent":"Mozilla/5.0","Accept":"application/json","Cache-Control":"no-cache"}
    if expected_day is not None:
        d=datetime.fromisoformat(expected_day)
        if d.date().isoformat()!=expected_day:raise ValueError('invalid expected margin date')
        roc=f'{d.year-1911}/{d.month:02d}/{d.day:02d}'
    diagnostics=[]; errors=[];best={};requests_made=0;rejected=False
    transient={'Timeout','ConnectionError','HTTP_408','HTTP_500','HTTP_502','HTTP_503','HTTP_504'}
    def error(label,exc):
        nonlocal rejected
        code=_official_read_error(exc);errors.append(code);diagnostics.append(label+' '+code)
        if code in ('HTTP_401','HTTP_403','HTTP_429','TLS_ERROR'):rejected=True
        return code
    def choose(out):
        nonlocal best
        if _tpex_day(out)==expected_day and len(out)>len(best):best=out
        return _tpex_day(out)==expected_day and len(out)>=30
    def openapi():
        nonlocal requests_made
        requests_made+=1
        r=requests.get(TPEX_MARGIN_URL,timeout=(5,timeout),headers=headers)
        r.raise_for_status();rows=r.json()
        if isinstance(rows,dict):rows=rows.get('data') or rows.get('aaData') or []
        rows=rows if isinstance(rows,list) else []
        return _margin_date_bound_rows(rows,expected_day,set()) if expected_day is not None else _parse_tpex_margin_rows(rows)
    for attempt in range(2):
        try:
            out=openapi();day=_tpex_day(out)
            if expected_day is None or choose(out):
                return out,f"TPEx margin {len(out)}｜資料日 {day or '未核實'}"+('｜逾時後成功' if attempt else '')
            diagnostics.append(f'OpenAPI {len(out)}檔／日期 {day or "未核實"}');errors.append('EVIDENCE_PENDING');break
        except Exception as exc:
            code=error('OpenAPI',exc)
            if rejected or (expected_day is None and code!='Timeout'):break
            if attempt==0 and code in transient:continue
            break
    if expected_day is None or rejected:return best,'TPEx margin failed: '+'；'.join(diagnostics)
    for mode in ('json','data','csv'):
        # When every previous request was a transport failure, the fifth request
        # is better spent on a fresh OpenAPI probe than another representation
        # on the same report URL. No extra probe on denied/rate-limited sources.
        if requests_made>=5 or rejected:break
        if mode=='csv' and errors and all(x in transient for x in errors):break
        try:
            requests_made+=1
            resp=requests.get(TPEX_MARGIN_REPORT_URL,params={'l':'zh-tw','d':roc,'o':mode},timeout=(5,timeout),headers=headers if mode=='json' else {'User-Agent':'Mozilla/5.0','Accept':'text/csv'})
            resp.raise_for_status()
            out=_dated_tpex_report(resp.json(),expected_day) if mode=='json' else _dated_tpex_csv(resp.content,expected_day)
            if choose(out):
                label='指定日備援' if mode=='json' else 'CSV備援'
                return out,f'H258R7 TPEx官方{label} {len(out)}檔／{expected_day}'
            diagnostics.append(f'{mode} 備援 {len(out)}檔，未通過日期／欄位／覆蓋核實');errors.append('EVIDENCE_PENDING')
        except Exception as exc:error(mode+'備援',exc)
    if not rejected and requests_made<5 and errors and all(x in transient for x in errors):
        try:
            out=openapi()
            if choose(out):return out,f'H260R21 TPEx官方限次恢復成功 {len(out)}檔／{expected_day}'
            diagnostics.append(f'限次恢復 {len(out)}檔，未通過日期／覆蓋核實')
        except Exception as exc:error('限次恢復',exc)
    if best:return best,'H258R7 TPEx部分有效｜'+'；'.join(diagnostics)
    return {},'H258R7 TPEx margin failed｜'+'；'.join(diagnostics)


def _flatten_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if isinstance(out.columns, pd.MultiIndex):
        out.columns = ["|".join(_safe_str(x) for x in tup if _safe_str(x)) for tup in out.columns]
    else:
        out.columns = [_safe_str(x) for x in out.columns]
    return out


def fetch_taifex_context(*, timeout: int = 12, legacy_fallback: bool = True) -> tuple[dict[str, Any], list[str]]:
    # H158: official schema-controlled OpenAPI before the legacy HTML/Excel parser.
    # Legacy data is research-only: positional HTML columns must not certify OI.
    from godpick_h158_taifex_openapi import fetch_taifex_openapi, complete
    api_result, api_diag = fetch_taifex_openapi(timeout=timeout)
    if complete(api_result):
        return api_result, api_diag
    # H188 unattended jobs use the typed official OpenAPI only. The old
    # pcRatioExcel/futContractsDateExcel endpoints can return XLS rather than
    # HTML and are not verifiable official position records. Preserve the old
    # manual research fallback, but do not burn scheduled time on it.
    if not legacy_fallback:
        return api_result, api_diag + ["H188期交所官方來源不完整；略過舊版Excel/HTML備援，保留未驗證"]
    result: dict[str, Any] = {}
    diag: list[str] = []
    try:
        r = requests.get(TAIFEX_PC_URL, timeout=(5, timeout), headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        pc_df = next((t for t in tables if t.shape[1] >= 7 and any("日期" in _safe_str(c) for c in (t.columns if not isinstance(t.columns, pd.MultiIndex) else t.columns.get_level_values(-1)))), None)
        if pc_df is not None and not pc_df.empty:
            pc_df = _flatten_columns(pc_df)
            row = pc_df.iloc[0].to_dict()
            result["PCR成交量比%"] = _num(_find_key(row, ["買賣權成交量比率%", "成交量比率"]))
            result["PCR未平倉量比%"] = _num(_find_key(row, ["買賣權未平倉量比率%", "未平倉量比率"]))
            result["TAIFEX_PCR資料日期"] = _safe_str(_find_key(row, ["日期"]))
            diag.append("TAIFEX PCR OK")
    except Exception as exc:
        diag.append(f"TAIFEX PCR failed: {exc}")
    try:
        r = requests.get(TAIFEX_FUT_URL, timeout=(5, timeout), headers={"User-Agent": "Mozilla/5.0"})
        r.raise_for_status()
        tables = pd.read_html(StringIO(r.text))
        found = False
        for t in tables:
            t = _flatten_columns(t)
            if t.empty: continue
            for _, sr in t.iterrows():
                blob = "|".join(_safe_str(v) for v in sr.tolist())
                if "臺股期貨" in blob and "外資" in blob:
                    nums = [_num(v) for v in sr.tolist()]
                    nums = [x for x in nums if x is not None]
                    # TAIFEX table's last quantity-like net OI is the most useful
                    # robust field; exact column names vary with multiindex HTML.
                    if len(nums) >= 6:
                        result["外資臺指期未平倉淨口數"] = nums[-2] if len(nums) >= 2 else nums[-1]
                    result["TAIFEX期貨資料文字"] = blob[:300]
                    found = True; break
            if found: break
        diag.append("TAIFEX futures OK" if found else "TAIFEX futures row not found")
    except Exception as exc:
        diag.append(f"TAIFEX futures failed: {exc}")
    # H158: do not let the old positional guess impersonate official TX net OI.
    # The source remains visible only as unverified fallback context.
    if result:
        diag.append("舊版 HTML/Excel 備援屬研究線索，非正式TAIFEX認證來源")
        result["來源"] = "TAIFEX_LEGACY_UNVERIFIED"
    if api_result:
        api_result.update({k: v for k, v in result.items() if k not in api_result and k not in {"來源", "外資臺指期未平倉淨口數"}})
        return api_result, api_diag + diag
    return result, api_diag + diag


def _history_score(df: pd.DataFrame) -> dict[str, Any]:
    if df is None or not isinstance(df, pd.DataFrame) or df.empty:
        return {"score": None, "ret5": None, "ret20": None, "last": None, "date": ""}
    work = df.copy()
    close_col = next((c for c in ["收盤價", "Close", "close"] if c in work.columns), None)
    date_col = next((c for c in ["日期", "Date", "date"] if c in work.columns), None)
    if not close_col:
        return {"score": None, "ret5": None, "ret20": None, "last": None, "date": ""}
    close = pd.to_numeric(work[close_col], errors="coerce").dropna()
    if close.empty:
        return {"score": None, "ret5": None, "ret20": None, "last": None, "date": ""}
    last = float(close.iloc[-1])
    def ret(n):
        return (last / float(close.iloc[-1-n]) - 1) * 100 if len(close) > n and float(close.iloc[-1-n]) > 0 else None
    r5, r20 = ret(5), ret(20)
    score = 50.0
    if r5 is not None: score += max(-20, min(20, r5 * 3.0))
    if r20 is not None: score += max(-20, min(20, r20 * 1.2))
    date_text = _safe_str(work[date_col].iloc[-1]) if date_col else ""
    return {"score": round(max(0,min(100,score)),1), "ret5": r5, "ret20": r20, "last": last, "date": date_text}


def fetch_etf_context() -> tuple[dict[str, Any], list[str]]:
    result: dict[str, Any] = {"ETFs": {}}
    diag: list[str] = []
    try:
        from utils import get_history_data
    except Exception as exc:
        return result, [f"ETF history service unavailable: {exc}"]
    now = _today(); start = (now - timedelta(days=80)).strftime("%Y-%m-%d"); end = now.strftime("%Y-%m-%d")
    scores=[]
    for code in ETF_CODES:
        try:
            df = get_history_data(code, code, "上市", start_date=start, end_date=end)
            info = _history_score(df)
            result["ETFs"][code] = info
            if info.get("score") is not None: scores.append(float(info["score"]))
        except Exception as exc:
            result["ETFs"][code] = {"score": None, "error": str(exc)}
    result["ETF市場確認分"] = round(sum(scores)/len(scores),1) if scores else None
    result["ETF有效檔數"] = len(scores)
    diag.append(f"ETF context {len(scores)}/{len(ETF_CODES)}")
    return result, diag


def _r16_current_verified(payload, now):
    """Only accept the exact required margin and TAIFEX sessions; never promote old cache."""
    from godpick_h166_operational_readiness import context_evidence
    if not isinstance(payload, dict): return False
    if (payload.get('source_coverage') or {}).get('margin_schema')!='H258R7_DATED_BOTH_MARKETS':return False
    try:
        e = context_evidence(payload, now=now)
        return bool(e['verified'] and e['margin_day']==e['tpex_margin_day']==e['margin_expected_day']
                    and e['pcr_day']==e['futures_day']==e['taifex_expected_day'])
    except (ValueError, TypeError, KeyError): return False


def _r16_remote_verified(now):
    """Read current and at most four historical *state* commits. Hash binds each
    payload to its own sidecar. Never use an old date, unsigned local cache,
    or arbitrary GitHub paths. A historical payload must be republished/read back.
    """
    try:
        import godpick_persistence_service as p
        cfg=p.github_config()
        if not cfg.get('token'): return None, None, 'NO_AUTHORITY'
        state_path=p._state_file_for(CACHE_FILE)
        headers=p._github_headers(cfg['token'])
        def read(path, ref):
            r=requests.get(p._github_url(path),headers={**headers,'Accept':'application/vnd.github.raw+json','Cache-Control':'no-cache'},
                           params={'ref':ref},timeout=(4,8))
            if r.status_code!=200: return None
            v=r.json()
            return v if isinstance(v,dict) else None
        def candidate(ref):
            state=read(state_path,ref)
            if not state or not state.get('payload_hash'):return None,None
            payload=read(CACHE_FILE,ref)
            if not payload or not p._state_is_valid(payload,state) or not _r16_current_verified(payload,now):return None,None
            return payload,state
        payload,state=candidate(cfg['branch'])
        if payload is not None:return payload,state,'CURRENT'
        r=requests.get(f"https://api.github.com/repos/{cfg['owner']}/{cfg['repo']}/commits",headers=headers,
                       params={'sha':cfg['branch'],'path':state_path,'per_page':4},timeout=(4,8))
        if r.status_code!=200:return None,None,'HISTORY_UNAVAILABLE'
        history=r.json()
        for item in (history[:4] if isinstance(history,list) else []):
            ref=item.get('sha','') if isinstance(item,dict) else ''
            if not re.fullmatch(r'[0-9a-f]{40}',ref):continue
            payload,state=candidate(ref)
            if payload is not None:return payload,state,'HISTORY'
        return None,None,'NO_CURRENT_PROOF'
    except Exception:
        return None,None,'READ_UNAVAILABLE'


def refresh_super_ai_market_context(*, fetch_etf: bool = False, unattended: bool = False) -> tuple[dict[str, Any], list[str]]:
    diagnostics: list[str] = []
    # Pin the expected margin date once for both markets.
    clock=_today()
    expected=_last_completed_trade_date(clock).date().isoformat()
    twse_map, twse_market, msg = fetch_twse_margin(date=datetime.fromisoformat(expected)); diagnostics.append(msg)
    tpex_map, msg = fetch_tpex_margin(expected_day=expected); diagnostics.append(msg)
    tpex_day=_tpex_day(tpex_map)
    if tpex_day!=expected:
        tpex_map={};tpex_day=''
    twse_market=dict(twse_market)
    twse_market['TPEx融資券資料日期']=tpex_day
    taifex, msgs = fetch_taifex_context(legacy_fallback=not unattended); diagnostics.extend(msgs)
    etf, msgs = fetch_etf_context() if fetch_etf else ({"ETFs": {}, "ETF市場確認分": None, "ETF有效檔數": 0}, ["ETF live refresh skipped; use cached/context history"])
    diagnostics.extend(msgs)
    margin = dict(twse_map); margin.update(tpex_map)
    context = {
        "version": CONTEXT_VERSION,
        "updated_at": _now(),
        "margin_by_stock": margin,
        "market_margin": twse_market,
        "source_coverage": {
            "margin_schema": "H258R7_DATED_BOTH_MARKETS",
            "TWSE融資券檔數": len(twse_map),
            "TPEx融資券檔數": len(tpex_map),
            "TPEx來源狀態": "VERIFIED_ROWS" if tpex_map else "MISSING_OR_TIMEOUT",
            "TPEx資料日": tpex_day,
        },
        "taifex": taifex,
        "etf": etf,
        "source_diagnostics": diagnostics,
        "provenance": {
            "TWSE融資融券": TWSE_MARGIN_URL,
            "TPEx融資融券": TPEX_MARGIN_REPORT_URL if any(v.get("來源") in ("TPEX_OFFICIAL_DATED_MARGIN_REPORT","TPEX_OFFICIAL_DATED_MARGIN_CSV") for v in tpex_map.values()) else TPEX_MARGIN_URL,
            "TAIFEX期貨": "https://www.taifex.com.tw/cht/3/futContractsDate" if (taifex.get("H243來源") or {}).get("TAIFEX期貨資料日期") == "OFFICIAL_HTML" else "https://openapi.taifex.com.tw/v1/MarketDataOfMajorInstitutionalTradersDetailsOfFuturesContractsBytheDate",
            "TAIFEX_PCR": "https://www.taifex.com.tw/cht/3/pcRatio" if (taifex.get("H243來源") or {}).get("TAIFEX_PCR資料日期") == "OFFICIAL_HTML" else "https://openapi.taifex.com.tw/v1/PutCallRatio",
            "ETF": "TWSE/TPEx price history via existing history service",
        },
    }
    # H188: do not destroy the last usable authority with a blank HTTP run.
    # Neither a 200/empty response nor an async queue is proof of persistence.
    any_source = bool(margin or taifex or etf.get("ETF有效檔數"))
    if not any_source and not unattended:
        previous = load_super_ai_market_context()
        if previous.get("margin_by_stock") or previous.get("taifex") or (previous.get("etf") or {}).get("ETFs"):
            previous = dict(previous)
            previous["h188_refresh"] = {"status": "RETAINED_PREVIOUS", "attempted_at": context["updated_at"],
                                         "diagnostics": diagnostics[-20:], "persistence": "UNCHANGED"}
            return previous, diagnostics + ["H188本次官方來源皆未取得有效資料：保留原始快照，不覆蓋舊資料"]
        context["h188_refresh"] = {"status": "NO_VALID_EVIDENCE", "persistence": "NOT_SAVED"}
        return context, diagnostics + ["H188來源皆無效且無歷史快照，未寫入空白資料"]
    # R16: partial refreshes are diagnostics, not a replacement for official authority.
    # Recover a complete same-session verified GitHub snapshot when available.
    if not _r16_current_verified(context,clock):
        prior,state,kind=_r16_remote_verified(clock)
        diagnostics.append('H260R16 SUPERAI_RECOVERY '+kind)
        if prior is None:
            context['h188_refresh']={'status':'PARTIAL_NOT_PUBLISHED','persistence':'NOT_SAVED','recovery':kind}
            return context,diagnostics+['H260R16 不完整官方情境未覆蓋既有權威；等待有效補證']
        if not _r16_current_verified(prior,_today()):
            context['h188_refresh']={'status':'PARTIAL_NOT_PUBLISHED','persistence':'NOT_SAVED','recovery':'CLOCK_CHANGED'}
            return context,diagnostics+['H260R16 SUPERAI_RECOVERY CLOCK_CHANGED']
        context=dict(prior)
        if kind=='CURRENT':
            # Remote payload and state are already verified. Restore only local cache;
            # never re-submit an unchanged complete remote snapshot.
            try:
                import godpick_persistence_service as p
                a,_=p.write_local_json_atomic(CACHE_FILE,prior)
                b,_=p.write_local_json_atomic(p._state_file_for(CACHE_FILE),state) if a else (False,'')
                context['h188_refresh']={'status':'REUSED_VERIFIED_CURRENT','persistence':'REMOTE_CONFIRMED' if a and b else 'REMOTE_UNCONFIRMED','recovery':kind}
            except Exception:
                context['h188_refresh']={'status':'REUSED_VERIFIED_CURRENT','persistence':'REMOTE_UNCONFIRMED','recovery':kind}
            return context,diagnostics
        # The remote head may already have been overwritten by an earlier version.
        # Restore verified same-day historical payload via the existing durable writer.
        unattended=True
    # If the release-window boundary changed during a slow read, do not publish.
    if not _r16_current_verified(context,_today()):
        context['h188_refresh']={'status':'PARTIAL_NOT_PUBLISHED','persistence':'NOT_SAVED','recovery':'CLOCK_CHANGED'}
        return context,diagnostics+['H260R16 SUPERAI_RECOVERY CLOCK_CHANGED']
    if unattended:
        try:
            from godpick_durability_service import persist_json_permanent
            confirmed, persist_msg = persist_json_permanent(
                CACHE_FILE, context, reason="H188 scheduled official market context", require_remote=True)
            context["h188_refresh"] = {"status": "NEW_PARTIAL_OR_COMPLETE", "persistence":
                "REMOTE_CONFIRMED" if confirmed else "REMOTE_UNCONFIRMED", "message": persist_msg[:600]}
            diagnostics.append("H188排程正式保存：" + ("遠端已確認" if confirmed else "未取得GitHub/Firestore遠端確認") + "｜" + persist_msg[:200])
        except Exception as exc:
            context["h188_refresh"] = {"status": "NEW_PARTIAL_OR_COMPLETE", "persistence": "FAILED",
                                        "message": f"{type(exc).__name__}:{str(exc)[:250]}"}
            diagnostics.append("H188排程保存失敗：" + str(exc)[:200])
    elif callable(persist_json_async):
        queued, note = persist_json_async(CACHE_FILE, context, reason="V183 SuperAI market context refresh")
        context["h188_refresh"] = {"status": "NEW_PARTIAL_OR_COMPLETE", "persistence":
            "LOCAL_QUEUED" if queued else "FAILED", "message": note[:400]}
    else:
        import json
        (BASE_DIR/CACHE_FILE).write_text(json.dumps(context, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        context["h188_refresh"] = {"status": "NEW_PARTIAL_OR_COMPLETE", "persistence": "LOCAL_ONLY"}
    return context, diagnostics


def load_super_ai_market_context() -> dict[str, Any]:
    try:
        import json
        p=BASE_DIR/CACHE_FILE
        if p.exists():
            data=json.loads(p.read_text(encoding="utf-8-sig"))
            if isinstance(data, dict): return data
    except Exception:
        pass
    return {"version": CONTEXT_VERSION, "updated_at": "", "margin_by_stock": {}, "market_margin": {}, "taifex": {}, "etf": {}, "source_diagnostics": ["context cache missing"]}


__all__ = ["CONTEXT_VERSION", "CACHE_FILE", "load_super_ai_market_context", "refresh_super_ai_market_context", "fetch_twse_margin", "fetch_tpex_margin", "fetch_taifex_context", "fetch_etf_context"]
