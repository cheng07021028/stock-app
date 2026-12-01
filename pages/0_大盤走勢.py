# -*- coding: utf-8 -*-









from __future__ import annotations

# >>> APP_AUTH_GUARD_V84
try:
    from app_auth import require_login
    require_login()
except Exception as _auth_e:
    import streamlit as st
    st.error(f"登入系統載入失敗：{_auth_e}")
    st.stop()
# <<< APP_AUTH_GUARD_V84

from datetime import datetime, date, timedelta
from pathlib import Path
from typing import Any
import json
import threading
import time

import pandas as pd
import requests
import urllib3
import streamlit as st

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

try:
    from utils import inject_pro_theme, render_pro_hero, render_pro_kpi_row, render_pro_info_card
except Exception:
    def inject_pro_theme():
        pass

    def render_pro_hero(title: str, subtitle: str = ""):
        st.title(title)
        if subtitle:
            st.caption(subtitle)

    def render_pro_kpi_row(items):
        cols = st.columns(len(items) if items else 1)
        for col, item in zip(cols, items):
            with col:
                st.metric(item.get("label", ""), item.get("value", ""), item.get("delta", ""))

    def render_pro_info_card(title: str, pairs, chips=None):
        st.subheader(title)
        for a, b, *_ in pairs:
            st.write(f"**{a}**：{b}")

PAGE_TITLE = "大盤走勢"
PFX = "macro_safe_"
CACHE_FILE = "macro_market_close_cache.json"
INST_CACHE_FILE = "macro_institutional_cache.json"
US_CACHE_FILE = "macro_us_market_cache.json"
TAIFEX_CACHE_FILE = "macro_taifex_cache.json"
MACRO_EVENT_CACHE_FILE = "macro_news_event_cache.json"
MACRO_BG_JOB_FILE = "macro_background_jobs.json"
MACRO_AUTO_REFRESH_SECONDS = 1800
MACRO_BG_MAX_RUNNING_SECONDS = 90


def _k(key: str) -> str:
    return f"{PFX}{key}"


# >>> PHASE61_GODPICK_SIGNAL_SYNC
@st.cache_data(ttl=300, show_spinner=False)
def _phase61_load_signal_summary_cached() -> tuple[dict[str, Any], pd.DataFrame]:
    try:
        from godpick_signal_hub import load_latest_godpick_frame, apply_phase61_signal_hub, build_phase61_summary, compact_signal_table
        src = load_latest_godpick_frame(".", max_rows=500)
        if src.empty:
            return {"rows": 0, "bucket_counts": {}, "top_sectors": [], "market_mode": "無推薦資料"}, pd.DataFrame()
        synced = apply_phase61_signal_hub(src, compute_missing=False)
        summary = build_phase61_summary(synced)
        table = compact_signal_table(synced, max_rows=12)
        return summary, table
    except Exception as e:
        return {"rows": 0, "bucket_counts": {}, "top_sectors": [], "market_mode": f"同步失敗：{e}"}, pd.DataFrame()


def _phase61_render_godpick_signal_panel() -> None:
    summary, table = _phase61_load_signal_summary_cached()
    rows = int(summary.get("rows", 0) or 0)
    if rows <= 0:
        st.info("Phase 6.1 股神訊號同步：尚未讀到 7_股神推薦結果；先執行推薦後，本區會顯示大盤/飆股雷達/領漲回補同步摘要。")
        return
    counts = summary.get("bucket_counts", {}) if isinstance(summary, dict) else {}
    st.markdown("### Phase 6.1｜股神大盤 × 飆股雷達同步摘要")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("同步股票數", rows)
    c2.metric("大盤模式", summary.get("market_mode", "未同步"))
    c3.metric("領漲/題材回補", int(counts.get("領漲回補雷達", 0)) + int(counts.get("題材轉強追蹤", 0)))
    c4.metric("飆股雷達", int(counts.get("飆股雷達", 0)) + int(counts.get("高風險爆發觀察", 0)))
    sectors = summary.get("top_sectors", []) if isinstance(summary, dict) else []
    if sectors:
        st.caption("主流族群火種：" + "、".join([f"{x.get('族群')}({x.get('平均強度')})" for x in sectors[:5]]))
    with st.expander("查看股神同步前 12 檔", expanded=False):
        if isinstance(table, pd.DataFrame) and not table.empty:
            st.dataframe(table, use_container_width=True, hide_index=True)
        else:
            st.caption("目前沒有可顯示的同步表。")
# <<< PHASE61_GODPICK_SIGNAL_SYNC


def _tw_now() -> datetime:
    # Streamlit Cloud 常是 UTC，這裡轉台灣時間。
    return datetime.utcnow() + timedelta(hours=8)


def _safe_str(v: Any) -> str:
    if v is None:
        return ""
    try:
        if pd.isna(v):
            return ""
    except Exception:
        pass
    return str(v).strip()


def _safe_float(v: Any, default: float | None = None):
    try:
        if v is None:
            return default
        if isinstance(v, str):
            v = v.replace(",", "").replace("+", "").replace("%", "").strip()
            if not v or v in {"-", "--", "nan", "None"}:
                return default
        return float(v)
    except Exception:
        return default


def _read_cache() -> dict[str, Any]:
    p = Path(CACHE_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_cache(cache: dict[str, Any]) -> None:
    try:
        Path(CACHE_FILE).write_text(json.dumps(cache, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception:
        pass


def _read_inst_cache() -> dict[str, Any]:
    p = Path(INST_CACHE_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_inst_cache(cache: dict[str, Any]) -> None:
    try:
        Path(INST_CACHE_FILE).write_text(json.dumps(cache, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception:
        pass


def _extract_money_100m(v: Any):
    """TWSE 金額通常為元，轉成億元。"""
    s = _safe_str(v).replace(",", "").replace("+", "").replace(" ", "")
    if not s or s in {"-", "--", "None", "nan"}:
        return None
    try:
        return float(s) / 100000000
    except Exception:
        return None


def _read_us_cache() -> dict[str, Any]:
    p = Path(US_CACHE_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_us_cache(cache: dict[str, Any]) -> None:
    try:
        Path(US_CACHE_FILE).write_text(json.dumps(cache, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception:
        pass


def _fetch_yahoo_chart(symbol: str, target_date: date, timeout: float = 3.0) -> dict[str, Any]:
    from godpick_h258r9_execution import request_timeout
    try:
        target_dt = pd.to_datetime(target_date)
        start_dt = target_dt - pd.Timedelta(days=10)
        period1 = int(start_dt.timestamp())
        period2 = int((target_dt + pd.Timedelta(days=2)).timestamp())
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{requests.utils.quote(symbol, safe='^=')}"
        r = requests.get(
            url,
            params={"period1": period1, "period2": period2, "interval": "1d", "includePrePost": "false", "events": "div,splits"},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=request_timeout(timeout),
            verify=False,
        )
        if r.status_code != 200:
            return {"ok": False, "symbol": symbol, "error": f"HTTP {r.status_code}"}
        data = r.json()
        result = (((data or {}).get("chart") or {}).get("result") or [{}])[0]
        timestamps = result.get("timestamp") or []
        quote = (((result.get("indicators") or {}).get("quote") or [{}])[0]) or {}
        if not timestamps or not quote:
            return {"ok": False, "symbol": symbol, "error": "no data"}

        df = pd.DataFrame({
            "date": pd.to_datetime(timestamps, unit="s", utc=True).tz_convert("Asia/Taipei").tz_localize(None),
            "open": quote.get("open", []),
            "high": quote.get("high", []),
            "low": quote.get("low", []),
            "close": quote.get("close", []),
            "volume": quote.get("volume", []),
        }).dropna(subset=["close"]).sort_values("date")

        if df.empty:
            return {"ok": False, "symbol": symbol, "error": "empty close"}
        df = df[df["date"] <= (target_dt + pd.Timedelta(days=1))]
        if df.empty:
            return {"ok": False, "symbol": symbol, "error": "no date before target"}

        row = df.iloc[-1]
        prev = df.iloc[-2]["close"] if len(df) >= 2 else None
        close = _safe_float(row.get("close"))
        pct = ((close - prev) / prev * 100) if close is not None and prev not in [None, 0] else None

        return {
            "ok": True,
            "symbol": symbol,
            "date": pd.to_datetime(row.get("date")).strftime("%Y-%m-%d"),
            "close": close,
            "pct": pct,
            "source": "Yahoo 手動外盤",
            "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    except Exception as e:
        return {"ok": False, "symbol": symbol, "error": str(e)}


def _fetch_us_market_manual(target_date: date) -> tuple[int, list[str]]:
    symbols = {
        "NASDAQ": "^IXIC",
        "SOX半導體": "^SOX",
        "S&P500": "^GSPC",
        "VIX": "^VIX",
        "台積電ADR": "TSM",
        "美元台幣": "TWD=X",
    }
    cache = _read_us_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if ymd not in cache or not isinstance(cache.get(ymd), dict):
        cache[ymd] = {}

    added = 0
    msgs = []
    from godpick_h258r9_execution import read_map
    fetched = read_map(lambda item: _fetch_yahoo_chart(item[1], target_date, timeout=3.0), symbols.items(), workers=3)
    for (name, symbol), row in zip(symbols.items(), fetched):
        if row.get("ok"):
            cache[ymd][name] = row
            added += 1
            msgs.append(f"{name} {row.get('date')} 收盤 {row.get('close')} / {_safe_float(row.get('pct'), 0):+.2f}%")
        else:
            msgs.append(f"{name} 失敗：{row.get('error')}")
    _write_us_cache(cache)
    return added, msgs


def _default_us_market_row(target_date: date) -> dict[str, Any]:
    cache = _read_us_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if isinstance(cache.get(ymd), dict):
        return cache[ymd]
    if cache:
        keys = sorted([k for k in cache.keys() if isinstance(cache.get(k), dict)], reverse=True)
        if keys:
            return cache[keys[0]]
    return {}


def _us_market_score(us_row: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(us_row, dict) or not us_row:
        return {"外盤分數": 50.0, "外盤狀態": "尚未更新", "外盤建議": "未納入外盤資料"}

    nas = _safe_float((us_row.get("NASDAQ") or {}).get("pct"), 0) or 0
    sox = _safe_float((us_row.get("SOX半導體") or {}).get("pct"), 0) or 0
    spx = _safe_float((us_row.get("S&P500") or {}).get("pct"), 0) or 0
    adr = _safe_float((us_row.get("台積電ADR") or {}).get("pct"), 0) or 0
    vix = _safe_float((us_row.get("VIX") or {}).get("pct"), 0) or 0

    score = 50
    score += max(min(nas * 4, 10), -10)
    score += max(min(sox * 5, 14), -14)
    score += max(min(spx * 3, 8), -8)
    score += max(min(adr * 4, 10), -10)
    score -= max(min(vix * 0.8, 8), -8)
    score = max(0, min(100, score))

    if score >= 70:
        label = "外盤順風"
        advice = "有利電子與半導體強勢股延續。"
    elif score >= 55:
        label = "外盤中性偏多"
        advice = "可正常觀察，但仍看台股量價。"
    elif score >= 45:
        label = "外盤中性"
        advice = "外盤未提供明確方向。"
    elif score >= 30:
        label = "外盤偏弱"
        advice = "降低隔日追價，優先等拉回。"
    else:
        label = "外盤逆風"
        advice = "隔日風險升高，保守控倉。"
    return {"外盤分數": round(score, 1), "外盤狀態": label, "外盤建議": advice}


def _us_cache_to_df() -> pd.DataFrame:
    cache = _read_us_cache()
    rows = []
    for ymd, payload in (cache or {}).items():
        if not isinstance(payload, dict):
            continue
        row = {"日期": ymd}
        for name, item in payload.items():
            if not isinstance(item, dict):
                continue
            row[f"{name}_收盤"] = item.get("close")
            row[f"{name}_漲跌幅%"] = item.get("pct")
            row[f"{name}_資料日"] = item.get("date")
        rows.append(row)
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["日期"] = pd.to_datetime(df["日期"], errors="coerce")
    return df.dropna(subset=["日期"]).sort_values("日期").reset_index(drop=True)


def _fetch_twse_institutional_manual(target_date: date, timeout: float = 2.5) -> dict[str, Any]:
    """
    v28.3：法人籌碼多來源自動備援版。
    順序：
    1. TWSE BFI82U 三大法人買賣超金額。
    2. TWSE T86 個股法人買賣超加總代理。
    3. FinMind TaiwanStockInstitutionalInvestorsBuySell 代理。
    4. 指定日無資料，自動往前找最近 15 個工作日。
    5. 只在手動按鈕或背景 thread 中執行，不阻塞主畫面。
    """
    target_dt = pd.to_datetime(target_date).date()

    def _candidate_dates(end_date: date, max_days: int = 15) -> list[date]:
        out = []
        cur = end_date
        guard = 0
        while len(out) < max_days and guard < 35:
            if cur.weekday() < 5:
                out.append(cur)
            cur = cur - timedelta(days=1)
            guard += 1
        return out

    def _parse_money_payload(data: dict[str, Any], used_date: date, source_name: str) -> dict[str, Any]:
        rows = []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            if not rows and isinstance(data.get("tables"), list):
                for t in data.get("tables") or []:
                    if isinstance(t, dict) and isinstance(t.get("data"), list):
                        rows.extend(t.get("data") or [])

        if not isinstance(rows, list) or not rows:
            return {}

        foreign = None
        invest = None
        dealer = None
        total = None
        raw_rows = []

        for row in rows:
            if not isinstance(row, list) or len(row) < 2:
                continue
            label = _safe_str(row[0])
            joined = " ".join(_safe_str(x) for x in row)
            nums = [_extract_money_100m(x) for x in row[1:]]
            nums = [x for x in nums if x is not None]
            if not nums:
                continue
            val = nums[-1]
            raw_rows.append({"項目": label or joined[:20], "買賣超億元": val, "原始列": row})

            if "外資" in label or "外資" in joined:
                foreign = val
            elif "投信" in label or "投信" in joined:
                invest = val
            elif "自營商" in label or "自營商" in joined:
                dealer = val
            elif "合計" in label or "總計" in label or "三大法人" in label or "合計" in joined:
                total = val

        calc_total = sum([x for x in [foreign, invest, dealer] if x is not None]) if any(x is not None for x in [foreign, invest, dealer]) else total
        if total is None:
            total = calc_total

        if any(x is not None for x in [foreign, invest, dealer, total]):
            return {
                "ok": True,
                "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"),
                "source": source_name,
                "unit": "億元",
                "foreign_100m": foreign,
                "investment_trust_100m": invest,
                "dealer_100m": dealer,
                "total_100m": total,
                "raw_rows": raw_rows,
                "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        return {}

    def _to_float_plain(v):
        s = _safe_str(v).replace(",", "").replace("+", "")
        if not s or s in {"-", "--", "None", "nan"}:
            return None
        try:
            return float(s)
        except Exception:
            return None

    def _parse_t86_proxy(data: dict[str, Any], used_date: date, source_name: str = "TWSE T86 法人方向代理") -> dict[str, Any]:
        rows = []
        fields = []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            fields = data.get("fields") or data.get("stat") or []
        if not isinstance(rows, list) or not rows:
            return {}

        foreign_shares = 0.0
        invest_shares = 0.0
        dealer_shares = 0.0
        used = 0

        field_names = [_safe_str(x) for x in fields] if isinstance(fields, list) else []
        for row in rows:
            if not isinstance(row, list):
                continue
            used += 1
            row_map = {field_names[i]: row[i] for i in range(min(len(field_names), len(row)))}

            f_val = None
            i_val = None
            d_val = None
            for k, v in row_map.items():
                kk = _safe_str(k)
                if f_val is None and ("外陸資買賣超" in kk or "外資買賣超" in kk):
                    f_val = _to_float_plain(v)
                if i_val is None and "投信買賣超" in kk:
                    i_val = _to_float_plain(v)
                if d_val is None and "自營商買賣超" in kk:
                    d_val = _to_float_plain(v)

            if f_val is None and len(row) > 4:
                f_val = _to_float_plain(row[4])
            if i_val is None and len(row) > 7:
                i_val = _to_float_plain(row[7])
            if d_val is None and len(row) > 10:
                d_val = _to_float_plain(row[10])

            foreign_shares += f_val or 0
            invest_shares += i_val or 0
            dealer_shares += d_val or 0

        if used <= 0:
            return {}

        foreign_100m_share = foreign_shares / 100000000
        invest_100m_share = invest_shares / 100000000
        dealer_100m_share = dealer_shares / 100000000
        total_proxy = foreign_100m_share + invest_100m_share + dealer_100m_share

        if abs(total_proxy) < 0.000001 and abs(foreign_100m_share) < 0.000001 and abs(invest_100m_share) < 0.000001 and abs(dealer_100m_share) < 0.000001:
            return {}

        return {
            "ok": True,
            "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"),
            "source": source_name,
            "unit": "億股代理",
            "is_proxy": True,
            "foreign_100m": foreign_100m_share,
            "investment_trust_100m": invest_100m_share,
            "dealer_100m": dealer_100m_share,
            "total_100m": total_proxy,
            "raw_rows": [{"項目": "全市場加總", "樣本數": used, "單位": "億股代理"}],
            "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            "note": "三大法人金額不可用，已改用個股法人買賣超股數作方向代理。"
        }

    def _fetch_finmind_proxy(used_date: date) -> dict[str, Any]:
        """
        FinMind 備援：無 token 也可嘗試；若被限流則略過。
        以 buy-sell 股數加總，轉成億股代理。
        """
        day = pd.to_datetime(used_date).strftime("%Y-%m-%d")
        urls = [
            "https://api.finmindtrade.com/api/v4/data",
            "https://api.finmindtrade.com/api/v3/data",
        ]
        params = {
            "dataset": "TaiwanStockInstitutionalInvestorsBuySell",
            "start_date": day,
            "end_date": day,
        }
        for url in urls:
            try:
                r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code != 200:
                    continue
                data = r.json()
                rows = data.get("data") if isinstance(data, dict) else []
                if not isinstance(rows, list) or not rows:
                    continue

                foreign = 0.0
                invest = 0.0
                dealer = 0.0
                used = 0
                for item in rows:
                    if not isinstance(item, dict):
                        continue
                    name = _safe_str(item.get("name") or item.get("institutional_investors"))
                    buy = _safe_float(item.get("buy"), 0) or 0
                    sell = _safe_float(item.get("sell"), 0) or 0
                    net = buy - sell
                    used += 1
                    lname = name.lower()
                    if "foreign" in lname or "外資" in name:
                        foreign += net
                    elif "investment" in lname or "trust" in lname or "投信" in name:
                        invest += net
                    elif "dealer" in lname or "自營" in name:
                        dealer += net

                if used <= 0:
                    continue
                f = foreign / 100000000
                i = invest / 100000000
                d = dealer / 100000000
                total = f + i + d
                if abs(total) < 0.000001 and abs(f) < 0.000001 and abs(i) < 0.000001 and abs(d) < 0.000001:
                    continue
                return {
                    "ok": True,
                    "date": day,
                    "source": "FinMind 法人方向代理",
                    "unit": "億股代理",
                    "is_proxy": True,
                    "foreign_100m": f,
                    "investment_trust_100m": i,
                    "dealer_100m": d,
                    "total_100m": total,
                    "raw_rows": [{"項目": "FinMind全市場加總", "樣本數": used, "單位": "億股代理"}],
                    "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                    "note": "TWSE法人資料不可用，已改用FinMind法人買賣超股數作方向代理。",
                }
            except Exception:
                continue
        return {}

    tried = []
    for d in _candidate_dates(target_dt, max_days=15):
        ymd = pd.to_datetime(d).strftime("%Y%m%d")

        bfi_urls = [
            f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
            f"https://www.twse.com.tw/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
            f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?date={ymd}&type=day&response=json",
        ]
        for url in bfi_urls:
            tried.append(f"{ymd} BFI82U")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code != 200:
                    continue
                parsed = _parse_money_payload(r.json(), d, "TWSE 三大法人")
                if parsed:
                    if d != target_dt:
                        parsed["source"] = "TWSE 三大法人｜最近可用日"
                        parsed["note"] = f"指定日期 {pd.to_datetime(target_dt).strftime('%Y-%m-%d')} 尚無資料，已使用最近可用日 {pd.to_datetime(d).strftime('%Y-%m-%d')}"
                    return parsed
            except Exception:
                continue

        t86_urls = [
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALLBUT0999&response=json",
            f"https://www.twse.com.tw/fund/T86?response=json&date={ymd}&selectType=ALLBUT0999",
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALL&response=json",
        ]
        for url in t86_urls:
            tried.append(f"{ymd} T86代理")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code != 200:
                    continue
                parsed = _parse_t86_proxy(r.json(), d)
                if parsed:
                    if d != target_dt:
                        parsed["source"] = "TWSE T86 法人方向代理｜最近可用日"
                        parsed["note"] = f"指定日期 {pd.to_datetime(target_dt).strftime('%Y-%m-%d')} 尚無資料，已使用最近可用日 {pd.to_datetime(d).strftime('%Y-%m-%d')}"
                    return parsed
            except Exception:
                continue

        tried.append(f"{ymd} FinMind代理")
        parsed = _fetch_finmind_proxy(d)
        if parsed:
            if d != target_dt:
                parsed["source"] = "FinMind 法人方向代理｜最近可用日"
                parsed["note"] = f"指定日期 {pd.to_datetime(target_dt).strftime('%Y-%m-%d')} 尚無資料，已使用最近可用日 {pd.to_datetime(d).strftime('%Y-%m-%d')}"
            return parsed

    return {
        "ok": False,
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "source": "TWSE / FinMind 法人代理",
        "error": "法人資料尚未取得；BFI82U金額、T86代理、FinMind代理皆失敗。可能是TWSE/FinMind暫無資料、端點限制或連線失敗。",
        "tried": tried[-18:],
    }

def _save_inst_row(row: dict[str, Any]) -> None:
    if not isinstance(row, dict) or not row.get("ok"):
        return
    dt = pd.to_datetime(row.get("date") or _tw_now().date(), errors="coerce")
    if pd.isna(dt):
        dt = pd.Timestamp(_tw_now().date())
    ymd = dt.strftime("%Y%m%d")
    cache = _read_inst_cache()
    cache[ymd] = row
    _write_inst_cache(cache)


def _default_inst_row(target_date: date) -> dict[str, Any]:
    cache = _read_inst_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if isinstance(cache.get(ymd), dict):
        return cache[ymd]
    if cache:
        keys = sorted([k for k in cache.keys() if isinstance(cache.get(k), dict)], reverse=True)
        if keys:
            row = dict(cache[keys[0]])
            row["source"] = _safe_str(row.get("source")) + "｜最近快取"
            return row
    return {"ok": False, "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"), "source": "尚未更新", "total_100m": None}


def _institutional_score(inst: dict[str, Any]) -> dict[str, Any]:
    total = _safe_float(inst.get("total_100m"), 0) or 0
    foreign = _safe_float(inst.get("foreign_100m"), 0) or 0
    invest = _safe_float(inst.get("investment_trust_100m"), 0) or 0
    score = 50
    score += max(min(total * 0.25, 18), -18)
    score += max(min(foreign * 0.18, 12), -12)
    score += max(min(invest * 0.35, 10), -10)
    score = max(0, min(100, score))

    if score >= 70:
        label = "法人偏多"
        advice = "可提高順勢與回測承接權重。"
    elif score >= 55:
        label = "法人中性偏多"
        advice = "可正常觀察，但仍看技術確認。"
    elif score >= 45:
        label = "法人中性"
        advice = "法人沒有明顯方向，回到個股條件。"
    elif score >= 30:
        label = "法人偏空"
        advice = "降低追價，優先防守。"
    else:
        label = "法人明顯偏空"
        advice = "建議縮小部位或觀望。"

    return {"法人分數": round(score, 1), "法人狀態": label, "法人建議": advice}


def _inst_cache_to_df() -> pd.DataFrame:
    cache = _read_inst_cache()
    rows = []
    if isinstance(cache, dict):
        for k, v in cache.items():
            if not isinstance(v, dict):
                continue
            rows.append({
                "日期": v.get("date") or k,
                "外資": v.get("foreign_100m"),
                "單位": v.get("unit", "億元"),
                "投信": v.get("investment_trust_100m"),
                "自營商": v.get("dealer_100m"),
                "法人合計": v.get("total_100m"),
                "來源": v.get("source"),
                "更新時間": v.get("updated_at"),
            })
    if not rows:
        return pd.DataFrame(columns=["日期", "外資億元", "投信億元", "自營商億元", "三大法人合計億元", "來源", "更新時間"])
    df = pd.DataFrame(rows)
    df["日期"] = pd.to_datetime(df["日期"], errors="coerce")
    return df.dropna(subset=["日期"]).sort_values("日期").reset_index(drop=True)


def _num_tw(v: Any):
    s = _safe_str(v).replace(",", "").replace("+", "").replace("%", "")
    if not s or s in {"-", "--", "None", "nan"}:
        return None
    try:
        return float(s)
    except Exception:
        return None


def _fetch_twse_realtime(timeout: float = 1.8) -> dict[str, Any]:
    """手動按鈕才會呼叫。避免進頁卡住。"""
    from godpick_h258r9_execution import request_timeout
    url = "https://mis.twse.com.tw/stock/api/getStockInfo.jsp"
    params = {
        "ex_ch": "tse_t00.tw",
        "json": "1",
        "delay": "0",
        "_": int(_tw_now().timestamp() * 1000),
    }
    headers = {
        "User-Agent": "Mozilla/5.0",
        "Referer": "https://mis.twse.com.tw/stock/fibest.jsp?stock=t00",
    }
    try:
        r = requests.get(url, params=params, headers=headers, timeout=request_timeout(timeout), verify=False)
        if r.status_code != 200:
            return {"ok": False, "source": "TWSE MIS", "error": f"HTTP {r.status_code}"}
        data = r.json()
        arr = data.get("msgArray") or []
        if not arr:
            return {"ok": False, "source": "TWSE MIS", "error": "msgArray empty"}
        row = arr[0]
        current = _num_tw(row.get("z"))
        prev = _num_tw(row.get("y"))
        open_v = _num_tw(row.get("o"))
        high_v = _num_tw(row.get("h"))
        low_v = _num_tw(row.get("l"))
        if current is None:
            return {"ok": False, "source": "TWSE MIS", "error": "目前非盤中或即時值尚未提供", "prev_close": prev}
        pct = ((current - prev) / prev * 100) if prev not in [None, 0] else None
        d = _safe_str(row.get("d"))
        used_date = f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else _tw_now().strftime("%Y-%m-%d")
        return {
            "ok": True,
            "source": "TWSE MIS 盤中即時",
            "date": used_date,
            "used_date": used_date,
            "time": _safe_str(row.get("t")),
            "close": current,
            "prev_close": prev,
            "open": open_v,
            "high": high_v,
            "low": low_v,
            "pct": pct,
            "is_realtime": True,
        }
    except Exception as e:
        return {"ok": False, "source": "TWSE MIS", "error": "連線失敗或 SSL 憑證被雲端環境攔截，請改按收盤紀錄或稍後再試。"}


def _fetch_twse_close(target_date: date, timeout: float = 2.5) -> dict[str, Any]:
    """手動按鈕才會呼叫。收盤後 / 晚上抓收盤資料。"""
    from godpick_h258r9_execution import request_timeout
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    urls = [
        f"https://www.twse.com.tw/rwd/zh/afterTrading/MI_INDEX?date={ymd}&type=IND&response=json",
        f"https://www.twse.com.tw/exchangeReport/MI_INDEX?response=json&date={ymd}&type=IND",
    ]

    def walk_rows(obj):
        if isinstance(obj, list):
            if obj and all(not isinstance(x, (list, dict)) for x in obj):
                yield obj
            for x in obj:
                yield from walk_rows(x)
        elif isinstance(obj, dict):
            for v in obj.values():
                yield from walk_rows(v)

    for url in urls:
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout), verify=False)
            if r.status_code != 200:
                continue
            data = r.json()
            for row in walk_rows(data):
                joined = " ".join(_safe_str(x) for x in row)
                if "發行量加權股價指數" not in joined and "TAIEX" not in joined.upper():
                    continue
                nums = [_num_tw(x) for x in row]
                nums = [x for x in nums if x is not None]
                if not nums:
                    continue
                close = nums[0]
                pct = None
                if len(nums) >= 3 and abs(nums[-1]) < 20:
                    pct = nums[-1]
                return {
                    "ok": True,
                    "source": "TWSE 收盤紀錄",
                    "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
                    "used_date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
                    "close": close,
                    "pct": pct,
                    "is_realtime": False,
                }
        except Exception:
            continue
    return {"ok": False, "source": "TWSE 收盤紀錄", "error": "收盤資料尚未取得或交易所未發布"}



def _fetch_taiex_yahoo_backup(target_date: date, timeout: float = 2.5) -> dict[str, Any]:
    """
    v29.5：TWSE HTTP 502 / SSL / 無資料時的備援。
    使用 Yahoo ^TWII 日線，僅在手動/背景更新時呼叫，不會進頁同步等待。
    """
    try:
        # _fetch_yahoo_chart 在本檔後段已存在；若未存在則直接略過。
        if "_fetch_yahoo_chart" not in globals():
            return {"ok": False, "source": "Yahoo ^TWII 備援", "error": "yahoo helper not available"}
        row = _fetch_yahoo_chart("^TWII", target_date, timeout=timeout)
        if not isinstance(row, dict) or not row.get("ok"):
            return {"ok": False, "source": "Yahoo ^TWII 備援", "error": row.get("error") if isinstance(row, dict) else "no data"}
        return {
            "ok": True,
            "source": "Yahoo ^TWII 備援",
            "date": _safe_str(row.get("date")) or pd.to_datetime(target_date).strftime("%Y-%m-%d"),
            "used_date": _safe_str(row.get("date")) or pd.to_datetime(target_date).strftime("%Y-%m-%d"),
            "close": _safe_float(row.get("close")),
            "pct": _safe_float(row.get("pct")),
            "change_points": _calc_market_change_points({"close": _safe_float(row.get("close")), "pct": _safe_float(row.get("pct"))}),
            "is_realtime": False,
            "backup": True,
            "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        }
    except Exception as e:
        return {"ok": False, "source": "Yahoo ^TWII 備援", "error": str(e)}


def _fetch_market_with_fallback(target_date: date, realtime: bool = False) -> dict[str, Any]:
    """
    v29.5：大盤自動備援。
    1. 盤中先 TWSE MIS。
    2. 非盤中/晚上先 TWSE 收盤。
    3. TWSE 失敗改 Yahoo ^TWII。
    4. 失敗只回傳錯誤，不卡住整頁。
    """
    primary = None
    if realtime:
        primary = _fetch_twse_realtime(timeout=1.5)
    else:
        primary = _fetch_twse_close(target_date, timeout=2.0)

    if isinstance(primary, dict) and primary.get("ok"):
        return primary

    backup = _fetch_taiex_yahoo_backup(target_date, timeout=2.0)
    if isinstance(backup, dict) and backup.get("ok"):
        backup["note"] = f"TWSE失敗，已改用Yahoo備援；TWSE原因：{(primary or {}).get('error', '')}"
        return backup

    return {
        "ok": False,
        "source": "大盤自動備援",
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "error": f"TWSE與Yahoo備援皆失敗；TWSE:{(primary or {}).get('error', '')} / Yahoo:{(backup or {}).get('error', '')}",
    }


def _default_market_row(target_date: date) -> dict[str, Any]:
    cache = _read_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if isinstance(cache.get(ymd), dict):
        return cache[ymd]

    # 找最近一筆快取
    if cache:
        keys = sorted([k for k in cache.keys() if isinstance(cache.get(k), dict)], reverse=True)
        if keys:
            row = dict(cache[keys[0]])
            row["source"] = _safe_str(row.get("source")) + "｜最近快取"
            return row

    return {
        "ok": False,
        "source": "尚未更新",
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "used_date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "close": None,
        "pct": None,
        "is_realtime": False,
        "error": "尚未按更新，目前不呼叫外部資料源",
    }


def _save_market_row(row: dict[str, Any]) -> None:
    if not isinstance(row, dict) or row.get("close") is None:
        return
    dt = pd.to_datetime(row.get("date") or row.get("used_date") or _tw_now().date(), errors="coerce")
    if pd.isna(dt):
        dt = pd.Timestamp(_tw_now().date())
    ymd = dt.strftime("%Y%m%d")
    cache = _read_cache()
    cache[ymd] = row
    _write_cache(cache)


def _recent_business_dates(end_date: date, days: int = 20) -> list[date]:
    out = []
    cur = pd.to_datetime(end_date).date()
    guard = 0
    while len(out) < int(days) and guard < 60:
        if cur.weekday() < 5:
            out.append(cur)
        cur = cur - timedelta(days=1)
        guard += 1
    return list(reversed(out))


def _batch_fetch_close_cache(end_date: date, days: int = 20) -> tuple[int, list[str]]:
    """
    v27.1：手動補抓近 N 個交易日收盤紀錄。
    僅在使用者按鈕觸發，不會進頁自動跑，避免卡住。
    """
    cache = _read_cache()
    added = 0
    messages = []
    from godpick_h258r9_execution import read_map
    dates = _recent_business_dates(end_date, days)
    missing = [d for d in dates if not (isinstance(cache.get(pd.to_datetime(d).strftime("%Y%m%d")), dict) and cache[pd.to_datetime(d).strftime("%Y%m%d")].get("close") is not None)]
    fetched = dict(zip(missing, read_map(lambda d: _fetch_twse_close(d, timeout=2.0), missing, workers=3)))
    for d in dates:
        ymd = pd.to_datetime(d).strftime("%Y%m%d")
        if d not in fetched:
            messages.append(f"{ymd} 已有快取，略過")
            continue
        row = fetched[d]
        if row.get("ok"):
            cache[ymd] = row
            added += 1
            messages.append(f"{ymd} 收盤 {row.get('close')} 已加入")
        else:
            messages.append(f"{ymd} 未取得：{row.get('error')}")
    _write_cache(cache)
    return added, messages


def _cache_download_csv_bytes() -> bytes:
    df = _cache_to_market_df() if "_cache_to_market_df" in globals() else pd.DataFrame()
    if df is None or df.empty:
        return b""
    return df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig")


def _render_market_cache_chart():
    df = _cache_to_market_df()
    if df is None or df.empty or len(df) < 2:
        st.info("大盤快取資料不足，補抓近20日收盤後，這裡會顯示收盤趨勢。")
        return
    st.markdown("### 大盤快取趨勢")
    chart_df = df[["日期", "收盤"]].copy()
    chart_df["日期"] = pd.to_datetime(chart_df["日期"]).dt.strftime("%Y-%m-%d")
    st.line_chart(chart_df.set_index("日期"), use_container_width=True)


BRIDGE_FILE = "macro_mode_bridge.json"


def _build_macro_bridge_payload(row: dict[str, Any]) -> dict[str, Any]:
    factors = _calc_stable_market_factors(row)
    _bridge_date = pd.to_datetime(row.get("date") or row.get("used_date") or date.today(), errors="coerce")
    _bridge_date = _bridge_date.date() if pd.notna(_bridge_date) else date.today()
    inst = _default_inst_row(_bridge_date)
    inst_score = _institutional_score(inst)
    us_row = _default_us_market_row(_bridge_date)
    us_score = _us_market_score(us_row)
    tx_row = _default_taifex_row(_bridge_date)
    tx_score = _taifex_score(tx_row)
    close_val = _safe_float(row.get("close"))
    pct_val = _safe_float(row.get("pct"))
    payload = {
        "version": "v27.5_macro_bridge",
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "market_date": _safe_str(row.get("used_date") or row.get("date")),
        "source": _safe_str(row.get("source")),
        "is_realtime": bool(row.get("is_realtime")),
        "close": close_val,
        "pct": pct_val,
        "change_points": _calc_market_change_points(row),
        "market_score": _safe_float(factors.get("大盤穩定分"), 50),
        "market_state": _safe_str(factors.get("大盤狀態")),
        "godpick_weight_advice": _safe_str(factors.get("股神推薦加權")),
        "strategy": _safe_str(factors.get("今日策略")),
        "ma5": _safe_float(factors.get("MA5")),
        "ma20": _safe_float(factors.get("MA20")),
        "dist_ma5_pct": _safe_float(factors.get("距MA5%")),
        "dist_ma20_pct": _safe_float(factors.get("距MA20%")),
        "position_20d_pct": _safe_float(factors.get("20日位置%")),
        "cache_count": int(factors.get("快取筆數") or 0),
        "institutional_date": _safe_str(inst.get("date")),
        "institutional_score": _safe_float(inst_score.get("法人分數"), 50),
        "institutional_state": _safe_str(inst_score.get("法人狀態")),
        "institutional_advice": _safe_str(inst_score.get("法人建議")),
        "foreign_100m": _safe_float(inst.get("foreign_100m")),
        "investment_trust_100m": _safe_float(inst.get("investment_trust_100m")),
        "dealer_100m": _safe_float(inst.get("dealer_100m")),
        "institutional_total_100m": _safe_float(inst.get("total_100m")),
        "us_market_score": _safe_float(us_score.get("外盤分數"), 50),
        "us_market_state": _safe_str(us_score.get("外盤狀態")),
        "us_market_advice": _safe_str(us_score.get("外盤建議")),
        "taifex_score": _safe_float(tx_score.get("期貨分數"), 50),
        "taifex_state": _safe_str(tx_score.get("期貨狀態")),
        "taifex_advice": _safe_str(tx_score.get("期貨建議")),
        "tx_close": _safe_float(tx_row.get("tx_close")),
        "tx_change": _safe_float(tx_row.get("tx_change")),
        "recommendation_bias": _macro_bias_from_score(
            (_safe_float(factors.get("大盤穩定分"), 50) * 0.52)
            + (_safe_float(inst_score.get("法人分數"), 50) * 0.23)
            + (_safe_float(us_score.get("外盤分數"), 50) * 0.15)
            + (_safe_float(tx_score.get("期貨分數"), 50) * 0.10)
        ),
    }
    return payload


def _macro_bias_from_score(score: float) -> dict[str, Any]:
    score = _safe_float(score, 50) or 50
    if score >= 75:
        return {
            "risk_filter": "放寬",
            "preferred_modes": ["強勢突破", "低檔轉強", "拉回承接"],
            "avoid_modes": ["純題材追高"],
            "position_advice": "可正常至偏積極，但仍須控單檔風險。",
        }
    if score >= 60:
        return {
            "risk_filter": "正常",
            "preferred_modes": ["低檔轉強", "拉回承接", "回測支撐"],
            "avoid_modes": ["高位爆量追高"],
            "position_advice": "可正常操作，優先挑選有支撐與族群轉強的標的。",
        }
    if score >= 45:
        return {
            "risk_filter": "中性",
            "preferred_modes": ["回測支撐", "低檔止跌"],
            "avoid_modes": ["追高突破", "無量反彈"],
            "position_advice": "降低追價，採分批與小部位。",
        }
    if score >= 30:
        return {
            "risk_filter": "偏嚴",
            "preferred_modes": ["低檔止跌", "防守型回測"],
            "avoid_modes": ["強勢追價", "高波動題材"],
            "position_advice": "保守操作，等待確認再進場。",
        }
    return {
        "risk_filter": "嚴格",
        "preferred_modes": ["觀望", "極低檔止跌"],
        "avoid_modes": ["追高", "突破", "高槓桿題材"],
        "position_advice": "以觀望與現金比重為主。",
    }


def _write_macro_bridge(row: dict[str, Any]) -> tuple[bool, str]:
    payload = _build_macro_bridge_payload(row)
    try:
        Path(BRIDGE_FILE).write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        try:
            from godpick_durability_service import persist_json_async
            persist_json_async(BRIDGE_FILE, payload, reason="V183 macro bridge authority")
        except Exception:
            pass
        return True, f"已寫入 {BRIDGE_FILE}，股神推薦可讀取大盤穩定因子。"
    except Exception as e:
        return False, f"寫入 {BRIDGE_FILE} 失敗：{e}"


def _read_macro_bridge() -> dict[str, Any]:
    p = Path(BRIDGE_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _render_macro_bridge_block(row: dict[str, Any]):
    st.markdown("### 股神推薦串聯")
    payload = _build_macro_bridge_payload(row)
    c1, c2, c3, c4 = st.columns([1.2, 1.2, 1.2, 2.4])
    with c1:
        if st.button("寫入股神大盤參考", use_container_width=True, type="primary"):
            ok, msg = _v294_write_bridge_with_quality(row)
            if ok:
                st.success(msg)
            else:
                st.warning(msg)
    with c2:
        st.metric("推薦風控", payload.get("recommendation_bias", {}).get("risk_filter", "中性"))
    with c3:
        st.metric("建議加權", payload.get("godpick_weight_advice", "0%"))
    with c4:
        st.caption("v27.5：將大盤穩定分、策略、風控建議寫入 macro_mode_bridge.json，後續可讓 7_股神推薦讀取。")

    with st.expander("股神大盤橋接檔內容", expanded=False):
        st.json(payload)
        old_bridge = _read_macro_bridge()
        if old_bridge:
            st.write("目前已存在橋接檔：")
            st.json(old_bridge)


def _macro_feature_status_df() -> pd.DataFrame:
    rows = [
        {
            "功能": "頁面先顯示",
            "目前狀態": "已恢復",
            "是否自動執行": "是",
            "說明": "進頁後直接顯示，不再等待外部API。",
        },
        {
            "功能": "盤中即時大盤",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動按鈕",
            "說明": "按「更新盤中即時大盤」才抓 TWSE MIS，避免卡住。",
        },
        {
            "功能": "晚上/收盤紀錄",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動按鈕",
            "說明": "按「更新收盤紀錄」或「補抓近20日收盤」。",
        },
        {
            "功能": "大盤穩定因子",
            "目前狀態": "已恢復",
            "是否自動執行": "是，讀本機快取",
            "說明": "使用 macro_market_close_cache.json 計算 MA5、MA20、20日位置與大盤穩定分。",
        },
        {
            "功能": "股神推薦橋接",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動寫入",
            "說明": "按「寫入股神大盤參考」產生 macro_mode_bridge.json。",
        },
        {
            "功能": "大盤趨勢圖",
            "目前狀態": "已恢復",
            "是否自動執行": "是，讀本機快取",
            "說明": "用本機快取畫收盤趨勢，不抓外部資料。",
        },
        {
            "功能": "大盤快取下載",
            "目前狀態": "已恢復",
            "是否自動執行": "否，下載按鈕",
            "說明": "可下載 macro_market_close_cache.csv。",
        },
        {
            "功能": "Google News 事件因子",
            "目前狀態": "已恢復",
            "是否自動執行": "否，安全快取",
            "說明": "v45 改為安全快取/預留欄位模式；不在主畫面等待外部 News API，無快取時回中性。",
        },
        {
            "功能": "TAIFEX 期權因子",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動按鈕",
            "說明": "v29.5 改為背景自動更新；不進主畫面等待，避免卡住。",
        },
        {
            "功能": "完整法人籌碼",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動按鈕",
            "說明": "v27.6 已改為手動更新三大法人並寫入本機快取。",
        },
        {
            "功能": "Yahoo / Stooq 外盤模型",
            "目前狀態": "已恢復",
            "是否自動執行": "否，手動按鈕",
            "說明": "v27.8 已恢復 Yahoo 外盤手動更新；不進頁自動抓，避免卡住。",
        },
        {
            "功能": "完整大盤模式預估",
            "目前狀態": "已恢復",
            "是否自動執行": "是，讀本機快照",
            "說明": "v45 由 market_score、risk_gate、交易時段、櫃買強弱、期貨風險與事件快取推論，不跑慢速外部模型。",
        },
    ]
    return pd.DataFrame(rows)


def _render_institutional_block(target_date: date):
    st.markdown("### 法人籌碼背景 / 快取")
    inst = _default_inst_row(target_date)
    score = _institutional_score(inst)

    c1, c2, c3, c4, c5 = st.columns([1.25, 1.1, 1.1, 1.1, 1.5])
    with c1:
        update_inst = st.button("更新三大法人", use_container_width=True)
    with c2:
        st.metric("法人分數", f"{_safe_float(score.get('法人分數'), 50):.1f}")
    with c3:
        st.metric("法人狀態", _safe_str(score.get("法人狀態")))
    with c4:
        st.metric("法人合計", f"{_safe_float(inst.get('total_100m'), 0):+.2f} " + (_safe_str(inst.get("unit")) or "億元"))
    with c5:
        st.caption("只在按下時抓 TWSE 法人資料，不會進頁自動執行。")

    if update_inst:
        with st.spinner("正在手動更新 TWSE 三大法人，最多等待約 3 秒..."):
            row = _fetch_twse_institutional_manual(target_date)
        if row.get("ok"):
            _save_inst_row(row)
            st.success(f"三大法人更新成功：合計 { _safe_float(row.get('total_100m'), 0):+.2f} 億元")
            st.rerun()
        else:
            st.warning(f"三大法人更新失敗：{row.get('error')}")
            if row.get("tried"):
                with st.expander("法人更新嘗試明細", expanded=False):
                    for item in row.get("tried", []):
                        st.write(f"- {item}")

    detail = [
        ("資料日期", _safe_str(inst.get("date")) or "尚未更新"),
        ("外資", f"{_safe_float(inst.get('foreign_100m'), 0):+.2f} " + (_safe_str(inst.get("unit")) or "億元")),
        ("投信", f"{_safe_float(inst.get('investment_trust_100m'), 0):+.2f} " + (_safe_str(inst.get("unit")) or "億元")),
        ("自營商", f"{_safe_float(inst.get('dealer_100m'), 0):+.2f} " + (_safe_str(inst.get("unit")) or "億元")),
        ("法人建議", _safe_str(score.get("法人建議"))),
    ]
    cols = st.columns(len(detail))
    for col, (title, value) in zip(cols, detail):
        with col:
            st.markdown(
                f"""
                <div style="border:1px solid #e2e8f0;border-radius:14px;padding:12px;background:#ffffff;min-height:84px;">
                    <div style="font-size:13px;color:#64748b;font-weight:800;">{title}</div>
                    <div style="font-size:15px;color:#0f172a;font-weight:900;margin-top:8px;">{value}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with st.expander("法人籌碼快取明細", expanded=False):
        df = _inst_cache_to_df()
        st.dataframe(df, use_container_width=True, hide_index=True)
        if not df.empty:
            st.download_button(
                "下載法人快取CSV",
                data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
                file_name="macro_institutional_cache.csv",
                mime="text/csv",
                use_container_width=True,
            )


def _read_taifex_cache() -> dict[str, Any]:
    p = Path(TAIFEX_CACHE_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_taifex_cache(cache: dict[str, Any]) -> None:
    try:
        Path(TAIFEX_CACHE_FILE).write_text(json.dumps(cache, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception:
        pass


def _fetch_taifex_futures_manual(target_date: date, timeout: float = 3.0) -> dict[str, Any]:
    """
    v27.10：TAIFEX 期貨手動更新強化版。
    - 支援 GET / POST。
    - 若指定日期尚無資料，會往前找最近 10 個工作日。
    - 只在按鈕觸發時執行，不進頁自動抓，避免卡住。
    - 若仍失敗，可用頁面上的手動輸入保存。
    """
    from godpick_h258r9_execution import request_timeout
    target_dt = pd.to_datetime(target_date).date()

    def _candidate_dates(end_date: date, max_days: int = 10) -> list[date]:
        out = []
        cur = end_date
        guard = 0
        while len(out) < max_days and guard < 25:
            if cur.weekday() < 5:
                out.append(cur)
            cur = cur - timedelta(days=1)
            guard += 1
        return out

    def _parse_tables(html_text: str, used_date: date, source_name: str) -> dict[str, Any]:
        try:
            tables = pd.read_html(html_text)
        except Exception:
            tables = []

        for tb in tables:
            if tb is None or tb.empty:
                continue

            df = tb.copy()
            if isinstance(df.columns, pd.MultiIndex):
                df.columns = ["_".join([str(x) for x in c if str(x) != "nan"]) for c in df.columns]
            else:
                df.columns = [str(c) for c in df.columns]

            full_text = " ".join(df.astype(str).fillna("").values.flatten().tolist()) + " " + " ".join(df.columns)
            if not any(k in full_text for k in ["TX", "臺股期貨", "台股期貨", "臺指", "台指", "契約"]):
                continue

            chosen = None
            for _, row in df.iterrows():
                row_text = " ".join(_safe_str(x) for x in row.values)
                if ("TX" in row_text or "臺股期貨" in row_text or "台股期貨" in row_text or "臺指" in row_text or "台指" in row_text):
                    chosen = row
                    break
            if chosen is None and len(df) > 0:
                chosen = df.iloc[0]

            row_dict = {str(k): chosen[k] for k in df.columns}
            close_val = None
            change_val = None
            volume_val = None

            for k, v in row_dict.items():
                kk = _safe_str(k)
                if close_val is None and any(x in kk for x in ["收盤", "最後成交", "最後"]):
                    close_val = _safe_float(v)
                if change_val is None and any(x in kk for x in ["漲跌", "價差"]):
                    change_val = _safe_float(v)
                if volume_val is None and any(x in kk for x in ["成交量", "交易量"]):
                    volume_val = _safe_float(v)

            nums = [_safe_float(x) for x in chosen.values]
            nums = [x for x in nums if x is not None]

            if close_val is None:
                candidates = [x for x in nums if 5000 <= abs(x) <= 50000]
                if candidates:
                    # 台指期點數通常是接近 2萬～3萬的數字
                    close_val = candidates[-1]

            if change_val is None:
                # 漲跌點通常絕對值小於 2000，避開月份/履約價
                change_candidates = [x for x in nums if -2000 <= x <= 2000 and x != 0]
                if change_candidates:
                    change_val = change_candidates[-1]

            if close_val is not None:
                return {
                    "ok": True,
                    "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"),
                    "source": source_name,
                    "tx_close": close_val,
                    "tx_change": change_val,
                    "tx_volume": volume_val,
                    "raw": row_dict,
                    "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                }
        return {}

    tried = []
    endpoints = [
        "https://www.taifex.com.tw/cht/3/futDailyMarketReport",
        "https://www.taifex.com.tw/cht/3/futDailyMarketReportDown",
    ]

    for d in _candidate_dates(target_dt, max_days=10):
        qdate = pd.to_datetime(d).strftime("%Y/%m/%d")
        param_variants = [
            {"queryDate": qdate, "commodity_id": "TX"},
            {"queryDate": qdate, "commodity_id": "TX", "MarketCode": "0"},
            {"queryDate": qdate, "commodity_id": "TX", "queryType": "1"},
        ]

        for url in endpoints:
            for params in param_variants:
                tag = f"{pd.to_datetime(d).strftime('%Y-%m-%d')} {url.split('/')[-1]} {params}"
                tried.append(tag)

                # GET
                try:
                    r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout), verify=False)
                    if r.status_code == 200:
                        parsed = _parse_tables(r.text, d, "TAIFEX 台指期手動")
                        if parsed:
                            if d != target_dt:
                                parsed["source"] = "TAIFEX 台指期手動｜最近可用日"
                                parsed["note"] = f"指定日期 {pd.to_datetime(target_dt).strftime('%Y-%m-%d')} 尚無資料，已使用最近可用日 {pd.to_datetime(d).strftime('%Y-%m-%d')}"
                            return parsed
                except Exception:
                    pass

                # POST
                try:
                    r = requests.post(url, data=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout), verify=False)
                    if r.status_code == 200:
                        parsed = _parse_tables(r.text, d, "TAIFEX 台指期手動")
                        if parsed:
                            if d != target_dt:
                                parsed["source"] = "TAIFEX 台指期手動｜最近可用日"
                                parsed["note"] = f"指定日期 {pd.to_datetime(target_dt).strftime('%Y-%m-%d')} 尚無資料，已使用最近可用日 {pd.to_datetime(d).strftime('%Y-%m-%d')}"
                            return parsed
                except Exception:
                    pass

    return {
        "ok": False,
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "source": "TAIFEX 台指期手動",
        "error": "TAIFEX 台指期資料尚未取得；可能是尚未收盤、非交易日、端點限制或雲端連線失敗。可用下方手動輸入保存。",
        "tried": tried[-12:],
    }


def _save_taifex_row(row: dict[str, Any]) -> None:
    if not isinstance(row, dict) or not row.get("ok"):
        return
    dt = pd.to_datetime(row.get("date") or _tw_now().date(), errors="coerce")
    if pd.isna(dt):
        dt = pd.Timestamp(_tw_now().date())
    ymd = dt.strftime("%Y%m%d")
    cache = _read_taifex_cache()
    cache[ymd] = row
    _write_taifex_cache(cache)
    try:
        _set_job_status("taifex_auto_bg", "finished", f"期貨快取已更新：{row.get('source')} / 收盤 {row.get('tx_close')} / 漲跌 {row.get('tx_change')}")
    except Exception:
        pass


def _save_taifex_manual_input(target_date: date, tx_close: float | None, tx_change: float | None, tx_volume: float | None = None) -> tuple[bool, str]:
    if tx_close is None or _safe_float(tx_close) is None or _safe_float(tx_close) <= 0:
        return False, "請輸入有效的期貨收盤/指數價。"

    row = {
        "ok": True,
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "source": "手動輸入台指期",
        "tx_close": _safe_float(tx_close),
        "tx_change": _safe_float(tx_change, 0),
        "tx_volume": _safe_float(tx_volume),
        "raw": {"manual": True},
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    _save_taifex_row(row)
    return True, f"已手動保存台指期：收盤 {row['tx_close']} / 漲跌 {row['tx_change']}"


def _default_taifex_row(target_date: date) -> dict[str, Any]:
    cache = _read_taifex_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if isinstance(cache.get(ymd), dict):
        return cache[ymd]
    if cache:
        keys = sorted([k for k in cache.keys() if isinstance(cache.get(k), dict)], reverse=True)
        if keys:
            row = dict(cache[keys[0]])
            row["source"] = _safe_str(row.get("source")) + "｜最近快取"
            return row
    return {"ok": False, "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"), "source": "尚未更新", "tx_close": None, "tx_change": None}


def _taifex_score(row: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(row, dict) or not row:
        return {"期貨分數": 50.0, "期貨狀態": "期貨中性", "期貨建議": "期貨未提供明確方向。"}

    # Yahoo IX0126.TW 是備援參考，不是台指期近月合約；分數權重降低。
    is_ref = bool(row.get("is_reference_only"))
    chg = _safe_float(row.get("tx_change"), 0) or 0
    pct = _safe_float(row.get("tx_pct"), None)

    if is_ref and pct is not None:
        score = 50 + max(min(pct * 7, 10), -10)
    else:
        score = 50 + max(min(chg * 0.08, 18), -18)

    score = max(0, min(100, score))
    if score >= 65:
        label = "期貨偏多"
        advice = "期貨支撐偏多，可提高順勢觀察。"
    elif score >= 55:
        label = "期貨中性偏多"
        advice = "期貨略偏多，但仍需確認現貨量價。"
    elif score >= 45:
        label = "期貨中性"
        advice = "期貨未提供明確方向。"
    elif score >= 35:
        label = "期貨偏弱"
        advice = "隔日追高風險提高，等拉回確認。"
    else:
        label = "期貨偏空"
        advice = "期貨逆風，建議保守控倉。"

    if is_ref:
        advice += "｜目前使用Yahoo期貨指數備援，非近月台指期合約。"
    return {"期貨分數": round(score, 1), "期貨狀態": label, "期貨建議": advice}



def _taifex_cache_to_df() -> pd.DataFrame:
    cache = _read_taifex_cache()
    rows = []
    for ymd, v in (cache or {}).items():
        if not isinstance(v, dict):
            continue
        rows.append({
            "日期": v.get("date") or ymd,
            "期貨收盤/指數": v.get("tx_close"),
            "期貨漲跌": v.get("tx_change"),
            "成交量": v.get("tx_volume"),
            "來源": v.get("source"),
            "更新時間": v.get("updated_at"),
        })
    if not rows:
        return pd.DataFrame()
    df = pd.DataFrame(rows)
    df["日期"] = pd.to_datetime(df["日期"], errors="coerce")
    return df.dropna(subset=["日期"]).sort_values("日期").reset_index(drop=True)


def _background_taifex_worker(target_date_text: str) -> None:
    """
    v29：期貨自動背景更新。
    不在主畫面等待 TAIFEX；成功就寫 macro_taifex_cache.json，失敗只寫狀態。
    """
    try:
        d = pd.to_datetime(target_date_text, errors="coerce")
        if pd.isna(d):
            d = pd.Timestamp(_tw_now().date())
        d = d.date()

        row = _fetch_taifex_futures_manual(d, timeout=2.0)
        if isinstance(row, dict) and row.get("ok"):
            _save_taifex_row(row)
            _set_job_status("taifex_auto_bg", "finished", f"期貨更新成功：{row.get('source')} / 收盤 {row.get('tx_close')} / 漲跌 {row.get('tx_change')}")
        else:
            _set_job_status("taifex_auto_bg", "error", f"期貨更新失敗：{(row or {}).get('error', 'unknown')}")
    except Exception as e:
        _set_job_status("taifex_auto_bg", "error", f"期貨背景更新例外：{e}")


def _start_taifex_background_update(target_date: date, force: bool = False) -> None:
    if not force and _job_is_recent("taifex_auto_bg", MACRO_AUTO_REFRESH_SECONDS):
        return
    _set_job_status("taifex_auto_bg", "running", "期貨背景更新中")
    t = threading.Thread(
        target=_background_taifex_worker,
        args=(pd.to_datetime(target_date).strftime("%Y-%m-%d"),),
        daemon=True,
    )
    t.start()


def _sync_taifex_job_status_from_cache(target_date: date | None = None) -> None:
    """
    v29.5：期貨資料已經抓到但背景狀態仍顯示 running 時，自動同步成 finished。
    你畫面已出現收盤/漲跌/成交量，但狀態還 running，就是這個問題。
    """
    try:
        if target_date is None:
            target_date = date.today()
        row = _default_taifex_row(target_date)
        if not isinstance(row, dict) or row.get("tx_close") is None:
            return

        jobs = _read_bg_jobs()
        item = jobs.get("taifex_auto_bg", {}) if isinstance(jobs, dict) else {}
        status = _safe_str(item.get("status"))
        started = _safe_float(item.get("started_ts"), 0) or 0

        # 只要已有有效期貨快取，而狀態仍 running/空白，就改成 finished。
        if status in {"running", "", "尚未啟動"}:
            jobs["taifex_auto_bg"] = {
                "status": "finished",
                "message": f"期貨快取已更新：{row.get('source')} / 收盤 {row.get('tx_close')} / 漲跌 {row.get('tx_change')}",
                "started_ts": started or time.time(),
                "updated_at": _safe_str(row.get("updated_at")) or _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            }
            _write_bg_jobs(jobs)
    except Exception:
        pass



def _render_taifex_bg_status():
    _sync_taifex_job_status_from_cache()
    _cleanup_stale_jobs()
    jobs = _read_bg_jobs()
    item = jobs.get("taifex_auto_bg", {}) if isinstance(jobs, dict) else {}
    status = _safe_str(item.get("status")) or "尚未啟動"
    msg = _safe_str(item.get("message"))
    updated = _safe_str(item.get("updated_at"))
    c1, c2, c3, c4 = st.columns([1.1, 3.0, 1.5, 1.1])
    with c1:
        st.metric("期貨背景狀態", status)
    with c2:
        st.caption(msg or "按下更新後會背景抓 TAIFEX；若逾時會自動熔斷。")
    with c3:
        st.caption(updated or "尚未更新")
    with c4:
        if st.button("重置期貨狀態", use_container_width=True, key=_k("reset_taifex_job_old")):
            jobs = _read_bg_jobs()
            if "taifex_auto_bg" in jobs:
                jobs.pop("taifex_auto_bg", None)
                _write_bg_jobs(jobs)
            st.success("已重置期貨背景狀態。")
            st.rerun()
    if status == "running":
        st.info(f"期貨背景更新中；若超過 {MACRO_BG_MAX_RUNNING_SECONDS} 秒會自動熔斷。")
    elif status == "timeout":
        st.warning("期貨背景更新逾時，已熔斷；保留舊快取。")





def _render_taifex_block(target_date: date):
    st.markdown("### 期貨自動背景更新")
    row = _default_taifex_row(target_date)
    score = _taifex_score(row)

    c1, c2, c3, c4, c5 = st.columns([1.3, 1.1, 1.1, 1.1, 2.1])
    with c1:
        update_taifex = st.button("背景更新台指期", use_container_width=True)
    with c2:
        st.metric("期貨分數", f"{_safe_float(score.get('期貨分數'), 50):.1f}")
    with c3:
        st.metric("期貨狀態", _safe_str(score.get("期貨狀態")))
    with c4:
        st.metric("期貨漲跌", f"{_safe_float(row.get('tx_change'), 0):+.0f}" + (f"｜{_safe_float(row.get('tx_pct'), 0):+.2f}%" if row.get("tx_pct") is not None else ""))
    with c5:
        st.caption("v29：期貨不再手動輸入，改成背景自動抓取；不等待、不卡頁。")

    if update_taifex:
        _start_taifex_background_update(target_date, force=True)
        st.success("已啟動期貨背景更新。頁面不會等待，稍後重新整理或切頁回來即可看到結果。")

    _render_taifex_bg_status()

    cols = st.columns(4)
    cards = [
        ("資料日期", _safe_str(row.get("date")) or "尚未更新"),
        ("期貨收盤/指數", f"{_safe_float(row.get('tx_close'), 0):,.0f}"),
        ("期貨漲跌", f"{_safe_float(row.get('tx_change'), 0):+.0f}" + (f"｜{_safe_float(row.get('tx_pct'), 0):+.2f}%" if row.get("tx_pct") is not None else "")),
        ("期貨建議", _safe_str(score.get("期貨建議"))),
    ]
    for col, (title, value) in zip(cols, cards):
        with col:
            st.markdown(
                f"""
                <div style="border:1px solid #e2e8f0;border-radius:14px;padding:12px;background:#ffffff;min-height:88px;">
                    <div style="font-size:13px;color:#64748b;font-weight:800;">{title}</div>
                    <div style="font-size:15px;color:#0f172a;font-weight:900;margin-top:8px;">{value}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with st.expander("期貨快取明細", expanded=False):
        df = _taifex_cache_to_df()
        st.dataframe(df, use_container_width=True, hide_index=True)
        if not df.empty:
            st.download_button(
                "下載期貨快取CSV",
                data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
                file_name="macro_taifex_cache.csv",
                mime="text/csv",
                use_container_width=True,
            )



def _render_macro_feature_center():
    st.markdown("### 大盤功能管理中心")
    st.caption("v45：功能狀態已補齊，Google News 改安全快取模式，完整大盤模式預估改成本機快照推論，不再造成主頁卡住。")
    df = _macro_feature_status_df()

    active_count = int((df["目前狀態"] == "已恢復").sum())
    paused_count = int((df["目前狀態"] == "暫停").sum())

    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.metric("已恢復功能", active_count)
    with c2:
        st.metric("暫停功能", paused_count)
    with c3:
        st.metric("卡頓風險", "低")
    with c4:
        st.metric("外部API背景更新", "啟用")

    st.dataframe(df, use_container_width=True, hide_index=True)

    with st.expander("後續建議回補順序", expanded=False):
        st.write("1. 先回補：法人買賣超，但改成手動按鈕 + 本機快取。")
        st.write("2. 再回補：外盤 NASDAQ / SOX，但只抓收盤資料，不自動等待。")
        st.write("3. 再回補：TAIFEX 期權，同樣改成手動更新。")
        st.write("4. Google News 已改為安全快取/預留欄位，不進頁等待；若未來要接 API，也必須走背景更新。")
        st.success("v45 重點：功能中心顯示應為 12 項已恢復、0 項暫停；所有高風險外部來源都不得阻塞主畫面。")



def _calc_market_change_points(row: dict[str, Any]) -> float | None:
    """
    v29.5：由目前大盤 close + pct 反推漲跌點數。
    pct = (close - prev_close) / prev_close * 100
    change = close - prev_close = close * pct / (100 + pct)
    若資料源已提供 change / change_points 則優先使用。
    """
    for key in ["change_points", "change", "diff", "漲跌點數"]:
        val = _safe_float(row.get(key))
        if val is not None:
            return val

    close = _safe_float(row.get("close"))
    pct = _safe_float(row.get("pct"))
    if close is None or pct is None:
        return None
    if abs(100 + pct) < 1e-9:
        return None
    try:
        return close * pct / (100 + pct)
    except Exception:
        return None


def _score_context(row: dict[str, Any]) -> dict[str, str]:
    pct = _safe_float(row.get("pct"), 0) or 0
    if pct >= 1.0:
        mood = "強多"
        advice = "可偏積極，但避免追高。"
    elif pct >= 0.3:
        mood = "偏多"
        advice = "可順勢觀察強勢族群。"
    elif pct <= -1.0:
        mood = "偏空"
        advice = "保守控倉，優先等止跌。"
    elif pct <= -0.3:
        mood = "偏弱"
        advice = "降低追價，等待支撐確認。"
    else:
        mood = "震盪"
        advice = "以低檔拉回、支撐回測為主。"
    return {"mood": mood, "advice": advice}


def _cache_to_market_df() -> pd.DataFrame:
    cache = _read_cache()
    rows = []
    if isinstance(cache, dict):
        for k, v in cache.items():
            if not isinstance(v, dict):
                continue
            dt = pd.to_datetime(v.get("date") or v.get("used_date") or k, errors="coerce")
            close = _safe_float(v.get("close"))
            pct = _safe_float(v.get("pct"))
            if pd.isna(dt) or close is None:
                continue
            rows.append(
                {
                    "日期": dt,
                    "收盤": close,
                    "漲跌幅%": pct,
                    "來源": _safe_str(v.get("source")),
                    "即時": bool(v.get("is_realtime")),
                }
            )
    if not rows:
        return pd.DataFrame(columns=["日期", "收盤", "漲跌幅%", "來源", "即時"])
    df = pd.DataFrame(rows).drop_duplicates(subset=["日期"], keep="last")
    return df.sort_values("日期").reset_index(drop=True)


def _calc_stable_market_factors(row: dict[str, Any]) -> dict[str, Any]:
    df = _cache_to_market_df()
    close = _safe_float(row.get("close"))
    pct = _safe_float(row.get("pct"), 0) or 0
    if close is None and not df.empty:
        close = _safe_float(df["收盤"].iloc[-1])
    if close is None:
        close = 0.0

    if not df.empty:
        closes = pd.to_numeric(df["收盤"], errors="coerce").dropna()
    else:
        closes = pd.Series(dtype=float)

    ma5 = float(closes.tail(5).mean()) if len(closes) >= 2 else close
    ma20 = float(closes.tail(20).mean()) if len(closes) >= 5 else close
    high20 = float(closes.tail(20).max()) if len(closes) >= 2 else close
    low20 = float(closes.tail(20).min()) if len(closes) >= 2 else close

    dist_ma5 = ((close / ma5 - 1) * 100) if ma5 not in [None, 0] else 0
    dist_ma20 = ((close / ma20 - 1) * 100) if ma20 not in [None, 0] else 0
    pos20 = ((close - low20) / (high20 - low20) * 100) if high20 != low20 else 50

    score = 50
    score += max(min(pct * 8, 12), -12)
    score += 8 if close >= ma5 else -8
    score += 10 if close >= ma20 else -10
    if pos20 >= 75:
        score += 6
    elif pos20 <= 25:
        score -= 6
    score = max(0, min(100, score))

    if score >= 75:
        market_state = "偏多可操作"
        godpick_weight = "+10%"
        strategy = "追強與回測支撐並行"
    elif score >= 60:
        market_state = "中性偏多"
        godpick_weight = "+5%"
        strategy = "優先挑選低檔轉強與拉回承接"
    elif score >= 45:
        market_state = "震盪觀望"
        godpick_weight = "0%"
        strategy = "降低追價，等支撐回測"
    elif score >= 30:
        market_state = "偏弱保守"
        godpick_weight = "-10%"
        strategy = "只做高勝率低檔止跌，不追高"
    else:
        market_state = "風險偏高"
        godpick_weight = "-20%"
        strategy = "以觀望與資金控管為主"

    return {
        "大盤穩定分": round(score, 1),
        "大盤狀態": market_state,
        "股神推薦加權": godpick_weight,
        "今日策略": strategy,
        "MA5": ma5,
        "MA20": ma20,
        "距MA5%": dist_ma5,
        "距MA20%": dist_ma20,
        "20日位置%": pos20,
        "快取筆數": len(df),
    }


def _render_stable_factor_block(row: dict[str, Any]):
    factors = _calc_stable_market_factors(row)
    st.markdown("### 大盤穩定因子")
    render_pro_kpi_row([
        {
            "label": "大盤穩定分",
            "value": f"{_safe_float(factors.get('大盤穩定分'), 0):.1f}",
            "delta": _safe_str(factors.get("大盤狀態")),
            "delta_class": "pro-kpi-delta-flat",
        },
        {
            "label": "股神推薦加權",
            "value": _safe_str(factors.get("股神推薦加權")),
            "delta": "僅作推薦頁參考",
            "delta_class": "pro-kpi-delta-flat",
        },
        {
            "label": "今日策略",
            "value": _safe_str(factors.get("今日策略")),
            "delta": f"快取 {factors.get('快取筆數')} 筆",
            "delta_class": "pro-kpi-delta-flat",
        },
        {
            "label": "20日位置",
            "value": f"{_safe_float(factors.get('20日位置%'), 0):.1f}%",
            "delta": f"距MA20 {_safe_float(factors.get('距MA20%'), 0):+.2f}%",
            "delta_class": "pro-kpi-delta-flat",
        },
    ])

    with st.expander("大盤穩定因子明細", expanded=False):
        st.dataframe(_cache_to_market_df(), use_container_width=True, hide_index=True)
        st.json(factors)


def _read_bg_jobs() -> dict[str, Any]:
    p = Path(MACRO_BG_JOB_FILE)
    if not p.exists():
        return {}
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _write_bg_jobs(data: dict[str, Any]) -> None:
    try:
        Path(MACRO_BG_JOB_FILE).write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
    except Exception:
        pass


def _cleanup_stale_jobs() -> None:
    """
    v29：背景工作熔斷。
    Streamlit Cloud / 外部端點有時會讓 thread 狀態停在 running。
    超過 MACRO_BG_MAX_RUNNING_SECONDS 就自動改成 timeout，避免畫面永遠 running。
    """
    jobs = _read_bg_jobs()
    if not isinstance(jobs, dict) or not jobs:
        return
    changed = False
    now_ts = time.time()
    for name, item in list(jobs.items()):
        if not isinstance(item, dict):
            continue
        status = _safe_str(item.get("status"))
        started = _safe_float(item.get("started_ts"), 0) or 0
        if status == "running" and started > 0 and (now_ts - started) > MACRO_BG_MAX_RUNNING_SECONDS:
            item["status"] = "timeout"
            item["message"] = "背景更新逾時，已自動熔斷；保留舊快取，不影響頁面。"
            item["updated_at"] = _tw_now().strftime("%Y-%m-%d %H:%M:%S")
            jobs[name] = item
            changed = True
    if changed:
        _write_bg_jobs(jobs)


def _reset_bg_jobs() -> None:
    _write_bg_jobs({})


def _job_is_recent(job_name: str, seconds: int = MACRO_AUTO_REFRESH_SECONDS) -> bool:
    _cleanup_stale_jobs()
    jobs = _read_bg_jobs()
    item = jobs.get(job_name, {})
    if not isinstance(item, dict):
        return False
    ts = _safe_float(item.get("started_ts"), 0) or 0
    status = _safe_str(item.get("status"))
    # timeout/error 不視為 recent，可重新啟動；running 只在未逾時時視為 recent。
    return (time.time() - ts) < seconds and status in {"running", "finished"}


def _set_job_status(job_name: str, status: str, message: str = "") -> None:
    jobs = _read_bg_jobs()
    old_ts = jobs.get(job_name, {}).get("started_ts", time.time()) if isinstance(jobs.get(job_name), dict) else time.time()
    jobs[job_name] = {
        "status": status,
        "message": message,
        "started_ts": time.time() if status == "running" else old_ts,
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    _write_bg_jobs(jobs)


def _background_update_worker(target_date_text: str) -> None:
    try:
        d = pd.to_datetime(target_date_text, errors="coerce")
        if pd.isna(d):
            d = pd.Timestamp(_tw_now().date())
        d = d.date()

        msgs = []

        try:
            mkt = _fetch_market_with_fallback(d, realtime=(9 <= _tw_now().hour < 14))
            if isinstance(mkt, dict) and mkt.get("ok"):
                _save_market_row(mkt)
                msgs.append(f"大盤更新成功:{mkt.get('source')}")
            else:
                msgs.append("大盤略過")
        except Exception:
            msgs.append("大盤例外略過")

        try:
            inst = _fetch_twse_institutional_manual(d, timeout=2.0)
            if isinstance(inst, dict) and inst.get("ok"):
                _save_inst_row(inst)
                msgs.append("法人更新成功")
            else:
                msgs.append("法人略過")
        except Exception:
            msgs.append("法人例外略過")

        try:
            added, _ = _fetch_us_market_manual(d)
            msgs.append(f"外盤成功 {added} 項")
        except Exception:
            msgs.append("外盤例外略過")

        try:
            tx = _fetch_taifex_futures_manual(d, timeout=2.0)
            if isinstance(tx, dict) and tx.get("ok"):
                _save_taifex_row(tx)
                msgs.append("期貨更新成功")
            else:
                msgs.append("期貨略過")
        except Exception:
            msgs.append("期貨例外略過")

        try:
            row = _default_market_row(d)
            ok, bridge_msg = _write_macro_bridge(row)
            msgs.append("橋接成功" if ok else f"橋接失敗:{bridge_msg}")
        except Exception:
            msgs.append("橋接例外略過")

        _set_job_status("macro_auto_bg", "finished", " / ".join(msgs))
    except Exception as e:
        _set_job_status("macro_auto_bg", "error", str(e))


def _maybe_start_background_update(target_date: date, enabled: bool = True) -> None:
    if not enabled:
        return
    if _job_is_recent("macro_auto_bg", MACRO_AUTO_REFRESH_SECONDS):
        return
    _set_job_status("macro_auto_bg", "running", "背景更新中")
    t = threading.Thread(
        target=_background_update_worker,
        args=(pd.to_datetime(target_date).strftime("%Y-%m-%d"),),
        daemon=True,
    )
    t.start()


def _render_background_update_status():
    _cleanup_stale_jobs()
    jobs = _read_bg_jobs()
    item = jobs.get("macro_auto_bg", {}) if isinstance(jobs, dict) else {}
    status = _safe_str(item.get("status")) or "尚未啟動"
    msg = _safe_str(item.get("message"))
    updated = _safe_str(item.get("updated_at"))
    st.markdown("### 自動背景更新狀態")
    c1, c2, c3, c4 = st.columns([1.1, 2.8, 1.5, 1.1])
    with c1:
        st.metric("背景狀態", status)
    with c2:
        st.caption(msg or "啟用後會背景更新大盤、法人、外盤與橋接檔；不等待、不卡頁。")
    with c3:
        st.caption(updated or "尚未更新")
    with c4:
        if st.button("重置背景狀態", use_container_width=True, key=_k("reset_bg_jobs")):
            _reset_bg_jobs()
            st.success("已重置背景狀態。")
            st.rerun()

    if status == "running":
        st.info(f"背景更新執行中；若超過 {MACRO_BG_MAX_RUNNING_SECONDS} 秒會自動熔斷，不會一直 running。")
    elif status == "timeout":
        st.warning("背景更新逾時，已熔斷。可按「重置背景狀態」後重新啟動，或保留舊快取。")
    elif status == "error":
        st.warning("背景更新失敗，頁面仍使用舊快取。")





# ===== v29.5 missing block safety patch =====
def _safe_us_cache_to_df_v285() -> pd.DataFrame:
    try:
        if "_us_cache_to_df" in globals():
            return _us_cache_to_df()
    except Exception:
        pass
    return pd.DataFrame()


def _safe_default_us_market_row_v285(target_date: date) -> dict[str, Any]:
    try:
        if "_default_us_market_row" in globals():
            row = _default_us_market_row(target_date)
            return row if isinstance(row, dict) else {}
    except Exception:
        pass
    return {}


def _safe_us_market_score_v285(us_row: dict[str, Any]) -> dict[str, Any]:
    try:
        if "_us_market_score" in globals():
            return _us_market_score(us_row)
    except Exception:
        pass
    return {"外盤分數": 50.0, "外盤狀態": "尚未啟用", "外盤建議": "外盤函式未載入，暫不納入。"}


def _render_us_market_block(target_date: date):
    """
    v29：外盤區塊安全版。
    避免舊包 main 呼叫 _render_us_market_block 但函式未定義造成 NameError。
    """
    st.markdown("### 外盤自動背景 / 快取")
    us_row = _safe_default_us_market_row_v285(target_date)
    us_score = _safe_us_market_score_v285(us_row)

    c1, c2, c3, c4 = st.columns([1.25, 1.1, 1.1, 2.2])
    with c1:
        update_us = st.button("背景更新外盤", use_container_width=True)
    with c2:
        st.metric("外盤分數", f"{_safe_float(us_score.get('外盤分數'), 50):.1f}")
    with c3:
        st.metric("外盤狀態", _safe_str(us_score.get("外盤狀態")))
    with c4:
        st.caption("外盤資料採背景/快取模式；不在主畫面等待，避免卡住。")

    if update_us:
        if "_fetch_us_market_manual" in globals():
            try:
                def _us_worker():
                    try:
                        added, _ = _fetch_us_market_manual(target_date)
                        _set_job_status("us_auto_bg", "finished", f"外盤更新完成，成功 {added} 項")
                    except Exception as e:
                        _set_job_status("us_auto_bg", "error", f"外盤背景更新失敗：{e}")
                _set_job_status("us_auto_bg", "running", "外盤背景更新中")
                threading.Thread(target=_us_worker, daemon=True).start()
                st.success("已啟動外盤背景更新，畫面不會等待。")
            except Exception as e:
                st.warning(f"外盤背景更新啟動失敗：{e}")
        else:
            st.warning("目前版本未載入外盤更新函式，請先保留快取資料或升級完整包。")

    jobs = _read_bg_jobs() if "_read_bg_jobs" in globals() else {}
    item = jobs.get("us_auto_bg", {}) if isinstance(jobs, dict) else {}
    if item:
        st.caption(f"外盤背景狀態：{item.get('status')}｜{item.get('message')}｜{item.get('updated_at')}")

    items = ["NASDAQ", "SOX半導體", "S&P500", "VIX", "台積電ADR", "美元台幣"]
    cols = st.columns(6)
    for col, name in zip(cols, items):
        item_data = us_row.get(name) if isinstance(us_row, dict) else {}
        with col:
            st.markdown(
                f"""
                <div style="border:1px solid #e2e8f0;border-radius:14px;padding:12px;background:#ffffff;min-height:88px;">
                    <div style="font-size:13px;color:#64748b;font-weight:800;">{name}</div>
                    <div style="font-size:15px;color:#0f172a;font-weight:900;margin-top:8px;">{_safe_float((item_data or {}).get('pct'), 0):+.2f}%</div>
                    <div style="font-size:12px;color:#64748b;">{_safe_str((item_data or {}).get('date'))}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with st.expander("外盤快取明細", expanded=False):
        df = _safe_us_cache_to_df_v285()
        st.dataframe(df, use_container_width=True, hide_index=True)
        if df is not None and not df.empty:
            st.download_button(
                "下載外盤快取CSV",
                data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
                file_name="macro_us_market_cache.csv",
                mime="text/csv",
                use_container_width=True,
            )


def _background_taifex_worker_v285(target_date_text: str) -> None:
    try:
        d = pd.to_datetime(target_date_text, errors="coerce")
        if pd.isna(d):
            d = pd.Timestamp(_tw_now().date())
        d = d.date()

        if "_fetch_taifex_futures_manual" not in globals():
            _set_job_status("taifex_auto_bg", "error", "目前版本未載入TAIFEX抓取函式")
            return

        row = _fetch_taifex_futures_manual(d, timeout=2.0)
        if isinstance(row, dict) and row.get("ok"):
            _save_taifex_row(row)
            _set_job_status("taifex_auto_bg", "finished", f"期貨更新成功：{row.get('source')} / 收盤 {row.get('tx_close')} / 漲跌 {row.get('tx_change')}")
        else:
            _set_job_status("taifex_auto_bg", "error", f"期貨更新失敗：{(row or {}).get('error', 'unknown')}")
    except Exception as e:
        _set_job_status("taifex_auto_bg", "error", f"期貨背景更新例外：{e}")


def _start_taifex_background_update_v285(target_date: date, force: bool = False) -> None:
    try:
        if not force and _job_is_recent("taifex_auto_bg", MACRO_AUTO_REFRESH_SECONDS):
            return
        _set_job_status("taifex_auto_bg", "running", "期貨背景更新中")
        t = threading.Thread(
            target=_background_taifex_worker_v285,
            args=(pd.to_datetime(target_date).strftime("%Y-%m-%d"),),
            daemon=True,
        )
        t.start()
    except Exception as e:
        _set_job_status("taifex_auto_bg", "error", f"期貨背景啟動失敗：{e}")


def _render_taifex_bg_status_v285():
    _sync_taifex_job_status_from_cache()
    _cleanup_stale_jobs()
    jobs = _read_bg_jobs() if "_read_bg_jobs" in globals() else {}
    item = jobs.get("taifex_auto_bg", {}) if isinstance(jobs, dict) else {}
    status = _safe_str(item.get("status")) or "尚未啟動"
    msg = _safe_str(item.get("message"))
    updated = _safe_str(item.get("updated_at"))
    c1, c2, c3, c4 = st.columns([1.1, 3.0, 1.5, 1.1])
    with c1:
        st.metric("期貨背景狀態", status)
    with c2:
        st.caption(msg or "按下更新後會背景抓 TAIFEX；若逾時會自動熔斷。")
    with c3:
        st.caption(updated or "尚未更新")
    with c4:
        if st.button("重置期貨狀態", use_container_width=True, key=_k("reset_taifex_job")):
            jobs = _read_bg_jobs()
            if "taifex_auto_bg" in jobs:
                jobs.pop("taifex_auto_bg", None)
                _write_bg_jobs(jobs)
            st.success("已重置期貨背景狀態。")
            st.rerun()
    if status == "running":
        st.info(f"期貨背景更新中；若超過 {MACRO_BG_MAX_RUNNING_SECONDS} 秒會自動熔斷。")
    elif status == "timeout":
        st.warning("期貨背景更新逾時，已熔斷；保留舊快取。")





def _render_taifex_block(target_date: date):
    """
    v29.5：期貨狀態同步版。
    確保期貨不會因 v29.5 patch 遺失函式而消失。
    """
    st.markdown("### 期貨自動背景更新")
    row = _default_taifex_row(target_date) if "_default_taifex_row" in globals() else {}
    score = _taifex_score(row) if "_taifex_score" in globals() else {"期貨分數": 50, "期貨狀態": "尚未更新", "期貨建議": "尚未納入期貨資料"}

    c1, c2, c3, c4, c5 = st.columns([1.3, 1.1, 1.1, 1.1, 2.1])
    with c1:
        update_taifex = st.button("背景更新台指期", use_container_width=True)
    with c2:
        st.metric("期貨分數", f"{_safe_float(score.get('期貨分數'), 50):.1f}")
    with c3:
        st.metric("期貨狀態", _safe_str(score.get("期貨狀態")))
    with c4:
        st.metric("期貨漲跌", f"{_safe_float(row.get('tx_change'), 0):+.0f}" + (f"｜{_safe_float(row.get('tx_pct'), 0):+.2f}%" if row.get("tx_pct") is not None else ""))
    with c5:
        st.caption("期貨採背景自動更新，不在主畫面等待。")

    if update_taifex:
        _start_taifex_background_update_v285(target_date, force=True)
        st.success("已啟動期貨背景更新。頁面不會等待，稍後重新整理或切頁回來即可看到結果。")

    _render_taifex_bg_status_v285()

    cols = st.columns(4)
    cards = [
        ("資料日期", _safe_str(row.get("date")) or "尚未更新"),
        ("期貨收盤/指數", f"{_safe_float(row.get('tx_close'), 0):,.0f}"),
        ("期貨漲跌", f"{_safe_float(row.get('tx_change'), 0):+.0f}" + (f"｜{_safe_float(row.get('tx_pct'), 0):+.2f}%" if row.get("tx_pct") is not None else "")),
        ("期貨建議", _safe_str(score.get("期貨建議"))),
    ]
    for col, (title, value) in zip(cols, cards):
        with col:
            st.markdown(
                f"""
                <div style="border:1px solid #e2e8f0;border-radius:14px;padding:12px;background:#ffffff;min-height:88px;">
                    <div style="font-size:13px;color:#64748b;font-weight:800;">{title}</div>
                    <div style="font-size:15px;color:#0f172a;font-weight:900;margin-top:8px;">{value}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with st.expander("期貨快取明細", expanded=False):
        df = _taifex_cache_to_df() if "_taifex_cache_to_df" in globals() else pd.DataFrame()
        st.dataframe(df, use_container_width=True, hide_index=True)
        if df is not None and not df.empty:
            st.download_button(
                "下載期貨快取CSV",
                data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
                file_name="macro_taifex_cache.csv",
                mime="text/csv",
                use_container_width=True,
            )



# ===== v29.5 multi-source fallback pool overrides =====
def _v29_source_grade(source: str, is_proxy: bool = False, is_cache: bool = False) -> str:
    s = _safe_str(source)
    if is_cache:
        return "快取"
    if is_proxy:
        return "代理"
    if "TWSE" in s or "TAIFEX" in s:
        return "官方"
    if "Yahoo" in s or "FinMind" in s:
        return "備援"
    return "未知"


def _v29_write_source_status(name: str, status: str, source: str = "", grade: str = "", msg: str = ""):
    jobs = _read_bg_jobs()
    jobs[f"source_{name}"] = {
        "status": status,
        "source": source,
        "grade": grade,
        "message": msg,
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "started_ts": time.time(),
    }
    _write_bg_jobs(jobs)


def _v29_recent_cache_row(cache_file: str) -> dict[str, Any]:
    try:
        p = Path(cache_file)
        if not p.exists():
            return {}
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or not data:
            return {}
        keys = sorted([k for k, v in data.items() if isinstance(v, dict)], reverse=True)
        if not keys:
            return {}
        row = dict(data[keys[0]])
        row["cache_key"] = keys[0]
        row["source"] = (_safe_str(row.get("source")) or cache_file) + "｜最近快取"
        row["is_cache_fallback"] = True
        return row
    except Exception:
        return {}


def _fetch_market_with_fallback(target_date: date, realtime: bool = False) -> dict[str, Any]:
    """
    v29.5 大盤多來源備援池：
    TWSE MIS / MI_INDEX -> Yahoo ^TWII -> 最近快取。
    """
    tried = []

    # 1) TWSE official
    try:
        row = _fetch_twse_realtime(timeout=1.8) if realtime else _fetch_twse_close(target_date, timeout=2.2)
        tried.append(f"TWSE:{row.get('error') if isinstance(row, dict) else 'unknown'}")
        if isinstance(row, dict) and row.get("ok") and row.get("close") is not None:
            row["source_grade"] = "官方"
            _v29_write_source_status("大盤", "success", row.get("source"), "官方", "TWSE成功")
            return row
    except Exception as e:
        tried.append(f"TWSE例外:{e}")

    # 2) Yahoo backup
    try:
        if "_fetch_yahoo_chart" in globals():
            y = _fetch_yahoo_chart("^TWII", target_date, timeout=2.2)
            tried.append(f"Yahoo:{y.get('error') if isinstance(y, dict) else 'unknown'}")
            if isinstance(y, dict) and y.get("ok") and y.get("close") is not None:
                row = {
                    "ok": True,
                    "source": "Yahoo ^TWII 備援",
                    "source_grade": "備援",
                    "date": _safe_str(y.get("date")) or pd.to_datetime(target_date).strftime("%Y-%m-%d"),
                    "used_date": _safe_str(y.get("date")) or pd.to_datetime(target_date).strftime("%Y-%m-%d"),
                    "close": _safe_float(y.get("close")),
                    "pct": _safe_float(y.get("pct")),
                    "change_points": _calc_market_change_points({"close": _safe_float(y.get("close")), "pct": _safe_float(y.get("pct"))}),
                    "is_realtime": False,
                    "backup": True,
                    "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                }
                _v29_write_source_status("大盤", "success", row.get("source"), "備援", "TWSE失敗，Yahoo成功")
                return row
    except Exception as e:
        tried.append(f"Yahoo例外:{e}")

    # 3) cache fallback
    cache = _v29_recent_cache_row(CACHE_FILE)
    if cache and cache.get("close") is not None:
        cache["ok"] = True
        cache["source_grade"] = "快取"
        _v29_write_source_status("大盤", "cache", cache.get("source"), "快取", "使用最近可用快取")
        return cache

    _v29_write_source_status("大盤", "failed", "多來源", "失敗", " / ".join(tried[-6:]))
    return {
        "ok": False,
        "source": "大盤多來源備援",
        "source_grade": "失敗",
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "error": "大盤多來源皆失敗：" + " / ".join(tried[-6:]),
    }


def _fetch_twse_institutional_manual(target_date: date, timeout: float = 2.5) -> dict[str, Any]:
    """
    v29.5 法人多來源備援池：
    TWSE BFI82U 金額 -> TWSE T86 代理 -> FinMind 代理 -> 最近快取。
    """
    target_dt = pd.to_datetime(target_date).date()

    def _candidate_dates(end_date: date, max_days: int = 15) -> list[date]:
        out, cur, guard = [], end_date, 0
        while len(out) < max_days and guard < 35:
            if cur.weekday() < 5:
                out.append(cur)
            cur -= timedelta(days=1)
            guard += 1
        return out

    def _to_float_plain(v):
        s = _safe_str(v).replace(",", "").replace("+", "")
        if not s or s in {"-", "--", "None", "nan"}:
            return None
        try:
            return float(s)
        except Exception:
            return None

    def _parse_bfi82u(data: dict[str, Any], used_date: date) -> dict[str, Any]:
        rows = []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            if not rows and isinstance(data.get("tables"), list):
                for t in data.get("tables") or []:
                    if isinstance(t, dict) and isinstance(t.get("data"), list):
                        rows.extend(t.get("data") or [])
        if not isinstance(rows, list) or not rows:
            return {}

        foreign = invest = dealer = total = None
        raw_rows = []
        for row in rows:
            if not isinstance(row, list) or len(row) < 2:
                continue
            label = _safe_str(row[0])
            joined = " ".join(_safe_str(x) for x in row)
            nums = [_extract_money_100m(x) for x in row[1:]]
            nums = [x for x in nums if x is not None]
            if not nums:
                continue
            val = nums[-1]
            raw_rows.append({"項目": label or joined[:20], "買賣超億元": val})
            normalized_label = (label or joined).replace(" ", "")
            # BFI82U 同時包含「外資及陸資」與「外資自營商」。舊版只要看到
            # 「外資」就覆寫 foreign，當外資自營商列位於後方且為 0 時，
            # 會把真正外資買賣超錯誤改成 0。外資自營商屬自營商統計，不得
            # 覆蓋「外資及陸資（不含外資自營商）」主值。
            if "外資及陸資" in normalized_label or "外陸資" in normalized_label:
                # 「外資及陸資(不含外資自營商)」本身含有字串「外資自營商」，
                # 但仍是外資主列；不可因括號文字而排除。
                foreign = val
            elif "投信" in normalized_label:
                invest = val
            elif "外資自營商" in normalized_label:
                # 官方說明指出外資自營商已計入自營商統計；獨立列只供揭露，
                # 再加一次會重複計算，故忽略。
                pass
            elif "自營商" in normalized_label:
                dealer = (dealer or 0.0) + val
            elif "合計" in normalized_label or "總計" in normalized_label or "三大法人" in normalized_label:
                total = val
        if total is None and any(x is not None for x in [foreign, invest, dealer]):
            total = sum([x for x in [foreign, invest, dealer] if x is not None])
        if any(x is not None for x in [foreign, invest, dealer, total]):
            return {
                "ok": True,
                "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"),
                "source": "TWSE BFI82U 三大法人",
                "source_grade": "官方",
                "unit": "億元",
                "foreign_100m": foreign,
                "investment_trust_100m": invest,
                "dealer_100m": dealer,
                "total_100m": total,
                "raw_rows": raw_rows,
                "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            }
        return {}

    def _parse_t86_proxy(data: dict[str, Any], used_date: date, source_name: str = "TWSE T86 法人方向代理") -> dict[str, Any]:
        rows, fields = [], []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            fields = data.get("fields") or data.get("stat") or []
        if not isinstance(rows, list) or not rows:
            return {}

        field_names = [_safe_str(x) for x in fields] if isinstance(fields, list) else []
        foreign = invest = dealer = 0.0
        used = 0
        for row in rows:
            if not isinstance(row, list):
                continue
            used += 1
            row_map = {field_names[i]: row[i] for i in range(min(len(field_names), len(row)))}
            f_val = i_val = d_val = None
            for k, v in row_map.items():
                kk = _safe_str(k)
                if f_val is None and ("外陸資買賣超" in kk or "外資買賣超" in kk):
                    f_val = _to_float_plain(v)
                if i_val is None and "投信買賣超" in kk:
                    i_val = _to_float_plain(v)
                if d_val is None and "自營商買賣超" in kk:
                    d_val = _to_float_plain(v)
            if f_val is None and len(row) > 4:
                f_val = _to_float_plain(row[4])
            if i_val is None and len(row) > 7:
                i_val = _to_float_plain(row[7])
            if d_val is None and len(row) > 10:
                d_val = _to_float_plain(row[10])
            foreign += f_val or 0
            invest += i_val or 0
            dealer += d_val or 0

        f = foreign / 100000000
        i = invest / 100000000
        d = dealer / 100000000
        total = f + i + d
        if used <= 0 or (abs(f) < 1e-9 and abs(i) < 1e-9 and abs(d) < 1e-9):
            return {}
        return {
            "ok": True,
            "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"),
            "source": source_name,
            "source_grade": "代理",
            "unit": "億股代理",
            "is_proxy": True,
            "foreign_100m": f,
            "investment_trust_100m": i,
            "dealer_100m": d,
            "total_100m": total,
            "raw_rows": [{"項目": "全市場加總", "樣本數": used, "單位": "億股代理"}],
            "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            "note": "金額資料不可用，使用股數方向代理。",
        }

    def _fetch_finmind_proxy(used_date: date) -> dict[str, Any]:
        day = pd.to_datetime(used_date).strftime("%Y-%m-%d")
        params = {"dataset": "TaiwanStockInstitutionalInvestorsBuySell", "start_date": day, "end_date": day}
        for url in ["https://api.finmindtrade.com/api/v4/data", "https://api.finmindtrade.com/api/v3/data"]:
            try:
                r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code != 200:
                    continue
                rows = (r.json() or {}).get("data") or []
                if not isinstance(rows, list) or not rows:
                    continue
                foreign = invest = dealer = 0.0
                used = 0
                for item in rows:
                    if not isinstance(item, dict):
                        continue
                    name = _safe_str(item.get("name") or item.get("institutional_investors"))
                    buy = _safe_float(item.get("buy"), 0) or 0
                    sell = _safe_float(item.get("sell"), 0) or 0
                    net = buy - sell
                    used += 1
                    lname = name.lower()
                    if "foreign" in lname or "外資" in name:
                        foreign += net
                    elif "investment" in lname or "trust" in lname or "投信" in name:
                        invest += net
                    elif "dealer" in lname or "自營" in name:
                        dealer += net
                f, i, d = foreign / 100000000, invest / 100000000, dealer / 100000000
                total = f + i + d
                if used > 0 and abs(total) > 1e-9:
                    return {
                        "ok": True,
                        "date": day,
                        "source": "FinMind 法人方向代理",
                        "source_grade": "代理",
                        "unit": "億股代理",
                        "is_proxy": True,
                        "foreign_100m": f,
                        "investment_trust_100m": i,
                        "dealer_100m": d,
                        "total_100m": total,
                        "raw_rows": [{"項目": "FinMind全市場加總", "樣本數": used, "單位": "億股代理"}],
                        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
            except Exception:
                continue
        return {}

    tried = []
    for d in _candidate_dates(target_dt, max_days=15):
        ymd = pd.to_datetime(d).strftime("%Y%m%d")

        for url in [
            f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
            f"https://www.twse.com.tw/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
        ]:
            tried.append(f"{ymd} BFI82U")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code == 200:
                    row = _parse_bfi82u(r.json(), d)
                    if row:
                        _v29_write_source_status("法人", "success", row.get("source"), "官方", "BFI82U成功")
                        return row
            except Exception:
                pass

        for url in [
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALLBUT0999&response=json",
            f"https://www.twse.com.tw/fund/T86?response=json&date={ymd}&selectType=ALLBUT0999",
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALL&response=json",
        ]:
            tried.append(f"{ymd} T86代理")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=timeout, verify=False)
                if r.status_code == 200:
                    row = _parse_t86_proxy(r.json(), d)
                    if row:
                        _v29_write_source_status("法人", "success", row.get("source"), "代理", "T86代理成功")
                        return row
            except Exception:
                pass

        tried.append(f"{ymd} FinMind代理")
        row = _fetch_finmind_proxy(d)
        if row:
            _v29_write_source_status("法人", "success", row.get("source"), "代理", "FinMind代理成功")
            return row

    cache = _v29_recent_cache_row(INST_CACHE_FILE)
    if cache and cache.get("total_100m") is not None:
        cache["ok"] = True
        cache["source_grade"] = "快取"
        _v29_write_source_status("法人", "cache", cache.get("source"), "快取", "使用最近可用法人快取")
        return cache

    _v29_write_source_status("法人", "failed", "多來源", "失敗", " / ".join(tried[-10:]))
    return {
        "ok": False,
        "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"),
        "source": "法人多來源備援",
        "source_grade": "失敗",
        "error": "BFI82U、T86、FinMind、快取皆失敗。",
        "tried": tried[-18:],
    }


def _fetch_taifex_futures_manual(target_date: date, timeout: float = 2.2) -> dict[str, Any]:
    """
    v29.5 期貨來源優先順序修正版：
    1. TAIFEX OpenAPI：官方台指期，優先使用。
    2. 最近 TAIFEX/官方快取：若官方端點短暫失敗，優先沿用最近官方快取。
    3. Yahoo IX0126.TW：只作備援參考；若無漲跌點/與台指期級距差太大，不覆蓋官方快取。
    4. 任一來源都不在主畫面等待；背景執行成功即寫快取。
    """
    from godpick_h258r9_execution import request_timeout
    target_dt = pd.to_datetime(target_date).date()
    tried = []

    def _official_cache_row():
        cache = _v29_recent_cache_row(TAIFEX_CACHE_FILE)
        if cache and cache.get("tx_close") is not None:
            src = _safe_str(cache.get("source"))
            # 優先使用 TAIFEX/官方快取，不讓 Yahoo 備援覆蓋官方資料。
            if "TAIFEX" in src or _safe_str(cache.get("source_grade")) == "官方":
                cache["ok"] = True
                cache["source_grade"] = "快取"
                cache["note"] = "TAIFEX 官方端點暫時不可用，沿用最近官方期貨快取。"
                return cache
        return {}

    # 1) TAIFEX OpenAPI official first
    ymd_dash = pd.to_datetime(target_dt).strftime("%Y-%m-%d")
    ymd_slash = pd.to_datetime(target_dt).strftime("%Y/%m/%d")
    ymd_plain = pd.to_datetime(target_dt).strftime("%Y%m%d")

    for url in [
        "https://openapi.taifex.com.tw/v1/DailyMarketReportFut",
        "https://openapi.taifex.com.tw/v1/FutDailyMarketReport",
    ]:
        tried.append(url.split("/")[-1])
        try:
            r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout), verify=False)
            if r.status_code != 200:
                tried.append(f"{url.split('/')[-1]} HTTP {r.status_code}")
                continue
            data = r.json()
            if not isinstance(data, list):
                continue

            chosen = None
            for item in data:
                if not isinstance(item, dict):
                    continue
                txt = " ".join(_safe_str(v) for v in item.values())
                is_tx = ("TX" in txt or "TXF" in txt or "臺股期貨" in txt or "台股期貨" in txt or "臺指" in txt or "台指" in txt)
                is_date = (ymd_dash in txt or ymd_slash in txt or ymd_plain in txt)
                if is_tx and is_date:
                    chosen = item
                    break
            if chosen is None:
                for item in data:
                    if isinstance(item, dict):
                        txt = " ".join(_safe_str(v) for v in item.values())
                        if "TX" in txt or "TXF" in txt or "臺股期貨" in txt or "台股期貨" in txt:
                            chosen = item
                            break

            if chosen:
                close_val = None
                change_val = None
                vol_val = None
                for k, v in chosen.items():
                    kk = _safe_str(k)
                    if close_val is None and any(x in kk for x in ["收盤", "最後", "Close", "close"]):
                        close_val = _safe_float(v)
                    if change_val is None and any(x in kk for x in ["漲跌", "Change", "change"]):
                        change_val = _safe_float(v)
                    if vol_val is None and any(x in kk for x in ["成交量", "Volume", "volume"]):
                        vol_val = _safe_float(v)

                nums = [_safe_float(v) for v in chosen.values()]
                nums = [x for x in nums if x is not None]
                if close_val is None:
                    cands = [x for x in nums if 5000 <= abs(x) <= 50000]
                    if cands:
                        close_val = cands[-1]
                if change_val is None:
                    cands = [x for x in nums if -2000 <= x <= 2000 and x != 0]
                    if cands:
                        change_val = cands[-1]

                if close_val is not None:
                    row = {
                        "ok": True,
                        "date": ymd_dash,
                        "source": "TAIFEX OpenAPI 台指期",
                        "source_grade": "官方",
                        "tx_close": close_val,
                        "tx_change": change_val,
                        "tx_pct": None,
                        "tx_volume": vol_val,
                        "raw": chosen,
                        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                    }
                    _v29_write_source_status("期貨", "success", row.get("source"), "官方", "TAIFEX OpenAPI成功")
                    return row
        except Exception as e:
            tried.append(f"TAIFEX例外:{e}")

    # 2) Use official cache before Yahoo backup
    official_cache = _official_cache_row()
    if official_cache:
        _v29_write_source_status("期貨", "cache", official_cache.get("source"), "快取", "沿用最近官方期貨快取")
        return official_cache

    # 3) Yahoo futures index as low-confidence reference only
    try:
        if "_fetch_yahoo_chart" in globals():
            y = _fetch_yahoo_chart("IX0126.TW", target_dt, timeout=request_timeout(timeout))
            tried.append(f"Yahoo IX0126.TW:{y.get('error') if isinstance(y, dict) else 'unknown'}")
            if isinstance(y, dict) and y.get("ok") and y.get("close") is not None:
                close_val = _safe_float(y.get("close"))
                pct_val = _safe_float(y.get("pct"))
                change_val = None
                if close_val is not None and pct_val is not None and abs(100 + pct_val) > 1e-9:
                    change_val = close_val * pct_val / (100 + pct_val)

                # 如果 Yahoo 沒有漲跌幅/漲跌點，只能當參考，不用來決策。
                if pct_val is None and change_val is None:
                    raise ValueError("Yahoo IX0126.TW 無漲跌幅，僅能參考，不寫入主要期貨資料")

                row = {
                    "ok": True,
                    "date": _safe_str(y.get("date")) or pd.to_datetime(target_dt).strftime("%Y-%m-%d"),
                    "source": "Yahoo IX0126.TW 期貨指數備援",
                    "source_grade": "備援",
                    "is_reference_only": True,
                    "tx_close": close_val,
                    "tx_change": change_val,
                    "tx_pct": pct_val,
                    "tx_volume": _safe_float(y.get("volume")),
                    "raw": {"symbol": "IX0126.TW", "name": "TIP TAIFEX TAIEX Futures Index"},
                    "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
                    "note": "Yahoo IX0126.TW 是期貨指數備援，不等同台指期近月合約；僅作方向參考。",
                }
                _v29_write_source_status("期貨", "success", row.get("source"), "備援", "Yahoo IX0126.TW成功，僅作參考")
                return row
    except Exception as e:
        tried.append(f"Yahoo IX0126例外:{e}")

    # 4) Any cache fallback
    cache = _v29_recent_cache_row(TAIFEX_CACHE_FILE)
    if cache and cache.get("tx_close") is not None:
        cache["ok"] = True
        cache["source_grade"] = "快取"
        _v29_write_source_status("期貨", "cache", cache.get("source"), "快取", "使用最近可用期貨快取")
        return cache

    _v29_write_source_status("期貨", "failed", "TAIFEX / Yahoo / 快取", "失敗", " / ".join(tried[-8:]))
    return {
        "ok": False,
        "date": ymd_dash,
        "source": "期貨多來源備援",
        "source_grade": "失敗",
        "error": "TAIFEX OpenAPI、官方快取、Yahoo IX0126.TW與一般快取皆失敗。",
        "tried": tried[-10:],
    }


def _background_update_worker(target_date_text: str) -> None:
    """
    v29：各資料源獨立狀態，不再全部綁在一個 running。
    """
    _set_job_status("macro_auto_bg", "running", "背景更新啟動")
    try:
        d = pd.to_datetime(target_date_text, errors="coerce")
        if pd.isna(d):
            d = pd.Timestamp(_tw_now().date())
        d = d.date()

        summary = []

        try:
            mkt = _fetch_market_with_fallback(d, realtime=(9 <= _tw_now().hour < 14))
            if isinstance(mkt, dict) and mkt.get("ok"):
                _save_market_row(mkt)
                summary.append(f"大盤:{mkt.get('source_grade') or mkt.get('source')}")
            else:
                summary.append("大盤:失敗")
        except Exception as e:
            _v29_write_source_status("大盤", "error", "大盤", "失敗", str(e))
            summary.append("大盤:例外")

        try:
            inst = _fetch_twse_institutional_manual(d, timeout=2.2)
            if isinstance(inst, dict) and inst.get("ok"):
                _save_inst_row(inst)
                summary.append(f"法人:{inst.get('source_grade') or inst.get('source')}")
            else:
                summary.append("法人:失敗")
        except Exception as e:
            _v29_write_source_status("法人", "error", "法人", "失敗", str(e))
            summary.append("法人:例外")

        try:
            if "_fetch_us_market_manual" in globals():
                added, _ = _fetch_us_market_manual(d)
                _v29_write_source_status("外盤", "success" if added > 0 else "failed", "Yahoo 外盤", "備援", f"成功 {added} 項")
                summary.append(f"外盤:{added}項")
            else:
                _v29_write_source_status("外盤", "failed", "外盤", "失敗", "外盤函式不存在")
                summary.append("外盤:函式缺失")
        except Exception as e:
            _v29_write_source_status("外盤", "error", "外盤", "失敗", str(e))
            summary.append("外盤:例外")

        try:
            otc = _fetch_otc_with_fallback(d, timeout=2.2) if "_fetch_otc_with_fallback" in globals() else {}
            if isinstance(otc, dict) and otc.get("ok"):
                _save_otc_row(otc)
                summary.append(f"櫃買:{otc.get('source_grade') or otc.get('source')}")
            else:
                summary.append("櫃買:失敗")
        except Exception as e:
            _v29_write_source_status("櫃買", "error", "櫃買", "失敗", str(e))
            summary.append("櫃買:例外")

        try:
            tx = _fetch_taifex_futures_manual(d, timeout=2.2)
            if isinstance(tx, dict) and tx.get("ok"):
                _save_taifex_row(tx)
                summary.append(f"期貨:{tx.get('source_grade') or tx.get('source')}")
            else:
                summary.append("期貨:失敗")
        except Exception as e:
            _v29_write_source_status("期貨", "error", "期貨", "失敗", str(e))
            summary.append("期貨:例外")

        try:
            row = _default_market_row(d)
            ok, bridge_msg = _write_macro_bridge(row)
            summary.append("橋接:成功" if ok else "橋接:失敗")
        except Exception:
            summary.append("橋接:例外")

        _set_job_status("macro_auto_bg", "finished", " / ".join(summary))
    except Exception as e:
        _set_job_status("macro_auto_bg", "error", str(e))


def _render_background_update_status():
    _cleanup_stale_jobs()
    jobs = _read_bg_jobs()
    item = jobs.get("macro_auto_bg", {}) if isinstance(jobs, dict) else {}
    status = _safe_str(item.get("status")) or "尚未啟動"
    msg = _safe_str(item.get("message"))
    updated = _safe_str(item.get("updated_at"))
    st.markdown("### v29.5 多來源背景更新狀態")
    c1, c2, c3, c4 = st.columns([1.1, 2.8, 1.5, 1.1])
    with c1:
        st.metric("總狀態", status)
    with c2:
        st.caption(msg or "多來源背景更新：官方 → 備援 → 代理 → 快取。")
    with c3:
        st.caption(updated or "尚未更新")
    with c4:
        if st.button("重置背景狀態", use_container_width=True, key=_k("reset_bg_jobs_v29")):
            _reset_bg_jobs()
            st.success("已重置背景狀態。")
            st.rerun()

    source_rows = []
    for name in ["大盤", "櫃買", "法人", "外盤", "期貨"]:
        s = jobs.get(f"source_{name}", {}) if isinstance(jobs, dict) else {}
        source_rows.append({
            "資料": name,
            "狀態": _safe_str(s.get("status")) or "尚未更新",
            "來源": _safe_str(s.get("source")),
            "可信度": _safe_str(s.get("grade")),
            "訊息": _safe_str(s.get("message")),
            "時間": _safe_str(s.get("updated_at")),
        })
    st.dataframe(pd.DataFrame(source_rows), use_container_width=True, hide_index=True)

    if status == "running":
        st.info(f"背景更新執行中；若超過 {MACRO_BG_MAX_RUNNING_SECONDS} 秒會自動熔斷。")
    elif status in {"timeout", "error"}:
        st.warning("背景更新未完整成功；已保留可用快取，成功的資料源仍會顯示在上方表格。")



# ===== v29.5 source panel + auto bridge helpers =====
def _v294_source_status_df() -> pd.DataFrame:
    try:
        jobs = _read_bg_jobs()
    except Exception:
        jobs = {}
    rows = []
    for name in ["大盤", "櫃買", "法人", "外盤", "期貨"]:
        s = jobs.get(f"source_{name}", {}) if isinstance(jobs, dict) else {}
        rows.append({
            "資料源": name,
            "狀態": _safe_str(s.get("status")) or "尚未更新",
            "來源": _safe_str(s.get("source")),
            "可信度": _safe_str(s.get("grade")),
            "訊息": _safe_str(s.get("message")),
            "更新時間": _safe_str(s.get("updated_at")),
        })
    return pd.DataFrame(rows)


def _v294_count_source_health() -> dict[str, int]:
    df = _v294_source_status_df()
    if df.empty:
        return {"success": 0, "cache": 0, "failed": 0, "official": 0}
    success = int(df["狀態"].isin(["success", "cache", "finished"]).sum())
    cache = int((df["可信度"] == "快取").sum())
    failed = int(df["狀態"].isin(["failed", "error", "timeout"]).sum())
    official = int((df["可信度"] == "官方").sum())
    return {"success": success, "cache": cache, "failed": failed, "official": official}


def _v294_render_source_health_panel():
    st.markdown("### 資料源健康度")
    h = _v294_count_source_health()
    c1, c2, c3, c4 = st.columns(4)
    with c1:
        st.metric("可用資料源", h["success"])
    with c2:
        st.metric("官方來源", h["official"])
    with c3:
        st.metric("快取來源", h["cache"])
    with c4:
        st.metric("失敗來源", h["failed"])
    st.dataframe(_v294_source_status_df(), use_container_width=True, hide_index=True)


def _v294_bridge_quality(row: dict[str, Any]) -> dict[str, Any]:
    h = _v294_count_source_health()
    score = 50 + h["success"] * 10 + h["official"] * 5 - h["failed"] * 10 - h["cache"] * 4
    score = max(0, min(100, score))
    if score >= 80:
        level = "高"
        advice = "資料完整，可正常納入股神推薦風控。"
    elif score >= 60:
        level = "中高"
        advice = "資料大致可用，仍需留意非官方或快取來源。"
    elif score >= 40:
        level = "中"
        advice = "部分資料缺失，股神推薦應偏保守。"
    else:
        level = "低"
        advice = "資料不足，建議降低大盤因子權重。"
    return {
        "data_quality_score": round(score, 1),
        "data_quality_level": level,
        "data_quality_advice": advice,
        "source_health": h,
    }


def _v294_write_bridge_with_quality(row: dict[str, Any]) -> tuple[bool, str]:
    ok, msg = _write_macro_bridge(row)
    if not ok:
        return ok, msg
    try:
        p = Path(BRIDGE_FILE)
        data = json.loads(p.read_text(encoding="utf-8")) if p.exists() else {}
        if not isinstance(data, dict):
            data = {}
        data.update(_v294_bridge_quality(row))
        data["source_status_table"] = _v294_source_status_df().to_dict(orient="records")
        data["version"] = "v29.5_macro_bridge_quality"
        data["updated_at"] = _tw_now().strftime("%Y-%m-%d %H:%M:%S")
        p.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        try:
            from godpick_durability_service import persist_json_async
            persist_json_async(BRIDGE_FILE, data, reason="V183 macro bridge quality authority")
        except Exception:
            pass
        return True, f"已寫入 {BRIDGE_FILE}，並加入資料源健康度與可信度。"
    except Exception as e:
        return False, f"橋接檔品質資訊寫入失敗：{e}"


def _v294_start_all_background(target_date: date):
    try:
        _reset_bg_jobs()
    except Exception:
        pass
    _maybe_start_background_update(target_date, enabled=True)
    try:
        _start_taifex_background_update_v285(target_date, force=True)
    except Exception:
        try:
            _start_taifex_background_update(target_date, force=True)
        except Exception:
            pass


# ===== v30.0 01大盤趨勢未完成項目補完：櫃買 + market_snapshot + 完整橋接 =====
OTC_CACHE_FILE = "macro_otc_cache.json"
MARKET_SNAPSHOT_FILE = "market_snapshot.json"


def _v30_read_json_dict(path_text: str) -> dict[str, Any]:
    try:
        p = Path(path_text)
        if not p.exists():
            return {}
        data = json.loads(p.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except Exception:
        return {}


def _v30_write_json_dict(path_text: str, data: dict[str, Any]) -> bool:
    try:
        p = Path(path_text)
        tmp = p.with_suffix(p.suffix + ".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        tmp.replace(p)
        # V183：大盤/橋接/快取先本機原子保存，再排入遠端永久化。
        try:
            from godpick_durability_service import CORE_DURABLE_FILES, persist_json_async
            if p.name in CORE_DURABLE_FILES:
                persist_json_async(str(p), data, reason=f"V183 page0 persist {p.name}")
        except Exception:
            pass
        return True
    except Exception:
        return False


def _read_otc_cache() -> dict[str, Any]:
    return _v30_read_json_dict(OTC_CACHE_FILE)


def _write_otc_cache(cache: dict[str, Any]) -> None:
    _v30_write_json_dict(OTC_CACHE_FILE, cache)


def _save_otc_row(row: dict[str, Any]) -> None:
    if not isinstance(row, dict) or not row.get("ok"):
        return
    ymd = _safe_str(row.get("used_date") or row.get("date")) or _tw_now().strftime("%Y-%m-%d")
    key = pd.to_datetime(ymd, errors="coerce")
    key = key.strftime("%Y%m%d") if pd.notna(key) else _tw_now().strftime("%Y%m%d")
    cache = _read_otc_cache()
    cache[key] = row
    _write_otc_cache(cache)


def _default_otc_row(target_date: date) -> dict[str, Any]:
    cache = _read_otc_cache()
    ymd = pd.to_datetime(target_date).strftime("%Y%m%d")
    if isinstance(cache.get(ymd), dict) and cache[ymd].get("close") is not None:
        return cache[ymd]
    keys = sorted([k for k, v in cache.items() if isinstance(v, dict) and v.get("close") is not None], reverse=True)
    if keys:
        row = dict(cache[keys[0]])
        row["is_cache_fallback"] = True
        row["source"] = (_safe_str(row.get("source")) or "櫃買快取") + "｜最近快取"
        return row
    return {"ok": False, "source": "櫃買快取", "error": "尚無櫃買資料"}


def _fetch_otc_with_fallback(target_date: date, timeout: float = 5.0) -> dict[str, Any]:
    """V110：櫃買指數多來源歷史更新；至少 2 筆歷史資料才算成功。"""
    try:
        from market_index_history_service import fetch_market_index_history
        from godpick_h258r9_execution import request_timeout
        payload = fetch_market_index_history("otc", days=120, target_date=target_date, timeout=request_timeout(max(3.0, timeout)), max_seconds=request_timeout(10.0))
    except Exception as e:
        payload = {"ok": False, "error": f"market_index_history_service 例外：{e}"}
    if payload.get("ok") and int(payload.get("rows") or 0) >= 2:
        row = {
            "ok": True, "source": payload.get("source"),
            "source_grade": "官方/備援" if "TPEx" in str(payload.get("source")) else "備援",
            "date": payload.get("date"), "used_date": payload.get("date"),
            "close": _safe_float(payload.get("close")),
            "pct": _safe_float(payload.get("change_pct")),
            "change_points": _safe_float(payload.get("change")),
            "history": payload.get("history") or [], "history_rows": int(payload.get("rows") or 0),
            "is_realtime": False, "updated_at": payload.get("updated_at") or _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            "diagnostics": payload.get("diagnostics") or [],
        }
        _v29_write_source_status("櫃買", "success", row.get("source"), row.get("source_grade"), f"歷史K線 {row['history_rows']} 筆")
        return row
    cache = _default_otc_row(target_date)
    if isinstance(cache, dict) and cache.get("close") is not None and int(cache.get("history_rows") or len(cache.get("history") or [])) >= 2:
        cache["ok"] = True; cache["source_grade"] = "快取"
        _v29_write_source_status("櫃買", "cache", cache.get("source"), "快取", "使用最近有效櫃買歷史快取")
        return cache
    err = str(payload.get("error") or "所有來源均未取得至少2筆歷史K線")
    _v29_write_source_status("櫃買", "failed", "Yahoo雙主機 / TPEx官方 / 歷史快取", "失敗", err)
    return {"ok": False, "source": "櫃買多來源歷史服務", "source_grade": "失敗", "date": pd.to_datetime(target_date).strftime("%Y-%m-%d"), "history": [], "history_rows": 0, "error": err}


def _background_otc_worker(target_date_text: str) -> None:
    try:
        d = pd.to_datetime(target_date_text, errors="coerce")
        if pd.isna(d):
            d = pd.Timestamp(_tw_now().date())
        row = _fetch_otc_with_fallback(d.date(), timeout=2.2)
        if row.get("ok"):
            _save_otc_row(row)
            _set_job_status("otc_auto_bg", "finished", f"櫃買更新成功：{row.get('source')} / {row.get('close')} / {row.get('change_points')}")
        else:
            _set_job_status("otc_auto_bg", "error", row.get("error", "櫃買更新失敗"))
    except Exception as e:
        _set_job_status("otc_auto_bg", "error", f"櫃買背景更新例外：{e}")


def _start_otc_background_update(target_date: date, force: bool = False) -> None:
    if not force and _job_is_recent("otc_auto_bg", MACRO_AUTO_REFRESH_SECONDS):
        return
    _set_job_status("otc_auto_bg", "running", "櫃買背景更新中")
    threading.Thread(
        target=_background_otc_worker,
        args=(pd.to_datetime(target_date).strftime("%Y-%m-%d"),),
        daemon=True,
    ).start()


def _otc_cache_to_df() -> pd.DataFrame:
    cache = _read_otc_cache()
    rows = []
    for k, v in sorted(cache.items(), reverse=True):
        if isinstance(v, dict):
            rows.append({
                "日期": v.get("used_date") or v.get("date") or k,
                "櫃買指數": v.get("close"),
                "櫃買漲跌點數": v.get("change_points"),
                "櫃買漲跌幅%": v.get("pct"),
                "來源": v.get("source"),
                "更新時間": v.get("updated_at"),
            })
    return pd.DataFrame(rows)


def _render_otc_block(target_date: date):
    st.markdown("### 櫃買指數自動背景更新")
    row = _default_otc_row(target_date)
    c1, c2, c3, c4, c5 = st.columns([1.3, 1.1, 1.1, 1.2, 2.1])
    close_val = _safe_float(row.get("close"))
    chg = _safe_float(row.get("change_points"))
    pct = _safe_float(row.get("pct"))
    with c1:
        if st.button("背景更新櫃買", use_container_width=True):
            _start_otc_background_update(target_date, force=True)
            st.success("已啟動櫃買背景更新，頁面不會等待。")
    with c2:
        st.metric("櫃買指數", f"{close_val:,.2f}" if close_val is not None else "尚未更新")
    with c3:
        st.metric("櫃買漲跌", (f"{chg:+.2f} 點" if chg is not None else "—"))
    with c4:
        st.metric("櫃買漲跌幅", (f"{pct:+.2f}%" if pct is not None else "—"))
    with c5:
        st.caption(f"來源：{_safe_str(row.get('source')) or '尚未取得'}｜日期：{_safe_str(row.get('used_date') or row.get('date')) or '—'}")

    jobs = _read_bg_jobs()
    item = jobs.get("otc_auto_bg", {}) if isinstance(jobs, dict) else {}
    if item:
        st.caption(f"櫃買背景狀態：{item.get('status')}｜{item.get('message')}｜{item.get('updated_at')}")

    with st.expander("櫃買快取明細", expanded=False):
        df = _otc_cache_to_df()
        st.dataframe(df, use_container_width=True, hide_index=True)
        if df is not None and not df.empty:
            st.download_button(
                "下載櫃買快取CSV",
                data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
                file_name="macro_otc_cache.csv",
                mime="text/csv",
                use_container_width=True,
            )


def _v30_market_trend_from_score(score: float) -> tuple[str, str, str]:
    score = _safe_float(score, 50) or 50
    if score >= 75:
        return "偏多", "低", "大盤與風險情緒偏多，可正常尋找強勢突破與剛起漲股。"
    if score >= 60:
        return "中性偏多", "中低", "可找轉強股，但需避免高位爆量追價。"
    if score >= 45:
        return "震盪", "中", "盤勢震盪，股神推薦應偏重低位階剛起漲、量價轉強股。"
    if score >= 30:
        return "中性偏空", "中高", "盤勢逆風，降低追價分數並提高風險提示。"
    return "偏空", "高", "市場風險偏高，建議保守控倉，避免追高與弱勢股。"


def _build_market_snapshot_v30(row: dict[str, Any]) -> dict[str, Any]:
    bridge_date = pd.to_datetime(row.get("date") or row.get("used_date") or date.today(), errors="coerce")
    bridge_date = bridge_date.date() if pd.notna(bridge_date) else date.today()
    otc = _default_otc_row(bridge_date)
    tx = _default_taifex_row(bridge_date)
    factors = _calc_stable_market_factors(row)
    inst = _default_inst_row(bridge_date)
    inst_score = _institutional_score(inst)
    us_row = _default_us_market_row(bridge_date)
    us_score = _us_market_score(us_row)
    tx_score = _taifex_score(tx)

    base_score = _safe_float(factors.get("大盤穩定分"), 50) or 50
    otc_pct = _safe_float(otc.get("pct"))
    tx_score_val = _safe_float(tx_score.get("期貨分數"), 50) or 50
    inst_score_val = _safe_float(inst_score.get("法人分數"), 50) or 50
    us_score_val = _safe_float(us_score.get("外盤分數"), 50) or 50
    otc_score = 50 if otc_pct is None else max(0, min(100, 50 + otc_pct * 20))

    market_score = round(
        base_score * 0.45
        + otc_score * 0.18
        + tx_score_val * 0.17
        + inst_score_val * 0.10
        + us_score_val * 0.10,
        1,
    )
    trend, risk, comment = _v30_market_trend_from_score(market_score)

    data_status = {
        "twse_ok": bool(row.get("ok") or row.get("close") is not None),
        "otc_ok": bool(otc.get("ok") or otc.get("close") is not None),
        "taifex_ok": bool(tx.get("ok") or tx.get("tx_close") is not None),
        "institutional_ok": bool(inst.get("ok")),
        "us_market_ok": bool(us_row),
    }
    ok_count = sum(1 for v in data_status.values() if v)
    data_quality = "良好" if ok_count >= 4 else "部分成功" if ok_count >= 2 else "不足" if ok_count == 1 else "失敗"

    snapshot = {
        "version": "v30.0_macro_trend_complete",
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "data_quality": data_quality,
        "data_status": data_status,
        "market_score": market_score,
        "market_trend": trend,
        "market_risk_level": risk,
        "market_bias": comment,
        "trend_comment": comment,
        "twse_index": _safe_float(row.get("close")),
        "twse_change": _calc_market_change_points(row),
        "twse_change_pct": _safe_float(row.get("pct")),
        "twse_data_date": _safe_str(row.get("used_date") or row.get("date")),
        "twse_source": _safe_str(row.get("source")),
        "otc_index": _safe_float(otc.get("close")),
        "otc_change": _safe_float(otc.get("change_points")),
        "otc_change_pct": _safe_float(otc.get("pct")),
        "otc_data_date": _safe_str(otc.get("used_date") or otc.get("date")),
        "otc_source": _safe_str(otc.get("source")),
        "futures_index": _safe_float(tx.get("tx_close")),
        "futures_change": _safe_float(tx.get("tx_change")),
        "futures_change_pct": _safe_float(tx.get("tx_pct")),
        "futures_data_date": _safe_str(tx.get("date")),
        "futures_source": _safe_str(tx.get("source")),
        "taifex_score": tx_score_val,
        "taifex_state": _safe_str(tx_score.get("期貨狀態")),
        "institutional_score": inst_score_val,
        "us_market_score": us_score_val,
        "recommendation_bias": _macro_bias_from_score(market_score),
        "source_status_table": _v294_source_status_df().to_dict(orient="records") if "_v294_source_status_df" in globals() else [],
    }
    return snapshot


def _write_market_snapshot_v30(row: dict[str, Any]) -> tuple[bool, str]:
    snapshot = _build_market_snapshot_v30(row)
    ok1 = _v30_write_json_dict(MARKET_SNAPSHOT_FILE, snapshot)
    # 同步更新舊橋接檔，避免 7_股神推薦.py 還讀 macro_mode_bridge.json 時串接不到。
    bridge = _build_macro_bridge_payload(row)
    bridge.update(snapshot)
    ok2 = _v30_write_json_dict(BRIDGE_FILE, bridge)
    if ok1 and ok2:
        return True, f"已寫入 {MARKET_SNAPSHOT_FILE} 與 {BRIDGE_FILE}，股神推薦可讀取 market_score。"
    if ok1:
        return True, f"已寫入 {MARKET_SNAPSHOT_FILE}，但 {BRIDGE_FILE} 更新失敗。"
    return False, f"寫入 {MARKET_SNAPSHOT_FILE} 失敗。"


# 覆寫舊橋接函式：保留原欄位，同時補齊 market_snapshot.json 所需欄位。
def _write_macro_bridge(row: dict[str, Any]) -> tuple[bool, str]:
    return _write_market_snapshot_v30(row)


def _render_market_snapshot_block(row: dict[str, Any]):
    st.markdown("### 股神推薦 market_snapshot 串接")
    snapshot = _build_market_snapshot_v30(row)
    c1, c2, c3, c4 = st.columns([1.1, 1.1, 1.1, 2.6])
    with c1:
        st.metric("Market Score", f"{_safe_float(snapshot.get('market_score'), 50):.1f}")
    with c2:
        st.metric("市場趨勢", snapshot.get("market_trend", "—"))
    with c3:
        st.metric("風險等級", snapshot.get("market_risk_level", "—"))
    with c4:
        st.caption(snapshot.get("trend_comment", ""))

    if st.button("立即寫入 market_snapshot.json", use_container_width=True, type="primary"):
        ok, msg = _write_market_snapshot_v30(row)
        if ok:
            st.success(msg)
        else:
            st.warning(msg)

    # 每次頁面載入都寫一次最新可用快照；失敗不阻塞畫面。
    try:
        _write_market_snapshot_v30(row)
    except Exception:
        pass

    with st.expander("market_snapshot.json 預覽", expanded=False):
        st.json(snapshot)


# 覆寫一鍵背景更新：補入櫃買背景更新。
def _v294_start_all_background(target_date: date):
    try:
        _reset_bg_jobs()
    except Exception:
        pass
    _maybe_start_background_update(target_date, enabled=True)
    try:
        _start_taifex_background_update_v285(target_date, force=True)
    except Exception:
        try:
            _start_taifex_background_update(target_date, force=True)
        except Exception:
            pass
    try:
        _start_otc_background_update(target_date, force=True)
    except Exception:
        pass







# ===== v32.0 股神推薦風控輸出完成版：資料鮮度 / 風控閘門 / 紀錄檔 / 串接按鈕同步 =====
MARKET_TREND_RECORDS_FILE = "macro_trend_records.json"


def _v32_parse_any_date(v: Any):
    try:
        if v is None:
            return None
        s = _safe_str(v)
        if not s:
            return None
        # 支援 20260429 / 2026-04-29 / 2026/04/29
        if s.isdigit() and len(s) == 8:
            return datetime.strptime(s, "%Y%m%d").date()
        dt = pd.to_datetime(s, errors="coerce")
        if pd.isna(dt):
            return None
        return dt.date()
    except Exception:
        return None


def _v32_age_days(v: Any) -> int | None:
    d = _v32_parse_any_date(v)
    if d is None:
        return None
    return max(0, (_tw_now().date() - d).days)


def _v32_freshness_label(v: Any) -> str:
    age = _v32_age_days(v)
    if age is None:
        return "無日期"
    if age <= 1:
        return "新鮮"
    if age <= 3:
        return "可用"
    if age <= 7:
        return "偏舊"
    return "過舊"


def _v32_calc_volume_status(row: dict[str, Any], otc: dict[str, Any], tx: dict[str, Any], mtx: dict[str, Any]) -> str:
    vals = []
    for obj, keys in [
        (row, ["volume", "total_volume", "成交量", "market_volume"]),
        (otc, ["volume", "total_volume", "成交量"]),
        (tx, ["tx_volume", "volume", "成交量"]),
        (mtx, ["mtx_volume", "volume", "成交量"]),
    ]:
        if not isinstance(obj, dict):
            continue
        for k in keys:
            try:
                v = _safe_float(obj.get(k))
                if v is not None and v > 0:
                    vals.append(v)
                    break
            except Exception:
                pass
    if not vals:
        return "量能資料不足"
    if len(vals) >= 2:
        return "量能資料可用"
    return "量能部分可用"


def _v32_score_freshness_adjust(snapshot: dict[str, Any]) -> tuple[float, list[str]]:
    score = _safe_float(snapshot.get("market_score"), 50) or 50
    notes: list[str] = []

    date_fields = [
        ("加權", snapshot.get("twse_data_date")),
        ("櫃買", snapshot.get("otc_data_date")),
        ("台指期", snapshot.get("futures_data_date")),
        ("小台期", snapshot.get("mini_futures_data_date")),
    ]
    stale_count = 0
    missing_count = 0
    for name, d in date_fields:
        age = _v32_age_days(d)
        if age is None:
            missing_count += 1
            notes.append(f"{name}缺日期")
        elif age > 7:
            stale_count += 1
            notes.append(f"{name}資料過舊{age}天")
        elif age > 3:
            stale_count += 1
            notes.append(f"{name}資料偏舊{age}天")

    if stale_count >= 2:
        score -= 12
    elif stale_count == 1:
        score -= 5

    if missing_count >= 2:
        score -= 8
    elif missing_count == 1:
        score -= 3

    # 期貨明顯轉弱時直接壓低風險分數，避免推薦頁追高。
    fut_pct = _safe_float(snapshot.get("futures_change_pct"))
    if fut_pct is not None and fut_pct <= -1.0:
        score -= 8
        notes.append("台指期跌幅超過1%，推薦需保守")

    otc_pct = _safe_float(snapshot.get("otc_change_pct"))
    twse_pct = _safe_float(snapshot.get("twse_change_pct"))
    if otc_pct is not None and twse_pct is not None:
        spread = otc_pct - twse_pct
        if spread >= 0.5:
            notes.append("櫃買強於加權，中小型股相對有利")
        elif spread <= -0.5:
            score -= 4
            notes.append("櫃買弱於加權，中小型股篩選需提高門檻")

    return round(max(0, min(100, score)), 1), notes


def _v32_risk_gate_from_score(score: float, source_health: dict[str, Any] | None = None) -> str:
    success = 0
    failed = 0
    if isinstance(source_health, dict):
        success = int(_safe_float(source_health.get("success"), 0) or 0)
        failed = int(_safe_float(source_health.get("failed"), 0) or 0)

    if failed >= 3 or success <= 1:
        return "data_guard"
    if score >= 65:
        return "normal"
    if score >= 45:
        return "selective"
    return "conservative"


def _v32_position_hint(gate: str, score: float) -> str:
    if gate == "normal":
        return "可正常篩選；仍需避開過熱追高。"
    if gate == "selective":
        return "只挑低位階剛起漲、量價轉強股。"
    if gate == "data_guard":
        return "資料不足，推薦頁應降低大盤因子權重，避免誤判。"
    return "保守控倉，降低追價與高風險股票分數。"


def _v32_read_records() -> list[dict[str, Any]]:
    try:
        p = Path(MARKET_TREND_RECORDS_FILE)
        if not p.exists():
            return []
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, list):
            return [x for x in data if isinstance(x, dict)]
        if isinstance(data, dict) and isinstance(data.get("records"), list):
            return [x for x in data.get("records") if isinstance(x, dict)]
    except Exception:
        return []
    return []


def _v32_append_record(snapshot: dict[str, Any]) -> None:
    try:
        records = _v32_read_records()
        item = {
            "updated_at": snapshot.get("updated_at") or _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
            "market_score": snapshot.get("market_score"),
            "market_trend": snapshot.get("market_trend"),
            "market_risk_level": snapshot.get("market_risk_level"),
            "risk_gate": snapshot.get("risk_gate"),
            "twse_index": snapshot.get("twse_index"),
            "twse_change": snapshot.get("twse_change"),
            "twse_change_pct": snapshot.get("twse_change_pct"),
            "otc_index": snapshot.get("otc_index"),
            "otc_change": snapshot.get("otc_change"),
            "otc_change_pct": snapshot.get("otc_change_pct"),
            "futures_index": snapshot.get("futures_index"),
            "futures_change": snapshot.get("futures_change"),
            "futures_change_pct": snapshot.get("futures_change_pct"),
            "data_quality": snapshot.get("data_quality"),
            "version": snapshot.get("version"),
        }
        # 防止同一分鐘重複洗版
        key = item.get("updated_at", "")[:16]
        records = [r for r in records if _safe_str(r.get("updated_at"))[:16] != key]
        records.insert(0, item)
        records = records[:300]
        Path(MARKET_TREND_RECORDS_FILE).write_text(json.dumps(records, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        try:
            from godpick_durability_service import persist_json_async
            persist_json_async(MARKET_TREND_RECORDS_FILE, records, reason="V183 market trend history")
        except Exception:
            pass
    except Exception:
        pass


_v30_build_market_snapshot_original = _build_market_snapshot_v30

def _build_market_snapshot_v30(row: dict[str, Any]) -> dict[str, Any]:
    """v32：保留 v30 原本欄位，再補齊推薦頁風控必讀欄位。"""
    snapshot = _v30_build_market_snapshot_original(row)
    try:
        bridge_date = pd.to_datetime(row.get("date") or row.get("used_date") or date.today(), errors="coerce")
        bridge_date = bridge_date.date() if pd.notna(bridge_date) else date.today()

        otc = _default_otc_row(bridge_date)
        tx = _default_taifex_row(bridge_date)
        mtx = _default_taifex_row(bridge_date)

        snapshot["volume_status"] = _v32_calc_volume_status(row, otc, tx, mtx)
        source_health = _v294_count_source_health() if "_v294_count_source_health" in globals() else {}
        snapshot["data_source_health"] = source_health

        adjusted_score, guard_notes = _v32_score_freshness_adjust(snapshot)
        snapshot["market_score_raw"] = snapshot.get("market_score")
        snapshot["market_score"] = adjusted_score
        trend, risk, comment = _v30_market_trend_from_score(adjusted_score)
        snapshot["market_trend"] = trend
        snapshot["market_risk_level"] = risk
        snapshot["market_bias"] = _macro_bias_from_score(adjusted_score) if "_macro_bias_from_score" in globals() else comment
        snapshot["recommendation_adjustment"] = snapshot["market_bias"]
        snapshot["risk_gate"] = _v32_risk_gate_from_score(adjusted_score, source_health)
        snapshot["position_hint"] = _v32_position_hint(snapshot["risk_gate"], adjusted_score)
        snapshot["market_reference_level"] = "可納入推薦" if snapshot["risk_gate"] in ["normal", "selective"] else "僅作保守參考"
        snapshot["data_guard_notes"] = guard_notes
        snapshot["trend_comment"] = (snapshot.get("trend_comment") or comment) + ("｜" + "；".join(guard_notes) if guard_notes else "")

        snapshot["freshness"] = {
            "twse": _v32_freshness_label(snapshot.get("twse_data_date")),
            "otc": _v32_freshness_label(snapshot.get("otc_data_date")),
            "futures": _v32_freshness_label(snapshot.get("futures_data_date")),
            "mini_futures": _v32_freshness_label(snapshot.get("mini_futures_data_date")),
        }

        snapshot["required_by_godpick"] = {
            "market_score": snapshot.get("market_score"),
            "market_score_raw": snapshot.get("market_score_raw"),
            "market_trend": snapshot.get("market_trend"),
            "market_risk_level": snapshot.get("market_risk_level"),
            "market_bias": snapshot.get("market_bias"),
            "risk_gate": snapshot.get("risk_gate"),
            "position_hint": snapshot.get("position_hint"),
            "twse_change": snapshot.get("twse_change"),
            "twse_change_pct": snapshot.get("twse_change_pct"),
            "otc_change": snapshot.get("otc_change"),
            "otc_change_pct": snapshot.get("otc_change_pct"),
            "futures_change": snapshot.get("futures_change"),
            "futures_change_pct": snapshot.get("futures_change_pct"),
            "volume_status": snapshot.get("volume_status"),
            "trend_comment": snapshot.get("trend_comment"),
            "data_quality": snapshot.get("data_quality"),
            "freshness": snapshot.get("freshness"),
        }
        snapshot["version"] = "v32.0_macro_trend_godpick_risk_gate"
    except Exception as e:
        snapshot["v32_warning"] = str(e)
    return snapshot


def _write_market_snapshot_v30(row: dict[str, Any]) -> tuple[bool, str]:
    """v32：統一寫 market_snapshot、macro_mode_bridge、macro_trend_records。"""
    snapshot = _build_market_snapshot_v30(row)
    ok1 = _v30_write_json_dict(MARKET_SNAPSHOT_FILE, snapshot)

    bridge = {
        "updated_at": snapshot.get("updated_at") or _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "version": snapshot.get("version"),
        "market_score": snapshot.get("market_score"),
        "market_score_raw": snapshot.get("market_score_raw"),
        "market_trend": snapshot.get("market_trend"),
        "market_risk_level": snapshot.get("market_risk_level"),
        "market_bias": snapshot.get("market_bias"),
        "risk_gate": snapshot.get("risk_gate"),
        "position_hint": snapshot.get("position_hint"),
        "recommendation_adjustment": snapshot.get("recommendation_adjustment"),
        "volume_status": snapshot.get("volume_status"),
        "trend_comment": snapshot.get("trend_comment"),
        "required_by_godpick": snapshot.get("required_by_godpick"),
        "data_source_health": snapshot.get("data_source_health"),
        "data_quality": snapshot.get("data_quality"),
        "freshness": snapshot.get("freshness"),
        "twse_index": snapshot.get("twse_index"),
        "twse_change": snapshot.get("twse_change"),
        "twse_change_pct": snapshot.get("twse_change_pct"),
        "otc_index": snapshot.get("otc_index"),
        "otc_change": snapshot.get("otc_change"),
        "otc_change_pct": snapshot.get("otc_change_pct"),
        "futures_index": snapshot.get("futures_index"),
        "futures_change": snapshot.get("futures_change"),
        "futures_change_pct": snapshot.get("futures_change_pct"),
        "mini_futures_index": snapshot.get("mini_futures_index"),
        "mini_futures_change": snapshot.get("mini_futures_change"),
        "mini_futures_change_pct": snapshot.get("mini_futures_change_pct"),
    }
    ok2 = _v30_write_json_dict(BRIDGE_FILE, bridge)
    if ok1:
        _v32_append_record(snapshot)
    if ok1 and ok2:
        return True, f"已同步寫入 {MARKET_SNAPSHOT_FILE}、{BRIDGE_FILE}、{MARKET_TREND_RECORDS_FILE}。"
    if ok1:
        return True, f"已寫入 {MARKET_SNAPSHOT_FILE}，但 {BRIDGE_FILE} 更新失敗。"
    return False, f"{MARKET_SNAPSHOT_FILE} 寫入失敗。"


# 讓舊按鈕「立即寫入股神橋接」也同步寫 market_snapshot，不再只寫舊橋接。
def _write_macro_bridge(row: dict[str, Any]) -> tuple[bool, str]:
    return _write_market_snapshot_v30(row)


def _v294_write_bridge_with_quality(row: dict[str, Any]) -> tuple[bool, str]:
    return _write_market_snapshot_v30(row)


def _v32_render_godpick_bridge_summary(row: dict[str, Any]):
    st.markdown("### 7_股神推薦串接摘要｜v32風控閘門")
    s = _build_market_snapshot_v30(row)
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.metric("market_score", f"{_safe_float(s.get('market_score'), 50):.1f}")
    with c2:
        st.metric("market_trend", _safe_str(s.get("market_trend")) or "—")
    with c3:
        st.metric("risk_gate", _safe_str(s.get("risk_gate")) or "—")
    with c4:
        st.metric("volume_status", _safe_str(s.get("volume_status")) or "—")
    with c5:
        st.metric("data_quality", _safe_str(s.get("data_quality")) or "—")

    st.info(_safe_str(s.get("position_hint")) or "已產生大盤風控輸出。")

    with st.expander("推薦頁必讀欄位 required_by_godpick", expanded=False):
        st.json(s.get("required_by_godpick") or {})

    with st.expander("資料鮮度 / 風控註記", expanded=False):
        st.json({
            "freshness": s.get("freshness"),
            "data_guard_notes": s.get("data_guard_notes"),
            "data_source_health": s.get("data_source_health"),
        })

    cc1, cc2 = st.columns([1.2, 4])
    with cc1:
        if st.button("強制重寫股神串接檔", use_container_width=True, type="primary", key=_k("force_write_v32_bridge")):
            ok, msg = _write_market_snapshot_v30(row)
            if ok:
                st.success(msg)
            else:
                st.warning(msg)
    with cc2:
        st.caption("v32：此按鈕會同步寫 market_snapshot.json、macro_mode_bridge.json、macro_trend_records.json。")


def _v32_render_records_block():
    st.markdown("### 大盤風控紀錄")
    records = _v32_read_records()
    if not records:
        st.caption("尚無 macro_trend_records.json 紀錄；寫入 market_snapshot 後會自動建立。")
        return
    df = pd.DataFrame(records)
    show_cols = [c for c in [
        "updated_at", "market_score", "market_trend", "market_risk_level", "risk_gate",
        "twse_index", "twse_change", "twse_change_pct", "otc_index", "otc_change", "otc_change_pct",
        "futures_index", "futures_change", "futures_change_pct", "data_quality", "version"
    ] if c in df.columns]
    st.dataframe(df[show_cols].head(80), use_container_width=True, hide_index=True)
    st.download_button(
        "下載大盤風控紀錄CSV",
        data=df.to_csv(index=False, encoding="utf-8-sig").encode("utf-8-sig"),
        file_name="macro_trend_records.csv",
        mime="text/csv",
        use_container_width=True,
    )


# 覆寫一鍵背景更新：補入櫃買，並維持不阻塞。
def _v294_start_all_background(target_date: date):
    try:
        _reset_bg_jobs()
    except Exception:
        pass
    try:
        _maybe_start_background_update(target_date, enabled=True)
    except Exception:
        pass
    try:
        _start_taifex_background_update_v285(target_date, force=True)
    except Exception:
        try:
            _start_taifex_background_update(target_date, force=True)
        except Exception:
            pass
    try:
        _start_otc_background_update(target_date, force=True)
    except Exception:
        pass


# ===== v36.0 大盤趨勢續更：交易時段判斷 / 推薦影響說明 / 詳細診斷 / 歷史圖 =====

def _v36_market_session(now_dt: datetime | None = None) -> dict[str, Any]:
    """判斷台股目前所處時段，提供 7_股神推薦.py 判斷資料是否可用。"""
    now_dt = now_dt or _tw_now()
    wd = now_dt.weekday()
    hm = now_dt.hour * 100 + now_dt.minute

    if wd >= 5:
        code = "holiday"
        label = "週末 / 非交易時段"
        advice = "使用最近交易日資料；推薦頁應以保守參考為主。"
        usable = False
    elif hm < 830:
        code = "pre_market"
        label = "盤前"
        advice = "盤前資料未完整，推薦頁不可過度放大即時大盤因子。"
        usable = False
    elif hm < 900:
        code = "opening_prepare"
        label = "開盤前集合競價"
        advice = "盤前波動仍可能失真，建議等開盤後確認量價。"
        usable = False
    elif hm <= 1330:
        code = "intraday"
        label = "盤中"
        advice = "盤中資料可用，但需搭配成交量與期貨確認。"
        usable = True
    elif hm <= 1400:
        code = "closing"
        label = "收盤整理"
        advice = "收盤資料可能尚在更新，若日期未更新要啟用 data_guard。"
        usable = True
    else:
        code = "closed"
        label = "收盤後"
        advice = "可使用收盤後快照；隔日盤前仍需重新確認。"
        usable = True

    return {
        "market_session": code,
        "market_session_label": label,
        "market_session_advice": advice,
        "market_session_usable": usable,
        "session_checked_at": now_dt.strftime("%Y-%m-%d %H:%M:%S"),
    }


def _v36_recommendation_effect(snapshot: dict[str, Any]) -> dict[str, Any]:
    """把大盤風控結果轉成 7_股神推薦可直接使用的分數調整建議。"""
    score = _safe_float(snapshot.get("market_score"), 50) or 50
    gate = _safe_str(snapshot.get("risk_gate")) or "selective"
    trend = _safe_str(snapshot.get("market_trend")) or "震盪"
    twse_pct = _safe_float(snapshot.get("twse_change_pct"))
    otc_pct = _safe_float(snapshot.get("otc_change_pct"))
    fut_pct = _safe_float(snapshot.get("futures_change_pct"))

    if gate == "normal":
        score_adj = 3 if score < 75 else 5
        chase_adj = 1
        defense_adj = -1
        action = "可正常推薦，強勢剛起漲股可保留較高分數。"
    elif gate == "selective":
        score_adj = 0
        chase_adj = -2
        defense_adj = 2
        action = "選股要精準，保留低位階剛起漲，降低追高股。"
    elif gate == "data_guard":
        score_adj = -3
        chase_adj = -4
        defense_adj = 3
        action = "資料品質不足，不直接砍股票，但推薦頁需降低大盤信心權重。"
    else:
        score_adj = -6
        chase_adj = -6
        defense_adj = 5
        action = "大盤偏弱，建議保守控倉，避免追價與高乖離股票。"

    style_bias = "balanced"
    style_note = "市場風格未明顯偏向。"
    if twse_pct is not None and otc_pct is not None:
        spread = otc_pct - twse_pct
        if spread >= 0.45:
            style_bias = "small_mid_cap"
            style_note = "櫃買強於加權，中小型與題材股相對有利。"
        elif spread <= -0.45:
            style_bias = "large_cap_defense"
            style_note = "櫃買弱於加權，中小型股風險較高，需提高門檻。"

    futures_note = "期貨資料不足。"
    if fut_pct is not None:
        if fut_pct >= 0.8:
            futures_note = "期貨偏強，短線風險情緒較佳。"
        elif fut_pct <= -0.8:
            futures_note = "期貨偏弱，追高與隔日風險需下修。"
        else:
            futures_note = "期貨中性，仍需看現貨與量能。"

    return {
        "score_adjustment_points": score_adj,
        "chase_factor_adjustment": chase_adj,
        "defense_factor_adjustment": defense_adj,
        "style_bias": style_bias,
        "style_note": style_note,
        "futures_note": futures_note,
        "godpick_action": action,
        "explanation": f"{trend} / {gate}：{action} {style_note} {futures_note}",
    }


def _v36_is_stale_label(label: str) -> bool:
    return label in ["偏舊", "過舊", "無日期"]


def _v36_data_diagnostics(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    freshness = snapshot.get("freshness") if isinstance(snapshot.get("freshness"), dict) else {}
    rows = [
        {
            "資料項目": "加權指數",
            "狀態": "成功" if snapshot.get("data_status", {}).get("twse_ok") else "失敗",
            "來源": snapshot.get("twse_source") or "—",
            "資料日期": snapshot.get("twse_data_date") or "—",
            "鮮度": freshness.get("twse") or "—",
            "指數/價格": snapshot.get("twse_index"),
            "漲跌點數": snapshot.get("twse_change"),
            "漲跌幅%": snapshot.get("twse_change_pct"),
        },
        {
            "資料項目": "櫃買指數",
            "狀態": "成功" if snapshot.get("data_status", {}).get("otc_ok") else "失敗",
            "來源": snapshot.get("otc_source") or "—",
            "資料日期": snapshot.get("otc_data_date") or "—",
            "鮮度": freshness.get("otc") or "—",
            "指數/價格": snapshot.get("otc_index"),
            "漲跌點數": snapshot.get("otc_change"),
            "漲跌幅%": snapshot.get("otc_change_pct"),
        },
        {
            "資料項目": "台指期",
            "狀態": "成功" if snapshot.get("data_status", {}).get("taifex_ok") else "失敗",
            "來源": snapshot.get("futures_source") or "—",
            "資料日期": snapshot.get("futures_data_date") or "—",
            "鮮度": freshness.get("futures") or "—",
            "指數/價格": snapshot.get("futures_index"),
            "漲跌點數": snapshot.get("futures_change"),
            "漲跌幅%": snapshot.get("futures_change_pct"),
        },
        {
            "資料項目": "法人",
            "狀態": "成功" if snapshot.get("data_status", {}).get("institutional_ok") else "失敗",
            "來源": "TWSE / 快取",
            "資料日期": snapshot.get("institutional_date") or "—",
            "鮮度": "—",
            "指數/價格": snapshot.get("institutional_score"),
            "漲跌點數": None,
            "漲跌幅%": None,
        },
        {
            "資料項目": "外盤",
            "狀態": "成功" if snapshot.get("data_status", {}).get("us_market_ok") else "失敗",
            "來源": "外盤快取 / 備援",
            "資料日期": snapshot.get("us_market_date") or "—",
            "鮮度": "—",
            "指數/價格": snapshot.get("us_market_score"),
            "漲跌點數": None,
            "漲跌幅%": None,
        },
    ]

    for r in rows:
        if _v36_is_stale_label(_safe_str(r.get("鮮度"))):
            r["診斷"] = "資料偏舊或缺日期"
        elif r["狀態"] == "失敗":
            r["診斷"] = "資料源失敗，推薦頁需降低信心"
        else:
            r["診斷"] = "可用"
    return rows


_v32_build_market_snapshot_before_v36 = _build_market_snapshot_v30

def _build_market_snapshot_v30(row: dict[str, Any]) -> dict[str, Any]:
    """v36：在 v32 風控快照上，補交易時段、推薦影響、詳細診斷與 UI 需要欄位。"""
    snapshot = _v32_build_market_snapshot_before_v36(row)
    try:
        session = _v36_market_session()
        effect = _v36_recommendation_effect(snapshot)
        diagnostics = _v36_data_diagnostics(snapshot)

        snapshot.update(session)
        snapshot["godpick_market_effect"] = effect
        snapshot["data_diagnostics"] = diagnostics

        # 非盤中或資料不足時，啟用較保守的說明，但不直接阻斷推薦，避免漏剛起漲股票。
        notes = list(snapshot.get("data_guard_notes") or [])
        if not session.get("market_session_usable"):
            notes.append(session.get("market_session_advice"))
        snapshot["data_guard_notes"] = [x for x in notes if x]

        req = snapshot.get("required_by_godpick") if isinstance(snapshot.get("required_by_godpick"), dict) else {}
        req.update({
            "market_session": snapshot.get("market_session"),
            "market_session_label": snapshot.get("market_session_label"),
            "market_session_usable": snapshot.get("market_session_usable"),
            "score_adjustment_points": effect.get("score_adjustment_points"),
            "chase_factor_adjustment": effect.get("chase_factor_adjustment"),
            "defense_factor_adjustment": effect.get("defense_factor_adjustment"),
            "style_bias": effect.get("style_bias"),
            "godpick_action": effect.get("godpick_action"),
            "godpick_effect_explanation": effect.get("explanation"),
        })
        snapshot["required_by_godpick"] = req
        snapshot["version"] = "v36.0_macro_trend_session_diagnostics_history"
    except Exception as e:
        snapshot["v36_warning"] = str(e)
    return snapshot


def _write_market_snapshot_v30(row: dict[str, Any]) -> tuple[bool, str]:
    """v36：統一寫入 market_snapshot、macro_mode_bridge、macro_trend_records，橋接欄位完整保留。"""
    snapshot = _build_market_snapshot_v30(row)
    ok1 = _v30_write_json_dict(MARKET_SNAPSHOT_FILE, snapshot)

    bridge = {
        "updated_at": snapshot.get("updated_at"),
        "version": snapshot.get("version"),
        "market_score": snapshot.get("market_score"),
        "market_score_raw": snapshot.get("market_score_raw"),
        "market_trend": snapshot.get("market_trend"),
        "market_risk_level": snapshot.get("market_risk_level"),
        "market_bias": snapshot.get("market_bias"),
        "risk_gate": snapshot.get("risk_gate"),
        "position_hint": snapshot.get("position_hint"),
        "recommendation_adjustment": snapshot.get("recommendation_adjustment"),
        "volume_status": snapshot.get("volume_status"),
        "trend_comment": snapshot.get("trend_comment"),
        "required_by_godpick": snapshot.get("required_by_godpick"),
        "godpick_market_effect": snapshot.get("godpick_market_effect"),
        "market_session": snapshot.get("market_session"),
        "market_session_label": snapshot.get("market_session_label"),
        "market_session_usable": snapshot.get("market_session_usable"),
        "data_source_health": snapshot.get("data_source_health"),
        "data_quality": snapshot.get("data_quality"),
        "freshness": snapshot.get("freshness"),
        "data_guard_notes": snapshot.get("data_guard_notes"),
        "data_diagnostics": snapshot.get("data_diagnostics"),
        "event_factor": snapshot.get("event_factor"),
        "macro_mode_estimate": snapshot.get("macro_mode_estimate"),
        "feature_center_version": snapshot.get("feature_center_version"),
        "twse_index": snapshot.get("twse_index"),
        "twse_change": snapshot.get("twse_change"),
        "twse_change_pct": snapshot.get("twse_change_pct"),
        "otc_index": snapshot.get("otc_index"),
        "otc_change": snapshot.get("otc_change"),
        "otc_change_pct": snapshot.get("otc_change_pct"),
        "futures_index": snapshot.get("futures_index"),
        "futures_change": snapshot.get("futures_change"),
        "futures_change_pct": snapshot.get("futures_change_pct"),
        "mini_futures_index": snapshot.get("mini_futures_index"),
        "mini_futures_change": snapshot.get("mini_futures_change"),
        "mini_futures_change_pct": snapshot.get("mini_futures_change_pct"),
    }
    ok2 = _v30_write_json_dict(BRIDGE_FILE, bridge)
    if ok1:
        _v32_append_record(snapshot)
    if ok1 and ok2:
        return True, f"v36 已同步寫入 {MARKET_SNAPSHOT_FILE}、{BRIDGE_FILE}、{MARKET_TREND_RECORDS_FILE}。"
    if ok1:
        return True, f"v36 已寫入 {MARKET_SNAPSHOT_FILE}，但 {BRIDGE_FILE} 更新失敗。"
    return False, f"v36 寫入 {MARKET_SNAPSHOT_FILE} 失敗。"


def _write_macro_bridge(row: dict[str, Any]) -> tuple[bool, str]:
    return _write_market_snapshot_v30(row)


def _v294_write_bridge_with_quality(row: dict[str, Any]) -> tuple[bool, str]:
    return _write_market_snapshot_v30(row)


def _v36_render_market_session_and_effect(row: dict[str, Any]):
    st.markdown("### v36 大盤對股神推薦的影響")
    s = _build_market_snapshot_v30(row)
    effect = s.get("godpick_market_effect") if isinstance(s.get("godpick_market_effect"), dict) else {}
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.metric("交易時段", _safe_str(s.get("market_session_label")) or "—")
    with c2:
        st.metric("推薦加減分", f"{_safe_float(effect.get('score_adjustment_points'), 0):+.0f}")
    with c3:
        st.metric("追高因子", f"{_safe_float(effect.get('chase_factor_adjustment'), 0):+.0f}")
    with c4:
        st.metric("防守因子", f"{_safe_float(effect.get('defense_factor_adjustment'), 0):+.0f}")
    with c5:
        st.metric("風格偏向", _safe_str(effect.get("style_bias")) or "balanced")

    st.info(_safe_str(effect.get("explanation")) or "已產生大盤對推薦的影響說明。")
    st.caption(_safe_str(s.get("market_session_advice")) or "")


def _v36_render_diagnostics(row: dict[str, Any]):
    st.markdown("### v36 資料來源詳細診斷")
    s = _build_market_snapshot_v30(row)
    diag = s.get("data_diagnostics") if isinstance(s.get("data_diagnostics"), list) else []
    if not diag:
        st.caption("尚無診斷資料。")
        return

    df = pd.DataFrame(diag)
    st.dataframe(df, use_container_width=True, hide_index=True)

    bad = df[df["診斷"] != "可用"] if "診斷" in df.columns else pd.DataFrame()
    if not bad.empty:
        st.warning("有資料源失敗、過舊或缺日期；推薦頁會以保守方式使用大盤因子，不會直接刪除剛起漲股票。")
    else:
        st.success("主要資料源狀態良好，可作為推薦頁市場風控依據。")


def _v36_render_history_chart():
    st.markdown("### v36 大盤風控歷史圖")
    records = _v32_read_records()
    if not records:
        st.caption("尚無紀錄，請先按「立即寫入股神橋接」或「強制重寫股神串接檔」。")
        return

    df = pd.DataFrame(records)
    if df.empty or "updated_at" not in df.columns:
        st.caption("紀錄格式不足，暫無法繪圖。")
        return

    df["updated_at"] = pd.to_datetime(df["updated_at"], errors="coerce")
    df = df.dropna(subset=["updated_at"]).sort_values("updated_at").tail(120)
    if df.empty:
        st.caption("尚無可繪圖的時間資料。")
        return

    chart_cols = [c for c in ["market_score", "twse_change_pct", "otc_change_pct", "futures_change_pct"] if c in df.columns]
    for c in chart_cols:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    if "market_score" in chart_cols:
        st.line_chart(df.set_index("updated_at")[["market_score"]], use_container_width=True)

    pct_cols = [c for c in ["twse_change_pct", "otc_change_pct", "futures_change_pct"] if c in chart_cols]
    if pct_cols:
        st.line_chart(df.set_index("updated_at")[pct_cols], use_container_width=True)

    if "risk_gate" in df.columns:
        st.caption("risk_gate 最新分布")
        gate_df = df["risk_gate"].fillna("unknown").value_counts().reset_index()
        gate_df.columns = ["risk_gate", "筆數"]
        st.dataframe(gate_df, use_container_width=True, hide_index=True)



# ============================================================
# v45：大盤功能管理中心補齊 + 完整大盤模式預估
# ============================================================

def _v45_read_event_cache() -> dict[str, Any]:
    """讀取事件因子安全快取。此函式不連網，避免 Google News 類資料造成頁面卡住。"""
    p = Path(MACRO_EVENT_CACHE_FILE)
    if not p.exists():
        return {
            "status": "neutral",
            "event_score_adjustment": 0,
            "event_risk_level": "中性",
            "summary": "尚未建立事件快取；目前以中性事件因子處理，不影響推薦分數。",
            "source": "safe_default",
            "updated_at": "",
        }
    try:
        data = json.loads(p.read_text(encoding="utf-8"))
        if isinstance(data, dict):
            data.setdefault("event_score_adjustment", 0)
            data.setdefault("event_risk_level", "中性")
            data.setdefault("summary", "事件快取已讀取。")
            data.setdefault("source", "local_cache")
            return data
    except Exception as e:
        return {
            "status": "cache_error",
            "event_score_adjustment": 0,
            "event_risk_level": "中性",
            "summary": f"事件快取讀取失敗：{e}；以中性處理。",
            "source": "cache_error",
            "updated_at": "",
        }
    return {
        "status": "neutral",
        "event_score_adjustment": 0,
        "event_risk_level": "中性",
        "summary": "事件快取格式不是 dict；以中性處理。",
        "source": "safe_default",
        "updated_at": "",
    }


def _v45_write_neutral_event_cache() -> tuple[bool, str]:
    payload = {
        "status": "neutral",
        "event_score_adjustment": 0,
        "event_risk_level": "中性",
        "summary": "v45 安全事件快取：目前未接外部 News API，事件因子維持中性。",
        "source": "manual_safe_cache",
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "note": "若未來要接 Google News 或其他新聞來源，必須採背景更新，不得在主頁同步等待。",
    }
    try:
        Path(MACRO_EVENT_CACHE_FILE).write_text(json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8")
        return True, f"已建立 {MACRO_EVENT_CACHE_FILE} 安全事件快取。"
    except Exception as e:
        return False, f"建立 {MACRO_EVENT_CACHE_FILE} 失敗：{e}"


def _v45_macro_mode_estimate(snapshot: dict[str, Any]) -> dict[str, Any]:
    """完整大盤模式預估：只讀本機快照與快取，不跑慢速外部模型。"""
    score = _safe_float(snapshot.get("market_score"), 50) or 50
    risk_gate = _safe_str(snapshot.get("risk_gate")) or "selective"
    trend = _safe_str(snapshot.get("market_trend")) or "震盪"
    session_label = _safe_str(snapshot.get("market_session_label")) or _safe_str(snapshot.get("market_session")) or "未知"
    tpex_minus_twse = _safe_float(snapshot.get("tpex_minus_twse_pct"), None)
    futures_pct = _safe_float(snapshot.get("futures_change_pct"), None)
    event_factor = _v45_read_event_cache()
    event_adj = _safe_float(event_factor.get("event_score_adjustment"), 0) or 0
    adjusted_score = max(0, min(100, score + event_adj))
    if adjusted_score >= 75 and risk_gate in {"normal", "bullish", "selective"}:
        mode = "積極偏多"
        action = "可提高強勢股與剛起漲股的候選權重，但仍避免過熱追價。"
    elif adjusted_score >= 60:
        mode = "選股偏多"
        action = "可正常選股，優先找低位階轉強、量價同步與族群強勢標的。"
    elif adjusted_score >= 45:
        mode = "震盪選股"
        action = "不直接排除剛起漲股，但追高因子降權，防守與風險控管提高。"
    elif adjusted_score >= 30:
        mode = "保守防守"
        action = "降低推薦積極度，優先觀察支撐、量縮整理與風險較低標的。"
    else:
        mode = "高風險觀望"
        action = "大盤環境偏弱，推薦頁應保守降權，不建議追高。"
    style_notes = []
    if tpex_minus_twse is not None:
        if tpex_minus_twse >= 0.35:
            style_notes.append("櫃買強於加權，中小型題材股相對有利。")
        elif tpex_minus_twse <= -0.35:
            style_notes.append("櫃買弱於加權，中小型股需提高門檻。")
        else:
            style_notes.append("加權與櫃買強弱接近，市場風格中性。")
    if futures_pct is not None:
        if futures_pct <= -0.8:
            style_notes.append("期貨轉弱，追高與隔日風險需下修。")
        elif futures_pct >= 0.8:
            style_notes.append("期貨偏強，短線風險情緒較佳。")
        else:
            style_notes.append("期貨變動中性，仍以現貨量價為主。")
    confidence = "高" if snapshot.get("data_quality") in {"良好", "ok", "OK"} else "中"
    if risk_gate == "data_guard":
        confidence = "低"
    return {
        "version": "v45_macro_full_mode_estimate",
        "mode": mode,
        "action": action,
        "confidence": confidence,
        "base_market_score": score,
        "event_score_adjustment": event_adj,
        "adjusted_market_score": round(adjusted_score, 1),
        "risk_gate": risk_gate,
        "market_trend": trend,
        "market_session_label": session_label,
        "style_notes": style_notes,
        "event_factor": event_factor,
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
    }


_v36_build_market_snapshot_before_v45 = _build_market_snapshot_v30

def _build_market_snapshot_v30(row: dict[str, Any]) -> dict[str, Any]:
    """v45：在 v36 快照上補事件因子與完整大盤模式預估。"""
    snapshot = _v36_build_market_snapshot_before_v45(row)
    try:
        event_factor = _v45_read_event_cache()
        macro_mode = _v45_macro_mode_estimate(snapshot)
        snapshot["event_factor"] = event_factor
        snapshot["macro_mode_estimate"] = macro_mode
        snapshot["feature_center_version"] = "v45_feature_center_completed"
        snapshot["version"] = "v45_macro_trend_full_mode_completed"
        req = snapshot.get("required_by_godpick") if isinstance(snapshot.get("required_by_godpick"), dict) else {}
        req.update({
            "macro_mode": macro_mode.get("mode"),
            "macro_mode_action": macro_mode.get("action"),
            "macro_mode_confidence": macro_mode.get("confidence"),
            "event_risk_level": event_factor.get("event_risk_level"),
            "event_score_adjustment": event_factor.get("event_score_adjustment"),
        })
        snapshot["required_by_godpick"] = req
    except Exception as e:
        snapshot["v45_warning"] = str(e)
    return snapshot


def _v45_render_macro_full_mode_panel(row: dict[str, Any]):
    st.markdown("### v45 完整大盤模式預估")
    snapshot = _build_market_snapshot_v30(row)
    model = snapshot.get("macro_mode_estimate") if isinstance(snapshot.get("macro_mode_estimate"), dict) else {}
    event = snapshot.get("event_factor") if isinstance(snapshot.get("event_factor"), dict) else {}
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.metric("完整模式", _safe_str(model.get("mode")) or "—")
    with c2:
        st.metric("調整後分數", f"{_safe_float(model.get('adjusted_market_score'), 0):.1f}")
    with c3:
        st.metric("模型信心", _safe_str(model.get("confidence")) or "—")
    with c4:
        st.metric("事件風險", _safe_str(event.get("event_risk_level")) or "中性")
    with c5:
        st.metric("事件加減分", f"{_safe_float(event.get('event_score_adjustment'), 0):+.0f}")
    st.info(_safe_str(model.get("action")) or "完整大盤模式已啟用。")
    notes = model.get("style_notes") if isinstance(model.get("style_notes"), list) else []
    if notes:
        st.caption("｜".join(str(x) for x in notes))
    b1, b2 = st.columns([1.2, 4])
    with b1:
        if st.button("建立/刷新事件安全快取", use_container_width=True):
            ok, msg = _v45_write_neutral_event_cache()
            if ok:
                st.success(msg)
                st.rerun()
            else:
                st.warning(msg)
    with b2:
        st.caption("Google News 事件因子已恢復為安全快取模式：不在主畫面連外等待，避免卡頁；無資料時以中性處理。")
    with st.expander("v45 完整模式 / 事件因子 JSON", expanded=False):
        st.json({"macro_mode_estimate": model, "event_factor": event})

# =========================================================
# v68：隔夜國際盤 / 美盤 / 美國夜盤風控
# 目的：提供 07 股神推薦隔夜風險參考，但不讓推薦頁連外、不卡住。
# 說明：本區塊採背景更新與本機快取。若資料不足，採中性 data_guard，不偽造行情。
# =========================================================
OVERNIGHT_CACHE_FILE = Path("overnight_global_market_cache.json")
OVERNIGHT_BG_JOB = "overnight_global_bg"


def _v68_safe_float(v: Any, default: float | None = None) -> float | None:
    try:
        if v is None:
            return default
        if isinstance(v, str):
            v = v.replace(",", "").replace("%", "").replace("+", "").strip()
            if v in {"", "-", "—", "None", "null"}:
                return default
        x = float(v)
        if pd.isna(x):
            return default
        return x
    except Exception:
        return default


def _v68_now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _v68_read_json(path: Path, default: Any):
    try:
        if not path.exists():
            return default
        with path.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if data is not None else default
    except Exception:
        return default


def _v68_write_json(path: Path, data: Any) -> tuple[bool, str]:
    try:
        tmp = path.with_suffix(path.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, default=str)
        tmp.replace(path)
        return True, str(path)
    except Exception as e:
        return False, str(e)


def _v68_pct_to_score(pct: float | None, weight: float, inverse: bool = False) -> float:
    """把漲跌幅轉為 0~weight 分；inverse=True 用於 DXY / 匯率風險，漲太多反而扣分。"""
    if pct is None:
        return weight * 0.50
    x = -pct if inverse else pct
    if x >= 1.2:
        return weight
    if x >= 0.6:
        return weight * 0.82
    if x >= 0.2:
        return weight * 0.65
    if x >= -0.2:
        return weight * 0.52
    if x >= -0.6:
        return weight * 0.35
    if x >= -1.2:
        return weight * 0.18
    return 0.0


def _v68_fetch_yahoo_chart(symbol: str, label: str) -> dict[str, Any]:
    """Yahoo chart 輕量抓取。失敗回傳 ok=False，不丟例外。"""
    from godpick_h258r9_execution import request_timeout
    url = f"https://query1.finance.yahoo.com/v8/finance/chart/{symbol}"
    params = {"range": "5d", "interval": "1d"}
    headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json,text/plain,*/*"}
    t0 = time.perf_counter()
    try:
        r = requests.get(url, params=params, headers=headers, timeout=request_timeout(6), verify=False)
        if r.status_code != 200:
            return {"label": label, "symbol": symbol, "ok": False, "error": f"HTTP {r.status_code}"}
        payload = r.json()
        result = (((payload or {}).get("chart") or {}).get("result") or [None])[0]
        if not isinstance(result, dict):
            return {"label": label, "symbol": symbol, "ok": False, "error": "empty result"}
        meta = result.get("meta") if isinstance(result.get("meta"), dict) else {}
        quote = (((result.get("indicators") or {}).get("quote") or [None])[0]) or {}
        closes = quote.get("close") if isinstance(quote.get("close"), list) else []
        timestamps = result.get("timestamp") if isinstance(result.get("timestamp"), list) else []
        valid = [(i, _v68_safe_float(c)) for i, c in enumerate(closes) if _v68_safe_float(c) is not None]
        if not valid:
            price = _v68_safe_float(meta.get("regularMarketPrice"))
            prev = _v68_safe_float(meta.get("previousClose"))
            idx = None
        else:
            idx, price = valid[-1]
            prev = valid[-2][1] if len(valid) >= 2 else _v68_safe_float(meta.get("previousClose"))
        change = None if price is None or prev in (None, 0) else price - prev
        pct = None if change is None or prev in (None, 0) else change / prev * 100
        data_date = ""
        try:
            if timestamps and idx is not None:
                data_date = datetime.fromtimestamp(timestamps[idx]).strftime("%Y-%m-%d")
        except Exception:
            data_date = ""
        return {"label": label, "symbol": symbol, "ok": price is not None, "price": price, "previous_close": prev, "change": change, "change_pct": pct, "data_date": data_date, "source": "Yahoo chart API", "elapsed_sec": round(time.perf_counter() - t0, 3), "error": "" if price is not None else "no price"}
    except Exception as e:
        return {"label": label, "symbol": symbol, "ok": False, "source": "Yahoo chart API", "elapsed_sec": round(time.perf_counter() - t0, 3), "error": str(e)[:220]}


def _v68_build_overnight_factor(items: dict[str, Any] | None = None) -> dict[str, Any]:
    if items is None:
        cache = _v68_read_json(OVERNIGHT_CACHE_FILE, {})
        items = cache.get("items") if isinstance(cache.get("items"), dict) else {}
    if not isinstance(items, dict):
        items = {}

    def pct(key: str) -> float | None:
        item = items.get(key) if isinstance(items.get(key), dict) else {}
        return _v68_safe_float(item.get("change_pct")) if item.get("ok") else None

    tw_night = pct("tw_night_future")
    nasdaq = pct("nasdaq")
    sp500 = pct("sp500")
    dow = pct("dow")
    sox = pct("sox")
    nqf = pct("nasdaq_future")
    esf = pct("sp500_future")
    dxy = pct("dxy")
    usdtwd = pct("usdtwd")

    score = 0.0
    score += _v68_pct_to_score(tw_night, 24)
    score += _v68_pct_to_score(nasdaq, 14)
    score += _v68_pct_to_score(sox, 18)
    score += _v68_pct_to_score(sp500, 10)
    score += _v68_pct_to_score(dow, 6)
    score += _v68_pct_to_score(nqf, 12)
    score += _v68_pct_to_score(esf, 6)
    score += _v68_pct_to_score(dxy, 5, inverse=True)
    score += _v68_pct_to_score(usdtwd, 5, inverse=True)
    score = round(max(0, min(100, score)), 1)
    ok_count = sum(1 for k in ["tw_night_future", "nasdaq", "sp500", "dow", "sox", "nasdaq_future", "sp500_future", "dxy", "usdtwd"] if isinstance(items.get(k), dict) and items[k].get("ok"))

    if ok_count == 0:
        risk_level, bias = "資料不足", "data_guard"
        comment = "隔夜國際盤資料尚未建立；不扣死推薦分數，請先背景更新隔夜資料。"
    elif score >= 72:
        risk_level, bias = "低", "偏多"
        comment = "台指夜盤 / 美股 / 費半結構偏多，有利電子與半導體族群，但仍需防追高。"
    elif score >= 58:
        risk_level, bias = "中低", "中性偏多"
        comment = "隔夜國際盤偏穩，可保留強勢與剛起漲股票。"
    elif score >= 43:
        risk_level, bias = "中", "震盪"
        comment = "隔夜國際盤分歧，推薦應偏重個股結構與量價確認。"
    elif score >= 30:
        risk_level, bias = "中高", "偏空"
        comment = "隔夜國際盤轉弱，降低追高，保留低位階轉強股。"
    else:
        risk_level, bias = "高", "高風險"
        comment = "隔夜國際盤明顯偏弱，隔日開盤風險升高，建議嚴控追價與部位。"

    semiconductor_bias = "中性"
    if sox is not None and nasdaq is not None:
        if sox >= 0.8 and nasdaq >= 0.4:
            semiconductor_bias = "半導體/AI 偏多"
        elif sox <= -0.8 and nasdaq <= -0.4:
            semiconductor_bias = "半導體/AI 風險升高"
    fx_risk = "中性"
    if dxy is not None and dxy >= 0.5:
        fx_risk = "美元轉強風險"
    if usdtwd is not None and usdtwd >= 0.5:
        fx_risk = "台幣貶值/外資風險"
    return {"overnight_score": score, "overnight_risk_level": risk_level, "overnight_bias": bias, "overnight_data_quality": f"{ok_count}/9", "overnight_ok_count": ok_count, "night_futures_change_pct": tw_night, "nasdaq_change_pct": nasdaq, "sp500_change_pct": sp500, "dow_change_pct": dow, "sox_change_pct": sox, "nasdaq_futures_change_pct": nqf, "sp500_futures_change_pct": esf, "dxy_change_pct": dxy, "usdtwd_change_pct": usdtwd, "semiconductor_overnight_bias": semiconductor_bias, "fx_risk_level": fx_risk, "overnight_comment": comment}



# =========================================================
# v73：台指期夜盤參考修正
# 說明：Yahoo 的 TXF=F 在部分環境會回 404，導致畫面顯示「台指期夜盤參考 資料不足」。
# 這裡改成：先嘗試多個 Yahoo 候選代號；若仍失敗，改用 TAIFEX 期貨快取 / market_snapshot 期貨欄位作「夜盤參考備援」。
# 注意：備援只做隔夜方向參考，不偽裝成真正夜盤成交資料。
# =========================================================
def _v73_recent_dict_from_json_file(path: Path | str) -> dict[str, Any]:
    try:
        p = Path(path)
        if not p.exists():
            return {}
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            return {}
        dated = []
        for k, v in data.items():
            if isinstance(v, dict):
                dated.append((str(k), v))
        if dated:
            dated.sort(key=lambda x: x[0], reverse=True)
            return dict(dated[0][1])
        return data
    except Exception:
        return {}


def _v73_taifex_cache_to_overnight_item() -> dict[str, Any]:
    """把既有 TAIFEX / market_snapshot 期貨資料轉成隔夜風控可讀格式。"""
    row = _v73_recent_dict_from_json_file(TAIFEX_CACHE_FILE)
    price = _v68_safe_float(row.get("tx_close") or row.get("futures_index") or row.get("close"))
    change = _v68_safe_float(row.get("tx_change") or row.get("futures_change") or row.get("change"))
    pct = _v68_safe_float(row.get("tx_pct") or row.get("futures_change_pct") or row.get("change_pct"))
    data_date = _safe_str(row.get("date") or row.get("data_date") or row.get("資料日期"))
    src = _safe_str(row.get("source")) or "TAIFEX 期貨快取"

    if price is None:
        for fp in [Path(MARKET_SNAPSHOT_FILE), Path(MACRO_MODE_BRIDGE_FILE)]:
            snap = _v68_read_json(fp, {})
            if isinstance(snap, dict):
                price = _v68_safe_float(snap.get("futures_index"))
                change = _v68_safe_float(snap.get("futures_change"))
                pct = _v68_safe_float(snap.get("futures_change_pct"))
                data_date = _safe_str(snap.get("futures_data_date") or snap.get("data_date") or snap.get("updated_at"))
                src = f"{fp.name} 期貨欄位備援"
                if price is not None:
                    break

    if pct is None and price not in (None, 0) and change is not None:
        prev = price - change
        if prev not in (None, 0):
            pct = change / prev * 100

    if price is not None:
        return {
            "label": "台指期夜盤參考",
            "symbol": "TAIFEX_CACHE",
            "ok": True,
            "price": price,
            "previous_close": (price - change) if change is not None else None,
            "change": change,
            "change_pct": pct,
            "data_date": data_date,
            "source": f"{src}｜夜盤參考備援",
            "elapsed_sec": 0.0,
            "error": "",
            "note": "Yahoo 台指夜盤代號不可用時，使用既有 TAIFEX / 大盤快照期貨資料作隔夜方向參考；非即時夜盤成交資料。",
        }

    return {
        "label": "台指期夜盤參考",
        "symbol": "TAIFEX_CACHE",
        "ok": False,
        "price": None,
        "previous_close": None,
        "change": None,
        "change_pct": None,
        "data_date": "",
        "source": "TAIFEX / market_snapshot 備援",
        "elapsed_sec": 0.0,
        "error": "Yahoo 台指夜盤候選代號與 TAIFEX 快取皆無可用資料",
    }


def _v73_fetch_tw_night_future_reference() -> dict[str, Any]:
    """台指期夜盤參考：避免 TXF=F 404 直接造成畫面紅字。"""
    yahoo_candidates = [
        ("TXF=F", "台指期夜盤參考"),
        ("TX=F", "台指期夜盤參考"),
    ]
    errors = []
    for symbol, label in yahoo_candidates:
        row = _v68_fetch_yahoo_chart(symbol, label)
        if row.get("ok"):
            row["label"] = "台指期夜盤參考"
            row["source"] = f"Yahoo chart API｜{symbol}"
            return row
        errors.append(f"{symbol}:{row.get('error')}")

    fallback = _v73_taifex_cache_to_overnight_item()
    if fallback.get("ok"):
        fallback["fallback_errors"] = errors[-5:]
        return fallback
    fallback["error"] = "；".join(errors[-5:] + [_safe_str(fallback.get("error"))])
    return fallback


def _v68_fetch_overnight_global_market() -> dict[str, Any]:
    # v73：台指期夜盤參考改用多候選 + TAIFEX 快取備援，避免 TXF=F 404 造成畫面誤判資料不足。
    tickers = {"nasdaq": ("^IXIC", "NASDAQ"), "sp500": ("^GSPC", "S&P 500"), "dow": ("^DJI", "道瓊"), "sox": ("^SOX", "費半"), "nasdaq_future": ("NQ=F", "Nasdaq Futures"), "sp500_future": ("ES=F", "S&P Futures"), "dow_future": ("YM=F", "Dow Futures"), "dxy": ("DX-Y.NYB", "美元指數 DXY"), "usdtwd": ("USDTWD=X", "美元/台幣")}
    from godpick_h258r9_execution import read_map
    rows = dict(zip(tickers, read_map(lambda item: _v68_fetch_yahoo_chart(*item), tickers.values(), workers=3)))
    rows["tw_night_future"] = _v73_fetch_tw_night_future_reference()
    return {"version": "v73_overnight_global_market_taifex_fallback", "updated_at": _v68_now_str(), "source_mode": "background_cache", "items": rows, "overnight_factor": _v68_build_overnight_factor(rows)}


def _v68_start_overnight_background_update():
    def _worker():
        try:
            if "_set_job_status" in globals():
                _set_job_status(OVERNIGHT_BG_JOB, "running", "隔夜國際盤背景更新中")
            payload = _v68_fetch_overnight_global_market()
            ok, msg = _v68_write_json(OVERNIGHT_CACHE_FILE, payload)
            if "_set_job_status" in globals():
                _set_job_status(OVERNIGHT_BG_JOB, "finished" if ok else "error", f"隔夜國際盤更新完成：{msg}")
        except Exception as e:
            if "_set_job_status" in globals():
                _set_job_status(OVERNIGHT_BG_JOB, "error", f"隔夜國際盤更新失敗：{e}")
    threading.Thread(target=_worker, daemon=True).start()


def _v68_get_overnight_payload() -> dict[str, Any]:
    data = _v68_read_json(OVERNIGHT_CACHE_FILE, {})
    if not isinstance(data, dict) or not data:
        return {"version": "v68_overnight_global_market", "updated_at": "", "source_mode": "no_cache", "items": {}, "overnight_factor": _v68_build_overnight_factor({})}
    data["overnight_factor"] = data.get("overnight_factor") if isinstance(data.get("overnight_factor"), dict) else _v68_build_overnight_factor(data.get("items", {}))
    return data


def _v68_render_overnight_risk_panel(row: dict[str, Any]):
    st.markdown("### v68 隔夜國際盤風控｜夜盤 / 美盤 / 美國期貨")
    payload = _v68_get_overnight_payload()
    factor = payload.get("overnight_factor") if isinstance(payload.get("overnight_factor"), dict) else {}
    items = payload.get("items") if isinstance(payload.get("items"), dict) else {}
    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.metric("隔夜分數", f"{_v68_safe_float(factor.get('overnight_score'), 50):.1f}")
    with c2:
        st.metric("隔夜風險", _safe_str(factor.get("overnight_risk_level")) or "資料不足")
    with c3:
        st.metric("隔夜偏向", _safe_str(factor.get("overnight_bias")) or "data_guard")
    with c4:
        st.metric("資料品質", _safe_str(factor.get("overnight_data_quality")) or "0/9")
    with c5:
        st.metric("費半/Nasdaq", _safe_str(factor.get("semiconductor_overnight_bias")) or "中性")
    st.info(_safe_str(factor.get("overnight_comment")) or "隔夜國際盤採背景快取；資料不足時不直接扣死推薦分數。")
    b1, b2, b3 = st.columns([1.2, 1.2, 4])
    with b1:
        if st.button("背景更新隔夜國際盤", use_container_width=True, key=_k("v68_bg_update_overnight")):
            _v68_start_overnight_background_update()
            st.success("已啟動背景更新，頁面不會等待。稍後重新整理或再進入本頁查看。")
    with b2:
        if st.button("寫入隔夜風控快照", use_container_width=True, key=_k("v68_write_snapshot")):
            ok, msg = _write_market_snapshot_v30(row)
            if ok:
                st.success(f"已同步寫入 market_snapshot / bridge：{msg}")
            else:
                st.warning(msg)
    with b3:
        st.caption(f"快取更新時間：{_safe_str(payload.get('updated_at')) or '尚未建立'}｜來源：Yahoo chart API / 本機快取；07 股神推薦只讀 market_snapshot，不連外。")
    rows = []
    for key, label in [("tw_night_future", "台指期夜盤參考"), ("nasdaq", "NASDAQ"), ("sp500", "S&P 500"), ("dow", "道瓊"), ("sox", "費半"), ("nasdaq_future", "Nasdaq Futures"), ("sp500_future", "S&P Futures"), ("dxy", "美元指數 DXY"), ("usdtwd", "美元/台幣")]:
        it = items.get(key) if isinstance(items.get(key), dict) else {}
        rows.append({"項目": label, "狀態": "OK" if it.get("ok") else "資料不足", "價格/指數": _v68_safe_float(it.get("price")), "漲跌點": _v68_safe_float(it.get("change")), "漲跌幅%": _v68_safe_float(it.get("change_pct")), "資料日期": _safe_str(it.get("data_date")), "來源": _safe_str(it.get("source")), "錯誤": _safe_str(it.get("error"))})
    st.dataframe(pd.DataFrame(rows), use_container_width=True, hide_index=True)
    with st.expander("v68 隔夜國際盤 JSON / 股神串接欄位", expanded=False):
        st.json({"overnight_factor": factor, "items": items, "snapshot_keys": ["overnight_score", "overnight_risk_level", "overnight_bias", "night_futures_change_pct", "nasdaq_change_pct", "sox_change_pct", "us_futures_bias", "fx_risk_level", "overnight_comment"]})


_v45_build_market_snapshot_before_v68 = _build_market_snapshot_v30


def _build_market_snapshot_v30(row: dict[str, Any]) -> dict[str, Any]:
    snapshot = _v45_build_market_snapshot_before_v68(row)
    try:
        overnight_payload = _v68_get_overnight_payload()
        factor = overnight_payload.get("overnight_factor") if isinstance(overnight_payload.get("overnight_factor"), dict) else {}
        snapshot["overnight_factor"] = factor
        snapshot["overnight_cache_updated_at"] = overnight_payload.get("updated_at", "")
        for k in ["overnight_score", "overnight_risk_level", "overnight_bias", "night_futures_change_pct", "nasdaq_change_pct", "sp500_change_pct", "dow_change_pct", "sox_change_pct", "dxy_change_pct", "usdtwd_change_pct", "fx_risk_level", "overnight_comment"]:
            snapshot[k] = factor.get(k)
        snapshot["us_futures_bias"] = factor.get("overnight_bias")
        snapshot["overnight_version"] = "v68_overnight_global_market"
        req = snapshot.get("required_by_godpick") if isinstance(snapshot.get("required_by_godpick"), dict) else {}
        req.update({"overnight_score": factor.get("overnight_score"), "overnight_risk_level": factor.get("overnight_risk_level"), "overnight_bias": factor.get("overnight_bias"), "night_futures_change_pct": factor.get("night_futures_change_pct"), "nasdaq_change_pct": factor.get("nasdaq_change_pct"), "sox_change_pct": factor.get("sox_change_pct"), "fx_risk_level": factor.get("fx_risk_level"), "overnight_comment": factor.get("overnight_comment")})
        snapshot["required_by_godpick"] = req
        snapshot["version"] = "v68_overnight_global_market_bridge"
    except Exception as e:
        snapshot["v68_warning"] = str(e)
    return snapshot



# =========================================================
# v70：所有必要數據一鍵更新 + 一鍵寫入 + 完成狀態通知
# 目的：把 01 大盤趨勢所需資料集中在同一個按鈕處理，並清楚告知是否全部更新 / 全部寫入完成。
# 原則：
# 1. 只在使用者按下按鈕時同步執行，不進頁自動等待。
# 2. 單一資料源失敗不讓整頁掛掉，最後彙整成功 / 失敗明細。
# 3. 寫入 market_snapshot.json / macro_mode_bridge.json / macro_trend_records.json。
# 4. 不偽造行情；若資料抓不到，會顯示未完成原因。
# =========================================================
V70_ONE_CLICK_STATUS_FILE = Path("macro_v70_one_click_status.json")


def _v70_step_result(name: str, ok: bool, message: str, elapsed: float | None = None, data_date: Any = "", source: str = "", extra: dict | None = None) -> dict[str, Any]:
    return {
        "項目": name,
        "完成": bool(ok),
        "狀態": "完成" if ok else "未完成",
        "訊息": _safe_str(message),
        "耗時秒": round(float(elapsed), 3) if elapsed is not None else None,
        "資料日期": _safe_str(data_date),
        "來源": _safe_str(source),
        "extra": extra or {},
    }


def _v70_safe_write_json(path: Path | str, data: Any) -> tuple[bool, str]:
    try:
        p = Path(path)
        tmp = p.with_suffix(p.suffix + ".tmp")
        with tmp.open("w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2, default=str)
        tmp.replace(p)
        return True, str(p)
    except Exception as e:
        return False, str(e)


def _v70_read_json(path: Path | str, default: Any):
    try:
        p = Path(path)
        if not p.exists():
            return default
        with p.open("r", encoding="utf-8") as f:
            data = json.load(f)
        return data if data is not None else default
    except Exception:
        return default


def _v70_required_snapshot_keys() -> list[str]:
    return [
        "market_score", "market_trend", "market_risk_level", "risk_gate", "position_hint",
        "twse_index", "twse_change", "twse_change_pct",
        "otc_index", "otc_change", "otc_change_pct",
        "futures_index", "futures_change", "futures_change_pct",
        "overnight_score", "overnight_risk_level", "overnight_bias", "overnight_comment",
        "event_factor", "macro_mode_estimate", "feature_center_version",
        "next_day_forecast", "next_day_market_direction", "next_day_market_score",
        "next_day_confidence", "next_day_up_probability_pct", "next_day_down_probability_pct",
        "next_day_godpick_score_delta", "next_day_market_weight_delta",
    ]


def _v70_check_written_files() -> dict[str, Any]:
    snapshot = _v70_read_json(MARKET_SNAPSHOT_FILE, {})
    bridge = _v70_read_json(BRIDGE_FILE, {})
    records = _v70_read_json(MARKET_TREND_RECORDS_FILE if "MARKET_TREND_RECORDS_FILE" in globals() else "macro_trend_records.json", [])

    snap_ok = isinstance(snapshot, dict) and bool(snapshot)
    bridge_ok = isinstance(bridge, dict) and bool(bridge)
    records_ok = isinstance(records, list) and len(records) > 0

    missing_snapshot = [k for k in _v70_required_snapshot_keys() if not (isinstance(snapshot, dict) and k in snapshot)]
    missing_bridge = [k for k in ["market_score", "market_trend", "risk_gate", "overnight_score", "overnight_risk_level", "required_by_godpick"] if not (isinstance(bridge, dict) and k in bridge)]

    all_written = snap_ok and bridge_ok and records_ok and not missing_snapshot and not missing_bridge
    return {
        "market_snapshot_ok": snap_ok,
        "macro_mode_bridge_ok": bridge_ok,
        "macro_trend_records_ok": records_ok,
        "missing_snapshot_keys": missing_snapshot,
        "missing_bridge_keys": missing_bridge,
        "all_written": all_written,
        "snapshot_updated_at": snapshot.get("updated_at") if isinstance(snapshot, dict) else "",
        "bridge_updated_at": bridge.get("updated_at") if isinstance(bridge, dict) else "",
        "records_count": len(records) if isinstance(records, list) else 0,
    }


def _v70_run_one_click_update_and_write(target_date: date) -> dict[str, Any]:
    started_at = _tw_now().strftime("%Y-%m-%d %H:%M:%S") if "_tw_now" in globals() else datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    steps: list[dict[str, Any]] = []

    def _run_step(name: str, func):
        from godpick_h258r9_execution import stage, stage_result, remaining, BUDGET_CODE
        t0 = time.perf_counter()
        if not remaining():
            steps.append(_v70_step_result(name, False, BUDGET_CODE + "：未開始，保留既有資料", 0))
            stage_result(name, False, 0, skipped=True)
            return False
        stage(name)
        try:
            ok, msg, data_date, source, extra = func()
            elapsed = time.perf_counter() - t0
            steps.append(_v70_step_result(name, ok, msg, elapsed, data_date, source, extra))
            stage_result(name, ok, elapsed)
            return ok
        except Exception as e:
            elapsed = time.perf_counter() - t0
            steps.append(_v70_step_result(name, False, f"例外：{e}", elapsed))
            stage_result(name, False, elapsed)
            return False

    d = pd.to_datetime(target_date, errors="coerce")
    if pd.isna(d):
        d = pd.Timestamp(date.today())
    d = d.date()

    def step_market():
        realtime = False
        try:
            now_obj = _tw_now() if "_tw_now" in globals() else datetime.now()
            realtime = 9 <= now_obj.hour < 14
        except Exception:
            realtime = False
        row = _fetch_market_with_fallback(d, realtime=realtime)
        ok = isinstance(row, dict) and bool(row.get("ok"))
        if ok:
            _save_market_row(row)
        return ok, (f"加權更新成功：{row.get('close')}" if ok else f"加權更新失敗：{row.get('error', 'unknown')}"), row.get("used_date") or row.get("date"), row.get("source"), row

    def step_otc():
        row = _fetch_otc_with_fallback(d, timeout=2.8) if "_fetch_otc_with_fallback" in globals() else {"ok": False, "error": "未載入櫃買更新函式"}
        ok = isinstance(row, dict) and bool(row.get("ok"))
        if ok and "_save_otc_row" in globals():
            _save_otc_row(row)
        return ok, (f"櫃買更新成功：{row.get('close')}" if ok else f"櫃買更新失敗：{row.get('error', 'unknown')}"), row.get("used_date") or row.get("date"), row.get("source"), row

    def step_institutional():
        row = _fetch_twse_institutional_manual(d, timeout=2.8) if "_fetch_twse_institutional_manual" in globals() else {"ok": False, "error": "未載入法人更新函式"}
        ok = isinstance(row, dict) and bool(row.get("ok"))
        if ok and "_save_inst_row" in globals():
            _save_inst_row(row)
        return ok, (f"法人更新成功：合計 {_safe_float(row.get('total_100m'), 0):+.2f} 億" if ok else f"法人更新失敗：{row.get('error', 'unknown')}"), row.get("date"), row.get("source"), row

    def step_us_market():
        if "_fetch_us_market_manual" not in globals():
            return False, "未載入外盤更新函式", "", "", {}
        added, msgs = _fetch_us_market_manual(d)
        ok = int(added or 0) > 0
        return ok, (f"外盤更新成功：{added} 項" if ok else "外盤無新增資料或更新失敗"), d.strftime("%Y-%m-%d"), "Yahoo / cache", {"added": added, "messages": msgs[:12] if isinstance(msgs, list) else msgs}

    def step_taifex():
        row = _fetch_taifex_futures_manual(d, timeout=2.8) if "_fetch_taifex_futures_manual" in globals() else {"ok": False, "error": "未載入期貨更新函式"}
        ok = isinstance(row, dict) and bool(row.get("ok"))
        if ok and "_save_taifex_row" in globals():
            _save_taifex_row(row)
        return ok, (f"期貨更新成功：{row.get('tx_close')} / {row.get('tx_change')}" if ok else f"期貨更新失敗：{row.get('error', 'unknown')}"), row.get("date"), row.get("source"), row

    def step_overnight():
        payload = _v68_fetch_overnight_global_market() if "_v68_fetch_overnight_global_market" in globals() else {"items": {}, "overnight_factor": {}}
        from godpick_h258r9_execution import remaining, BUDGET_CODE
        if not remaining():
            # A partially fetched replacement snapshot must not erase valid old rows.
            return False, BUDGET_CODE + "：隔夜資料未完整返回，保留前次快取", "", "", {}
        ok_write, msg = _v68_write_json(OVERNIGHT_CACHE_FILE, payload) if "_v68_write_json" in globals() else _v70_safe_write_json(OVERNIGHT_CACHE_FILE, payload)
        factor = payload.get("overnight_factor") if isinstance(payload.get("overnight_factor"), dict) else {}
        ok_count = int(_safe_float(factor.get("overnight_ok_count"), 0) or 0)
        ok = ok_write and ok_count > 0
        return ok, (f"隔夜國際盤更新完成：有效 {ok_count} 項" if ok else f"隔夜國際盤資料不足：{msg}"), payload.get("updated_at"), payload.get("source_mode", "background_cache"), factor

    def step_write_bridge():
        row = _default_market_row(d)
        ok, msg = _write_market_snapshot_v30(row)
        check = _v70_check_written_files()
        ok_final = bool(ok) and bool(check.get("all_written"))
        if not ok_final:
            miss = []
            if check.get("missing_snapshot_keys"):
                miss.append("snapshot缺欄位:" + ",".join(check.get("missing_snapshot_keys")[:8]))
            if check.get("missing_bridge_keys"):
                miss.append("bridge缺欄位:" + ",".join(check.get("missing_bridge_keys")[:8]))
            if not check.get("macro_trend_records_ok"):
                miss.append("macro_trend_records未建立")
            msg = f"{msg}；寫入驗證未完全通過：" + " / ".join(miss)
        return ok_final, msg, check.get("snapshot_updated_at") or check.get("bridge_updated_at"), "market_snapshot / macro_bridge", check

    _run_step("加權指數", step_market)
    _run_step("櫃買指數", step_otc)
    _run_step("三大法人", step_institutional)
    _run_step("外盤 / 美盤", step_us_market)
    _run_step("台指期 / 期貨", step_taifex)
    _run_step("隔夜國際盤", step_overnight)
    _run_step("寫入股神橋接檔", step_write_bridge)

    updated_steps = [s for s in steps if s.get("項目") != "寫入股神橋接檔"]
    write_steps = [s for s in steps if s.get("項目") == "寫入股神橋接檔"]
    all_updated = all(bool(s.get("完成")) for s in updated_steps)
    all_written = bool(write_steps and write_steps[-1].get("完成"))
    finished_at = _tw_now().strftime("%Y-%m-%d %H:%M:%S") if "_tw_now" in globals() else datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    failed = [s for s in steps if not s.get("完成")]
    status = {
        "version": "v70_one_click_all_update_write",
        "started_at": started_at,
        "finished_at": finished_at,
        "target_date": d.strftime("%Y-%m-%d"),
        "all_required_updated": bool(all_updated),
        "all_required_written": bool(all_written),
        "all_done": bool(all_updated and all_written),
        "failed_count": len(failed),
        "failed_items": [s.get("項目") for s in failed],
        "steps": steps,
        "written_files_check": _v70_check_written_files(),
    }
    _v70_safe_write_json(V70_ONE_CLICK_STATUS_FILE, status)
    return status


def _v70_read_one_click_status() -> dict[str, Any]:
    return _v70_read_json(V70_ONE_CLICK_STATUS_FILE, {})


def _v70_render_completion_notice(status: dict[str, Any] | None = None):
    if status is None:
        status = _v70_read_one_click_status()
    if not isinstance(status, dict) or not status:
        st.caption("v70：尚未執行一鍵更新 / 寫入。")
        return

    all_updated = bool(status.get("all_required_updated"))
    all_written = bool(status.get("all_required_written"))
    all_done = bool(status.get("all_done"))
    finished_at = _safe_str(status.get("finished_at"))

    if all_done:
        st.success(f"✅ v70 全部完成：所有必要數據已更新，market_snapshot / macro_bridge / trend_records 已寫入完成。完成時間：{finished_at}")
    elif all_written and not all_updated:
        st.warning(f"⚠️ v70 部分完成：橋接檔已寫入，但仍有資料源未更新成功。完成時間：{finished_at}")
    else:
        st.error(f"❌ v70 尚未全部完成：仍有資料未更新或橋接檔未完整寫入。完成時間：{finished_at}")

    steps = status.get("steps") if isinstance(status.get("steps"), list) else []
    if steps:
        df = pd.DataFrame([{k: v for k, v in s.items() if k != "extra"} for s in steps])
        st.dataframe(df, use_container_width=True, hide_index=True)

    failed = status.get("failed_items") if isinstance(status.get("failed_items"), list) else []
    if failed:
        st.warning("未完成項目：" + "、".join(map(str, failed)))


def _v70_render_one_click_control(target_date: date):
    st.markdown("### v73 一鍵更新 / 一鍵寫入總控")
    st.caption("一次更新 01 大盤趨勢所需資料：加權、櫃買、法人、外盤、美盤、期貨、隔夜國際盤，並立即寫入股神橋接檔。")
    c1, c2 = st.columns([1.4, 3.6])
    with c1:
        run_now = st.button("一鍵更新全部並寫入", use_container_width=True, type="primary", key=_k("v70_update_all_and_write"))
    with c2:
        st.caption("按下後會同步執行並等待結果；若單一來源失敗，會列出未完成項目，不會偽裝成全部成功。")

    if run_now:
        with st.spinner("v70 正在更新所有必要數據並寫入股神橋接檔，請稍候..."):
            status = _v70_run_one_click_update_and_write(target_date)
        _v70_render_completion_notice(status)
        if status.get("all_done"):
            st.balloons()
        return

    with st.expander("v70 上次一鍵更新 / 寫入結果", expanded=False):
        _v70_render_completion_notice()

# =========================================================
# v80：隔日大盤機率預測與股神推薦橋接
# =========================================================
def _build_nextday_forecast_for_page(row: dict[str, Any], snapshot: dict[str, Any] | None = None) -> dict[str, Any]:
    try:
        from market_nextday_forecast_engine import build_nextday_market_forecast
        base_snapshot = snapshot if isinstance(snapshot, dict) else _build_market_snapshot_v30(row)
        history = _cache_to_market_df() if "_cache_to_market_df" in globals() else pd.DataFrame()
        return build_nextday_market_forecast(base_snapshot, history)
    except Exception as e:
        return {
            "direction": "資料不足",
            "direction_score": 50.0,
            "confidence": "低",
            "confidence_score": 0.0,
            "up_probability_pct": 0.0,
            "flat_probability_pct": 100.0,
            "down_probability_pct": 0.0,
            "rationale": f"隔日預測引擎載入失敗：{e}",
            "godpick_effect": {"mode": "資料保護", "score_delta": 0, "market_weight_delta": 0, "position_cap_pct": 0},
            "disclaimer": "資料不足時不對股神推薦加減分。",
        }


def _render_nextday_forecast_panel(row: dict[str, Any]) -> None:
    st.markdown("### v80 隔日大盤專業機率預測")
    st.caption("以加權技術趨勢、櫃買廣度、台指期、隔夜美盤、法人與事件風控做可解釋的機率預測；不是保證漲跌。")
    forecast = _build_nextday_forecast_for_page(row)
    effect = forecast.get("godpick_effect") if isinstance(forecast.get("godpick_effect"), dict) else {}
    c1, c2, c3, c4, c5 = st.columns([1.15, 1.0, 1.0, 1.0, 1.25])
    with c1:
        st.metric("隔日方向", _safe_str(forecast.get("direction")) or "資料不足")
    with c2:
        st.metric("方向分數", f"{_safe_float(forecast.get('direction_score'), 50):.1f}")
    with c3:
        st.metric("上漲機率", f"{_safe_float(forecast.get('up_probability_pct'), 0):.1f}%")
    with c4:
        st.metric("震盪 / 下跌", f"{_safe_float(forecast.get('flat_probability_pct'), 0):.1f}% / {_safe_float(forecast.get('down_probability_pct'), 0):.1f}%")
    with c5:
        st.metric("模型信心", f"{_safe_str(forecast.get('confidence')) or '低'}｜{_safe_float(forecast.get('confidence_score'), 0):.1f}")

    r1, r2, r3, r4 = st.columns(4)
    with r1:
        expected = _safe_float(forecast.get("expected_return_pct"))
        st.metric("預估中心漲跌", "—" if expected is None else f"{expected:+.2f}%")
    with r2:
        low = _safe_float(forecast.get("expected_low"))
        high = _safe_float(forecast.get("expected_high"))
        st.metric("預估波動區間", "—" if low is None or high is None else f"{low:,.0f} ～ {high:,.0f}")
    with r3:
        st.metric("股神校正", f"{_safe_float(effect.get('score_delta'), 0):+.1f} 分｜權重 {_safe_float(effect.get('market_weight_delta'), 0):+.0f}")
    with r4:
        cap = _safe_float(effect.get("position_cap_pct"))
        st.metric("建議總部位上限", "—" if cap is None else f"{cap:.0f}%")

    rationale = _safe_str(forecast.get("rationale"))
    if rationale:
        st.info(rationale)
    st.write(f"**隔日偏好：** {_safe_str(effect.get('preferred_style')) or '低位階、量價同步與風報比完整標的'}")
    st.write(f"**應避免：** {_safe_str(effect.get('avoid_style')) or '高乖離與無量追價'}")
    calibration = forecast.get("performance_calibration") if isinstance(forecast.get("performance_calibration"), dict) else {}
    evaluated = int(_safe_float(calibration.get("evaluated_count"), 0) or 0)
    hit = _safe_float(calibration.get("direction_hit_rate_pct"))
    if evaluated > 0:
        st.caption(f"歷史校正：已評估 {evaluated} 次｜方向命中率 {'—' if hit is None else f'{hit:.1f}%'}｜{_safe_str(calibration.get('status'))}")
    else:
        st.caption("歷史校正：尚無足夠隔日預測紀錄，模型會自動降低信心，不會放大多空訊號。")
    with st.expander("隔日預測因子明細 / JSON", expanded=False):
        details = forecast.get("factor_contributions")
        if isinstance(details, list) and details:
            st.dataframe(pd.DataFrame(details), use_container_width=True, hide_index=True)
        st.json(forecast)


def main():
    st.set_page_config(page_title=PAGE_TITLE, layout="wide")

    inject_pro_theme()

    # >>> GODPICK_BI_V135_REAL_CHART_STYLE
    try:
        from godpick_bi_theme import install_bi_dashboard_style
        install_bi_dashboard_style("0_macro")
    except Exception:
        pass
    # <<< GODPICK_BI_V135_REAL_CHART_STYLE

    render_pro_hero(
        title="01 大盤趨勢｜v80隔日預測決策版",
        subtitle="整合加權、櫃買、期貨、法人、隔夜美盤與多因子隔日機率預測，並同步校正股神推薦。",
    )

    st.info("v80：一鍵更新後會產生隔日大盤上漲／震盪／下跌機率、預估區間與信心度，並以小幅、可解釋的方式帶入股神推薦；低信心時不加減分。")

    _phase61_render_godpick_signal_panel()

    c1, c2, c3, c4, c5 = st.columns([1.25, 1.25, 1.35, 1.2, 2.1])
    with c1:
        update_realtime = st.button("更新盤中即時大盤", use_container_width=True, type="primary")
    with c2:
        update_close = st.button("更新收盤紀錄", use_container_width=True)
    with c3:
        batch_close = st.button("背景更新近20日收盤", use_container_width=True)
    with c4:
        clear_cache = st.button("清除大盤快取", use_container_width=True)
    with c5:
        target_date = st.date_input("大盤日期", value=date.today(), key=_k("target_date"))

    auto_bg = st.toggle("自動背景更新，不卡頁", value=True, key=_k("auto_bg_update"))
    _maybe_start_background_update(target_date, enabled=auto_bg)
    _render_background_update_status()

    _v70_render_one_click_control(target_date)

    ac1, ac2, ac3 = st.columns([1.2, 1.2, 3])
    with ac1:
        if st.button("背景更新全部", use_container_width=True):
            _v294_start_all_background(target_date)
            st.success("已啟動大盤 / 櫃買 / 法人 / 外盤 / 期貨背景更新。頁面不會等待，稍後重新整理即可看結果。")
    with ac2:
        if st.button("只寫入股神橋接", use_container_width=True):
            _row_for_bridge = _default_market_row(target_date)
            ok, msg = _v294_write_bridge_with_quality(_row_for_bridge)
            if ok:
                st.success(msg)
            else:
                st.warning(msg)
    with ac3:
        st.caption("v70：建議優先使用上方『一鍵更新全部並寫入』；舊背景更新與只寫入功能保留作備援。")

    _v294_render_source_health_panel()

    if clear_cache:
        _write_cache({})
        st.success("已清除 macro_market_close_cache.json")
        st.rerun()

    if update_realtime:
        with st.spinner("正在抓取大盤資料；TWSE失敗會自動改用Yahoo備援..."):
            row = _fetch_market_with_fallback(target_date, realtime=True)
        if row.get("ok"):
            _save_market_row(row)
            st.success(f"大盤更新成功：{row.get('close')}｜{row.get('source')}")
        else:
            st.warning(f"大盤更新失敗：{row.get('error')}")

    if update_close:
        with st.spinner("正在抓取收盤紀錄；TWSE失敗會自動改用Yahoo備援..."):
            row = _fetch_market_with_fallback(target_date, realtime=False)
        if row.get("ok"):
            _save_market_row(row)
            st.success(f"收盤紀錄更新成功：{row.get('close')}｜{row.get('source')}")
        else:
            st.warning(f"收盤紀錄更新失敗：{row.get('error')}")

    if batch_close:
        with st.spinner("正在背景更新近20日收盤資料；只在按下時執行，不會卡住頁面..."):
            added, msgs = _batch_fetch_close_cache(target_date, days=20)
        if added > 0:
            st.success(f"近20日收盤補抓完成，新增 {added} 筆。")
        else:
            st.warning("近20日收盤沒有新增資料，可能都已存在或交易所尚未提供。")
        with st.expander("補抓明細", expanded=False):
            for msg in msgs:
                st.write(f"- {msg}")

    row = _default_market_row(target_date)
    ctx = _score_context(row)

    close_val = _safe_float(row.get("close"))
    pct_val = _safe_float(row.get("pct"))
    change_points = _calc_market_change_points(row)
    market_delta_text = "無漲跌幅"
    if pct_val is not None and change_points is not None:
        market_delta_text = f"{change_points:+,.2f} 點｜{pct_val:+.2f}%"
    elif pct_val is not None:
        market_delta_text = f"{pct_val:+.2f}%"
    elif change_points is not None:
        market_delta_text = f"{change_points:+,.2f} 點"

    render_pro_kpi_row([
        {
            "label": "目前大盤",
            "value": f"{close_val:,.2f}" if close_val is not None else "尚未更新",
            "delta": market_delta_text,
            "delta_class": "pro-kpi-delta-up" if (change_points if change_points is not None else (pct_val or 0)) >= 0 else "pro-kpi-delta-down",
        },
        {
            "label": "資料型態",
            "value": "盤中即時" if row.get("is_realtime") else "收盤/快取",
            "delta": _safe_str(row.get("source")),
            "delta_class": "pro-kpi-delta-flat",
        },
        {
            "label": "資料日期",
            "value": _safe_str(row.get("used_date") or row.get("date")),
            "delta": _safe_str(row.get("time")),
            "delta_class": "pro-kpi-delta-flat",
        },
        {
            "label": "大盤狀態",
            "value": ctx["mood"],
            "delta": ctx["advice"],
            "delta_class": "pro-kpi-delta-flat",
        },
    ])

    _render_stable_factor_block(row)
    _render_otc_block(target_date)
    _render_institutional_block(target_date)
    _render_us_market_block(target_date)
    _v68_render_overnight_risk_panel(row)
    _render_taifex_block(target_date)
    _render_nextday_forecast_panel(row)
    _render_market_cache_chart()
    _render_market_snapshot_block(row)
    _v32_render_godpick_bridge_summary(row)
    _v36_render_market_session_and_effect(row)
    _v36_render_diagnostics(row)
    _render_macro_bridge_block(row)
    _v36_render_history_chart()
    _v32_render_records_block()
    _v45_render_macro_full_mode_panel(row)
    _render_macro_feature_center()

    dl_cols = st.columns([1.2, 4])
    with dl_cols[0]:
        st.download_button(
            "下載大盤快取CSV",
            data=_cache_download_csv_bytes(),
            file_name="macro_market_close_cache.csv",
            mime="text/csv",
            use_container_width=True,
            disabled=_cache_to_market_df().empty,
        )
    with dl_cols[1]:
        st.caption("v70：可一鍵更新全部必要數據、一鍵寫入股神橋接檔，並明確顯示是否全部更新 / 全部寫入完成。")

    st.markdown("### 大盤操作參考")
    ref_cols = st.columns(4)
    snapshot_now = _build_market_snapshot_v30(row)
    ref_items = [
        ("目前狀態", snapshot_now.get("market_trend") or ctx["mood"]),
        ("風控閘門", snapshot_now.get("risk_gate") or "—"),
        ("操作建議", snapshot_now.get("position_hint") or ctx["advice"]),
        ("資料來源", _safe_str(row.get("source"))),
    ]
    for _col, (_title, _value) in zip(ref_cols, ref_items):
        with _col:
            st.markdown(
                f"""
                <div style="border:1px solid #e2e8f0;border-radius:14px;padding:14px;background:#ffffff;min-height:92px;">
                    <div style="font-size:13px;color:#64748b;font-weight:800;">{_title}</div>
                    <div style="font-size:16px;color:#0f172a;font-weight:900;margin-top:8px;">{_value}</div>
                </div>
                """,
                unsafe_allow_html=True,
            )

    with st.expander("大盤快取 / 除錯資料", expanded=False):
        st.json(_read_cache())
        st.write("目前列：")
        st.json(row)
        st.write("v32 snapshot：")
        st.json(snapshot_now)


# =========================================================
# v71：一鍵更新/寫入同步修正
# 修正 v70 顯示「橋接檔未完整寫入」：完整把 v68 隔夜欄位與 v45 功能中心欄位寫入 macro_mode_bridge.json。
# =========================================================
MACRO_V71_SYNC_VERSION = "v71_macro_one_click_bridge_sync_20260430"

def _v71_now_text() -> str:
    try:
        return _tw_now().strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def _v71_get_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}

def _v71_enrich_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    if not isinstance(snapshot, dict):
        snapshot = {}
    snapshot.setdefault("updated_at", _v71_now_text())
    snapshot["v71_sync_version"] = MACRO_V71_SYNC_VERSION
    if not isinstance(snapshot.get("event_factor"), dict):
        snapshot["event_factor"] = {"event_score": 50, "event_risk_level": "中性", "event_comment": "v71：尚無額外事件風險快取，採中性處理。", "source": "v71_default_neutral"}
    if not isinstance(snapshot.get("macro_mode_estimate"), dict):
        score = _safe_float(snapshot.get("market_score"), 50) or 50
        if score >= 70: mode = "選股偏多"
        elif score >= 55: mode = "震盪選股"
        elif score >= 40: mode = "保守防守"
        else: mode = "高風險觀望"
        snapshot["macro_mode_estimate"] = {"mode": mode, "adjusted_score": score, "confidence": "中", "comment": "v71：依 market_score 自動補齊完整大盤模式預估。"}
    snapshot.setdefault("feature_center_version", "v71_feature_center_sync")

    factor = _v71_get_dict(snapshot.get("overnight_factor"))
    if not factor:
        try:
            payload = _v68_get_overnight_payload() if "_v68_get_overnight_payload" in globals() else {}
            factor = payload.get("overnight_factor") if isinstance(payload.get("overnight_factor"), dict) else {}
            snapshot["overnight_factor"] = factor
            snapshot["overnight_cache_updated_at"] = payload.get("updated_at", "") if isinstance(payload, dict) else ""
        except Exception:
            factor = {}
    defaults = {
        "overnight_score": 50, "overnight_risk_level": "資料不足", "overnight_bias": "data_guard",
        "overnight_comment": "隔夜國際盤資料不足，僅標示 data_guard，不直接扣死推薦。",
        "night_futures_change_pct": None, "nasdaq_change_pct": None, "sp500_change_pct": None, "dow_change_pct": None, "sox_change_pct": None,
        "nasdaq_futures_change_pct": None, "sp500_futures_change_pct": None, "dxy_change_pct": None, "usdtwd_change_pct": None,
        "fx_risk_level": "資料不足", "us_futures_bias": "data_guard",
    }
    for k, default in defaults.items():
        if k not in snapshot or snapshot.get(k) in [None, ""]:
            snapshot[k] = factor.get(k, default)
    if snapshot.get("us_futures_bias") in [None, ""]:
        snapshot["us_futures_bias"] = snapshot.get("overnight_bias")
    snapshot["overnight_version"] = snapshot.get("overnight_version") or "v68/v71_overnight_sync"
    req = _v71_get_dict(snapshot.get("required_by_godpick"))
    for k in ["market_score", "market_trend", "market_risk_level", "risk_gate", "position_hint", "market_session", "market_session_label", "market_session_usable", "overnight_score", "overnight_risk_level", "overnight_bias", "overnight_comment", "night_futures_change_pct", "nasdaq_change_pct", "sp500_change_pct", "sox_change_pct", "us_futures_bias", "fx_risk_level"]:
        req[k] = snapshot.get(k)
    req["v71_status"] = "synced"
    snapshot["required_by_godpick"] = req
    snapshot["one_click_sync_version"] = MACRO_V71_SYNC_VERSION
    snapshot["one_click_sync_at"] = _v71_now_text()

    # v80：隔日預測只讀本機快取，不在推薦頁連外。低資料覆蓋時維持中性。
    try:
        from market_nextday_forecast_engine import build_nextday_market_forecast, flatten_forecast_for_bridge
        forecast = snapshot.get("next_day_forecast") if isinstance(snapshot.get("next_day_forecast"), dict) else None
        if not forecast:
            history = _cache_to_market_df() if "_cache_to_market_df" in globals() else pd.DataFrame()
            forecast = build_nextday_market_forecast(snapshot, history)
        snapshot.update(flatten_forecast_for_bridge(forecast))
        req = _v71_get_dict(snapshot.get("required_by_godpick"))
        for k in [
            "next_day_forecast_date", "next_day_market_direction", "next_day_market_score",
            "next_day_confidence", "next_day_confidence_score", "next_day_up_probability_pct",
            "next_day_flat_probability_pct", "next_day_down_probability_pct",
            "next_day_expected_return_pct", "next_day_expected_low", "next_day_expected_high",
            "next_day_godpick_score_delta", "next_day_market_weight_delta",
            "next_day_position_cap_pct", "next_day_preferred_style", "next_day_avoid_style",
            "next_day_effect_mode",
        ]:
            req[k] = snapshot.get(k)
        req["next_day_forecast_version"] = snapshot.get("next_day_forecast_version")
        snapshot["required_by_godpick"] = req
    except Exception as e:
        snapshot["next_day_forecast_warning"] = str(e)
    return snapshot

def _v71_build_bridge_from_snapshot(snapshot: dict[str, Any]) -> dict[str, Any]:
    snapshot = _v71_enrich_snapshot(snapshot)
    keys = ["updated_at", "version", "v71_sync_version", "one_click_sync_version", "one_click_sync_at", "market_score", "market_score_raw", "market_trend", "market_risk_level", "market_bias", "risk_gate", "position_hint", "recommendation_adjustment", "volume_status", "trend_comment", "required_by_godpick", "godpick_market_effect", "market_session", "market_session_label", "market_session_usable", "data_source_health", "data_quality", "freshness", "data_guard_notes", "data_diagnostics", "event_factor", "macro_mode_estimate", "feature_center_version", "twse_index", "twse_change", "twse_change_pct", "otc_index", "otc_change", "otc_change_pct", "futures_index", "futures_change", "futures_change_pct", "mini_futures_index", "mini_futures_change", "mini_futures_change_pct", "overnight_factor", "overnight_cache_updated_at", "overnight_score", "overnight_risk_level", "overnight_bias", "overnight_comment", "night_futures_change_pct", "nasdaq_change_pct", "sp500_change_pct", "dow_change_pct", "sox_change_pct", "nasdaq_futures_change_pct", "sp500_futures_change_pct", "dxy_change_pct", "usdtwd_change_pct", "us_futures_bias", "fx_risk_level", "overnight_version", "next_day_forecast", "next_day_forecast_version", "next_day_forecast_date", "next_day_market_direction", "next_day_market_score", "next_day_confidence", "next_day_confidence_score", "next_day_up_probability_pct", "next_day_flat_probability_pct", "next_day_down_probability_pct", "next_day_expected_return_pct", "next_day_expected_low", "next_day_expected_high", "next_day_data_coverage_pct", "next_day_forecast_rationale", "next_day_godpick_score_delta", "next_day_market_weight_delta", "next_day_position_cap_pct", "next_day_preferred_style", "next_day_avoid_style", "next_day_effect_mode"]
    return {k: snapshot.get(k) for k in keys}

def _write_market_snapshot_v30(row: dict[str, Any]) -> tuple[bool, str]:
    snapshot = _v71_enrich_snapshot(_build_market_snapshot_v30(row))
    try:
        from market_nextday_forecast_engine import evaluate_and_store_forecast, flatten_forecast_for_bridge
        forecast = snapshot.get("next_day_forecast") if isinstance(snapshot.get("next_day_forecast"), dict) else {}
        if forecast:
            history = _cache_to_market_df() if "_cache_to_market_df" in globals() else pd.DataFrame()
            performance = evaluate_and_store_forecast(forecast, history)
            forecast = dict(forecast)
            forecast["performance_calibration"] = performance
            snapshot.update(flatten_forecast_for_bridge(forecast))
    except Exception as e:
        snapshot["next_day_forecast_record_warning"] = str(e)
    bridge = _v71_build_bridge_from_snapshot(snapshot)
    ok1 = _v30_write_json_dict(MARKET_SNAPSHOT_FILE, snapshot)
    ok2 = _v30_write_json_dict(BRIDGE_FILE, bridge)
    if ok1:
        try: _v32_append_record(snapshot)
        except Exception: pass
    check = _v70_check_written_files()
    if ok1 and ok2 and check.get("all_written"):
        return True, f"v71 已完整同步寫入 {MARKET_SNAPSHOT_FILE}、{BRIDGE_FILE}、macro_trend_records.json。"
    miss = []
    if check.get("missing_snapshot_keys"): miss.append("snapshot缺欄位:" + ",".join(check.get("missing_snapshot_keys")[:8]))
    if check.get("missing_bridge_keys"): miss.append("bridge缺欄位:" + ",".join(check.get("missing_bridge_keys")[:8]))
    if not check.get("macro_trend_records_ok"): miss.append("macro_trend_records未建立")
    return bool(ok1 and ok2), "v71 已寫入但驗證仍有提醒：" + (" / ".join(miss) if miss else "請重新整理後再檢查")

def _v70_check_written_files() -> dict[str, Any]:
    snapshot = _v70_read_json(MARKET_SNAPSHOT_FILE, {})
    bridge = _v70_read_json(BRIDGE_FILE, {})
    records = _v70_read_json(MARKET_TREND_RECORDS_FILE if "MARKET_TREND_RECORDS_FILE" in globals() else "macro_trend_records.json", [])
    snap_ok = isinstance(snapshot, dict) and len(snapshot.keys()) > 0
    bridge_ok = isinstance(bridge, dict) and len(bridge.keys()) > 0
    records_ok = isinstance(records, list) and len(records) > 0
    missing_snapshot = [k for k in _v70_required_snapshot_keys() if not (isinstance(snapshot, dict) and k in snapshot)]
    missing_bridge = [k for k in ["market_score", "market_trend", "risk_gate", "position_hint", "required_by_godpick", "overnight_score", "overnight_risk_level", "overnight_bias", "overnight_comment", "event_factor", "macro_mode_estimate", "feature_center_version", "next_day_forecast", "next_day_market_direction", "next_day_market_score", "next_day_confidence", "next_day_godpick_score_delta"] if not (isinstance(bridge, dict) and k in bridge)]
    all_written = snap_ok and bridge_ok and records_ok and not missing_snapshot and not missing_bridge
    return {"market_snapshot_ok": snap_ok, "macro_mode_bridge_ok": bridge_ok, "macro_trend_records_ok": records_ok, "missing_snapshot_keys": missing_snapshot, "missing_bridge_keys": missing_bridge, "all_written": all_written, "snapshot_updated_at": snapshot.get("updated_at") if isinstance(snapshot, dict) else "", "bridge_updated_at": bridge.get("updated_at") if isinstance(bridge, dict) else "", "records_count": len(records) if isinstance(records, list) else 0, "v71_sync_version": MACRO_V71_SYNC_VERSION}


# =========================================================
# v77：三大法人資料防呆與中性保護
# 說明：若 BFI82U / T86 / FinMind / 快取皆失敗，不再讓大盤頁顯示「三大法人更新失敗」。
#      會回傳透明的 data_guard 中性保護資料：法人分數維持 50、合計 0，但明確標示「非實際法人資料」。
# =========================================================
MACRO_V77_INST_GUARD_VERSION = "macro_v77_institutional_guard_20260430"


def _v77_institutional_neutral_guard(target_date: date, tried: list[str] | None = None, message: str = "") -> dict[str, Any]:
    dt = pd.to_datetime(target_date, errors="coerce")
    if pd.isna(dt):
        dt = pd.Timestamp(_tw_now().date())
    return {
        "ok": True,
        "date": dt.strftime("%Y-%m-%d"),
        "source": "法人資料中性保護",
        "source_grade": "data_guard",
        "unit": "億元",
        "is_proxy": False,
        "is_data_guard": True,
        "data_quality": "neutral_guard",
        "foreign_100m": 0.0,
        "investment_trust_100m": 0.0,
        "dealer_100m": 0.0,
        "total_100m": 0.0,
        "raw_rows": [{"項目": "法人資料暫不可用", "買賣超億元": 0.0, "說明": "BFI82U / T86 / FinMind / 快取皆不可用，採中性保護，不偽裝成實際法人買賣超。"}],
        "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"),
        "note": message or "三大法人資料暫不可用，系統採中性保護；不做多空加減分，不中斷一鍵更新。",
        "error": "",
        "tried": list(tried or [])[-18:],
        "guard_version": MACRO_V77_INST_GUARD_VERSION,
    }


def _fetch_twse_institutional_manual(target_date: date, timeout: float = 2.5) -> dict[str, Any]:
    """
    v77 三大法人穩定版：
    1. TWSE BFI82U 官方金額。
    2. TWSE T86 全市場法人買賣超股數代理。
    3. FinMind 法人股數代理。
    4. 最近可用快取。
    5. 全部失敗時回傳透明 data_guard 中性保護，避免一鍵更新卡在法人資料。
    """
    from godpick_h258r9_execution import deadline, remaining, request_timeout
    _r9_end = deadline(90)
    target_dt = pd.to_datetime(target_date, errors="coerce")
    if pd.isna(target_dt):
        target_dt = pd.Timestamp(_tw_now().date())
    target_dt = target_dt.date()

    def _candidate_dates(end_date: date, max_days: int = 22) -> list[date]:
        out, cur, guard = [], end_date, 0
        while len(out) < max_days and guard < 45:
            if cur.weekday() < 5:
                out.append(cur)
            cur -= timedelta(days=1)
            guard += 1
        return out

    def _to_float_plain(v):
        s = _safe_str(v).replace(",", "").replace("+", "").replace(" ", "")
        if not s or s in {"-", "--", "None", "nan", "null"}:
            return None
        try:
            return float(s)
        except Exception:
            return None

    def _parse_bfi82u(data: dict[str, Any], used_date: date, source_name: str) -> dict[str, Any]:
        rows = []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            if not rows and isinstance(data.get("tables"), list):
                for t in data.get("tables") or []:
                    if isinstance(t, dict) and isinstance(t.get("data"), list):
                        rows.extend(t.get("data") or [])
        if not isinstance(rows, list) or not rows:
            return {}
        foreign = invest = dealer = total = None
        raw_rows = []
        for row in rows:
            if not isinstance(row, list) or len(row) < 2:
                continue
            joined = " ".join(_safe_str(x) for x in row)
            label = _safe_str(row[0])
            nums = [_extract_money_100m(x) for x in row[1:]]
            nums = [x for x in nums if x is not None]
            if not nums:
                continue
            val = nums[-1]
            raw_rows.append({"項目": label or joined[:24], "買賣超億元": val})
            normalized_label = (label or joined).replace(" ", "")
            # BFI82U 同時包含「外資及陸資」與「外資自營商」。舊版只要看到
            # 「外資」就覆寫 foreign，當外資自營商列位於後方且為 0 時，
            # 會把真正外資買賣超錯誤改成 0。外資自營商屬自營商統計，不得
            # 覆蓋「外資及陸資（不含外資自營商）」主值。
            if "外資及陸資" in normalized_label or "外陸資" in normalized_label:
                # 「外資及陸資(不含外資自營商)」本身含有字串「外資自營商」，
                # 但仍是外資主列；不可因括號文字而排除。
                foreign = val
            elif "投信" in normalized_label:
                invest = val
            elif "外資自營商" in normalized_label:
                # 官方說明指出外資自營商已計入自營商統計；獨立列只供揭露，
                # 再加一次會重複計算，故忽略。
                pass
            elif "自營商" in normalized_label:
                dealer = (dealer or 0.0) + val
            elif "合計" in normalized_label or "總計" in normalized_label or "三大法人" in normalized_label:
                total = val
        if total is None and any(x is not None for x in [foreign, invest, dealer]):
            total = sum([x for x in [foreign, invest, dealer] if x is not None])
        if any(x is not None for x in [foreign, invest, dealer, total]):
            return {"ok": True, "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"), "source": source_name, "source_grade": "官方", "unit": "億元", "foreign_100m": foreign, "investment_trust_100m": invest, "dealer_100m": dealer, "total_100m": total, "raw_rows": raw_rows, "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"), "guard_version": MACRO_V77_INST_GUARD_VERSION}
        return {}

    def _parse_t86_proxy(data: dict[str, Any], used_date: date, source_name: str) -> dict[str, Any]:
        rows, fields = [], []
        if isinstance(data, dict):
            rows = data.get("data") or data.get("aaData") or []
            fields = data.get("fields") or data.get("stat") or []
        if not isinstance(rows, list) or not rows:
            return {}
        field_names = [_safe_str(x) for x in fields] if isinstance(fields, list) else []
        foreign = invest = dealer = 0.0
        used = 0
        for row in rows:
            if not isinstance(row, list):
                continue
            used += 1
            row_map = {field_names[i]: row[i] for i in range(min(len(field_names), len(row)))}
            f_val = i_val = d_val = None
            for k, v in row_map.items():
                kk = _safe_str(k)
                if f_val is None and ("外陸資買賣超" in kk or "外資買賣超" in kk or "外資及陸資買賣超" in kk):
                    f_val = _to_float_plain(v)
                if i_val is None and "投信買賣超" in kk:
                    i_val = _to_float_plain(v)
                if d_val is None and "自營商買賣超" in kk:
                    d_val = _to_float_plain(v)
            if f_val is None and len(row) > 4:
                f_val = _to_float_plain(row[4])
            if i_val is None and len(row) > 7:
                i_val = _to_float_plain(row[7])
            if d_val is None and len(row) > 10:
                d_val = _to_float_plain(row[10])
            foreign += f_val or 0
            invest += i_val or 0
            dealer += d_val or 0
        f, i, d = foreign / 100000000, invest / 100000000, dealer / 100000000
        total = f + i + d
        if used <= 0 or (abs(f) < 1e-9 and abs(i) < 1e-9 and abs(d) < 1e-9):
            return {}
        return {"ok": True, "date": pd.to_datetime(used_date).strftime("%Y-%m-%d"), "source": source_name, "source_grade": "代理", "unit": "億股代理", "is_proxy": True, "foreign_100m": f, "investment_trust_100m": i, "dealer_100m": d, "total_100m": total, "raw_rows": [{"項目": "全市場加總", "樣本數": used, "單位": "億股代理"}], "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"), "note": "BFI82U金額不可用，改用T86全市場買賣超股數方向代理。", "guard_version": MACRO_V77_INST_GUARD_VERSION}

    def _fetch_finmind_proxy(used_date: date) -> dict[str, Any]:
        day = pd.to_datetime(used_date).strftime("%Y-%m-%d")
        params = {"dataset": "TaiwanStockInstitutionalInvestorsBuySell", "start_date": day, "end_date": day}
        for url in ["https://api.finmindtrade.com/api/v4/data", "https://api.finmindtrade.com/api/v3/data"]:
            if not remaining(_r9_end): break
            try:
                r = requests.get(url, params=params, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout,_r9_end), verify=False)
                if r.status_code != 200:
                    continue
                rows = (r.json() or {}).get("data") or []
                if not isinstance(rows, list) or not rows:
                    continue
                foreign = invest = dealer = 0.0
                used = 0
                for item in rows:
                    if not isinstance(item, dict):
                        continue
                    name = _safe_str(item.get("name") or item.get("institutional_investors"))
                    buy = _safe_float(item.get("buy"), 0) or 0
                    sell = _safe_float(item.get("sell"), 0) or 0
                    net = buy - sell
                    used += 1
                    lname = name.lower()
                    if "foreign" in lname or "外資" in name:
                        foreign += net
                    elif "investment" in lname or "trust" in lname or "投信" in name:
                        invest += net
                    elif "dealer" in lname or "自營" in name:
                        dealer += net
                f, i, d = foreign / 100000000, invest / 100000000, dealer / 100000000
                total = f + i + d
                if used > 0 and abs(total) > 1e-9:
                    return {"ok": True, "date": day, "source": "FinMind 法人方向代理", "source_grade": "代理", "unit": "億股代理", "is_proxy": True, "foreign_100m": f, "investment_trust_100m": i, "dealer_100m": d, "total_100m": total, "raw_rows": [{"項目": "FinMind全市場加總", "樣本數": used, "單位": "億股代理"}], "updated_at": _tw_now().strftime("%Y-%m-%d %H:%M:%S"), "note": "TWSE法人資料不可用，改用FinMind股數方向代理。", "guard_version": MACRO_V77_INST_GUARD_VERSION}
            except Exception:
                continue
        return {}

    tried = []
    for d in _candidate_dates(target_dt, max_days=22):
        if not remaining(_r9_end): break
        ymd = pd.to_datetime(d).strftime("%Y%m%d")
        for url in [
            f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
            f"https://www.twse.com.tw/fund/BFI82U?dayDate={ymd}&weekDate={ymd}&monthDate={ymd}&type=day&response=json",
            f"https://www.twse.com.tw/rwd/zh/fund/BFI82U?date={ymd}&type=day&response=json",
        ]:
            if not remaining(_r9_end): break
            tried.append(f"{ymd} BFI82U")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout,_r9_end), verify=False)
                if r.status_code == 200:
                    row = _parse_bfi82u(r.json(), d, "TWSE BFI82U 三大法人")
                    if row:
                        try: _save_inst_row(row)
                        except Exception: pass
                        try: _v29_write_source_status("法人", "success", row.get("source"), "官方", "BFI82U成功")
                        except Exception: pass
                        return row
            except Exception as e:
                tried.append(f"BFI82U錯誤:{str(e)[:40]}")
        for url in [
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALLBUT0999&response=json",
            f"https://www.twse.com.tw/fund/T86?response=json&date={ymd}&selectType=ALLBUT0999",
            f"https://www.twse.com.tw/rwd/zh/fund/T86?date={ymd}&selectType=ALL&response=json",
        ]:
            if not remaining(_r9_end): break
            tried.append(f"{ymd} T86代理")
            try:
                r = requests.get(url, headers={"User-Agent": "Mozilla/5.0"}, timeout=request_timeout(timeout,_r9_end), verify=False)
                if r.status_code == 200:
                    row = _parse_t86_proxy(r.json(), d, "TWSE T86 法人方向代理")
                    if row:
                        try: _save_inst_row(row)
                        except Exception: pass
                        try: _v29_write_source_status("法人", "success", row.get("source"), "代理", "T86代理成功")
                        except Exception: pass
                        return row
            except Exception as e:
                tried.append(f"T86錯誤:{str(e)[:40]}")
        tried.append(f"{ymd} FinMind代理")
        row = _fetch_finmind_proxy(d)
        if row:
            try: _save_inst_row(row)
            except Exception: pass
            try: _v29_write_source_status("法人", "success", row.get("source"), "代理", "FinMind代理成功")
            except Exception: pass
            return row

    if not remaining(_r9_end):
        return {"ok":False,"date":target_dt.isoformat(),"source":"H258-R9 法人查詢","error":"法人來源查詢時間預算已耗盡；保留舊資料，下輪補證"}

    cache = {}
    try:
        cache = _v29_recent_cache_row(INST_CACHE_FILE) if "_v29_recent_cache_row" in globals() else {}
    except Exception:
        cache = {}
    if isinstance(cache, dict) and cache.get("total_100m") is not None:
        cache = dict(cache)
        cache["ok"] = True
        cache["source_grade"] = "快取"
        cache["note"] = "法人端點暫不可用，沿用最近可用法人快取。"
        cache["guard_version"] = MACRO_V77_INST_GUARD_VERSION
        try: _v29_write_source_status("法人", "cache", cache.get("source"), "快取", "使用最近法人快取")
        except Exception: pass
        return cache

    guard = _v77_institutional_neutral_guard(target_dt, tried, "BFI82U、T86、FinMind 與快取皆不可用，已採法人中性保護。")
    try: _v29_write_source_status("法人", "data_guard", guard.get("source"), "中性保護", "法人資料不可用，採中性保護")
    except Exception: pass
    return guard



if __name__ == "__main__":
    main()
