
from __future__ import annotations
from godpick_market_calendar import is_session, previous_session, expected_session, is_announced_closed, has_announced_closure
from godpick_h258r8_credentials import setting as _r8_setting

import base64
import concurrent.futures
import datetime as dt
import hashlib
import html
import json
import re
from typing import Any, Callable

import pandas as pd
import requests
import streamlit as st

try:
    from utils import get_all_code_name_map
except Exception:
    def get_all_code_name_map(market: str = "") -> pd.DataFrame:  # type: ignore
        return pd.DataFrame()


# =========================================================
# Core helpers
# =========================================================

def _safe_str(v: Any) -> str:
    if v is None:
        return ""
    try:
        if pd.isna(v):
            return ""
    except Exception:
        pass
    return str(v).strip()


def _normalize_code(v: Any) -> str:
    s = _safe_str(v)
    digits = "".join(ch for ch in s if ch.isdigit())
    if len(digits) == 4:
        return digits
    return ""


def _now_text() -> str:
    return dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _master_cols() -> list[str]:
    return [
        "code",
        "name",
        "market",
        "official_industry_raw",
        "official_industry_raw_col",
        "official_industry",
        "theme_category",
        "category",
        "source",
        "source_api",
        "source_rank",
        "待修原因",
    ]


def empty_master_df() -> pd.DataFrame:
    return pd.DataFrame(columns=_master_cols())


OFFICIAL_INDUSTRY_CODE_MAP = {
    "01": "水泥工業",
    "02": "食品工業",
    "03": "塑膠工業",
    "04": "紡織纖維",
    "05": "電機機械",
    "06": "電器電纜",
    "08": "玻璃陶瓷",
    "09": "造紙工業",
    "10": "鋼鐵工業",
    "11": "橡膠工業",
    "12": "汽車工業",
    "14": "建材營造",
    "15": "航運業",
    "16": "觀光餐旅",
    "17": "金融保險",
    "18": "貿易百貨",
    "19": "綜合",
    "20": "其他",
    "21": "化學工業",
    "22": "生技醫療",
    "23": "油電燃氣",
    "24": "半導體業",
    "25": "電腦及週邊設備業",
    "26": "光電業",
    "27": "通信網路業",
    "28": "電子零組件業",
    "29": "電子通路業",
    "30": "資訊服務業",
    "31": "其他電子業",
    "32": "文化創意業",
    "33": "農業科技業",
    "34": "綠能環保",
    "35": "數位雲端",
    "36": "運動休閒",
    "37": "居家生活",
}

YAHOO_CATEGORY_ALIAS = {
    "半導體": "半導體業",
    "電腦週邊": "電腦及週邊設備業",
    "電腦周邊": "電腦及週邊設備業",
    "光電": "光電業",
    "通訊網路": "通信網路業",
    "電子零組件": "電子零組件業",
    "電子通路": "電子通路業",
    "資訊服務": "資訊服務業",
    "其他電子": "其他電子業",
    "生技醫療": "生技醫療",
    "油電燃氣": "油電燃氣",
    "建材營造": "建材營造",
    "航運": "航運業",
    "觀光餐旅": "觀光餐旅",
    "綠能環保": "綠能環保",
    "數位雲端": "數位雲端",
    "運動休閒": "運動休閒",
    "居家生活": "居家生活",
    "水泥": "水泥工業",
    "食品": "食品工業",
    "塑膠": "塑膠工業",
    "紡織纖維": "紡織纖維",
    "電機機械": "電機機械",
    "電器電纜": "電器電纜",
    "玻璃陶瓷": "玻璃陶瓷",
    "造紙": "造紙工業",
    "鋼鐵": "鋼鐵工業",
    "橡膠": "橡膠工業",
    "汽車": "汽車工業",
    "貿易百貨": "貿易百貨",
    "化學": "化學工業",
}

STOCK_CATEGORY_NAME_WHITELIST = {
    "1101": {"official": "水泥工業", "theme": "水泥工業"},
    "1102": {"official": "水泥工業", "theme": "水泥工業"},
    "1103": {"official": "水泥工業", "theme": "水泥工業"},
    "1104": {"official": "水泥工業", "theme": "水泥工業"},
    "1108": {"official": "水泥工業", "theme": "水泥工業"},
    "1109": {"official": "水泥工業", "theme": "水泥工業"},
    "1216": {"official": "食品工業", "theme": "食品民生"},
    "1301": {"official": "塑膠工業", "theme": "塑化"},
    "1303": {"official": "塑膠工業", "theme": "塑化"},
    "1326": {"official": "塑膠工業", "theme": "塑化"},
    "1402": {"official": "紡織纖維", "theme": "紡織製鞋"},
    "1409": {"official": "紡織纖維", "theme": "紡織製鞋"},
    "1410": {"official": "紡織纖維", "theme": "紡織製鞋"},
    "1414": {"official": "紡織纖維", "theme": "紡織製鞋"},
    "1434": {"official": "紡織纖維", "theme": "紡織製鞋"},
    "1605": {"official": "電器電纜", "theme": "電器電纜"},
    "1707": {"official": "化學工業", "theme": "化學工業"},
    "1710": {"official": "化學工業", "theme": "化學工業"},
    "1711": {"official": "化學工業", "theme": "化學工業"},
    "1712": {"official": "化學工業", "theme": "化學工業"},
    "1722": {"official": "生技醫療", "theme": "生技醫療"},
    "1802": {"official": "電機機械", "theme": "電機機械"},
    "1907": {"official": "造紙工業", "theme": "造紙工業"},
    "2002": {"official": "鋼鐵工業", "theme": "鋼鐵"},
    "2101": {"official": "橡膠工業", "theme": "橡膠工業"},
    "2201": {"official": "汽車工業", "theme": "汽車"},
    "2204": {"official": "汽車工業", "theme": "汽車"},
    "2603": {"official": "航運業", "theme": "航運"},
    "2609": {"official": "航運業", "theme": "航運"},
    "2615": {"official": "航運業", "theme": "航運"},
    "2801": {"official": "金融保險", "theme": "金融保險"},
    "2809": {"official": "金融保險", "theme": "金融保險"},
    "2812": {"official": "金融保險", "theme": "金融保險"},
    "2834": {"official": "金融保險", "theme": "金融保險"},
    "2880": {"official": "金融保險", "theme": "金控"},
    "2881": {"official": "金融保險", "theme": "金控"},
    "2882": {"official": "金融保險", "theme": "金控"},
    "2883": {"official": "金融保險", "theme": "金控"},
    "2884": {"official": "金融保險", "theme": "金控"},
    "2885": {"official": "金融保險", "theme": "金控"},
    "2886": {"official": "金融保險", "theme": "金控"},
    "2887": {"official": "金融保險", "theme": "金控"},
    "2888": {"official": "金融保險", "theme": "金控"},
    "2889": {"official": "金融保險", "theme": "金控"},
    "2890": {"official": "金融保險", "theme": "金控"},
    "2891": {"official": "金融保險", "theme": "金控"},
    "2892": {"official": "金融保險", "theme": "第一金控"},
    "5871": {"official": "金融保險", "theme": "金控"},
    "6005": {"official": "貿易百貨", "theme": "貿易百貨"},
}

NAME_THEME_HINTS = [
    ("水泥", "水泥工業"),
    ("紡織", "紡織製鞋"),
    ("成衣", "紡織製鞋"),
    ("製鞋", "紡織製鞋"),
    ("百貨", "貿易百貨"),
    ("航運", "航運"),
    ("海運", "航運"),
    ("金控", "金控"),
    ("銀行", "銀行"),
    ("保險", "保險"),
    ("證券", "證券"),
]


def _canonical_category(v: Any) -> str:
    s = _safe_str(v)
    return YAHOO_CATEGORY_ALIAS.get(s, s)


def _official_industry_name(raw_value: Any) -> str:
    raw = _safe_str(raw_value)
    if not raw:
        return ""
    digits = "".join(ch for ch in raw if ch.isdigit())
    if len(digits) == 1:
        digits = digits.zfill(2)
    if digits and digits in OFFICIAL_INDUSTRY_CODE_MAP:
        return OFFICIAL_INDUSTRY_CODE_MAP[digits]
    raw = raw.replace("業別", "").strip()
    return YAHOO_CATEGORY_ALIAS.get(raw, raw)


def _infer_category_from_name(name: Any) -> str:
    name = _safe_str(name)
    if not name:
        return "其他"
    rules = [
        (["金控"], "金控"),
        (["銀行", "商銀", "票券"], "銀行"),
        (["產險", "人壽", "保險"], "保險"),
        (["證券", "投顧", "期貨"], "證券"),
        (["水泥"], "水泥工業"),
        (["塑膠"], "塑化"),
        (["紡織", "成衣", "製鞋"], "紡織製鞋"),
        (["汽車", "車電"], "汽車"),
        (["航運", "海運", "航空"], "航運"),
        (["百貨", "零售", "超商"], "貿易百貨"),
        (["半導體", "晶圓", "IC"], "半導體"),
        (["面板", "光電", "鏡頭"], "光電"),
        (["網通", "通訊"], "通信網路"),
        (["主機板", "筆電", "電腦"], "電腦及週邊設備"),
        (["PCB", "連接器", "被動元件"], "電子零組件"),
        (["資訊", "軟體", "雲端"], "資訊服務"),
    ]
    for kws, cat in rules:
        if any(k in name for k in kws):
            return cat
    return "其他"


def _infer_category_from_record(name: Any, raw_cat: Any) -> str:
    raw = _safe_str(raw_cat)
    if raw:
        raw2 = _canonical_category(raw)
        if raw2 and "其他" not in raw2:
            return raw2
    return _infer_category_from_name(name)


def _yahoo_industry_to_theme(industry: Any, name: Any) -> str:
    raw = _safe_str(industry)
    name = _safe_str(name)
    if not raw:
        return _infer_category_from_name(name)
    if "金融" in raw:
        if "金控" in name:
            return "金控"
        if "保險" in name or ("產險" in name) or ("人壽" in name):
            return "保險"
        if ("銀行" in name) or name.endswith("銀") or ("商銀" in name):
            return "銀行"
        if ("證" in name) or ("期" in name):
            return "證券"
        return "金融保險"
    return _infer_category_from_record(name, raw) or raw or "其他"


def _secondary_refine_theme(code: Any, name: Any, official: Any, current: Any) -> tuple[str, str, str]:
    code = _normalize_code(code)
    name = _safe_str(name)
    official = _official_industry_name(official)
    current = _safe_str(current)

    white = STOCK_CATEGORY_NAME_WHITELIST.get(code, {})
    if white:
        final_official = _safe_str(white.get("official")) or official
        final_theme = _safe_str(white.get("theme")) or current or _infer_category_from_name(name)
        if final_theme:
            return final_official or official, final_theme, "whitelist"

    if current and "其他" not in current:
        return official, current, ""

    if official:
        theme = _yahoo_industry_to_theme(official, name)
        if theme and "其他" not in theme:
            return official, theme, "official_refine"

    by_name = _infer_category_from_name(name)
    if by_name and "其他" not in by_name:
        return official, by_name, "name_rule"

    for kw, theme in NAME_THEME_HINTS:
        if kw in name:
            return official, theme, "name_hint"

    return official, current or "其他", ""


def _normalize_master_df(df: pd.DataFrame) -> pd.DataFrame:
    cols = _master_cols()
    if df is None or df.empty:
        return empty_master_df()
    x = df.copy()
    for c in cols:
        if c not in x.columns:
            x[c] = ""
    x["code"] = x["code"].map(_normalize_code)
    x["name"] = x["name"].map(_safe_str)
    x["market"] = x["market"].map(_safe_str)
    x["official_industry_raw"] = x["official_industry_raw"].map(_safe_str)
    x["official_industry_raw_col"] = x["official_industry_raw_col"].map(_safe_str)
    x["official_industry"] = x["official_industry"].map(_official_industry_name)
    x["theme_category"] = x.apply(lambda r: _yahoo_industry_to_theme(r.get("official_industry"), r.get("name")), axis=1)
    x["category"] = x["theme_category"]
    x["source"] = x["source"].map(_safe_str)
    x["source_api"] = x["source_api"].map(_safe_str)
    x["source_rank"] = pd.to_numeric(x["source_rank"], errors="coerce").fillna(999).astype(int)
    x["待修原因"] = x["待修原因"].map(_safe_str)
    x = x[x["code"].astype(str).str.fullmatch(r"\d{4}")].copy()
    x = x.drop_duplicates(subset=["code"], keep="first").reset_index(drop=True)

    for idx in x.index:
        final_official, final_theme, _ = _secondary_refine_theme(
            x.at[idx, "code"], x.at[idx, "name"], x.at[idx, "official_industry"], x.at[idx, "theme_category"]
        )
        if final_official and not _safe_str(x.at[idx, "official_industry"]):
            x.at[idx, "official_industry"] = final_official
        if final_theme:
            x.at[idx, "theme_category"] = final_theme
            x.at[idx, "category"] = final_theme
        if _safe_str(x.at[idx, "official_industry"]) or (_safe_str(x.at[idx, "category"]) and "其他" not in _safe_str(x.at[idx, "category"])):
            x.at[idx, "待修原因"] = ""
        else:
            x.at[idx, "待修原因"] = _safe_str(x.at[idx, "待修原因"]) or "Yahoo / 官方產業待補"
    return x[cols].copy()


# =========================================================
# HTTP / GitHub
# =========================================================

def _http_get_text(url: str, timeout: int = 30, verify: bool | None = None, headers: dict[str, str] | None = None) -> str:
    headers = headers or {"User-Agent": "Mozilla/5.0"}
    kwargs = {"timeout": timeout, "headers": headers}
    if verify is not None:
        kwargs["verify"] = verify
    try:
        resp = requests.get(url, **kwargs)
        resp.raise_for_status()
        resp.encoding = resp.encoding or "utf-8"
        return resp.text
    except Exception:
        if verify is not False:
            try:
                requests.packages.urllib3.disable_warnings()  # type: ignore[attr-defined]
            except Exception:
                pass
            resp = requests.get(url, timeout=timeout, headers=headers, verify=False)
            resp.raise_for_status()
            resp.encoding = resp.encoding or "utf-8"
            return resp.text
        raise


def _stock_master_config() -> dict[str, str]:
    return {
        "token": _safe_str(_r8_setting("GITHUB_TOKEN", "", st=st)),
        "owner": _safe_str(_r8_setting("GITHUB_REPO_OWNER", "cheng07021028", st=st)),
        "repo": _safe_str(_r8_setting("GITHUB_REPO_NAME", "stock-app", st=st)),
        "branch": "runtime-data",
        "master_path": _safe_str(_r8_setting("STOCK_MASTER_GITHUB_PATH", "stock_master_cache.json", st=st)) or "stock_master_cache.json",
        "override_path": _safe_str(_r8_setting("STOCK_CATEGORY_OVERRIDE_GITHUB_PATH", "stock_category_overrides.json", st=st)) or "stock_category_overrides.json",
    }


def _github_headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
    }


def _github_contents_url(owner: str, repo: str, path: str) -> str:
    return f"https://api.github.com/repos/{owner}/{repo}/contents/{path}"


def _read_json_from_github(path: str) -> tuple[Any, str]:
    """
    優先讀 GitHub；若 GitHub token 未設定或讀取失敗，回退讀本機檔案。
    這可避免 Streamlit Cloud / 本機環境因 secrets 或 API 暫時失敗而整個主檔變空。
    """
    cfg = _stock_master_config()
    token = cfg["token"]

    def _read_local_json(local_path: str) -> tuple[Any, str]:
        candidates = [
            local_path,
            local_path.replace("/", "_"),
            "stock_master_cache.json" if "stock_master" in local_path else local_path,
            "stock_category_overrides.json" if "override" in local_path else local_path,
            f"data/{local_path}",
        ]
        seen = set()
        for p in candidates:
            if not p or p in seen:
                continue
            seen.add(p)
            try:
                from pathlib import Path
                fp = Path(p)
                if fp.exists():
                    return json.loads(fp.read_text(encoding="utf-8-sig")), f"local:{p}"
            except Exception as e:
                last_err = str(e)
        return None, "本機快取不存在"

    if not token:
        return _read_local_json(path)

    try:
        resp = requests.get(
            _github_contents_url(cfg["owner"], cfg["repo"], path),
            headers=_github_headers(token),
            params={"ref": cfg["branch"]},
            timeout=20,
        )
        if resp.status_code == 404:
            local_payload, local_msg = _read_local_json(path)
            return local_payload, local_msg if local_payload is not None else ""
        if resp.status_code != 200:
            local_payload, local_msg = _read_local_json(path)
            if local_payload is not None:
                return local_payload, f"GitHub 讀取失敗，已改用 {local_msg}"
            return None, f"讀取 GitHub JSON 失敗：{resp.status_code} / {resp.text[:300]}"
        data = resp.json()
        content = data.get("content", "")
        if not content:
            local_payload, local_msg = _read_local_json(path)
            return local_payload, local_msg if local_payload is not None else ""
        decoded = base64.b64decode(content).decode("utf-8")
        return json.loads(decoded), "github"
    except Exception as e:
        local_payload, local_msg = _read_local_json(path)
        if local_payload is not None:
            return local_payload, f"GitHub 例外，已改用 {local_msg}：{e}"
        return None, f"讀取 GitHub JSON 例外：{e}"



def _write_json_to_local(path: str, payload: Any) -> tuple[bool, str]:
    """GitHub 不可用時寫回本機，避免主檔或設定更新後完全沒有保存。"""
    try:
        from pathlib import Path
        candidates = [Path(path)]
        if "/" in path:
            candidates.append(Path(path.replace("/", "_")))
        fp = candidates[0]
        fp.parent.mkdir(parents=True, exist_ok=True) if fp.parent and str(fp.parent) != "." else None
        fp.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
        return True, f"已回寫本機：{fp.as_posix()}"
    except Exception as e:
        return False, f"本機寫入失敗：{e}"


def _write_json_to_github(path: str, payload: Any, message: str) -> tuple[bool, str]:
    cfg = _stock_master_config()
    token = cfg["token"]
    if not token:
        return _write_json_to_local(path, payload)

    url = _github_contents_url(cfg["owner"], cfg["repo"], path)
    headers = _github_headers(token)
    sha = ""
    try:
        cur = requests.get(url, headers=headers, params={"ref": cfg["branch"]}, timeout=20)
        if cur.status_code == 200:
            sha = _safe_str(cur.json().get("sha"))
        elif cur.status_code not in (200, 404):
            ok, local_msg = _write_json_to_local(path, payload)
            return ok, f"讀取 GitHub 檔案失敗：{cur.status_code}；{local_msg}"
        body = {
            "message": message,
            "content": base64.b64encode(json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")).decode("utf-8"),
            "branch": cfg["branch"],
        }
        if sha:
            body["sha"] = sha
        resp = requests.put(url, headers=headers, json=body, timeout=30)
        if resp.status_code not in (200, 201):
            ok, local_msg = _write_json_to_local(path, payload)
            return ok, f"寫入 GitHub 失敗：{resp.status_code}；{local_msg}"
        return True, f"已回寫 GitHub：{path}"
    except Exception as e:
        ok, local_msg = _write_json_to_local(path, payload)
        return ok, f"寫入 GitHub 例外：{e}；{local_msg}"


# =========================================================
# Base master sources
# =========================================================

def _split_code_name(text: str) -> tuple[str, str]:
    text = _safe_str(text)
    m = re.match(r"^(\d{4})\s+(.+)$", text)
    if m:
        return m.group(1), _safe_str(m.group(2))
    code = _normalize_code(text)
    return code, _safe_str(text.replace(code, "", 1))


def _extract_text_lines_from_html(html_text: str) -> list[str]:
    text = re.sub(r"(?is)<script.*?>.*?</script>", " ", html_text)
    text = re.sub(r"(?is)<style.*?>.*?</style>", " ", text)
    text = re.sub(r"(?s)<[^>]+>", "\n", text)
    text = html.unescape(text)
    lines = []
    for line in text.splitlines():
        line = re.sub(r"\s+", " ", line).strip()
        if line:
            lines.append(line)
    return lines


def _pick_after(lines: list[str], labels: list[str]) -> str:
    for i, line in enumerate(lines[:-1]):
        if line in labels:
            return _safe_str(lines[i + 1])
    return ""


def _master_today():
    from zoneinfo import ZoneInfo
    return dt.datetime.now(ZoneInfo("Asia/Taipei")).date()


def _master_evidence_day(as_of):
    """Expected exchange evidence date, distinct from corporate effective date.
    On weekends require the preceding Friday, not an arbitrary stale date.
    Do not infer a weekday holiday from a missing official response.
    """
    return previous_session(as_of)


def _master_roster_floor(as_of):
    """Company rosters are publications, not daily closing bars. For TIB
    continuity only, allow the preceding regular weekday or newer, within
    the existing three-calendar-day parser limit. No holiday inference.
    """
    previous = as_of - dt.timedelta(days=1)
    previous = previous_session(previous)
    # Only announced closures extend the ordinary three-day publication window.
    if has_announced_closure(previous, as_of):
        return previous
    return max(previous, as_of-dt.timedelta(days=3))


def _master_dated_company_proof(text, market, *, csv_source, as_of, purpose="identity"):
    """Accept reports from the current regular-session boundary through as_of.
    Reparse earlier reports at their own effective-date boundary.
    """
    frame, report, cols = _parse_tpex_roster(text, market, csv_source=csv_source, today=as_of)
    if purpose not in ("identity", "tib_continuity"):
        raise _RosterRejected("SCHEMA")
    floor = _master_roster_floor(as_of) if purpose == "tib_continuity" else _master_evidence_day(as_of)
    if not floor.isoformat() <= report <= as_of.isoformat():
        raise _RosterRejected("DATE_STALE")
    if report != as_of.isoformat():
        frame, report, cols = _parse_tpex_roster(text, market, csv_source=csv_source, today=dt.date.fromisoformat(report))
    frame.attrs["verified_report_day"] = report
    return frame, report, cols



def _twse_board(value):
    # The exchange's general and innovation boards are both TWSE listings.
    # Match explicit board labels, not arbitrary strings containing 上市.
    import unicodedata
    label = re.sub(r"\s+", "", unicodedata.normalize("NFKC", _safe_str(value)))
    return label in {"上市", "上市一般板", "上市(一般板)", "上市-一般板", "創新板", "臺灣創新板", "台灣創新板", "上市創新板", "上市(創新板)", "上市-創新板"}


def _tib_name(value):
    import unicodedata
    name=re.sub(r"\s+", "", unicodedata.normalize("NFKC", _safe_str(value)))
    # TWSE official short-name conventions: domestic -創 / foreign -KY創.
    return bool(re.search(r"-(?:[A-Za-z]{2,3})?創$", name))


def _fetch_twse_isin_base() -> tuple[pd.DataFrame, dict[str, Any]]:
    url = "https://isin.twse.com.tw/isin/C_public.jsp?strMode=2"
    diag = {"rows": 0, "official_hit": 0, "raw_cols": [], "source_api": "twse_isin_html", "error": ""}

    def _clean_cell(cell_html: str) -> str:
        txt = re.sub(r"<br\s*/?>", " ", cell_html, flags=re.I)
        txt = re.sub(r"<[^>]+>", "", txt)
        txt = html.unescape(txt)
        txt = txt.replace("\u3000", " ").replace("&nbsp;", " ")
        txt = re.sub(r"\s+", " ", txt).strip()
        return txt

    try:
        html_text = _master_read(url)
    except Exception as e:
        diag["error"] = _master_source_error(e)
        return empty_master_df(), diag

    rows = []
    today = _master_today()
    future = []
    seen = set(); seen_future = set(); innovation = 0
    tr_blocks = re.findall(r"<tr[^>]*>(.*?)</tr>", html_text, flags=re.I | re.S)
    diag["raw_cols"] = ["有價證券代號及名稱", "ISIN", "上市日", "市場別", "產業別", "CFI", "備註"]

    for tr in tr_blocks:
        cells_html = re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, flags=re.I | re.S)
        cells = [_clean_cell(x) for x in cells_html]
        if len(cells) < 5:
            continue

        # ISIN table has fixed identity columns; do not infer market from
        # arbitrary cell text or strip digits from non-stock identifiers.
        match = re.fullmatch(r"([0-9]{4})\s+(.+)", cells[0])
        if not match or len(cells) < 7 or not _twse_board(cells[3]):
            continue
        code, name = match.group(1), match.group(2)
        # ISIN publishes upcoming listings in advance. Membership becomes
        # effective on Date Listed, not the publication/fetch date.
        try:
            effective = _master_roster_day(cells[2])
            bucket = seen_future if effective > today else seen
            if code in bucket:
                raise _RosterRejected("DUPLICATE")
            bucket.add(code)
        except _RosterRejected as exc:
            diag["error"] = _master_source_error(exc)
            return empty_master_df(), diag
        if effective > today:
            future.append({"code": code, "effective_day": effective.isoformat(), "name": name, "industry": _safe_str(cells[4])})
            continue
        official_raw = _safe_str(cells[4])
        if "創新板" in cells[3] or _tib_name(name):
            innovation += 1

        official = _official_industry_name(official_raw)
        theme = _yahoo_industry_to_theme(official, name)

        rows.append({
            "code": code,
            "name": name or code,
            "market": "上市",
            "official_industry_raw": official_raw,
            "official_industry_raw_col": "產業別",
            "official_industry": official,
            "theme_category": theme,
            "category": theme,
            "source": "twse_isin_base",
            "source_api": "twse_isin_html",
            "source_rank": 3,
            "待修原因": "" if official else "Yahoo / 官方產業待補",
        })

    out = _normalize_master_df(pd.DataFrame(rows))
    diag["rows"] = len(out)
    diag["future_listings"] = future
    diag["innovation_rows"] = innovation
    diag["active_future_overlap"] = sorted(seen & seen_future)
    diag["as_of_day"] = today.isoformat()
    diag["official_hit"] = int(out["official_industry"].fillna("").astype(str).str.strip().ne("").sum()) if not out.empty else 0
    return out, diag


# H260-R6: official company rosters, never derive the universe from prices or a
# stale local cache. Explicit refreshes must not cache an empty provider result.
_MASTER_MIN = {"上市": 850, "上櫃": 700, "興櫃": 250}
_MASTER_TRANSIENT = frozenset({"HTTP_408", "HTTP_429", "HTTP_500", "HTTP_502", "HTTP_503", "HTTP_504", "TIMEOUT", "CONNECTION"})

class _RosterRejected(ValueError):
    pass


def _master_read(url):
    # No TLS bypass, no off-host redirects, no raw exception/payload in receipts.
    response = requests.get(url, timeout=(5, 20), headers={"User-Agent": "Mozilla/5.0", "Cache-Control": "no-cache"}, allow_redirects=False)
    if response.status_code != 200:
        raise _RosterRejected("HTTP_" + str(response.status_code))
    raw = response.content
    if not raw or len(raw) > 12_000_000:
        raise _RosterRejected("EMPTY_OR_OVERSIZE")
    for encoding in ("utf-8-sig", "cp950"):
        try:
            return raw.decode(encoding)
        except UnicodeDecodeError:
            pass
    raise _RosterRejected("ENCODING")


def _master_source_error(exc):
    if isinstance(exc, _RosterRejected):
        code = str(exc)
        if re.fullmatch(r"HTTP_[1-5][0-9]{2}|EMPTY_OR_OVERSIZE|ENCODING|SCHEMA|BAD_ROWS|DUPLICATE|DATE_MISSING|DATE_INVALID|DATE_STALE|DATE_FUTURE|MARKET_MISMATCH|LOW_COUNT|PARSE", code):
            return code
    if isinstance(exc, requests.exceptions.SSLError):
        return "TLS_ERROR"
    if isinstance(exc, requests.exceptions.Timeout):
        return "TIMEOUT"
    if isinstance(exc, requests.exceptions.ConnectionError):
        return "CONNECTION"
    return "PARSE"


def _master_roster_day(value):
    text = _safe_str(value)
    if not re.fullmatch(r"(?:[0-9]{6,8}|[0-9]{2,4}[-/][0-9]{1,2}[-/][0-9]{1,2})", text):
        raise _RosterRejected("DATE_INVALID")
    try:
        if "-" in text or "/" in text:
            y, m, d = map(int, re.split(r"[-/]", text))
        else:
            y, m, d = int(text[:-4]), int(text[-4:-2]), int(text[-2:])
        return dt.date(y + 1911 if y < 1911 else y, m, d)
    except (ValueError, OverflowError):
        raise _RosterRejected("DATE_INVALID") from None


def _parse_tpex_roster(text, mode, *, csv_source=False, today=None):
    from zoneinfo import ZoneInfo
    import csv
    import io
    today = today or _master_today()
    try:
        if csv_source:
            reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff")))
            cols = reader.fieldnames or []
            if len(cols) != len(set(cols)):
                raise _RosterRejected("SCHEMA")
            records = list(reader)
        else:
            records = json.loads(text)
            if not isinstance(records, list) or not all(isinstance(r, dict) for r in records):
                raise _RosterRejected("SCHEMA")
            cols = list(records[0]) if records else []
    except _RosterRejected:
        raise
    except (ValueError, TypeError, csv.Error):
        raise _RosterRejected("PARSE") from None
    if not records:
        raise _RosterRejected("LOW_COUNT")
    def column(aliases, required=True):
        matches = [c for c in aliases if c in cols]
        if len(matches) != 1:
            if not matches and not required:
                return None
            raise _RosterRejected("SCHEMA")
        return matches[0]
    code_col = column(("SecuritiesCompanyCode", "公司代號"))
    name_col = column(("CompanyAbbreviation", "公司簡稱"))
    industry_col = column(("SecuritiesIndustryCode", "產業別"))
    day_col = column(("Date", "出表日期", "ReportDate"), required=csv_source)
    # The emerging-company CSV labels its date field 上市日期 even though
    # it is an emerging roster. Do not treat that field as a TWSE transition.
    effective_col = column(("上市日期", "DateOfListing", "ListingDate"), required=False) if mode == "上市" else column(("上櫃日期", "DateOfListing", "ListingDate"), required=False) if mode == "上櫃" else None
    # Report date is mandatory for the official CSV fallback. Accept at most
    # the previous three calendar days to allow a weekend publication gap.
    # Never substitute request time for a missing report date.
    days = set()
    seen = set(); seen_future = set(); rows = []; future = []; excluded_tdr = []
    for r in records:
        if csv_source and not any(_safe_str(v) for v in r.values()):
            continue
        if None in r or any(c not in r for c in (code_col, name_col, industry_col)):
            raise _RosterRejected("BAD_ROWS")
        code = _safe_str(r.get(code_col)); name = html.unescape(_safe_str(r.get(name_col)))
        # TWSE company CSV also contains TDRs (e.g. 910322 康師傅-DR).
        # They are legitimate records but outside the existing four-digit
        # stock-master scope. Reject all other unexpected identifiers.
        tdr = bool(mode == "上市" and re.fullmatch(r"91[0-9]{4}", code) and re.search(r"[-－]DR$", name, re.I))
        if (not re.fullmatch(r"[0-9]{4}", code) and not tdr) or not name:
            raise _RosterRejected("BAD_ROWS")
        effective = _master_roster_day(r.get(effective_col)) if effective_col and not tdr else None
        bucket = seen_future if effective is not None and effective > today else seen
        if code in bucket:
            raise _RosterRejected("DUPLICATE")
        bucket.add(code)
        if day_col:
            if not _safe_str(r.get(day_col)):
                raise _RosterRejected("DATE_MISSING")
            days.add(_master_roster_day(r[day_col]))
        market = _safe_str(r.get("市場別") or r.get("Market"))
        if market and not ((mode == "上市" and _twse_board(market)) or market in {"上市": {"上市", "TWSE"}, "上櫃": {"上櫃", "TPEx", "TPEX", "OTC"}, "興櫃": {"興櫃", "ESB"}}[mode]):
            raise _RosterRejected("MARKET_MISMATCH")
        if tdr:
            excluded_tdr.append(code)
            continue
        if effective is not None:
            if effective > today:
                future.append({"code": code, "effective_day": effective.isoformat(), "name": name, "industry": _safe_str(r.get(industry_col))})
                continue
        official_raw = _safe_str(r.get(industry_col)); official = _official_industry_name(official_raw)
        theme = _yahoo_industry_to_theme(official, name)
        rows.append({"code": code, "name": name, "market": mode,
            "official_industry_raw": official_raw, "official_industry_raw_col": industry_col,
            "official_industry": official, "theme_category": theme, "category": theme,
            "source": f"tpex_{mode}_base", "source_api": "mops_csv" if csv_source else f"tpex_{mode}",
            "source_rank": 3, "待修原因": "" if official else "Yahoo / 官方產業待補"})
    if days:
        if len(days) != 1: raise _RosterRejected("DATE_INVALID")
        if any(day > today for day in days): raise _RosterRejected("DATE_FUTURE")
        floor = _master_roster_floor(today)
        if any((today-day).days > 3 and not (day >= floor and has_announced_closure(day, today)) for day in days): raise _RosterRejected("DATE_STALE")
    if len(rows) < _MASTER_MIN[mode]:
        raise _RosterRejected("LOW_COUNT")
    out = _normalize_master_df(pd.DataFrame(rows))
    out.attrs["future_listings"] = future
    out.attrs["excluded_tdr"] = excluded_tdr
    out.attrs["active_future_overlap"] = sorted(seen & seen_future)
    return out, min(days).isoformat() if days else "UNKNOWN", cols


def _fetch_tpex_base(mode: str) -> tuple[pd.DataFrame, dict[str, Any]]:
    suffix = {"上櫃": "O", "興櫃": "R"}[mode]
    sources = [("OPENAPI", f"https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_{suffix}"),
               ("MOPS_CSV", f"https://mopsfin.twse.com.tw/opendata/t187ap03_{suffix}.csv")]
    diag = {"rows": 0, "official_hit": 0, "raw_cols": [], "source_api": f"tpex_{mode}", "error": "", "attempts": {}, "selected": "NONE", "report_day": "UNKNOWN"}
    for round_no in range(2):
        for source, url in sources:
            try:
                out, day, cols = _parse_tpex_roster(_master_read(url), mode, csv_source=source == "MOPS_CSV")
            except Exception as exc:
                diag["attempts"][source] = _master_source_error(exc)
                continue
            diag.update(rows=len(out), official_hit=int(out["official_industry"].ne("").sum()), raw_cols=cols,
                        selected=source, report_day=day, source_api=f"tpex_{mode}" if source == "OPENAPI" else "mops_csv", future_listings=out.attrs.get("future_listings", []), active_future_overlap=out.attrs.get("active_future_overlap", []))
            diag["attempts"][source] = "VERIFIED"
            return out, diag
        # One extra READ-only round if both sources explicitly reported a
        # transient error. Never repeat the subsequent save transaction here.
        if round_no or not all(c in _MASTER_TRANSIENT for c in diag["attempts"].values()):
            break
        import time
        time.sleep(2)
    diag["error"] = "OFFICIAL_ROSTER_UNAVAILABLE"
    return empty_master_df(), diag


def _master_source_summary(base_info):
    """Bounded machine-only receipt shared by manual and scheduled execution."""
    result = {}
    for market, key in (("TPEX", "tpex_o_info"), ("ESB", "tpex_r_info")):
        info = base_info.get(key, {})
        if not isinstance(info, dict) or not info.get("attempts"):
            continue
        result[market] = {k: info[k] for k in ("selected", "report_day", "attempts")}
    return result


def _build_utils_name_aux() -> pd.DataFrame:
    dfs = []
    for market_arg in ["上市", "上櫃", "興櫃"]:
        try:
            df = get_all_code_name_map(market_arg)
        except Exception:
            df = pd.DataFrame()
        if df is None or df.empty:
            continue
        temp = df.copy().rename(columns={"證券代號": "code", "證券名稱": "name", "市場別": "market"})
        for c in ["code", "name", "market"]:
            if c not in temp.columns:
                temp[c] = ""
        temp["code"] = temp["code"].map(_normalize_code)
        temp["name"] = temp["name"].map(_safe_str)
        temp["market"] = temp["market"].map(_safe_str).replace("", market_arg)
        temp = temp[temp["code"].astype(str).str.fullmatch(r"\d{4}")].copy()
        dfs.append(temp[["code", "name", "market"]])
    if not dfs:
        return pd.DataFrame(columns=["code", "name_aux", "market_aux"])
    out = pd.concat(dfs, ignore_index=True).drop_duplicates("code", keep="first").reset_index(drop=True)
    out = out.rename(columns={"name": "name_aux", "market": "market_aux"})
    return out


def _apply_aux_name_market(master_df: pd.DataFrame) -> pd.DataFrame:
    if master_df is None or master_df.empty:
        return empty_master_df()
    # Official base already supplies these fields for normal rows.
    if master_df["name"].map(_safe_str).ne("").all() and master_df["market"].isin(["上市", "上櫃", "興櫃"]).all():
        return master_df
    aux = _build_utils_name_aux()
    if aux.empty:
        return master_df
    work = master_df.merge(aux, on="code", how="left")
    for idx in work.index:
        if not _safe_str(work.at[idx, "name"]) and _safe_str(work.at[idx, "name_aux"]):
            work.at[idx, "name"] = _safe_str(work.at[idx, "name_aux"])
        if _safe_str(work.at[idx, "market"]) not in {"上市", "上櫃", "興櫃"} and _safe_str(work.at[idx, "market_aux"]) in {"上市", "上櫃", "興櫃"}:
            work.at[idx, "market"] = _safe_str(work.at[idx, "market_aux"])
    return _normalize_master_df(work.drop(columns=["name_aux", "market_aux"], errors="ignore"))


def _identity_conflicts(frame):
    if frame.empty:
        return []
    return sorted(str(k) for k, n in frame.groupby("code")["market"].nunique().items() if n > 1)


def _reconcile_market_rosters(base, conflicts):
    """Read-only, all-or-nothing tie break with 3 same-day official rosters.
    Only resolve known cross-market overlaps. Never invent, drop, or add codes.
    If evidence is still ambiguous, keep the previous published master intact.
    """
    from zoneinfo import ZoneInfo
    import unicodedata
    today = _master_today()
    diag = {"stage": "BASE", "status": "UNRESOLVED", "count": len(conflicts),
            "codes": conflicts[:20], "resolved": 0, "day": today.isoformat(), "sources": {}}
    if not conflicts:
        return base, diag
    # Do not let a partial primary market be rescued by removing an overlap.
    counts = _master_counts(base)
    if any(counts[m] < _MASTER_MIN[m] for m in _MASTER_MIN):
        diag["status"] = "PRIMARY_INCOMPLETE"
        return base, diag
    def fetch(item):
        market, suffix = item
        try:
            frame, day, _ = _master_dated_company_proof(_master_read(f"https://mopsfin.twse.com.tw/opendata/t187ap03_{suffix}.csv"), market, csv_source=True, as_of=today)
            if len(frame)*100 < counts[market]*95 or len(frame)*100 > counts[market]*105:
                return market, None, "COUNT_MISMATCH"
            return market, frame, "VERIFIED"
        except Exception as exc:
            return market, None, _master_source_error(exc)
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        checked = list(pool.map(fetch, (("上市", "L"), ("上櫃", "O"), ("興櫃", "R"))))
    frames = []
    for market, frame, code in checked:
        diag["sources"][market] = code
        if frame is not None:
            frames.append(frame)
    if len(frames) != 3 or len({f.attrs.get("verified_report_day") for f in frames}) != 1:
        diag["status"] = "EVIDENCE_PENDING"
        return base, diag
    proof = pd.concat(frames, ignore_index=True)
    if proof["code"].duplicated().any():
        diag["status"] = "PROOF_CONFLICT"
        return base, diag
    # The three secondary rosters must cover the same non-overlapping
    # primary company identities whenever they report those codes. Disagreement
    # outside the affected set is not evidence for an automatic correction.
    primary = base[~base["code"].isin(conflicts)]
    shared = primary[["code", "market"]].merge(proof[["code", "market"]], on="code", suffixes=("_base", "_proof"))
    if (shared["market_base"] != shared["market_proof"]).any():
        diag["status"] = "PROOF_CONFLICT"
        return base, diag
    def norm_name(x):
        return re.sub(r"\s+", "", unicodedata.normalize("NFKC", _safe_str(x)))
    selected = []
    for code in conflicts:
        matches = proof[proof["code"] == code]
        if len(matches) != 1:
            return base, diag
        row = matches.iloc[0]
        candidates = base[(base["code"] == code) & (base["market"] == row["market"])]
        if len(candidates) != 1 or norm_name(candidates.iloc[0]["name"]) != norm_name(row["name"]):
            return base, diag
        selected.append(candidates)
    result = pd.concat([primary, *selected], ignore_index=True)
    if set(result["code"]) != set(base["code"]) or result["code"].duplicated().any():
        return base, diag
    diag.update(status="VERIFIED", resolved=len(conflicts))
    return result, diag


def _build_formal_base_master() -> tuple[pd.DataFrame, dict[str, Any]]:
    twse_df, twse_info = _fetch_twse_isin_base()
    tpex_o_df, tpex_o_info = _fetch_tpex_base("上櫃")
    tpex_r_df, tpex_r_info = _fetch_tpex_base("興櫃")
    base = pd.concat([twse_df, tpex_o_df, tpex_r_df], ignore_index=True) if any(not x.empty for x in [twse_df, tpex_o_df, tpex_r_df]) else empty_master_df()
    conflicts = _identity_conflicts(base)
    raw_counts = _master_counts(base)
    identity = {}
    if conflicts:
        base, identity = _reconcile_market_rosters(base, conflicts)
    conflict = bool(_identity_conflicts(base))
    if not conflict:
        base = _normalize_master_df(base).sort_values(["code"]).reset_index(drop=True)
    # Retain raw conflicting rows for exact diagnostics; never normalize them
    # into a misleading first-market winner before the conflict gate.
    info = {"rows": len(base), "twse_info": twse_info, "tpex_o_info": tpex_o_info, "tpex_r_info": tpex_r_info, "identity_conflict": conflict, "identity": identity, "raw_counts": raw_counts}
    return base, info


def _master_transition_summary(base_info):
    result = {}
    if base_info.get("date_context"):
        result["date_context"] = base_info["date_context"]
    for market, key in (("TWSE", "twse_info"), ("TPEX", "tpex_o_info")):
        future = base_info.get(key, {}).get("future_listings", [])
        if future:
            result[market] = {"count": len(future), "rows": future[:20]}
    if base_info.get("lifecycle"):
        result["lifecycle"] = base_info["lifecycle"]
    if base_info.get("tib_coverage"):
        result["tib_coverage"] = base_info["tib_coverage"]
    twse = base_info.get("twse_info", {})
    if type(twse.get("innovation_rows")) is int:
        result["innovation_rows"] = twse["innovation_rows"]
    return result


# =========================================================
# Yahoo fill / cache
# =========================================================

@st.cache_data(ttl=86400, show_spinner=False)
def _fetch_yahoo_profile_fill(code: str, market: str) -> dict[str, str]:
    code = _normalize_code(code)
    market = _safe_str(market)
    if not re.fullmatch(r"\d{4}", code or ""):
        return {}

    if market == "上市":
        suffixes = ["TW", "TWO"]
    elif market in {"上櫃", "興櫃"}:
        suffixes = ["TWO", "TW"]
    else:
        suffixes = ["TW", "TWO"]

    headers = {
        "User-Agent": "Mozilla/5.0",
        "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
        "Referer": "https://tw.stock.yahoo.com/",
        "Cache-Control": "no-cache",
        "Pragma": "no-cache",
    }

    def _regex_pick(text: str, label: str) -> str:
        patterns = [
            rf"{label}\s*[：:]?\s*([\u4e00-\u9fffA-Za-z0-9\-（）()、／/．\. ]{{1,80}})",
            rf'\"{label}\"\s*[:：]\s*\"([^\"]{{1,80}})\"',
        ]
        for pat in patterns:
            m = re.search(pat, text, flags=re.S)
            if m:
                val = _safe_str(m.group(1))
                if val and val != label:
                    return val
        return ""

    for sfx in suffixes:
        url = f"https://tw.stock.yahoo.com/quote/{code}.{sfx}/profile"
        try:
            html_text = _http_get_text(url, timeout=20, headers=headers)
            lines = _extract_text_lines_from_html(html_text)
            industry = _pick_after(lines, ["產業類別"]) or _regex_pick(html_text, "產業類別")
            market_found = _pick_after(lines, ["市場別"]) or _regex_pick(html_text, "市場別")
            name = _pick_after(lines, ["公司名稱"]) or _regex_pick(html_text, "公司名稱")
            if industry or market_found or name:
                return {"code": code, "name": name, "market": market_found, "industry": industry, "source_api": f"yahoo_profile_{sfx}"}
        except Exception:
            continue
    return {}


def _overlay_repo_seed(base_df: pd.DataFrame, repo_df: pd.DataFrame) -> tuple[pd.DataFrame, int]:
    if base_df is None or base_df.empty:
        return empty_master_df(), 0
    if repo_df is None or repo_df.empty:
        return _normalize_master_df(base_df), 0
    base = _normalize_master_df(base_df)
    repo = _normalize_master_df(repo_df)
    repo_map = repo.set_index("code").to_dict(orient="index")
    reused = 0
    for idx in base.index:
        code = _normalize_code(base.at[idx, "code"])
        old = repo_map.get(code)
        if not old:
            continue
        old_official = _safe_str(old.get("official_industry"))
        old_category = _safe_str(old.get("category"))
        old_source = _safe_str(old.get("source"))
        old_pending = _safe_str(old.get("待修原因"))
        # Do not reuse prior classification if exchange identity changed.
        if _safe_str(old.get("market")) != _safe_str(base.at[idx, "market"]):
            continue
        if old_official and old_category and not old_pending and old_source in {"yahoo_profile_primary", "secondary_refine", "override", "twse_isin_base", "tpex_上櫃_base", "tpex_興櫃_base"}:
            for col in ["official_industry_raw", "official_industry_raw_col", "official_industry", "theme_category", "category", "source", "source_api", "source_rank", "待修原因"]:
                if col in base.columns and col in old:
                    base.at[idx, col] = old.get(col, base.at[idx, col])
            reused += 1
    return _normalize_master_df(base), reused


def _apply_yahoo_primary_categories(base_df: pd.DataFrame, workers: int = 8) -> tuple[pd.DataFrame, dict[str, Any]]:
    if base_df is None or base_df.empty:
        return empty_master_df(), {"rows": 0, "hit": 0, "error": "", "processed": 0, "secondary_refine": 0}

    work = _normalize_master_df(base_df)
    target_df = work[
        work["official_industry"].fillna("").astype(str).str.strip().eq("")
        | work["category"].fillna("").astype(str).str.contains("其他", na=False)
        | work["待修原因"].fillna("").astype(str).str.strip().ne("")
    ].copy()
    rows = target_df.to_dict(orient="records")
    results: dict[str, dict[str, str]] = {}
    errors = []

    if rows:
        with concurrent.futures.ThreadPoolExecutor(max_workers=max(4, min(workers, 8))) as ex:
            fut_map = {ex.submit(_fetch_yahoo_profile_fill, r["code"], r["market"]): r["code"] for r in rows}
            for fut in concurrent.futures.as_completed(fut_map):
                code = fut_map[fut]
                try:
                    info = fut.result()
                    if isinstance(info, dict) and info:
                        results[code] = info
                    elif info is not None and not isinstance(info, dict):
                        errors.append(f"{code}:INVALID_PROFILE_TYPE")
                except Exception as e:
                    errors.append(f"{code}:{type(e).__name__}")

    hit = 0
    secondary_refine = 0
    for idx in work.index:
        code = _normalize_code(work.at[idx, "code"])
        info = results.get(code, {})
        yahoo_industry = _safe_str(info.get("industry"))
        yahoo_market = _safe_str(info.get("market"))
        yahoo_name = _safe_str(info.get("name"))

        if yahoo_market in {"上市", "上櫃", "興櫃"} and yahoo_market != _safe_str(work.at[idx, "market"]):
            continue  # Wrong-market profile is not evidence for this stock.
        if yahoo_name and not _safe_str(work.at[idx, "name"]):
            work.at[idx, "name"] = yahoo_name

        if yahoo_industry:
            official = _official_industry_name(yahoo_industry)
            theme = _yahoo_industry_to_theme(official or yahoo_industry, work.at[idx, "name"])
            final_official, final_theme, refine_src = _secondary_refine_theme(code, work.at[idx, "name"], official or yahoo_industry, theme)
            work.at[idx, "official_industry_raw"] = yahoo_industry
            work.at[idx, "official_industry_raw_col"] = "Yahoo_產業類別"
            work.at[idx, "official_industry"] = final_official or official or yahoo_industry
            work.at[idx, "theme_category"] = final_theme or theme
            work.at[idx, "category"] = final_theme or theme
            work.at[idx, "source"] = "yahoo_profile_primary"
            work.at[idx, "source_api"] = _safe_str(info.get("source_api")) or "yahoo_profile"
            work.at[idx, "source_rank"] = 1
            work.at[idx, "待修原因"] = ""
            hit += 1
            if refine_src:
                secondary_refine += 1

    for idx in work.index:
        if _safe_str(work.at[idx, "待修原因"]) or "其他" in _safe_str(work.at[idx, "category"]):
            final_official, final_theme, refine_src = _secondary_refine_theme(
                work.at[idx, "code"], work.at[idx, "name"], work.at[idx, "official_industry"], work.at[idx, "category"]
            )
            if final_official and not _safe_str(work.at[idx, "official_industry"]):
                work.at[idx, "official_industry"] = final_official
            if final_theme and "其他" not in final_theme:
                work.at[idx, "theme_category"] = final_theme
                work.at[idx, "category"] = final_theme
                if _safe_str(work.at[idx, "source"]) in {"twse_isin_base", "tpex_上櫃_base", "tpex_興櫃_base", ""}:
                    work.at[idx, "source"] = "secondary_refine"
                    work.at[idx, "source_api"] = refine_src or "secondary_refine"
                    work.at[idx, "source_rank"] = 2
                work.at[idx, "待修原因"] = ""
                secondary_refine += 1

    work = _normalize_master_df(work)
    return work, {
        "rows": hit,
        "hit": hit,
        "processed": len(rows),
        "secondary_refine": secondary_refine,
        "error": "；".join(errors[:20]),
    }


@st.cache_data(ttl=900, show_spinner=False)
def _load_stock_master_cache_from_repo() -> pd.DataFrame:
    cfg = _stock_master_config()
    payload, _ = _read_json_from_github(cfg["master_path"])
    if not isinstance(payload, list):
        return empty_master_df()
    return _normalize_master_df(pd.DataFrame(payload))


@st.cache_data(ttl=300, show_spinner=False)
def _load_stock_category_override_map() -> dict[str, dict[str, str]]:
    cfg = _stock_master_config()
    payload, _ = _read_json_from_github(cfg["override_path"])
    if not isinstance(payload, dict):
        return {}
    out: dict[str, dict[str, str]] = {}
    for code, item in payload.items():
        norm_code = _normalize_code(code)
        if not norm_code:
            continue
        if not isinstance(item, dict):
            item = {"category": item}
        out[norm_code] = {
            "code": norm_code,
            "name": _safe_str(item.get("name")),
            "market": _safe_str(item.get("market")),
            "category": _canonical_category(item.get("category")),
            "updated_at": _safe_str(item.get("updated_at")),
        }
    return out


def _apply_master_overrides(master_df: pd.DataFrame) -> pd.DataFrame:
    work = _normalize_master_df(master_df)
    override_map = _load_stock_category_override_map()
    if not override_map:
        return work
    for code, item in override_map.items():
        matched = work["code"].astype(str) == str(code)
        if matched.any():
            idx = work[matched].index[0]
            if _safe_str(item.get("name")):
                work.at[idx, "name"] = _safe_str(item.get("name"))
            if _safe_str(item.get("market")) in {"上市", "上櫃", "興櫃"} and _safe_str(work.at[idx, "market"]) not in {"上市", "上櫃", "興櫃"}:
                work.at[idx, "market"] = _safe_str(item.get("market"))
            if _safe_str(item.get("category")):
                cat = _canonical_category(item.get("category"))
                work.at[idx, "theme_category"] = cat
                work.at[idx, "category"] = cat
                work.at[idx, "source"] = "override"
                work.at[idx, "source_api"] = "github_override"
                work.at[idx, "source_rank"] = 0
                work.at[idx, "待修原因"] = ""
    return _normalize_master_df(work)


def _save_master_cache_to_repo(master_df: pd.DataFrame, *, sync_github: bool = True, require_remote: bool = False) -> tuple[bool, str]:
    """V171：股票主檔先原子保存本機，再選擇是否同步 GitHub。

    全域一鍵更新使用 local-first，避免使用者等待 GitHub 網路；9_股票主檔更新
    仍沿用 sync_github=True 的完整永久同步。
    """
    cfg = _stock_master_config()
    work = _normalize_master_df(master_df)
    payload = work.sort_values(["market", "code"]).to_dict(orient="records")
    if require_remote:
        # A queued local write is not a confirmed central prerequisite.
        # Use the existing durability transaction and require the GitHub
        # payload AND state confirmation, not just Firestore or local success.
        from godpick_persistence_service import save_named_json_permanent
        report = save_named_json_permanent(cfg["master_path"], payload,
            github_path=cfg["master_path"], firestore_doc="stock_master_cache", require_remote=True)
        local_ok = bool(getattr(report, "local_ok", False))
        github_ok = bool(getattr(report, "github_ok", False))
        # Preserve the existing durability retry's outbox bookkeeping.
        from godpick_durability_service import _set_outbox, _hash
        ok = local_ok and github_ok
        code = "VERIFIED" if ok else "LOCAL_SAVE_FAILED" if not local_ok else "REMOTE_UNVERIFIED"
        _set_outbox(cfg["master_path"], {"status": "success" if ok else "failed",
            "payload_hash": _hash(payload), "finished_at": _now_text(),
            "reason": "H259R7H2 stock master authority", "message": code})
        return ok, code
    local_ok, local_msg = _write_json_to_local(cfg["master_path"], payload)
    if not local_ok:
        return False, local_msg
    # V183：股票主檔屬正式權威資料。先本機原子落盤，再由共用 durability
    # outbox 背景同步 GitHub runtime-data / Firestore；UI 不等待遠端往返。
    try:
        from godpick_durability_service import persist_json_async
        dur_ok, dur_msg = persist_json_async(
            cfg["master_path"], payload,
            github_path=cfg["master_path"],
            firestore_doc="stock_master_cache",
            reason="V183 stock master authority",
        )
        if dur_ok:
            return True, local_msg + "｜" + dur_msg
    except Exception as _dur_exc:
        dur_msg = f"durability排程失敗：{_dur_exc}"
    if not sync_github:
        return True, local_msg + "｜遠端永久化待健康中心重試"
    remote_ok, remote_msg = _write_json_to_github(cfg["master_path"], payload, f"refresh stock master cache at {_now_text()}")
    return bool(local_ok and remote_ok), local_msg + "｜" + remote_msg + "｜" + str(dur_msg)


def _save_category_override(code: str, name: str, market: str, category: str) -> tuple[bool, str]:
    cfg = _stock_master_config()
    code = _normalize_code(code)
    if not code:
        return False, "股票代號不可空白"
    # V183：先讀永久層的最新有效版本；失敗才沿用舊 GitHub/local fallback。
    payload = None
    try:
        from godpick_persistence_service import load_named_json_permanent
        payload, _src, _msgs = load_named_json_permanent(
            cfg["override_path"], {},
            github_path=cfg["override_path"],
            firestore_doc="stock_category_overrides",
        )
    except Exception:
        payload = None
    if not isinstance(payload, dict):
        payload, _ = _read_json_from_github(cfg["override_path"])
    if not isinstance(payload, dict):
        payload = {}
    payload[code] = {
        "code": code,
        "name": _safe_str(name),
        "market": _safe_str(market) or "上市",
        "category": _canonical_category(category) or _infer_category_from_record(name, category),
        "updated_at": _now_text(),
    }
    local_ok, local_msg = _write_json_to_local(cfg["override_path"], payload)
    ok, msg = local_ok, local_msg
    try:
        from godpick_durability_service import persist_json_async
        dur_ok, dur_msg = persist_json_async(
            cfg["override_path"], payload,
            github_path=cfg["override_path"],
            firestore_doc="stock_category_overrides",
            reason=f"V183 category override {code}",
        )
        ok = bool(local_ok and dur_ok)
        msg = local_msg + "｜" + dur_msg
    except Exception as _dur_exc:
        # 舊版 GitHub 路徑只作兼容備援；本機已安全時不讓 UI 編輯消失。
        remote_ok, remote_msg = _write_json_to_github(cfg["override_path"], payload, f"update stock category override {code} at {_now_text()}")
        ok = bool(local_ok and remote_ok)
        msg = local_msg + "｜" + remote_msg + f"｜durability例外:{_dur_exc}"
    if ok:
        try:
            _load_stock_category_override_map.clear()
        except Exception:
            pass
    return ok, msg


# =========================================================
# Public service API
# =========================================================

def _build_master_diagnostics(base_info=None, yahoo_info=None, merged=None) -> list[str]:
    base_info = base_info if isinstance(base_info, dict) else {}
    twse_info = base_info.get("twse_info", {}) if isinstance(base_info.get("twse_info", {}), dict) else {}
    tpex_o_info = base_info.get("tpex_o_info", {}) if isinstance(base_info.get("tpex_o_info", {}), dict) else {}
    tpex_r_info = base_info.get("tpex_r_info", {}) if isinstance(base_info.get("tpex_r_info", {}), dict) else {}
    yahoo_info = yahoo_info if isinstance(yahoo_info, dict) else {}
    merged_df = merged if isinstance(merged, pd.DataFrame) else empty_master_df()

    def _n(v, default=0):
        try:
            return int(v)
        except Exception:
            return default

    logs = []
    logs.append(f"正式底座(TWSE ISIN + TPEX)：{_n(base_info.get('rows'))} 筆")
    logs.append(f"TWSE ISIN：{_n(twse_info.get('rows'))} 筆 / 正式產業有值 {_n(twse_info.get('official_hit'))} 筆 / API: {_safe_str(twse_info.get('source_api')) or '-'}")
    logs.append(f"TPEX-上櫃：{_n(tpex_o_info.get('rows'))} 筆 / 正式產業有值 {_n(tpex_o_info.get('official_hit'))} 筆 / API: {_safe_str(tpex_o_info.get('source_api')) or '-'}")
    logs.append(f"TPEX-興櫃：{_n(tpex_r_info.get('rows'))} 筆 / 正式產業有值 {_n(tpex_r_info.get('official_hit'))} 筆 / API: {_safe_str(tpex_r_info.get('source_api')) or '-'}")
    from godpick_h250r6_monitor import master_source_suffix, master_identity_suffix, master_transition_suffix
    summary = master_source_suffix(_master_source_summary(base_info)) + master_identity_suffix(base_info.get("identity")) + master_transition_suffix(_master_transition_summary(base_info))
    if summary:
        logs.append(summary.lstrip("｜"))
    logs.append(f"Yahoo 主來源補值：{_n(yahoo_info.get('rows'))} 筆 / 處理 {_n(yahoo_info.get('processed'))} 筆 / 二次細分 {_n(yahoo_info.get('secondary_refine'))} 筆")
    if not merged_df.empty:
        hit = int(merged_df["official_industry"].fillna("").astype(str).str.strip().ne("").sum())
        pending = int(merged_df["待修原因"].fillna("").astype(str).str.strip().ne("").sum())
        logs.append(f"合併後：{len(merged_df)} 筆 / 正式產業有值 {hit} 筆 / 待修 {pending} 筆")
        vc = merged_df["source"].fillna("").astype(str).value_counts()
        if not vc.empty:
            logs.append("來源統計：" + " / ".join([f"{k}:{int(v)}" for k, v in vc.items()]))
    return logs


class MasterStageError(RuntimeError):
    def __init__(self, stage_code: str, exc: Exception, counts=None):
        self.stage_code = stage_code
        self.counts = counts
        self.error_type = type(exc).__name__
        super().__init__(stage_code)


def _master_step(code, fn, *, counts=None):
    try:
        return fn()
    except Exception as exc:
        raise MasterStageError(code, exc, counts) from exc


def _master_counts(frame):
    return {k: int(frame["market"].eq(k).sum()) if isinstance(frame, pd.DataFrame) and "market" in frame else 0
            for k in ("上市", "上櫃", "興櫃")}


def _master_result(frame, code, *, counts=None, error_type="", verified=False):
    frame.attrs["h259_master_receipt"] = {"code": code, "counts": counts or _master_counts(frame),
        "error_type": error_type, "github_verified": bool(verified)}
    return frame


def _master_current_quote_names(market, today):
    """Independent exchange evidence of an already active stock, not a cached name.

    No quote is synthesized. The normalizer verifies session, coverage and prices;
    the name must be unique in the same source. A missing quote is not delisting proof.
    """
    from godpick_h117_official_market_closure import MARKET_URLS, normalize_official
    exchange = {"上市": "TWSE", "上櫃": "TPEX"}[market]
    try:
        raw = json.loads(_master_read(MARKET_URLS[exchange]))
        proof = normalize_official(exchange, raw, minimum={"TWSE": 700, "TPEX": 500}[exchange])
        if proof["day"] != today.isoformat():
            raise _RosterRejected("DATE_STALE")
        names = {}
        valid = {r["code"] for r in proof["rows"]}
        for r in raw:
            if not isinstance(r, dict):
                continue
            code = _safe_str(r.get("Code") or r.get("SecuritiesCompanyCode") or r.get("SecuritiesCode") or r.get("證券代號") or r.get("代號"))
            if code not in valid:
                continue
            name = _safe_str(r.get("Name") or r.get("SecuritiesCompanyName") or r.get("CompanyName") or r.get("SecuritiesName") or r.get("證券名稱") or r.get("名稱"))
            if not name or code in names:
                raise _RosterRejected("BAD_ROWS")
            names[code] = name
        return names, "VERIFIED"
    except Exception as exc:
        primary_error = _master_source_error(exc)
    # Dated full-market endpoint uses the existing H190 provenance validator.
    # It is only an EOD fallback; do not pretend a pre-18:15 report is sealed.
    try:
        from zoneinfo import ZoneInfo
        from godpick_h190_market_archive import URLS, parse_daily, _verify, _field, ALIASES
        now = dt.datetime.now(ZoneInfo("Asia/Taipei"))
        if now.date() < today or (now.date() == today and now.time() < dt.time(18, 15)):
            return {}, primary_error
        params = (f"date={today:%Y%m%d}&type=ALLBUT0999&response=json" if exchange == "TWSE" else f"date={today:%Y/%m/%d}&type=EW&response=json")
        raw = json.loads(_master_read(URLS[exchange] + "?" + params))
        proof = _verify(parse_daily(raw, exchange, today.isoformat(), observed_at=now.isoformat()))
        valid = {r[0] for r in proof["rows"]}
        tables = raw.get("tables") or [raw]
        candidates = []
        for table in tables:
            if not isinstance(table, dict):
                continue
            fields = [_field(x) for x in (table.get("fields") or table.get("headers") or [])]
            if not all(any(a in fields for a in ALIASES[k]) for k in ("code", "open", "high", "low", "close", "shares", "amount")):
                continue
            codes = [i for i, x in enumerate(fields) if x in ALIASES["code"]]
            names = [i for i, x in enumerate(fields) if x in ("證券名稱", "股票名稱", "名稱", "公司簡稱")]
            if len(codes) == len(names) == 1:
                candidates.append((table, codes[0], names[0]))
        if len(candidates) != 1:
            raise _RosterRejected("SCHEMA")
        table, ci, ni = candidates[0]
        names = {}
        for r in table.get("data", []):
            if not isinstance(r, (list, tuple)) or len(r) <= max(ci, ni):
                continue
            code = _safe_str(r[ci])
            if code not in valid:
                continue
            name = _safe_str(r[ni])
            if not name or code in names:
                raise _RosterRejected("BAD_ROWS")
            names[code] = name
        return names, "VERIFIED"
    except Exception:
        return {}, primary_error


def _master_twse_named_stock_day(code, today):
    """Independent, exact-date named official report for a small affected set."""
    import math
    if not re.fullmatch(r"[1-9][0-9]{3}", code):
        return ""
    try:
        url = f"https://www.twse.com.tw/rwd/zh/afterTrading/STOCK_DAY?date={today:%Y%m}01&stockNo={code}&response=json"
        raw = json.loads(_master_read(url))
        if not isinstance(raw, dict) or _safe_str(raw.get("stat")).upper() != "OK":
            return ""
        title = _safe_str(raw.get("title"))
        match = re.fullmatch(r"([0-9]{2,4})年([0-9]{1,2})月\s+" + code + r"\s+(.+?)\s+各日成交資訊", title)
        if not match:
            return ""
        y = int(match[1]); y = y + 1911 if y < 1911 else y
        if (y, int(match[2])) != (today.year, today.month):
            return ""
        fields = raw.get("fields") or []
        required = ("日期", "成交股數", "開盤價", "最高價", "最低價", "收盤價")
        if any(fields.count(k) != 1 for k in required):
            return ""
        idx = [fields.index(k) for k in required]
        matches = []
        for r in raw.get("data", []):
            if not isinstance(r, (list, tuple)) or len(r) <= max(idx):
                return ""
            day = _master_roster_day(r[idx[0]])
            if day == today:
                v, o, h, l, c = [float(str(r[i]).replace(",", "")) for i in idx[1:]]
                if not all(math.isfinite(x) and x > 0 for x in (v,o,h,l,c)) or h < max(o,l,c) or l > min(o,h,c):
                    return ""
                matches.append(match[3].strip())
        return matches[0] if len(matches) == 1 else ""
    except Exception:
        return ""


def _master_current_company_roster(market, today, purpose="identity"):
    """An independently dated company roster may prove active membership even
    for a suspended company. A future-dated row is never promoted by this path."""
    suffix = {"上市": "L", "上櫃": "O"}[market]
    url = ("https://openapi.twse.com.tw/v1/opendata/t187ap03_L" if suffix == "L" else
           "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O")
    error = "NOT_RUN"
    older = []
    for source, address in ((False, url), (True, f"https://mopsfin.twse.com.tw/opendata/t187ap03_{suffix}.csv")):
        try:
            frame, day, cols = _master_dated_company_proof(_master_read(address), market, csv_source=source, as_of=today, purpose=purpose)
            if not any(c in cols for c in (("上市日期", "DateOfListing", "ListingDate") if suffix == "L" else ("上櫃日期", "DateOfListing", "ListingDate"))):
                raise _RosterRejected("SCHEMA")
            if purpose == "tib_continuity" and day != today.isoformat():
                older.append((day, frame))
                continue  # prefer a newer official publication if available
            return frame, "VERIFIED"
        except Exception as exc:
            error = _master_source_error(exc)
    if older:
        newest = max(day for day, _ in older)
        candidates = [f for day, f in older if day == newest]
        identities = [set(zip(f.code.astype(str), f.name.astype(str), f.market.astype(str))) for f in candidates]
        if any(ids != identities[0] for ids in identities[1:]):
            return empty_master_df(), "MARKET_MISMATCH"
        return candidates[0], "VERIFIED"
    return empty_master_df(), error


def _resolve_future_master_rows(base, info, prior):
    """Distinguish a future security event from a first admission.

    Keep existing cross-market guards. Restore a missing same-market identity
    only on independent current official evidence, never on the old cache alone.
    Also inspect absent prior codes: the previous cache may already have lost them.
    """
    import unicodedata
    today = _master_today()
    quote_day = _master_evidence_day(today)
    def norm(value):
        return re.sub(r"\s+", "", unicodedata.normalize("NFKC", _safe_str(value)))
    active = {str(r["code"]): r for r in base.to_dict("records")}
    previous = {str(r["code"]): r for r in prior.to_dict("records")} if isinstance(prior, pd.DataFrame) and "code" in prior else {}
    events = [(market, row) for market, key in (("上市", "twse_info"), ("上櫃", "tpex_o_info"))
              for row in info.get(key, {}).get("future_listings", [])]
    pending = []; restored = []; excluded = []; checked = {}; sources = {}; additions = []; stock_queries = 0
    for market, event in events:
        code = event["code"]
        row = active.get(code); old = previous.get(code)
        if row is not None:
            # An earlier/currently active primary row always wins over a future
            # announcement with the same name. Contradictory cross-market names
            # still require independent evidence; do not infer corporate aliases.
            if norm(row["name"]) == norm(event["name"]):
                continue
            key = "twse_info" if market == "上市" else "tpex_o_info"
            if row["market"] == market and code in info.get(key, {}).get("active_future_overlap", []):
                # Both explicit effective rows from one official roster: retain
                # the active name, do not promote the announced security early.
                restored.append(code); sources.setdefault(market, "VERIFIED"); continue
            if row["market"] != market:
                pending.append(code); continue
        if row is None and old is not None and old.get("market") != market:
            pending.append(code); continue
        if market not in checked:
            names, qstatus = _master_current_quote_names(market, quote_day)
            checked[market] = (names, qstatus, None, "NOT_RUN")
        names, qstatus, roster, rstatus = checked[market]
        sources[market] = qstatus
        quote_name = names.get(code)
        if not quote_name and market == "上市" and stock_queries < 10:
            stock_queries += 1
            quote_name = _master_twse_named_stock_day(code, quote_day)
            if quote_name:
                sources[market] = "VERIFIED"
        if quote_name:
            # A current named trade is positive market evidence. Never override
            # a contradictory active identity or a known unrelated prior market.
            if row is not None and norm(row["name"]) != norm(quote_name):
                pending.append(code); continue
            if row is None:
                official_raw = _safe_str(event.get("industry")); official = _official_industry_name(official_raw)
                theme = _yahoo_industry_to_theme(official, quote_name)
                additions.append(dict(code=code, name=quote_name, market=market,
                    official_industry_raw=official_raw, official_industry_raw_col="產業別",
                    official_industry=official, theme_category=theme, category=theme,
                    source="official_current_quote_identity", source_api="official_current_quote_identity", source_rank=3,
                    待修原因="" if official else "Yahoo / 官方產業待補"))
            restored.append(code); continue
        if roster is None:
            roster, rstatus = _master_current_company_roster(market, today)
            checked[market] = (names, qstatus, roster, rstatus)
        sources[market] = rstatus if rstatus != "NOT_RUN" else qstatus
        matches = roster[roster["code"] == code] if not roster.empty else roster
        if len(matches) == 1:
            candidate = matches.iloc[0].to_dict()
            # If both existing and future names conflict, a current company
            # roster alone may already advertise the new name. Do not guess.
            anchor = row or old
            if anchor is not None and norm(anchor.get("name")) != norm(candidate["name"]):
                pending.append(code); continue
            if row is None:
                candidate.update(source="official_current_company_identity", source_api="official_current_company_identity", source_rank=3)
                additions.append(candidate)
            restored.append(code)
        elif row is None and old is None and rstatus == "VERIFIED" and qstatus == "VERIFIED":
            # Neither a current roster nor a current full-market report lists
            # the code, and no prior active membership is known: future IPO.
            excluded.append(code)
        else:
            pending.append(code)
    if additions and not pending:
        base = pd.concat([base, pd.DataFrame(additions)], ignore_index=True)
        if base["code"].duplicated().any():
            pending.extend(str(r["code"]) for r in additions)
    if restored or pending or excluded:
        info["lifecycle"] = {"restored": sorted(set(restored)) if not pending else [], "pending": sorted(set(pending)), "excluded": sorted(set(excluded)), "sources": sources}
    return base, sorted(set(pending))


def _reconcile_tib_membership(base, info, prior):
    """Cross-check suspected TIB gaps against current dated company membership.

    The official ISIN market may be just 上市; the name suffix identifies the
    board but does not independently prove membership. Never restore an old
    cache row or a future listing on its name alone.
    """
    if not isinstance(prior, pd.DataFrame) or len(prior) < 1000:
        return base, []
    active = base[base["market"].eq("上市")]
    old_tib = set(prior.loc[prior["market"].eq("上市") & prior["name"].map(_tib_name), "code"].astype(str))
    active_codes = set(active["code"].astype(str))
    tib_codes = set(active.loc[active["name"].map(_tib_name), "code"].astype(str))
    # Avoid network rework when no zero-board or missing prior TIB signal.
    if tib_codes and not (old_tib - active_codes):
        return base, []
    today = _master_today()
    roster, status = _master_current_company_roster("上市", today, "tib_continuity")
    report_day = roster.attrs.get("verified_report_day", "UNKNOWN")
    diag = {"status": "PENDING", "official_count": 0, "restored": 0, "prior_missing": len(old_tib-active_codes), "source": status,
            "report_day": report_day, "as_of": today.isoformat(), "remaining": len(old_tib-active_codes)}
    info["tib_coverage"] = diag
    if status != "VERIFIED" or roster.empty:
        return base, []
    official = roster[roster["name"].map(_tib_name)].copy()
    diag["official_count"] = len(official)
    if official.empty:
        return base, []  # zero from second source is not proof of zero TIB
    # A dated full company roster is positive membership evidence. Do not use
    # older classifications or any cache as authority for a missing code.
    if official["code"].duplicated().any() or not official["market"].eq("上市").all():
        diag["status"] = "CONFLICT"
        return base, sorted(set(official["code"].astype(str)))
    import unicodedata
    def normalized_name(value):
        return re.sub(r"\s+", "", unicodedata.normalize("NFKC", _safe_str(value)))
    active_names = dict(zip(active["code"].astype(str), active["name"]))
    mismatch = sorted(str(r["code"]) for r in official.to_dict("records")
                      if str(r["code"]) in active_names and normalized_name(active_names[str(r["code"])]) != normalized_name(r["name"]))
    if mismatch:
        diag["status"] = "CONFLICT"
        return base, mismatch
    missing = official[~official["code"].astype(str).isin(active_codes)].copy()
    # Future corporate events are governed by R10 separately; do not bypass.
    future = {str(r.get("code")) for key in ("twse_info", "tpex_o_info")
              for r in info.get(key, {}).get("future_listings", [])}
    future.update(str(r.get("code")) for r in roster.attrs.get("future_listings", []))
    other = set(base.loc[~base["market"].eq("上市"), "code"].astype(str))
    conflict = sorted(set(missing["code"].astype(str)) & (other | future))
    if conflict:
        diag["status"] = "CONFLICT"
        return base, conflict
    # An older publication can corroborate continuity of a known unchanged
    # identity, but cannot introduce a new stock or settle a rename/transfer.
    # A previous successful master is an anchor, never the sole evidence.
    if report_day != "UNKNOWN" and report_day < today.isoformat():
        old_names = dict(zip(prior.loc[prior["market"].eq("上市"), "code"].astype(str),
                             prior.loc[prior["market"].eq("上市"), "name"]))
        unbound = [str(r["code"]) for r in missing.to_dict("records")
                   if str(r["code"]) not in old_tib or normalized_name(old_names.get(str(r["code"]))) != normalized_name(r["name"])]
        if unbound:
            diag["remaining"] = max(diag["remaining"], len(unbound))
            return base, []
    remaining = old_tib - active_codes - set(missing["code"].astype(str))
    if remaining:
        # A nominally VERIFIED but incomplete second roster must not silently
        # discard the rest. No fixed TIB count and no blind cache restoration.
        diag["remaining"] = len(remaining)
        return base, []
    if not missing.empty:
        missing["source"] = "official_current_tib_roster"
        missing["source_api"] = "official_current_tib_roster"
        base = pd.concat([base, missing], ignore_index=True)
    diag.update(status="VERIFIED", restored=len(missing), remaining=0)
    info["twse_info"]["innovation_rows"] = len(set(official["code"].astype(str)) | tib_codes)
    return base, []


def _build_live_master_df() -> tuple[pd.DataFrame, list[str], dict[str, Any], dict[str, Any]]:
    from godpick_h258r9_execution import stage
    as_of = _master_today()
    stage("主檔官方底座")
    base_df, base_info = _master_step("OFFICIAL_BASE_ERROR", _build_formal_base_master)
    base_info["date_context"] = {"as_of": as_of.isoformat(), "quote_day": _master_evidence_day(as_of).isoformat()}
    counts = _master_counts(base_df)
    if base_info.get("identity_conflict"):
        from godpick_h250r6_monitor import master_identity_suffix
        return _master_result(empty_master_df(), "IDENTITY_CONFLICT", counts=counts), ["官方市場股票身分衝突；保留舊主檔。", master_identity_suffix(base_info.get("identity"))], base_info, {}
    if not all(int(base_info.get(k, {}).get("rows", 0) or 0)>0 for k in ("twse_info", "tpex_o_info", "tpex_r_info")) or not all(counts.values()):
        return _master_result(empty_master_df(), "OFFICIAL_MARKET_MISSING", counts=counts), _build_master_diagnostics(base_info) + ["H259R3 官方市場底座缺漏，不啟動後續補值。"], base_info, {}
    # The central adapter has always required at least 1,000 rows. Enforce
    # that threshold before network enrichment / writes, not after publishing.
    if len(base_df) < 1000:
        return _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=counts), _build_master_diagnostics(base_info) + ["官方底座未達既有千筆門檻，保留舊主檔。"], base_info, {}
    try:
        repo_seed_df = _load_stock_master_cache_from_repo()
    except Exception:
        repo_seed_df = empty_master_df()
    base_df, pending = _master_step("OFFICIAL_BASE_ERROR", lambda: _resolve_future_master_rows(base_df, base_info, repo_seed_df), counts=counts)
    if pending:
        base_info["identity"] = {"stage": "BASE", "status": "UNRESOLVED", "count": len(pending), "codes": pending[:20], "resolved": 0, "day": _master_today().isoformat()}
        return _master_result(empty_master_df(), "IDENTITY_CONFLICT", counts=counts), _build_master_diagnostics(base_info) + ["預告掛牌／換股身分尚未取得獨立官方證據，保留舊主檔。"], base_info, {}
    base_df, tib_conflicts = _master_step("OFFICIAL_BASE_ERROR", lambda: _reconcile_tib_membership(base_df, base_info, repo_seed_df), counts=counts)
    if tib_conflicts:
        base_info["identity"] = {"stage": "BASE", "status": "UNRESOLVED", "count": len(tib_conflicts), "codes": tib_conflicts[:20], "resolved": 0, "day": _master_today().isoformat()}
        return _master_result(empty_master_df(), "IDENTITY_CONFLICT", counts=counts), _build_master_diagnostics(base_info) + ["創新板官方名冊與目前市場身分衝突，保留舊主檔。"], base_info, {}
    coverage = base_info.get("tib_coverage", {})
    if coverage.get("status") == "PENDING" and max(coverage.get("prior_missing", 0), coverage.get("remaining", 0)) > 0:
        return _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=_master_counts(base_df)), _build_master_diagnostics(base_info) + ["H260R14 創新板股票缺漏尚未逐檔核實，不覆蓋完整舊主檔。"], base_info, {}
    counts = _master_counts(base_df)
    # Freeze accepted identity only after independently verified repairs.
    identity_before = set(zip(base_df["code"].astype(str), base_df["market"].astype(str)))
    official_names = dict(zip(base_df["code"].astype(str), base_df["name"]))
    count_before = len(base_df)
    stage("主檔名稱市場補值")
    base_df = _master_step("NAME_MARKET_ERROR", lambda: _apply_aux_name_market(base_df), counts=counts)

    # A previous complete roster is a sanity reference only, never a data
    # substitute. A sudden market-wide drop must be reviewed before any write.
    prior_counts = _master_counts(repo_seed_df)
    if len(repo_seed_df) >= 1000 and all(prior_counts.values()) and any(counts[m] * 100 < prior_counts[m] * 95 for m in counts):
        return _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=counts), _build_master_diagnostics(base_info) + ["H260R6 市場筆數較既有完整主檔下降超過5%，待核實異動，不覆蓋。"], base_info, {}
    stage("主檔歷史分類核對")
    base_df, reused_count = _master_step("SEED_REVIEW_ERROR", lambda: _overlay_repo_seed(base_df, repo_seed_df), counts=counts)
    stage("主檔Yahoo待補分類")
    yahoo_df, yahoo_info = _master_step("YAHOO_CLASSIFY_ERROR", lambda: _apply_yahoo_primary_categories(base_df, workers=8), counts=counts)
    stage("主檔分類覆寫核對")
    merged = _master_step("OVERRIDE_REVIEW_ERROR", lambda: _apply_master_overrides(yahoo_df), counts=counts)
    affected = {r["code"] for k in ("twse_info", "tpex_o_info") for r in base_info.get(k, {}).get("future_listings", [])}
    # Also protect the first effective day from stale manual names: a changed
    # official name relative to the prior master is an actual identity event.
    if isinstance(repo_seed_df, pd.DataFrame) and {"code", "name"}.issubset(repo_seed_df.columns):
        old_names = dict(zip(repo_seed_df["code"].astype(str), repo_seed_df["name"]))
        affected.update(c for c, name in official_names.items() if c in old_names and _safe_str(old_names[c]) != _safe_str(name))
    affected.update(c for c, name in official_names.items() if _tib_name(name))
    for code in affected:
        if code in official_names:
            merged.loc[merged["code"].astype(str).eq(code), "name"] = official_names[code]
    logs = _master_step("DIAGNOSTICS_ERROR", lambda: _build_master_diagnostics(base_info, yahoo_info, merged), counts=counts)
    if reused_count > 0:
        logs.append(f"增量沿用 cache 已完成資料：{reused_count} 筆")
    # A classification stage may not remove any stock or change its market
    # identity. Keep manual category overrides, but reject an inconsistent
    # live candidate rather than publishing a silently reduced universe.
    identity = lambda f: set(zip(f["code"].astype(str), f["market"].astype(str)))
    if len(merged) != count_before or identity(merged) != identity_before:
        diff = identity(merged).symmetric_difference(identity_before)
        codes = sorted({code for code, _ in diff})
        base_info["identity"] = {"stage": "ENRICHMENT", "status": "UNRESOLVED", "count": len(codes), "codes": codes[:20], "resolved": 0}
        return _master_result(empty_master_df(), "IDENTITY_CONFLICT", counts=counts), logs + ["主檔分類後股票身分不一致，保留既有主檔。"], base_info, yahoo_info
    if _master_today() != as_of:
        return _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=counts), logs + ["H260R13 跨日執行，須重新核實主檔日期，不覆蓋。"], base_info, yahoo_info
    return merged, logs, base_info, yahoo_info


def refresh_stock_master(*, sync_github: bool = True, require_remote: bool = False) -> tuple[pd.DataFrame, list[str]]:
    for fn in (_fetch_twse_isin_base, _fetch_tpex_base, _fetch_yahoo_profile_fill, _build_live_master_df, load_stock_master):
        try:
            fn.clear()
        except Exception:
            pass
    try:
        fresh_df, logs, base_info, yahoo_info = _build_live_master_df()
    except MasterStageError as exc:
        return _master_result(empty_master_df(), exc.stage_code, counts=exc.counts, error_type=exc.error_type), ["H259R7H2 主檔階段失敗：" + exc.stage_code]
    if fresh_df.empty:
        if "h259_master_receipt" not in fresh_df.attrs:
            _master_result(fresh_df, "OFFICIAL_BASE_INCOMPLETE")
        fresh_df.attrs["h259_master_receipt"]["sources"] = _master_source_summary(base_info)
        fresh_df.attrs["h259_master_receipt"]["identity"] = base_info.get("identity", {})
        fresh_df.attrs["h259_master_receipt"]["transitions"] = _master_transition_summary(base_info)
        return fresh_df, logs + ["主檔更新失敗：正式股票清單為空。"]
    # Never publish a partial official universe when any entire market is missing.
    if not all(int(base_info.get(k, {}).get("rows", 0) or 0)>0 for k in ("twse_info", "tpex_o_info", "tpex_r_info")) or len(fresh_df)<1000 or not all(_master_counts(fresh_df).values()):
        return _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=_master_counts(fresh_df)), logs + ["H259R3 官方市場底座未完整，保留舊主檔，不同步部分市場。"]
    from godpick_h258r9_execution import stage
    stage("主檔永久保存")
    as_of = base_info.get("date_context", {}).get("as_of")
    if as_of and as_of != _master_today().isoformat():
        result = _master_result(empty_master_df(), "OFFICIAL_BASE_INCOMPLETE", counts=_master_counts(fresh_df))
        result.attrs["h259_master_receipt"]["transitions"] = _master_transition_summary(base_info)
        return result, logs + ["H260R13 跨日保存已阻擋，須重新核實。"]
    try:
        ok, msg = _save_master_cache_to_repo(fresh_df, sync_github=sync_github, require_remote=require_remote)
    except Exception as exc:
        return _master_result(fresh_df, "SAVE_ERROR", error_type=type(exc).__name__), logs + ["主檔永久保存例外，未核實。"]
    logs.append(msg)
    if ok:
        try:
            _load_stock_master_cache_from_repo.clear()
        except Exception:
            pass
    logs.append(f"本次實際待補 Yahoo 範圍：{int(yahoo_info.get('processed', 0))} 筆")
    code = "VERIFIED" if ok and require_remote else "LOCAL_OR_QUEUED" if ok else msg if msg in {"LOCAL_SAVE_FAILED", "REMOTE_UNVERIFIED"} else "SAVE_ERROR"
    result = _master_result(fresh_df, code, verified=ok and require_remote)
    result.attrs["h259_master_receipt"]["sources"] = _master_source_summary(base_info)
    result.attrs["h259_master_receipt"]["identity"] = base_info.get("identity", {})
    result.attrs["h259_master_receipt"]["transitions"] = _master_transition_summary(base_info)
    return result, logs


def master_refresh_accepted(frame):
    receipt = frame.attrs.get("h259_master_receipt", {}) if isinstance(frame, pd.DataFrame) else {}
    return bool(isinstance(frame, pd.DataFrame) and len(frame) >= 1000 and all(_master_counts(frame).values()) and
                (receipt.get("code") == "LOCAL_OR_QUEUED" or
                 (receipt.get("code") == "VERIFIED" and receipt.get("github_verified") is True)))


@st.cache_data(ttl=300, show_spinner=False)
def load_stock_master() -> pd.DataFrame:
    """
    一般頁面優先使用既有 stock_master_cache.json。
    只有快取不存在或明顯壞掉時才重建，避免每個頁面開啟時都卡在 Yahoo / 官方資料補值。
    """
    try:
        repo_df = _normalize_master_df(_load_stock_master_cache_from_repo())
        if repo_df is not None and not repo_df.empty and len(repo_df) >= 100:
            return _apply_master_overrides(repo_df)
    except Exception:
        repo_df = empty_master_df()

    try:
        live_df, _, _, _ = _build_live_master_df()
        live_df = _normalize_master_df(live_df)
        if live_df is not None and not live_df.empty:
            return _apply_master_overrides(live_df)
    except Exception:
        pass

    return _apply_master_overrides(repo_df) if repo_df is not None else empty_master_df()


def search_stock_master(master_df: pd.DataFrame, keyword: str = "", market_filter: str = "全部", category_filter: str = "全部") -> pd.DataFrame:
    cols = _master_cols()
    if master_df is None or master_df.empty:
        return pd.DataFrame(columns=cols)
    work = master_df.copy()
    kw = _safe_str(keyword)
    market_filter = _safe_str(market_filter)
    category_filter = _safe_str(category_filter)

    if market_filter and market_filter != "全部":
        work = work[work["market"].astype(str) == market_filter].copy()
    if category_filter and category_filter != "全部":
        work = work[(work["category"].astype(str) == category_filter) | (work["official_industry"].astype(str) == category_filter)].copy()
    if kw:
        work = work[
            work["code"].astype(str).str.contains(kw, case=False, na=False)
            | work["name"].astype(str).str.contains(kw, case=False, na=False)
            | work["official_industry"].astype(str).str.contains(kw, case=False, na=False)
            | work["theme_category"].astype(str).str.contains(kw, case=False, na=False)
            | work["category"].astype(str).str.contains(kw, case=False, na=False)
        ].copy()
    return work.sort_values(["market", "source_rank", "code"]).reset_index(drop=True)


def get_stock_master_categories(master_df: pd.DataFrame) -> list[str]:
    if master_df is None or master_df.empty:
        return []
    s1 = master_df["category"].fillna("").astype(str).tolist() if "category" in master_df.columns else []
    s2 = master_df["official_industry"].fillna("").astype(str).tolist() if "official_industry" in master_df.columns else []
    return sorted({x for x in (s1 + s2) if _safe_str(x)})


def get_stock_master_diagnostics(master_df: pd.DataFrame | None = None) -> list[str]:
    if master_df is None or master_df.empty:
        master_df = load_stock_master()
    if master_df is None or master_df.empty:
        return ["主檔為空"]
    return [
        f"主檔總筆數：{len(master_df)}",
        f"正式產業有值：{int(master_df['official_industry'].fillna('').astype(str).str.strip().ne('').sum())}",
        f"主題有值：{int(master_df['theme_category'].fillna('').astype(str).str.strip().ne('').sum())}",
        f"待修：{int(master_df['待修原因'].fillna('').astype(str).str.strip().ne('').sum())}",
    ]
