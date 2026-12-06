# -*- coding: utf-8 -*-
"""H258-R8: live, non-persistent GitHub credential resolution.
No secret value in public reports, disk, logs or session state. Explicit invalid
Secrets never silently select a possibly obsolete environment credential.
"""
from __future__ import annotations
import os
import re
import time
import sys
from types import ModuleType

VERSION = "V191-H258-R44"

_MISSING = object()


def _read(source, key):
    # Streamlit Secrets is lazy; do not test its truthiness or iterate it.
    if source is None:
        return _MISSING, False
    try:
        # Streamlit Secrets.get can be wrapped by older runtime branch guards
        # that swallow loader failures. Its item access preserves the error.
        # Plain mappings also distinguish absent keys from failed reads.
        if callable(getattr(type(source), '__getitem__', None)):
            return source[key], False
        return source.get(key, _MISSING), False
    except KeyError:
        return _MISSING, False
    except Exception:
        return _MISSING, True


def _secrets(st=None):
    try:
        # Use the canonical singleton for production Streamlit references. A
        # temporary headless module can occupy sys.modules during another
        # page load; the runtime Secrets singleton is not replaced by it.
        # Explicit test/injected objects and mappings remain isolated.
        live = sys.modules.get("streamlit")
        production = st is None or (isinstance(st, ModuleType) and st.__name__ == "streamlit")
        if production:
            runtime = sys.modules.get("streamlit.runtime.secrets")
            singleton = vars(runtime).get("secrets_singleton") if isinstance(runtime, ModuleType) else None
            secret_type = vars(runtime).get("Secrets") if isinstance(runtime, ModuleType) else None
            if isinstance(secret_type, type) and isinstance(singleton, secret_type):
                return singleton, False
            if isinstance(live, ModuleType) and not vars(live).get("_stock_app_headless_shim", False):
                st = live
        if st is None:
            import streamlit as st
        return st.secrets, False
    except Exception:
        return None, True


def _clean(value):
    return value.strip() if isinstance(value, str) else ''


def _valid_token(value):
    s = _clean(value)
    if not s or re.search(r'\s|[\*•●…]', s):
        return False
    if s.lower() in {'none', 'null', 'your_token', 'your_github_token', 'token', 'placeholder', 'redacted', 'masked', 'github_pat_xxx', 'ghp_xxx'}:
        return False
    if s.startswith(('<', '填入', '在此', '請填', '你的', '實際')) or s.endswith('>'):
        return False
    return True  # GitHub itself confirms authentication, not a guessed prefix/length.


def _secret_value(secrets, key):
    value, err = _read(secrets, key)
    if value is not _MISSING:
        return value, 'root', err
    # Explicit supported section only; never search unrelated sections.
    group, group_err = _read(secrets, 'github')
    if group is not _MISSING:
        value, nested_err = _read(group, key)
        if value is not _MISSING:
            return value, 'github', err or group_err or nested_err
        return _MISSING, '', err or group_err or nested_err
    return _MISSING, '', err or group_err


def resolve_token(*, secrets=None, environ=None, st=None):
    unavailable = False
    if secrets is None:
        secrets, unavailable = _secrets(st)
    if environ is None:
        environ = os.environ
    secret, location, err = _secret_value(secrets, 'GITHUB_TOKEN')
    env, env_err = _read(environ, 'GITHUB_TOKEN')
    sv, ev = _valid_token(secret), _valid_token(env)
    if sv:
        token, source, state = _clean(secret), 'Streamlit Secrets', 'SECRETS_OK'
    elif secret is not _MISSING:
        token, source, state = '', '未設定', 'SECRETS_INVALID'
    elif ev:
        token, source, state = _clean(env), 'Environment', 'ENV_FALLBACK'
    elif unavailable or err:
        token, source, state = '', '未設定', 'SECRETS_UNAVAILABLE'
    elif env is not _MISSING and not ev:
        token, source, state = '', '未設定', 'ENV_INVALID'
    else:
        token, source, state = '', '未設定', 'MISSING'
    return {'token': token, 'source': source, 'state': state,
            'secret_location': location, 'secret_access_error': unavailable or err,
            'secrets_present': secret is not _MISSING, 'env_present': env is not _MISSING,
            'sources_match': _clean(secret) == _clean(env) if sv and ev else None,
            'sources_conflict': bool(sv and ev and _clean(secret) != _clean(env)),
            'resolver_version': VERSION}


def resolve_token_for_probe(*, secrets=None, environ=None, st=None, sleep=time.sleep):
    """Bounded local re-read for an explicit diagnostic only; never cache a token.

    Explicit invalid credentials do not retry or select an old environment value.
    Background and routine page calls continue using the immediate resolver.
    """
    result = resolve_token(secrets=secrets, environ=environ, st=st)
    attempts = 1
    for delay in (0.2, 0.5):
        if result['state'] not in {'MISSING', 'SECRETS_UNAVAILABLE'}:
            break
        sleep(delay)
        result = resolve_token(secrets=secrets, environ=environ, st=st)
        attempts += 1
    return {**result, 'read_attempts': attempts}


def setting(name, default='', *, secrets=None, environ=None, st=None, env_first=True):
    if name == 'GITHUB_TOKEN':
        return resolve_token(secrets=secrets, environ=environ, st=st)['token']
    if secrets is None:
        secrets, _ = _secrets(st)
    if environ is None:
        environ = os.environ
    sv, _, _ = _secret_value(secrets, name)
    ev, _ = _read(environ, name)
    vals = (ev, sv) if env_first else (sv, ev)
    return _clean(vals[0]) or _clean(vals[1]) or default


def inspect_secret_structure(secrets=None, *, st=None):
    """Admin diagnostic only. Fixed labels/counts, never arbitrary keys/values.

    Do not automatically take credentials from unrelated sections or ambiguous
    spelling variants. No file writes, environment mutations, or network calls.
    """
    if secrets is None:
        secrets, failed = _secrets(st)
    else:
        failed = False
    report = {'root_keys': None, 'github_section': False, 'github_keys': None,
              'misplaced_token_keys': 0, 'spelling_variants': 0,
              'known_config_keys': 0, 'postgres_only': False, 'structure_error': failed,
              'headless_proxy': type(secrets).__name__ == '_HeadlessSecrets'}
    if secrets is None:
        return report
    def keys(obj):
        return [k for k in obj.keys() if isinstance(k, str)]
    try:
        root = keys(secrets)
        report['root_keys'] = len(root)
        report['postgres_only'] = root == ['postgres']
        expected = {'GITHUB_REPO_OWNER','GITHUB_REPO_NAME','GITHUB_CODE_BRANCH',
                    'GITHUB_RUNTIME_DATA_BRANCH','GITHUB_REPO_BRANCH','WATCHLIST_GITHUB_PATH'}
        report['known_config_keys'] = len(expected.intersection(root))
        report['spelling_variants'] = sum(k != 'GITHUB_TOKEN' and k.strip().casefold() == 'github_token' for k in root)
        for name in root:
            # Inspect only mappings, never serialize keys or scalar values.
            value, err = _read(secrets, name)
            if err:
                report['structure_error'] = True
                continue
            if name == 'github':
                report['github_section'] = True
            if not callable(getattr(value, 'keys', None)):
                continue
            nested = keys(value)
            if name == 'github':
                report['github_keys'] = len(nested)
                report['known_config_keys'] += len(expected.intersection(nested))
                report['spelling_variants'] += sum(k != 'GITHUB_TOKEN' and k.strip().casefold() == 'github_token' for k in nested)
            else:
                report['misplaced_token_keys'] += sum(k.strip().casefold() == 'github_token' for k in nested)
                report['spelling_variants'] += int(name != 'github' and name.strip().casefold() == 'github' and 'GITHUB_TOKEN' in nested)
    except Exception:
        report['structure_error'] = True
    return report


def diagnostic_message(state, structure=None):
    if state == 'MISSING' and (structure or {}).get('postgres_only') and not (structure or {}).get('structure_error'):
        return ('H258-R44：本 APP 目前只讀到 [postgres] 區段，未取得 GitHub 憑證；尚未向 GitHub 認證。'
                '請在 Streamlit Cloud Settings → Secrets 恢復原本有效的 GITHUB_TOKEN，'
                '保留既有 PostgreSQL 設定，並確認 GitHub main 未追蹤 .streamlit/secrets.toml。'
                '完成後 Reboot APP，再按唯讀診斷。')
    return {
        'SECRETS_INVALID': 'Secrets 內 GITHUB_TOKEN 已存在但為空白、遮罩或格式不符；請填入完整實際憑證（不使用舊環境憑證）。',
        'SECRETS_UNAVAILABLE': 'H258-R20：Streamlit Secrets 載入異常，並非已證明未設定；請核對 TOML、Secrets 儲存及 APP 部署狀態，再按唯讀檢查。',
        'ENV_INVALID': '環境憑證為空白或遮罩；請檢查部署設定。',
        'MISSING': 'H258-R44：目前可讀的 Secrets 最上層／[github] 與環境變數均無有效設定；尚未向 GitHub 認證。請先執行唯讀診斷，確認本 APP Secrets 的設定位置。',
    }.get(state, '找不到有效的 GITHUB_TOKEN；請檢查 Secrets。')
