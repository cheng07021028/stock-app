# -*- coding: utf-8 -*-
"""H258-R8: live, non-persistent GitHub credential resolution.
No secret value in public reports, disk, logs or session state. Explicit invalid
Secrets never silently select a possibly obsolete environment credential.
"""
from __future__ import annotations
import os
import re

_MISSING = object()


def _read(source, key):
    # Streamlit Secrets is lazy; do not test its truthiness or iterate it.
    if source is None:
        return _MISSING, False
    try:
        return source.get(key, _MISSING), False
    except Exception:
        return _MISSING, True


def _secrets(st=None):
    try:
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
            'sources_conflict': bool(sv and ev and _clean(secret) != _clean(env))}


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


def diagnostic_message(state):
    return {
        'SECRETS_INVALID': 'Secrets 內 GITHUB_TOKEN 已存在但為空白、遮罩或格式不符；請填入完整實際憑證（不使用舊環境憑證）。',
        'SECRETS_UNAVAILABLE': 'Streamlit Secrets 讀取未成功，且無有效環境憑證；請檢查 TOML 語法、Secrets 儲存與部署狀態，再按唯讀檢查。',
        'ENV_INVALID': '環境憑證為空白或遮罩；請檢查部署設定。',
        'MISSING': '未找到 GITHUB_TOKEN；請將它放在 Secrets 最上層（任何 [區段] 之前），或明確的 [github] 區段。',
    }.get(state, '找不到有效的 GITHUB_TOKEN；請檢查 Secrets。')
