"""H258-R3: explicit Page08 save must use canonical IDs and label-only patches."""
import ast
from pathlib import Path
import pandas as pd
import pytest
from test_h241_github_records import env, remove
import godpick_h241_github_records as h
import godpick_persistence_service as p


def view(rows, label=''):
    return pd.DataFrame([{'record_id': r['record_id'], '模式績效標籤': label,
                          '推薦日期': '2099-01-01', '推薦模式': 'display alias',
                          '最新價': 9999, '私有欄位': 'never persist'} for r in rows],
                        columns=['record_id', '模式績效標籤', '推薦日期', '推薦模式', '最新價', '私有欄位'])


def save(df, signature=None):
    return h.sync_page08_labels(df, expected_authority_signature=p.records_authority_signature() if signature is None else signature)


def test_same_hash_no_put_and_preserve_raw_authority(env):
    rows, head, store, calls, _ = env
    report = save(view(rows))
    assert report.local_ok and report.github_ok and report.permanent_ok
    assert '同Hash' in report.github_message
    assert not any(op == 'PUT' for op, _ in calls)
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == rows
    assert store[p.RECORDS_STATE_FILE] == head
    assert p.records_authority_verification_h240()['status'] == 'VERIFIED'


def test_only_label_changes_and_reboot_survives(env):
    rows, head, store, calls, _ = env
    df = view(rows, '穩健模式')
    # Reproduce the old projection error, then use the exact ID/label path.
    old = p.save_records_sync_fast(df, expected_authority_signature=p.records_authority_signature())
    assert not old.permanent_ok and '原始推薦識別' in old.github_message
    assert not any(op == 'PUT' for op, _ in calls)
    report = save(df)
    assert report.local_ok and report.github_ok and report.permanent_ok
    expected = [dict(r, 模式績效標籤='穩健模式') for r in rows]
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == expected
    assert store[p.RECORDS_STATE_FILE]['count'] == len(rows)
    assert store[p.RECORDS_STATE_FILE]['parent_payload_hash'] == head['payload_hash']
    assert p.write_local_json_atomic(p.RECORDS_FILE, rows[:1796])[0]
    got, _, restored = h.ensure()
    assert restored and got == expected
    calls.clear()
    assert save(df).permanent_ok and not any(op == 'PUT' for op, _ in calls)


@pytest.mark.parametrize('case', ['missing', 'extra', 'duplicate', 'blank', 'nan_label', 'duplicate_col', 'missing_sig', 'stale_sig'])
def test_invalid_view_never_writes(env, case):
    rows, head, store, calls, _ = env
    df = view(rows, '一般模式'); sig = None
    if case == 'missing': df = df.iloc[:-1]
    if case == 'extra': df = pd.concat([df, view([{'record_id':'new'}], '一般模式')])
    if case == 'duplicate': df.loc[1, 'record_id'] = df.loc[0, 'record_id']
    if case == 'blank': df.loc[1, 'record_id'] = ''
    if case == 'nan_label': df.loc[1, '模式績效標籤'] = None
    if case == 'duplicate_col': df = pd.concat([df, df[['record_id']]], axis=1)
    if case == 'missing_sig': sig = ''
    if case == 'stale_sig': sig = 'stale'
    rep = save(df, sig)
    assert not rep.permanent_ok and not rep.github_ok
    assert store[p.RECORDS_STATE_FILE] == head and not any(op == 'PUT' for op, _ in calls)
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == rows


def test_blank_label_preserves_existing_and_tombstones(env):
    rows, _, store, calls, _ = env
    assert save(view(rows, '原有標籤')).permanent_ok
    current = p.read_local_json(p.RECORDS_FILE, [])[0]
    assert remove(current, {rows[-1]['record_id']}).permanent_ok
    current = p.read_local_json(p.RECORDS_FILE, [])[0]
    head = store[p.RECORDS_STATE_FILE].copy(); calls.clear()
    assert save(view(current)).permanent_ok
    assert store[p.RECORDS_STATE_FILE] == head
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == current
    assert not save(view(rows, '舊資料')).permanent_ok
    assert not any(op == 'PUT' for op, _ in calls)


def test_conflicting_head_never_rebases(env):
    rows, head, store, calls, faults = env
    faults['race'] = True
    rep = save(view(rows, '一般模式'))
    assert not rep.permanent_ok
    assert store[p.RECORDS_STATE_FILE]['payload_hash'] == head['payload_hash']
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == rows
    assert sum(op == 'PUT' and path == p.RECORDS_STATE_FILE for op, path in calls) == 1


def test_denied_commit_not_success(env):
    rows, head, store, calls, faults = env
    faults['write'] = True
    rep = save(view(rows, '一般模式'))
    assert not rep.permanent_ok and not rep.github_ok and not rep.local_ok
    assert store[p.RECORDS_STATE_FILE] == head
    assert p.read_local_json(p.RECORDS_FILE, [])[0] == rows


def test_page_button_uses_exact_path_and_diagnostics():
    tree = ast.parse((Path(__file__).resolve().parents[1]/'pages/8_股神推薦紀錄.py').read_text('utf-8'))
    calls = [n for n in ast.walk(tree) if isinstance(n, ast.Call) and isinstance(n.func, ast.Name) and n.func.id == '_save_records_dual']
    explicit = [n for n in calls if any(k.arg == 'explicit_labels_only' and isinstance(k.value, ast.Constant) and k.value.value is True for k in n.keywords)]
    assert len(explicit) == 1
    assert any(k.arg == 'require_remote_confirm' and k.value.value is True for k in explicit[0].keywords)
    assert any(isinstance(n, ast.ImportFrom) and n.module == 'godpick_h241_github_records' and any(x.name == 'sync_page08_labels' for x in n.names) for n in ast.walk(tree))
    assert '本次原因：' in ast.unparse(tree)
