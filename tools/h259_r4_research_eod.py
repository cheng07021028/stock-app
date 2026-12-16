# -*- coding: utf-8 -*-
"""Independent, same-day, public H117 collection for the H136 research pipeline.

No recommendation writes, historical timestamp fabrication, or private data.
Only exact current-day three-market snapshots can be staged for publication.
"""
from __future__ import annotations
import argparse
import json
import gzip
import os
import sys
import tempfile
from datetime import datetime, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from godpick_h117_official_market_closure import (
    TZ, MARKET_URLS, fetch_sources, resolve_freshness, persist_official_daily,
    verify_manifest, MIN_COUNTS, VERSION, valid_source_url, repair_partial_sources, h260_reuse_archive, h260_source_diagnostics,
)


def verified_existing(root: Path, day: str) -> dict:
    """Reuse only a complete, exact-day, internally verified immutable cohort."""
    result = {}
    for name in MARKET_URLS:
        path = root / 'data' / 'h117' / 'daily' / name / (day + '.json.gz')
        try:
            if path.is_symlink() or not path.is_file() or path.stat().st_size > 20_000_000:
                return {}
            with gzip.open(path, 'rt', encoding='utf-8') as stream:
                item = json.load(stream)
            when = datetime.fromisoformat(str(item.get('collected_at', '')).replace('Z', '+00:00'))
            rows = item.get('rows')
            if (not verify_manifest(item) or item.get('schema') != VERSION or
                    item.get('status') != 'OFFICIAL_EOD_OBSERVED_NOT_ADJUSTED' or
                    when.tzinfo is None or when.astimezone(TZ).date().isoformat() != day or
                    when.astimezone(TZ).time() < time(15) or item.get('source') != name or
                    item.get('date') != day or not valid_source_url(name,item.get('source_url')) or
                    not isinstance(rows, list) or len(rows) < MIN_COUNTS[name] or
                    item.get('row_count') != len(rows) or
                    (name == 'TAIEX' and (len(rows) != 1 or rows[0].get('code') != 'BENCHMARK')) or
                    any(not isinstance(row, dict) or row.get('date') != day or
                        row.get('exchange') != name or not row.get('code') for row in rows) or
                    len({row['code'] for row in rows}) != len(rows)):
                return {}
            result[name] = {'day': day, 'rows': len(rows)}
        except (OSError, ValueError, TypeError, KeyError, AttributeError, EOFError):
            return {}
    return result


def collect(root: Path, *, clock=None, fetch=fetch_sources, reuse_existing=False) -> dict:
    clock = clock or (lambda: datetime.now(TZ))
    now = clock().astimezone(TZ)
    day = now.date().isoformat()
    result = {'schema': 'H259-R4-H117-RESEARCH-1', 'day': day,
              'status': 'NOT_EOD_YET', 'publish_files': [], 'sources': {}}
    if now.time() < time(18, 15):
        return result
    if reuse_existing:
        existing = verified_existing(root, day)
        if existing:
            result.update(status='H117_LOCAL_VERIFIED_READY_TO_PUBLISH',
                          sources=existing, new_files=0, reused_existing=True,
                          publish_files=[f'data/h117/daily/{name}/{day}.json.gz' for name in MARKET_URLS])
            return result
    try:
        batch = fetch(timeout=20, attempts=2)
        observed = clock().astimezone(TZ)
        if observed.date() != now.date():
            result['status'] = 'COLLECTION_DAY_CHANGED'
            return result
        if fetch is fetch_sources:
            batch = repair_partial_sources(batch,now=observed,clock=clock,timeout=8)
            observed = clock().astimezone(TZ)
            if observed.date() != now.date():
                result['status'] = 'COLLECTION_DAY_CHANGED'
                return result
        batch = h260_reuse_archive(batch,archive_root=root/'data/h190',now=observed)
        quality = resolve_freshness(batch, now=observed)
        result['source_diagnostics']=h260_source_diagnostics(batch,day)
        result['initial_days']=batch.get('initial_days',{})
        result['dated_attempts']=batch.get('dated_attempts',{})
        result['status'] = quality['status']
        result['sources'] = {name: {'day': item.get('day'), 'rows': len(item.get('rows', []))}
                             for name, item in batch.get('sources', {}).items() if name in MARKET_URLS}
        result['failed_sources'] = sorted(set(batch.get('errors', {})) & set(MARKET_URLS))
        if quality['status'] != 'READY_FOR_IMMUTABLE_PUBLISH':
            return result
        # Recheck the normalized batch before any write, even when an alternate
        # transport is used. Do not publish a partial or duplicate day.
        for name, item in batch['sources'].items():
            rows = item['rows']
            if (item.get('source') != name or not valid_source_url(name,item.get('source_url')) or
                    len(rows) < MIN_COUNTS[name] or (name == 'TAIEX' and len(rows) != 1) or
                    any(r.get('date') != day or not r.get('code') for r in rows) or
                    len({r['code'] for r in rows}) != len(rows)):
                raise ValueError('NORMALIZED_BATCH_INVALID')
        base = root / 'data' / 'h117' / 'daily'
        stored = persist_official_daily(base, batch['sources'],
                    collected_at=observed.isoformat(timespec='seconds'), require_day=day)
        # Verify all three persisted objects against the exact collected rows,
        # not just the existence of a filename or a successful HTTP response.
        for name in MARKET_URLS:
            path = base / name / (day + '.json.gz')
            if path.is_symlink() or path.stat().st_size > 20_000_000:
                raise ValueError('UNSAFE_SOURCE_READBACK')
            with gzip.open(path, 'rt', encoding='utf-8') as f:
                item = json.load(f)
            when = datetime.fromisoformat(str(item.get('collected_at', '')).replace('Z', '+00:00'))
            if (not verify_manifest(item) or when.tzinfo is None or
                    when.astimezone(TZ).date().isoformat() != day or when.astimezone(TZ).time() < time(15) or
                    item.get('source') != name or item.get('date') != day or
                    not valid_source_url(name,item.get('source_url')) or
                    item.get('rows') != batch['sources'][name]['rows']):
                raise ValueError('EXACT_SOURCE_READBACK_FAILED')
        result['status'] = 'H117_LOCAL_VERIFIED_READY_TO_PUBLISH'
        result['new_files'] = stored['new_files']
        result['publish_files'] = [f'data/h117/daily/{name}/{day}.json.gz' for name in MARKET_URLS]
    except (OSError, ValueError, TypeError, RuntimeError, KeyError, EOFError) as exc:
        result['status'] = 'H117_COLLECTION_OR_READBACK_FAILED'
        result['error_type'] = type(exc).__name__
    return result


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument('--runtime-root', type=Path, required=True)
    parser.add_argument('--reuse-existing', action='store_true', help='Use exact-day verified local cohort before network retry')
    args = parser.parse_args(argv)
    result = collect(args.runtime_root, reuse_existing=args.reuse_existing)
    result['checked_at_tw'] = datetime.now(TZ).isoformat(timespec='seconds')
    result['workflow_run_id'] = str(os.environ.get('GITHUB_RUN_ID', ''))[:40]
    path = args.runtime_root / 'data' / 'h136' / 'H117_collection_receipt.json'
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(dir=path.parent, prefix='.h117_receipt_', suffix='.tmp')
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(result, f, ensure_ascii=False, sort_keys=True)
            f.write('\n'); f.flush(); os.fsync(f.fileno())
        os.replace(name, path)
    finally:
        if os.path.exists(name): os.unlink(name)
    print(json.dumps(result, ensure_ascii=False, sort_keys=True))
    output = os.environ.get('GITHUB_OUTPUT')
    if result['status'] == 'H117_LOCAL_VERIFIED_READY_TO_PUBLISH':
        if output:
            with open(output, 'a', encoding='utf-8') as f:
                f.write('verified_day=' + result['day'] + '\n')
        return 0
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
