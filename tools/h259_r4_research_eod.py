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
from datetime import datetime, time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from godpick_h117_official_market_closure import (
    TZ, MARKET_URLS, fetch_sources, resolve_freshness, persist_official_daily,
    verify_manifest, MIN_COUNTS,
)


def collect(root: Path, *, clock=None, fetch=fetch_sources) -> dict:
    clock = clock or (lambda: datetime.now(TZ))
    now = clock().astimezone(TZ)
    day = now.date().isoformat()
    result = {'schema': 'H259-R4-H117-RESEARCH-1', 'day': day,
              'status': 'NOT_EOD_YET', 'publish_files': [], 'sources': {}}
    if now.time() < time(18, 15):
        return result
    try:
        batch = fetch(timeout=20, attempts=2)
        observed = clock().astimezone(TZ)
        if observed.date() != now.date():
            result['status'] = 'COLLECTION_DAY_CHANGED'
            return result
        quality = resolve_freshness(batch, now=observed)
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
            if (item.get('source') != name or item.get('source_url') != MARKET_URLS[name] or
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
                    item.get('source_url') != MARKET_URLS[name] or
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
    args = parser.parse_args(argv)
    result = collect(args.runtime_root)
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
