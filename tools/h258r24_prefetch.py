"""R24: isolated public H190 prefetch before the shared business writer lock.
Only exact-run public calendar/quote artifacts can enter the business worker.
No runtime-data credentials, business writes or recommendation authority here.
"""
from __future__ import annotations
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from datetime import datetime

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
import godpick_h190_market_archive as ar
import godpick_h258_calendar as cal
from tools.h258r22_publish_archive import changed_paths, copy_public

VERSION = 'H258-R24-PUBLIC-PREFETCH-1'
ALLOW = re.compile(r'data/h190/(?:daily/(?:TWSE|TPEX)/\d{4}-\d{2}-\d{2}\.json\.gz|calendar(?:_checks)?/\d{4}-\d{2}\.json)\Z')
MAX_FILES = 12
MAX_FILE = 8_000_000
MAX_TOTAL = 24_000_000


def identity(env=None):
    env = os.environ if env is None else env
    run, attempt, rid = (str(env.get(k, '')) for k in ('GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GODPICK_DIRECT_REQUEST'))
    if not re.fullmatch(r'[1-9]\d{0,19}', run) or not re.fullmatch(r'[1-9]\d{0,4}', attempt) or not re.fullmatch(r'\d{8}-[0-9a-f]{32}', rid):
        raise ValueError('invalid prefetch identity')
    return {'run': run, 'attempt': attempt, 'request_id': rid}


def safe_file(root, rel):
    p = root / rel
    if not ALLOW.fullmatch(rel) or not p.is_file() or p.is_symlink() or not p.resolve().is_relative_to(root.resolve()):
        raise ValueError('invalid prefetch path')
    size = p.stat().st_size
    if not 0 < size <= MAX_FILE:
        raise ValueError('invalid prefetch size')
    return p


def make_artifact(project, output, *, ident, refresh=None):
    project, output = Path(project), Path(output)
    # The checkout is isolated and the prefetch uses only public sources.
    # Never include the full checkout, logs, credentials or runtime-data files.
    if output.exists():
        raise ValueError('prefetch output already exists')
    result = (refresh or cal.refresh)(project, timeout=12, parallel_markets=True)
    paths = [x for x in changed_paths(project) if ALLOW.fullmatch(x)]
    if len(paths) > MAX_FILES:
        raise ValueError('prefetch file limit')
    files, total = {}, 0
    for rel in paths:
        src = safe_file(project, rel)
        raw = src.read_bytes(); total += len(raw)
        if total > MAX_TOTAL: raise ValueError('prefetch total limit')
        dst = output / rel; dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes(raw)
        files[rel] = hashlib.sha256(raw).hexdigest()
    output.mkdir(parents=True, exist_ok=True)
    report = {'version': VERSION, **ident, 'files': files,
              'calendar_ready': result.get('ready') is True,
              'requests': int(result.get('requests', 0)),
              'source_pending': result.get('refresh') != 'VERIFIED'}
    (output / 'manifest.json').write_text(json.dumps(report, sort_keys=True), 'utf-8')
    return report


def merge_artifact(project, artifact, *, ident, now=None):
    project, artifact = Path(project), Path(artifact)
    manifest = artifact / 'manifest.json'
    if not manifest.is_file() or manifest.is_symlink() or manifest.stat().st_size > 16_000:
        raise ValueError('prefetch manifest missing')
    m = json.loads(manifest.read_text('utf-8'))
    if m.get('version') != VERSION or any(m.get(k) != v for k,v in ident.items()):
        raise ValueError('prefetch identity mismatch')
    files = m.get('files')
    if not isinstance(files, dict) or len(files) > MAX_FILES:
        raise ValueError('prefetch file manifest invalid')
    total = 0
    for rel, digest in files.items():
        p = safe_file(artifact, rel); raw = p.read_bytes(); total += len(raw)
        if hashlib.sha256(raw).hexdigest() != digest or total > MAX_TOTAL:
            raise ValueError('prefetch digest/size mismatch')
    if not files: return []
    # A newer checkout may already have an immutable day or later calendar.
    # Validate against a disposable copy first; reject the whole conflicting
    # artifact without partially changing the actual worker's local archive.
    now = now or datetime.now(ar.TZ)
    with tempfile.TemporaryDirectory(prefix='h258r24-merge-') as tmp:
        staging = Path(tmp)
        archive = project / 'data/h190'
        if archive.exists(): shutil.copytree(archive, staging / 'data/h190')
        changed = copy_public(artifact, staging, list(files), now)
        # The writer owns its private checkout. Existing durable publication
        # logic independently revalidates against current main before push.
        for rel in changed:
            dest = project / rel
            if dest.is_symlink() or not dest.resolve().is_relative_to(project.resolve()):
                raise ValueError('unsafe merge target')
        for rel in changed:
            dest = project / rel; dest.parent.mkdir(parents=True, exist_ok=True)
            fd, name = tempfile.mkstemp(prefix='.r24-', dir=dest.parent)
            try:
                with os.fdopen(fd, 'wb') as f: f.write((staging/rel).read_bytes())
                os.replace(name, dest)
            finally:
                if os.path.exists(name): os.unlink(name)
        ar._invalidate(archive)
        return changed


def main():
    import argparse
    p = argparse.ArgumentParser(); p.add_argument('mode', choices=['prepare','merge']); p.add_argument('directory', type=Path); a = p.parse_args()
    try:
        if a.mode == 'prepare':
            m = make_artifact(ROOT, a.directory, ident=identity())
            print('H258R24 PUBLIC_PREFETCH prepared_files='+str(len(m['files']))+' requests='+str(m['requests'])+' source_pending='+str(int(m['source_pending'])), flush=True)
        else:
            paths = merge_artifact(ROOT, a.directory, ident=identity())
            print('H258R24 PUBLIC_PREFETCH merged_files='+str(len(paths)), flush=True)
    except Exception as exc:
        # Optional accelerator only. Never infer completed business work from it.
        print('::warning::H258R24 PUBLIC_PREFETCH pending: '+type(exc).__name__, flush=True)
        return 1
    return 0

if __name__ == '__main__': raise SystemExit(main())
