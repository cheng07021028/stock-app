"""Single-runner preparation; public prefetch is optional and isolated.
Never writes remote authority. Restore failure blocks business execution.
"""
from __future__ import annotations
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import os
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
PUBLIC_BUDGET = 50


def public_env(env=None):
    src = os.environ if env is None else env
    # Explicit allowlist; no business/FINMIND/Firebase/GitHub token variables.
    names = ('PATH', 'HOME', 'LANG', 'LC_ALL', 'TMPDIR', 'TZ', 'SYSTEMROOT',
             'SSL_CERT_FILE', 'SSL_CERT_DIR', 'REQUESTS_CA_BUNDLE',
             'GITHUB_RUN_ID', 'GITHUB_RUN_ATTEMPT', 'GODPICK_DIRECT_REQUEST')
    return {k: src[k] for k in names if k in src} | {'GIT_TERMINAL_PROMPT': '0', 'GIT_CONFIG_NOSYSTEM': '1', 'GIT_CONFIG_GLOBAL': os.devnull}


def prefetch(root, directory, *, runner=subprocess.run, clock=time.monotonic):
    start = clock(); src = directory / 'public'; out = directory / 'artifact'
    env = public_env()
    def run(args, cwd):
        remain = PUBLIC_BUDGET - (clock() - start)
        if remain <= 0: raise TimeoutError('public prefetch budget')
        runner(args, cwd=cwd, env=env, check=True, timeout=remain)
    try:
        # Local clone has its own config, no remote GitHub credential headers,
        # no restored business data. No network checkout or artifact transfer.
        run(['git', 'clone', '--quiet', '--local', '--shared', '--no-checkout', '--', str(root), str(src)], root)
        run(['git', '-C', str(src), 'checkout', '--quiet', '--detach', 'HEAD'], src)
        run([sys.executable, 'tools/h258r24_prefetch.py', 'prepare', str(out)], src)
        return out
    except Exception as exc:
        print('::warning::R29 optional public prefetch pending: '+type(exc).__name__, flush=True)
        return None


def restore(root, *, runner=subprocess.run):
    runner(['git','fetch','origin','+refs/heads/runtime-data:refs/remotes/origin/runtime-data'], cwd=root, check=True, timeout=120)
    runner([sys.executable,'tools/restore_runtime_data_v191.py'], cwd=root, check=True, timeout=240)


def prepare(root=ROOT, *, restore_fn=restore, prefetch_fn=prefetch, merge_fn=None):
    root = Path(root).resolve()
    print('R29 startup: parallel runtime restore / optional public prefetch', flush=True)
    with tempfile.TemporaryDirectory(prefix='h258r29-') as tmp:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(prefetch_fn, root, Path(tmp))
            # Required restore is never waived. The optional future cannot grant
            # authority to enter a business handler if restore fails.
            restore_fn(root)
            print('R29 startup: mandatory runtime restore complete', flush=True)
            try: artifact = future.result()
            except Exception as exc:
                print('::warning::R29 optional prefetch failed: '+type(exc).__name__, flush=True)
                artifact = None
        if artifact is not None:
            try:
                if merge_fn is None:
                    from tools.h258r24_prefetch import merge_artifact, identity
                    merge_artifact(root, artifact, ident=identity())
                else: merge_fn(root, artifact)
                print('R29 startup: verified public prefetch merged', flush=True)
            except Exception as exc:
                print('::warning::R29 optional merge pending: '+type(exc).__name__, flush=True)
    print('R29 startup: ready for exact durable claim (not business success)', flush=True)


if __name__ == '__main__':
    try: prepare()
    except Exception as exc:
        print('::error::R29 mandatory restore failed: '+type(exc).__name__, flush=True)
        raise SystemExit(1)
