"""Worker-only bounded read parallelism and observational heartbeat.

No background business writes, no thread cancellation, no authority changes.
Stage notifications run on the scheduler thread; the heartbeat only writes stdout.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar, copy_context
import json
import os
import threading
import time

STAGES = frozenset(('載入大盤引擎','事件安全快取','20日收盤增量補值','加權指數','櫃買指數','三大法人','外盤 / 美盤','台指期 / 期貨','隔夜國際盤','寫入股神橋接檔','大盤結果驗證'))
AUX_STAGES=frozenset(("R21 h83_news","R21 h82_adaptive_learning","R21 h89_selection_execution"))
MASTER_STAGES=frozenset(("主檔官方底座","主檔名稱市場補值","主檔歷史分類核對","主檔Yahoo待補分類","主檔分類覆寫核對","主檔永久保存"))
def valid_stage(job,name):
    return isinstance(name,str) and ((job=="macro_full" and name in STAGES) or (job=="feedback_learning" and name in AUX_STAGES) or (job=="stock_master" and name in MASTER_STAGES))

HEARTBEAT_SECONDS = 15
MACRO_BUDGET_SECONDS = 240
BUDGET_CODE = "H258R10_MACRO_BUDGET"

class BudgetExceeded(RuntimeError):
    pass
_context = ContextVar('h258r9_execution', default=None)

def active():
    return _context.get() is not None

@contextmanager
def observe_job(job, emit):
    if os.getenv('GITHUB_ACTIONS') != 'true':
        yield
        return
    started_at = time.monotonic()
    state = {'job': job, 'emit': emit, 'stage': '', 'started': started_at,
             'end': started_at + MACRO_BUDGET_SECONDS if job == 'macro_full' else None,
             'budget_exhausted': False}
    token = _context.set(state)
    stop = threading.Event()
    def pulse():
        while not stop.wait(HEARTBEAT_SECONDS):
            try:
                print('H258-R10 worker heartbeat '+json.dumps({'job':job,'stage':state['stage'],'elapsed_seconds':int(time.monotonic()-state['started'])},ensure_ascii=False),flush=True)
            except Exception:
                pass
    thread = threading.Thread(target=pulse, daemon=True, name='h258r9-heartbeat')
    started = False
    try:
        try:
            thread.start()
            started = True
        except RuntimeError:
            # Telemetry failure does not cancel the business job.
            pass
        yield
    finally:
        stop.set()
        if started:
            thread.join(timeout=1)
        _context.reset(token)


def stage(name):
    state = _context.get()
    if state is None or not valid_stage(state['job'],name):
        return
    state['stage'] = name
    try:
        print(('H258-R10 macro stage ' if state['job']=='macro_full' else 'H259-R3 master stage ' if state['job']=='stock_master' else 'H258-R21 auxiliary stage ')+json.dumps({'job':state['job'],'stage':name},ensure_ascii=False),flush=True)
        state['emit']({'event':'job_stage','job':state['job'],'stage':name})
    except Exception:
        pass


def read_map(fn, items, *, workers=3):
    """Only call for read-only functions. Join all reads before any caller writes.
    Keep the old interactive sequence; do not run headless page loaders in threads.
    """
    items=list(items)
    if not active():
        return [fn(x) for x in items]
    if len(items)<2:
        return [fn(x) if remaining() else {'ok':False,'error':BUDGET_CODE} for x in items]
    # Each read gets its own context, including the shared macro deadline.
    # Do not detach running reads; only skip queued work after expiration.
    def run(item, ctx):
        def checked():
            if not remaining(None):
                return {'ok': False, 'error': BUDGET_CODE}
            return fn(item)
        return ctx.run(checked)
    with ThreadPoolExecutor(max_workers=min(4,max(1,int(workers)),len(items))) as pool:
        futures=[pool.submit(run,item,copy_context()) for item in items]
        return [f.result() for f in futures]


def _effective_end(end):
    state = _context.get()
    job_end = state.get('end') if state is not None else None
    if job_end is None:
        return end
    return job_end if end is None else min(job_end, end)


def deadline(seconds=90):
    return _effective_end(time.monotonic()+seconds) if active() else None


def remaining(end=None):
    effective = _effective_end(end)
    current = time.monotonic()
    state = _context.get()
    if state is not None and state.get('end') is not None and current >= state['end']:
        state['budget_exhausted'] = True
    return effective is None or current < effective


def budget_exhausted():
    remaining(None)
    state = _context.get()
    return bool(state and state['budget_exhausted'])


def request_timeout(normal,end=None):
    # Socket timeout is not a hard wall clock. Never start a new request after
    # the budget; allow an in-flight request / write to return safely.
    effective = _effective_end(end)
    if effective is None:
        return normal
    left = effective-time.monotonic()
    if left <= 0:
        remaining(None)
        raise BudgetExceeded(BUDGET_CODE)
    return min(float(normal),left)


def stage_result(name, ok, elapsed, *, skipped=False):
    if not active() or name not in STAGES:
        return
    print('H258-R10 stage result '+json.dumps({'stage':name,'ok':bool(ok),
          'seconds':round(max(0,float(elapsed)),3),'skipped':bool(skipped)},ensure_ascii=False),flush=True)

