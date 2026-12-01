"""Worker-only bounded read parallelism and observational heartbeat.

No background business writes, no thread cancellation, no authority changes.
Stage notifications run on the scheduler thread; the heartbeat only writes stdout.
"""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from contextvars import ContextVar
import json
import os
import threading
import time

STAGES = frozenset(('載入大盤引擎','事件安全快取','20日收盤增量補值','加權指數','櫃買指數','三大法人','外盤 / 美盤','台指期 / 期貨','隔夜國際盤','寫入股神橋接檔','大盤結果驗證'))
HEARTBEAT_SECONDS = 15
_context = ContextVar('h258r9_execution', default=None)

def active():
    return _context.get() is not None

@contextmanager
def observe_job(job, emit):
    if os.getenv('GITHUB_ACTIONS') != 'true':
        yield
        return
    state = {'job': job, 'emit': emit, 'stage': '', 'started': time.monotonic()}
    token = _context.set(state)
    stop = threading.Event()
    def pulse():
        while not stop.wait(HEARTBEAT_SECONDS):
            try:
                print('H258-R9 worker heartbeat '+json.dumps({'job':job,'stage':state['stage'],'elapsed_seconds':int(time.monotonic()-state['started'])},ensure_ascii=False),flush=True)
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
    if state is None or name not in STAGES or state['job']!='macro_full':
        return
    state['stage'] = name
    try:
        print('H258-R9 macro stage '+json.dumps({'job':'macro_full','stage':name},ensure_ascii=False),flush=True)
        state['emit']({'event':'job_stage','job':'macro_full','stage':name})
    except Exception:
        pass


def read_map(fn, items, *, workers=3):
    """Only call for read-only functions. Join all reads before any caller writes.
    Keep the old interactive sequence; do not run headless page loaders in threads.
    """
    items=list(items)
    if not active() or len(items)<2:
        return [fn(x) for x in items]
    with ThreadPoolExecutor(max_workers=min(4,max(1,int(workers)),len(items))) as pool:
        return list(pool.map(fn,items))


def deadline(seconds=90):
    return time.monotonic()+seconds if active() else None


def remaining(end):
    return end is None or time.monotonic()<end


def request_timeout(normal,end):
    # Requests connect/read timeout is not a hard overall wall-clock limit.
    return normal if end is None else max(.1,min(float(normal),end-time.monotonic()))
