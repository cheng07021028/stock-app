# -*- coding: utf-8 -*-
"""Publish only newly verified PUBLIC H190 archives from an ephemeral worker.
Use a clean worktree at fresh main, never stage the worker's runtime data.
No force push, no deletion, no overwrite of immutable daily/supplemental data.
A publication conflict fails visibly; the ordinary H190 collector stays intact.
"""
from pathlib import Path
from datetime import datetime
import json,re,shutil,subprocess,tempfile,sys
ROOT=Path(__file__).resolve().parents[1];sys.path.insert(0,str(ROOT))
import godpick_h190_market_archive as ar
import godpick_h258_calendar as calendar

ALLOW=re.compile(r'data/h190/(?:daily/(?:TWSE|TPEX)/\d{4}-\d{2}-\d{2}\.json\.gz|supplemental/(?:TWSE|TPEX)/\d{4}-\d{2}-\d{2}\.json\.gz|supplemental_more/(?:TWSE|TPEX)/\d{4}-\d{2}-\d{2}/\d{6}\.json\.gz|actions_r28/(?:TWSE|TPEX)/\d{4}-\d{2}/[0-9a-f]{64}\.json\.gz|esb_r27/[1-9]\d{3}/\d{4}-\d{2}/[0-9a-f]{64}\.json\.gz|calendar(?:_checks)?/\d{4}-\d{2}\.json)\Z')

def git(root,*args):
    return subprocess.check_output(['git','-C',str(root),*args],stderr=subprocess.STDOUT,timeout=90)

def changed_paths(root):
    # No --exclude-standard: legitimate new public archives can be ignored by git.
    paths=set(git(root,'diff','--name-only','-z','HEAD','--','data/h190').decode().split('\0'))
    paths.update(git(root,'ls-files','--others','-z','--','data/h190').decode().split('\0'))
    return sorted(x for x in paths if ALLOW.fullmatch(x) and (root/x).is_file() and not (root/x).is_symlink())

def verify_calendar(v,path,now):
    m=path.stem;obs=calendar._time(v['observed_at']);days=v['days']
    if (v['version']!=ar.VERSION or v['month']!=m or v['source_url']!=ar.CAL_URL or obs>now or
        not days or len(set(days))!=len(days) or any(ar._day(d)!=d or d[:7]!=m or d>obs.date().isoformat() for d in days)):
        raise ValueError('invalid calendar publication')
    return obs

def copy_public(source,target,paths,now):
    changed=[]
    # Process underlying calendar before its receipt. All paths are allowlisted.
    for rel in sorted(paths,key=lambda x:('calendar_checks/' in x,x)):
        if not ALLOW.fullmatch(rel):raise ValueError('non-public archive path')
        src=source/rel;dst=target/rel
        if src.is_symlink() or dst.is_symlink() or not src.resolve().is_relative_to(source.resolve()) or not dst.resolve().is_relative_to(target.resolve()):raise ValueError('unsafe path')
        if dst.exists() and dst.read_bytes()==src.read_bytes():continue
        v=ar._read(src)
        if '/calendar/' in rel:
            obs=verify_calendar(v,src,now)
            if dst.exists():
                old=ar._read(dst);old_obs=verify_calendar(old,dst,now)
                if not set(old['days']).issubset(v['days']):
                    if set(v['days']).issubset(old['days']) and obs<=old_obs:continue
                    raise ValueError('calendar conflict')
                if obs<=old_obs:
                    if v['days']==old['days']:continue
                    raise ValueError('calendar observation conflict')
        elif '/calendar_checks/' in rel:
            saved=ar._read(target/'data/h190/calendar'/(src.stem+'.json'))
            obs=calendar._time(v['observed_at'])
            if (v.get('version')!=calendar.VERSION or v.get('month')!=src.stem or v.get('source_url')!=ar.CAL_URL or
                v.get('calendar_sha256')!=ar._seal(saved)['sha256'] or v.get('days')!=saved['days'] or
                not calendar._time(saved['observed_at'])<=obs<=now):
                # Another collector may have advanced the underlying calendar.
                # Do not attach a receipt to a different generation.
                continue
            if dst.exists():
                old=ar._read(dst)
                if old.get('calendar_sha256')==v['calendar_sha256'] and calendar._time(old['observed_at'])>=obs:continue
        elif '/actions_r28/' in rel:
            from godpick_h258r28_actions import verify_receipt
            verify_receipt(src,now)
            if dst.exists():raise ValueError('corporate action receipt conflict')
        elif '/esb_r27/' in rel:
            from godpick_h258r27_evidence import verify_receipt
            verify_receipt(src,now)
            if dst.exists():raise ValueError('ESB receipt conflict')
        elif dst.exists():
            # Another H190 runner may have published identical market data with
            # a different observation stamp. Never replace the original file.
            old=ar._read(dst)
            if '/daily/' in rel and all(old.get(k)==v.get(k) for k in ('market','day','rows','source_url')):continue
            raise ValueError('immutable archive publication conflict')
        dst.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(src,dst);changed.append(rel)
    # Revalidate the combined archive, including all supplemental chains.
    _,_,_,errors=ar._index(target/'data/h190',asof=now)
    if errors:raise ValueError('combined public archive verification failed: '+str(len(errors)))
    # _index visits daily roots; reject orphan supplements as well.
    for rel in changed:
        if '/supplemental/' in rel or '/supplemental_more/' in rel:
            parts=Path(rel).parts;m=parts[3];d=Path(rel).name.removesuffix('.json.gz') if parts[2]=='supplemental' else parts[4]
            ar.quote_rows(target/'data/h190',m,d,now)
    return changed

def publish(root=ROOT):
    root=Path(root).resolve();paths=changed_paths(root)
    if not paths:return {'status':'NO_NEW_PUBLIC_ARCHIVE','published':0}
    # Bounded retry on remote main races. Each attempt starts from fresh main
    # and copies only the original verified source paths, never rebases business data.
    for attempt in range(2):
        git(root,'fetch','--no-tags','origin','+refs/heads/main:refs/remotes/origin/main')
        with tempfile.TemporaryDirectory(prefix='h258r22-') as tmp:
            dest=Path(tmp)/'main';git(root,'worktree','add','--detach',str(dest),'refs/remotes/origin/main')
            try:
                changed=copy_public(root,dest,paths,datetime.now(ar.TZ))
                if not changed:return {'status':'PUBLIC_ARCHIVE_ALREADY_PRESENT','published':0}
                git(dest,'add','-f','--',*changed)
                staged=set(git(dest,'diff','--cached','--name-only','-z').decode().strip('\0').split('\0'))
                if staged!=set(changed):raise ValueError('unexpected staged paths')
                git(dest,'-c','user.name=github-actions[bot]','-c','user.email=41898282+github-actions[bot]@users.noreply.github.com','commit','-m','data(H258R22): preserve verified public worker archive')
                sha=git(dest,'rev-parse','HEAD').decode().strip()
                try:git(dest,'push','origin','HEAD:refs/heads/main')
                except subprocess.CalledProcessError:continue
                git(root,'fetch','--no-tags','origin','+refs/heads/main:refs/remotes/origin/main')
                git(root,'merge-base','--is-ancestor',sha,'refs/remotes/origin/main')
                return {'status':'PUBLIC_ARCHIVE_CONFIRMED','published':len(changed)}
            finally:git(root,'worktree','remove','--force',str(dest))
    raise RuntimeError('public archive push conflict; no force push attempted')

if __name__=='__main__':
    try:print('H258R22 '+json.dumps(publish(),ensure_ascii=False),flush=True)
    except Exception as exc:
        # No remote URL, credential or subprocess output in logs.
        print('::error::H258R22 public archive publication pending: '+type(exc).__name__,flush=True);sys.exit(1)
