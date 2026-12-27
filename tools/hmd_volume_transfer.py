"""Finite joint-namespace pre-copy; never mounts, stops writers or deletes.

Run the frozen/tested artifact in a project-scoped resource-limited unit.
"""
import argparse
import base64
import collections
import datetime as dt
import gzip
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import stat
import subprocess
import sys
import time

LOCAL=Path('/srv/primus/historical-market-data')
VOLUME=Path('/mnt/primus_market_data_01/primus/historical-market-data')
ART=LOCAL/'state/volume_migration/20261110/checkpoint-first'
ROOTS=('storage','state/okx_historical')
GIB=1024**3


def record(path,doc):
    path=Path(path); temp=path.with_name(path.name+'.new')
    with temp.open('w') as f:
        json.dump(doc,f,sort_keys=True);f.write('\n');f.flush();os.fsync(f.fileno())
    os.replace(temp,path)


def gzwrite(path,doc):
    temp=Path(str(path)+'.new')
    with gzip.open(temp,'wt',encoding='utf8',compresslevel=1) as f:json.dump(doc,f,separators=(',',':'))
    with temp.open('rb') as f:os.fsync(f.fileno())
    os.replace(temp,path)


def gzread(path):
    with gzip.open(path,'rt',encoding='utf8') as f:return json.load(f)


def filekey(info):
    return [info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns,info.st_nlink]


def metadata(path,info):
    return dict(mode=stat.S_IMODE(info.st_mode),uid=info.st_uid,gid=info.st_gid,
        xattrs={name:base64.b64encode(os.getxattr(path,name,follow_symlinks=False)).decode()
                for name in sorted(os.listxattr(path,follow_symlinks=False))})


def inventory(root,guard=lambda:None):
    files={}; dirs={}; groups=collections.defaultdict(list); unique=0
    for rel in ROOTS:
        for base,children,names in os.walk(root/rel,followlinks=False):
            guard(); p=Path(base); s=p.lstat()
            if not stat.S_ISDIR(s.st_mode):raise RuntimeError('non-directory source')
            dirs[str(p.relative_to(root))]=metadata(p,s)
            for name in children:
                if (p/name).is_symlink():raise RuntimeError('symlink directory rejected')
            for name in names:
                child=p/name; info=child.lstat()
                if not stat.S_ISREG(info.st_mode):raise RuntimeError('symlink/special file rejected')
                relative=str(child.relative_to(root))
                key=(info.st_dev,info.st_ino)
                if not groups[key]:unique+=info.st_size
                groups[key].append(relative)
                files[relative]=dict(identity=filekey(info),meta=metadata(child,info))
    if unique>128*GIB:raise RuntimeError('128GiB unique scope cap')
    links=[]
    for paths in groups.values():
        count=files[paths[0]]['identity'][-1]
        if count!=len(paths):raise RuntimeError('external hardlinks outside joint copy set')
        if count>1:links.append(sorted(paths))
    return dict(files=files,dirs=dirs,links=sorted(links),unique_bytes=unique)


def sha(path,guard=lambda:None):
    digest=hashlib.sha256()
    with Path(path).open('rb') as f:
        while chunk:=f.read(8*1024**2):
            guard();digest.update(chunk)
    return digest.hexdigest()


def cpu():
    rel=next(line.split(':',2)[2] for line in Path('/proc/self/cgroup').read_text().splitlines()
             if line.startswith('0::'))
    p=Path('/sys/fs/cgroup')/rel.lstrip('/')/'cpu.stat'
    return int(dict(line.split() for line in p.read_text().splitlines())['usage_usec'])/1e6


class Budget:
    def __init__(self):
        p=ART/'transfer-limits.json'
        if p.exists():self.doc=json.loads(p.read_text())
        else:
            self.doc=dict(started_at=dt.datetime.now(dt.timezone.utc).isoformat(),
                deadline_epoch=time.time()+14400,spent_cpu_seconds=0,copied_bytes=0,hash_read_bytes=0)
            record(p,self.doc)
        self.start_cpu=cpu();self.last=0
    def guard(self):
        if time.monotonic()-self.last<1:return
        self.last=time.monotonic()
        if time.time()>self.doc['deadline_epoch'] or self.doc['spent_cpu_seconds']+cpu()-self.start_cpu>7200:
            raise RuntimeError('4h/7200CPU-s transfer envelope')
        for p in (LOCAL,VOLUME):
            if shutil.disk_usage(p).free<105*GIB or os.statvfs(p).f_favail<100000:
                raise RuntimeError('two-filesystem free/inode reserve')
    def hash(self,path):
        n=Path(path).stat().st_size
        if self.doc['hash_read_bytes']+n>512*GIB:raise RuntimeError('512GiB hash-read cap')
        # Charge before reading, including failed/volatile reads.
        self.doc['hash_read_bytes']+=n
        return sha(path,self.guard)
    def finish(self):
        self.doc['spent_cpu_seconds']+=max(0,cpu()-self.start_cpu)
        record(ART/'transfer-limits.json',self.doc)


def repair_top():
    for rel in ('storage','state','state/okx_historical','staging'):
        p=VOLUME/rel;os.chown(p,1000,1000);os.chmod(p,0o2750)
        subprocess.run(['/usr/bin/setfacl','-b','-k',str(p)],check=True)
        spec='u::rwx,g::r-x,o::---,d:u::rwx,d:g::r-x,d:o::---'
        if rel=='storage':spec+=',g:996:r-x,m::r-x,d:g:996:r-x,d:m::r-x'
        subprocess.run(['/usr/bin/setfacl','-m',spec,str(p)],check=True)


def rsync_paths(paths,label,budget,force=False):
    listing=ART/(label+'.files0')
    with listing.open('xb') as f:
        for relative in sorted(paths):
            if relative.startswith('/') or '..' in Path(relative).parts:
                raise RuntimeError('unsafe transfer path')
            f.write(os.fsencode(relative)+b'\0')
    argv=['/usr/bin/rsync','-aHAX','--numeric-ids','--relative','--no-recursive','--dirs',
        '--from0','--files-from='+str(listing),'--bwlimit=40960','--no-inc-recursive',
        '--stats','--info=progress2']
    if force:argv.append('--ignore-times')
    argv.extend([str(LOCAL)+'/',str(VOLUME)+'/'])
    record(ART/(label+'-command.json'),dict(argv=argv))
    log=ART/(label+'.log')
    with log.open('xb') as f:
        process=subprocess.Popen(argv,stdout=f,stderr=subprocess.STDOUT)
        try:
            while process.poll() is None:
                budget.guard()
                if log.stat().st_size>32*1024**2:raise RuntimeError('copy-log cap')
                time.sleep(1)
        except BaseException:
            process.terminate();process.wait(timeout=20);raise
    text=log.read_text(errors='replace')
    match=re.search(r'Total transferred file size: ([0-9,]+) bytes',text)
    if match:budget.doc['copied_bytes']+=int(match[1].replace(',',''))
    else:raise RuntimeError('copy accounting stats missing')
    if budget.doc['copied_bytes']>256*GIB:raise RuntimeError('256GiB copied-byte cap')
    if process.returncode not in (0,24):raise RuntimeError('rsync failed; retain private target/log')
    repair_top()
    return process.returncode


def verify_files(snapshot,budget,cache=None,strict=False):
    cache=cache or {};verified={};volatile=[];inodes={}
    for rel,entry in snapshot['files'].items():
        budget.guard();a=LOCAL/rel;b=VOLUME/rel
        try:
            left=filekey(a.stat());right=filekey(b.stat());prior=cache.get(rel)
            if left!=entry['identity']:raise RuntimeError('source changed')
            if prior and left==prior['source_identity'] and right==prior['target_identity']:
                digest=prior['sha256']
            else:
                identity=(left[0],left[1],right[0],right[1])
                if identity not in inodes:
                    src=budget.hash(a);dst=budget.hash(b)
                    if src!=dst:raise RuntimeError('source/target hash mismatch')
                    inodes[identity]=src
                digest=inodes[identity]
            if left!=filekey(a.stat()) or right!=filekey(b.stat()):
                raise RuntimeError('source/target changed during verification')
            if metadata(b,b.stat())!=entry['meta']:raise RuntimeError('file metadata/ACL/xattr mismatch')
            verified[rel]=dict(source_identity=left,target_identity=right,sha256=digest)
        except (FileNotFoundError,RuntimeError) as exc:
            # Resource failures must not be swallowed as ordinary volatility.
            budget.guard()
            if strict:raise
            volatile.append(dict(path=rel,reason=str(exc)))
    return verified,volatile


def precopy():
    pause=json.loads((ART/'pause-settled.json').read_text())
    if pause['status']!='PAUSE_SETTLED':raise RuntimeError('settled pause required')
    source_ledger=LOCAL/'state/okx_historical/phase_h07_derivatives30/20261005-20261103-v1/ledger.json'
    if sha(source_ledger)!=pause['settled_ledger_sha256']:raise RuntimeError('batch ledger changed after pause')
    subprocess.run(['/usr/bin/python3','-I','-B','/etc/primus-hmd-volume/guard.py','--check'],check=True)
    budget=Budget()
    try:
        snapshot=inventory(LOCAL,budget.guard)
        # Initial live copy excludes incomplete or potentially live control DBs.
        excluded=[p for p in snapshot['files'] if any(x in Path(p).name.lower()
            for x in ('.pending','.tmp','.sqlite','.db','.wal','-wal','-shm','.lock'))]
        paths=set(snapshot['dirs'])|set(snapshot['files']).difference(excluded)
        gzwrite(ART/'precopy-inventory.json.gz',snapshot)
        result=rsync_paths(paths,'precopy',budget)
        selected=dict(snapshot,files={p:v for p,v in snapshot['files'].items() if p not in excluded})
        cache,volatile=verify_files(selected,budget)
        gzwrite(ART/'verified-cache.json.gz',cache)
        record(ART/'precopy-result.json',dict(status='PRIVATE_PRECOPY_COMPLETE_NOT_CUTOVER',
            at=dt.datetime.now(dt.timezone.utc).isoformat(),files=len(snapshot['files']),
            dirs=len(snapshot['dirs']),unique_bytes=snapshot['unique_bytes'],
            verified_files=len(cache),deferred=excluded,volatile=volatile,
            rsync_exit=result,hardlink_groups=len(snapshot['links']),
            budget=budget.doc,canonical_changed=False,raw_deleted=0))
    finally:budget.finish()


def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--precopy',action='store_true',required=True)
    p.parse_args()
    if os.getuid()!=0 or os.environ.get('PRIMUS_HMD_CHECKPOINT_VOLUME_20261110_APPROVED')!='approved':
        raise SystemExit('fixed approved root transfer required')
    os.umask(0o027);precopy()


if __name__=='__main__':main()
