"""Inert T1 transport API: caller-supplied opener/authority/guard, no runner.

Only transport SHA/HTTP EOF is proved here, NEVER CSV/unit/ZIP-member quality.
No default network opener, auto retry, range append, release or raw deletion.
"""
import fcntl
import hashlib
import math
import os
from pathlib import Path
import re
import sqlite3
import time
from urllib.error import HTTPError

from .catalog import QualificationError, safe_download_url
from .history_ingest import encoded, exclusive_file
from .numeric_archive import sha, sync_dir
from .nonbook_archive_plan import SCOPES
from .supplement_plan import START, END, archive_buckets
from .catalog import bucket_ms
from .client import NoRedirect,retry_after_seconds
from .nonbook_deadline import effective_deadline

MIB = 1024**2
CEILINGS = dict(http_attempts=600, file_attempts=2, rest_crosscheck_attempts=24,
                response_bytes=2*1024**3, file_bytes=256*MIB)


def require(ok, reason):
    if not ok:
        raise QualificationError(reason)


def hex_id(value):
    return isinstance(value,str) and re.fullmatch(r'[a-f0-9]{64}',value)


def public_archive_opener():
    """Construct only; does not send IO. Future approved caller must opt in."""
    from urllib.request import ProxyHandler,build_opener
    return build_opener(ProxyHandler({}),NoRedirect())


class ArchiveDownloads:
    """One private externally approved packet, identity/quotas survive reopening.

    reserve_external charges catalog/crosschecks to the SAME cumulative quota.
    Those reservations are conservatively retained; the future HTTP adapter
    must bound its body accordingly. This API is not a packet execution grant.
    """
    def __init__(self, root, tasks, *, packet_sha256, inventory_sha256, limits,
                 deadline_epoch, clock_domain, guard, clock=time.time,
                 monotonic=time.monotonic, sleep=time.sleep, deadline_amendment=None):
        require(hex_id(packet_sha256) and hex_id(inventory_sha256), 'T1_AUTHORITY_IDENTITY')
        require(set(limits) == set(CEILINGS)|{'interval_seconds'} and all(
            type(limits[k]) is int and 0 < limits[k] <= cap for k,cap in CEILINGS.items())
            and type(limits['interval_seconds']) in (float,int)
            and 1.01 <= limits['interval_seconds'] <= 60, 'T1_TRANSPORT_LIMITS')
        require(type(deadline_epoch) in (float,int) and math.isfinite(deadline_epoch)
            and 0 < deadline_epoch <= clock()+5400 and isinstance(clock_domain,str)
            and 0 < len(clock_domain) <= 100, 'T1_DEADLINE_OR_CLOCK_DOMAIN')
        require(isinstance(tasks,list) and 1 <= len(tasks) <= 248, 'T1_TASK_CAP')
        days = {int(bucket_ms(str(day),'1')) for day in archive_buckets(START,END,module='1')}
        selected,slots = {},set()
        for task in tasks:
            require(isinstance(task,dict) and set(task) == {'logical_file_key','module','inst_type',
                'scope','bucket_ms','filename','url_sha256'} and hex_id(task['logical_file_key'])
                and hex_id(task['url_sha256']) and task['module'] in SCOPES
                and (task['inst_type'],task['scope']) in SCOPES[task['module']]
                and type(task['bucket_ms']) is int and task['bucket_ms'] in days
                and isinstance(task['filename'],str) and 0 < len(task['filename']) <= 200
                and not any(c in task['filename'] for c in '/\\\x00')
                and task['filename'] not in {'.','..'}, 'T1_TASK_SCOPE_OR_LOCATOR')
            require(task['logical_file_key'] not in selected, 'T1_DUPLICATE_TASK')
            slot=(task['module'],task['inst_type'],task['scope'],task['bucket_ms'])
            require(slot not in slots, 'T1_DUPLICATE_FILE_DAY')
            slots.add(slot)
            selected[task['logical_file_key']] = dict(task)
        binding = hashlib.sha256(encoded(dict(schema='t1-download-journal-v1',packet=packet_sha256,
            inventory=inventory_sha256,tasks=selected,limits=limits,deadline=deadline_epoch,
            clock_domain=clock_domain))).hexdigest()
        active_deadline = effective_deadline(deadline_epoch,deadline_amendment,
            packet_sha256=packet_sha256,inventory_sha256=inventory_sha256,now=clock())
        root = Path(root).absolute()
        require(root.resolve() == root and not root.is_symlink(), 'T1_PRIVATE_ROOT_SYMLINK')
        guard();root.mkdir(parents=True,exist_ok=True)
        self.root,self.limits,self.deadline,self.guard = root,dict(limits),active_deadline,guard
        self.clock,self.monotonic,self.sleep = clock,monotonic,sleep
        self.lock = os.fdopen(os.open(root/'writer.lock',os.O_CREAT|os.O_RDWR|os.O_NOFOLLOW,0o640),'r+')
        self.db = None
        try:
            fcntl.flock(self.lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            require(not (root/'downloads.sqlite').is_symlink(), 'T1_LEDGER_SYMLINK')
            self.db = sqlite3.connect(root/'downloads.sqlite',timeout=0)
            self.db.row_factory = sqlite3.Row
            self.db.executescript('''PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;
                PRAGMA page_size=4096; PRAGMA max_page_count=2048;
                PRAGMA cache_size=-2048; PRAGMA temp_store=FILE;
                CREATE TABLE IF NOT EXISTS meta(binding TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS tasks(k TEXT PRIMARY KEY,spec TEXT NOT NULL,state TEXT NOT NULL,
                    attempt INTEGER,raw_sha TEXT,raw_bytes INTEGER,receipt_sha TEXT);
                CREATE TABLE IF NOT EXISTS attempts(id INTEGER PRIMARY KEY,k TEXT,purpose TEXT NOT NULL,
                    reserved INTEGER NOT NULL,actual INTEGER,status TEXT NOT NULL,started REAL NOT NULL,
                    retry_not_before REAL NOT NULL DEFAULT 0);
            ''')
            old = self.db.execute('SELECT binding FROM meta').fetchall()
            if not old:
                require(not self.db.execute('SELECT 1 FROM tasks UNION ALL SELECT 1 FROM attempts').fetchone(),
                        'T1_UNBOUND_EXISTING_LEDGER')
                with self.db:
                    self.db.execute('INSERT INTO meta VALUES (?)',(binding,))
                    self.db.executemany("INSERT INTO tasks VALUES (?,?,'PENDING',NULL,NULL,NULL,NULL)",
                        [(key,encoded(task).decode()) for key,task in selected.items()])
            else:
                require(len(old)==1 and old[0][0] == binding, 'T1_IMMUTABLE_PACKET_BINDING_CHANGED')
            saved = dict(self.db.execute('SELECT k,spec FROM tasks'))
            require(saved == {key:encoded(task).decode() for key,task in selected.items()}, 'T1_TASK_LEDGER_CHANGED')
            for name in ('partial','blobs','receipts'):
                path = root/name
                require(not path.is_symlink(), 'T1_PRIVATE_DIRECTORY_SYMLINK')
                path.mkdir(exist_ok=True)
            sync_dir(root)
        except BaseException:
            self.close();raise

    def close(self):
        if self.db is not None:self.db.close()
        self.lock.close()

    def __enter__(self):return self
    def __exit__(self,*_):self.close()

    def _guard(self):
        self.guard()
        require(self.root.resolve()==self.root and all(not (self.root/name).is_symlink()
            for name in ('partial','blobs','receipts')), 'T1_PRIVATE_DIRECTORY_CHANGED')
        require(math.isfinite(self.clock()) and self.clock() < self.deadline, 'T1_PACKET_DEADLINE')

    def summary(self):
        row = self.db.execute('SELECT count(*),coalesce(sum(reserved),0),coalesce(sum(actual),0) FROM attempts').fetchone()
        return dict(http_attempts=row[0],response_charged_bytes=row[1],response_actual_bytes=row[2],
            unknown_response_attempts=self.db.execute('SELECT count(*) FROM attempts WHERE actual IS NULL').fetchone()[0],
            response_actual_bytes_are_known_only=True,
            captured_files=self.db.execute("SELECT count(*) FROM tasks WHERE state='CAPTURED'").fetchone()[0],
            consumer_released=False,raw_deleted=0,prior_budgets_reset=False)

    def _reserve(self,purpose,max_bytes,key=None):
        self._guard()
        require(purpose in {'archive','catalog','rest_crosscheck'} and type(max_bytes) is int
                and 0 < max_bytes <= (self.limits['file_bytes'] if purpose=='archive' else 2*MIB), 'T1_REQUEST_RESERVATION')
        last = self.db.execute('SELECT max(started) FROM attempts').fetchone()[0]
        if last is not None:
            require(self.monotonic() >= last, 'T1_MONOTONIC_DOMAIN_CHANGED')
            retry_at=self.db.execute('SELECT max(retry_not_before) FROM attempts').fetchone()[0]
            wakeup = max(math.nextafter(last+self.limits['interval_seconds'],math.inf),retry_at)
            waits=0
            while (wait := wakeup-self.monotonic()) > 0:
                waits+=1;require(waits<=128, 'T1_RATE_CLOCK_NOT_ADVANCING')
                self._guard()
                require(self.clock()+wait < self.deadline, 'T1_RATE_WAIT_EXCEEDS_DEADLINE')
                self.sleep(min(wait,1.0))
        self._guard();used = self.summary()
        reserve = min(max_bytes+1,self.limits['response_bytes']-used['response_charged_bytes'])
        require(used['http_attempts'] < self.limits['http_attempts'] and reserve > 1, 'T1_CUMULATIVE_HTTP_OR_BYTES')
        if purpose=='archive':
            require(key is not None and self.db.execute('SELECT 1 FROM tasks WHERE k=?',(key,)).fetchone(), 'T1_UNKNOWN_TASK')
            count = self.db.execute("SELECT count(*) FROM attempts WHERE k=? AND purpose='archive'",(key,)).fetchone()[0]
            require(count < self.limits['file_attempts'], 'T1_FILE_ATTEMPT_CAP')
        elif purpose=='rest_crosscheck':
            count = self.db.execute("SELECT count(*) FROM attempts WHERE purpose='rest_crosscheck'").fetchone()[0]
            require(count < self.limits['rest_crosscheck_attempts'], 'T1_CROSSCHECK_CAP')
        with self.db:
            ident = self.db.execute('INSERT INTO attempts(k,purpose,reserved,actual,status,started) VALUES (?,?,?,NULL,?,?)',
                (key,purpose,reserve,'RESERVED',self.monotonic())).lastrowid
            if purpose=='archive':
                self.db.execute("UPDATE tasks SET state='IN_FLIGHT',attempt=? WHERE k=?",(ident,key))
        return ident,reserve-1

    def reserve_external(self,purpose,*,max_bytes):
        """Before any future catalog/REST IO; conservative charge never refunded.

        Return effective body cap, not requested cap. The future approved adapter
        must honor it, persist source bytes/receipt and use no independent quota.
        """
        require(purpose in {'catalog','rest_crosscheck'}, 'T1_EXTERNAL_PURPOSE')
        return self._reserve(purpose,max_bytes)

    def capture(self,key,url,*,opener,fault=lambda point:None):
        """ONE attempt, no automatic retry or append. Signed URL stays in RAM."""
        self._guard()
        row = self.db.execute('SELECT * FROM tasks WHERE k=?',(key,)).fetchone()
        require(row is not None, 'T1_UNKNOWN_TASK')
        if row['state'] in {'RAW_FSYNCED','CAPTURED'}:return self.recover(key)
        require(row['state'] in {'PENDING','FAILED_RETAINED'}, 'T1_UNCLEAN_ATTEMPT_REQUIRES_REVIEW')
        safe_download_url(url)
        import json
        task = json.loads(row['spec'])
        require(hashlib.sha256(url.encode()).hexdigest() == task['url_sha256'], 'T1_CATALOG_URL_PIN_CHANGED')
        ident,cap = self._reserve('archive',self.limits['file_bytes'],key)
        partial = self.root/'partial'/f'{key}-{ident:04d}.part'
        try:
            fault('after_reservation')
            from urllib.request import Request
            request = Request(url,headers={'Accept-Encoding':'identity','Accept':'application/zip, application/octet-stream',
                'User-Agent':'primus-hmd-t1-preparation/1'},method='GET')
            with opener.open(request,timeout=min(20,self.deadline-self.clock())) as response:
                self._guard()
                require(response.status==200, 'T1_NON200_NOT_CONFIRMED_EMPTY')
                headers = response.headers
                require(headers.get('Content-Encoding','identity').lower() == 'identity'
                    and not headers.get('Content-Range') and headers.get_content_type() in {
                        'application/zip','application/x-zip-compressed','application/octet-stream','binary/octet-stream'},
                    'T1_RESPONSE_ENCODING_OR_MIME')
                size = headers.get('Content-Length','')
                require(re.fullmatch(r'[0-9]{1,12}',size) and 0 < int(size) <= cap, 'T1_DECLARED_BODY_CAP')
                length,total,digest = int(size),0,hashlib.sha256()
                with partial.open('xb') as target:
                    try:
                        while total < length:
                            self._guard();asked=min(256*1024,length-total)
                            block=response.read(asked)
                            require(isinstance(block,bytes) and 0 < len(block) <= asked, 'T1_TRUNCATED_OR_UNBOUNDED_BODY')
                            target.write(block);digest.update(block);total+=len(block)
                        require(response.read(1) == b'', 'T1_HTTP_EOF_EXTRA_BYTES')
                    finally:
                        target.flush();os.fsync(target.fileno())
                with partial.open('rb') as stream:
                    require(stream.read(4) in {b'PK\x03\x04',b'PK\x05\x06'}, 'T1_NOT_ZIP_TRANSPORT')
                sync_dir(partial.parent)
            fault('after_http_eof')
        except BaseException as exc:
            retry,review=0,False
            if isinstance(exc,HTTPError):
                try:
                    retry=retry_after_seconds(exc.headers.get('Retry-After'))
                    review=retry>60
                except QualificationError:
                    review=True
            with self.db:
                self.db.execute("UPDATE attempts SET status='FAILED_RESERVATION_RETAINED',retry_not_before=? WHERE id=?",
                    (self.monotonic()+(retry if not review else 5401),ident))
                self.db.execute('UPDATE tasks SET state=? WHERE k=?',
                    ('REVIEW_REQUIRED' if review else 'FAILED_RETAINED',key))
            if isinstance(exc,(QualificationError,KeyboardInterrupt,SystemExit)):raise
            # Never expose an HTTPError/URL/transport exception containing query credentials.
            code = f'HTTP_{exc.code if type(exc.code) is int else "UNKNOWN"}' if isinstance(exc,HTTPError) else type(exc).__name__
            if isinstance(exc,HTTPError):exc.close()
            raise QualificationError('T1_TRANSPORT_STOP_'+code) from None
        with self.db:
            self.db.execute("UPDATE attempts SET reserved=?,actual=?,status='RECEIVED_EOF' WHERE id=?",(total,total,ident))
            self.db.execute("UPDATE tasks SET state='RAW_FSYNCED',raw_sha=?,raw_bytes=? WHERE k=?",(digest.hexdigest(),total,key))
        fault('after_expected_sha')
        return self.recover(key,fault=fault)

    def recover(self,key,*,fault=lambda point:None):
        """Exact task-bound raw/receipt only, no GET/orphan scan/quota reset."""
        self._guard()
        row = self.db.execute('SELECT * FROM tasks WHERE k=?',(key,)).fetchone()
        require(row is not None and row['state'] in {'RAW_FSYNCED','CAPTURED'}
            and hex_id(row['raw_sha']) and type(row['raw_bytes']) is int
            and 0 < row['raw_bytes'] <= self.limits['file_bytes'], 'T1_NO_SEALED_RAW_CHECKPOINT')
        partial=self.root/'partial'/f"{key}-{row['attempt']:04d}.part"
        blob=self.root/'blobs'/(row['raw_sha']+'.zip')
        source=blob if blob.exists() else partial
        require(not source.is_symlink() and source.is_file() and source.stat().st_size == row['raw_bytes']
            and sha(source)==row['raw_sha'], 'T1_RAW_CHECKPOINT_HASH_OR_SIZE')
        require(row['state']!='CAPTURED' or source==blob, 'T1_COMPLETED_BLOB_MISSING')
        if not blob.exists():
            os.rename(partial,blob);sync_dir(blob.parent);sync_dir(partial.parent)
        fault('after_blob_rename')
        receipt = dict(status='TRANSPORT_CAPTURED_NOT_SOURCE_QUALIFIED',logical_file_key=key,
            attempt=row['attempt'],path=str(blob.relative_to(self.root)),content_sha256=row['raw_sha'],
            bytes=row['raw_bytes'],http_eof_checked=True,full_member_crc_checked=False,
            schema_units_qualified=False,consumer_released=False,raw_deleted=0)
        path=self.root/'receipts'/f"{key}-{row['attempt']:04d}.json"
        if row['state']=='CAPTURED':
            require(not path.is_symlink() and path.is_file() and path.stat().st_size==len(encoded(receipt))
                and sha(path)==row['receipt_sha']
                and path.read_bytes()==encoded(receipt), 'T1_COMPLETED_RECEIPT_CHANGED')
        else:
            exclusive_file(path,encoded(receipt));fault('after_receipt_fsync')
            with self.db:
                self.db.execute("UPDATE tasks SET state='CAPTURED',receipt_sha=? WHERE k=?",(sha(path),key))
        return receipt
