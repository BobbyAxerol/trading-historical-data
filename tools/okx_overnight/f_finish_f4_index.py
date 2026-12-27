"""Copy ONCE the immutable venue index; append bounded qualified tail refs.

No old market shard is copied, linked, rewritten or removed. Original SQLite
backup preserves all four tables, including the entire old universe. This is
PRIVATE metadata assembly, not physical source/reader/user/CAS authority.
Caller owes original audited projection + frozen public overlap + exact native
tail readback and a unified old/new shadow before any consumer publication.
"""
import hashlib
from contextlib import closing
import os
from pathlib import Path
import re
import sqlite3
import stat

from collectors.okx.venue_bars import DAY,require
from collectors.okx.venue_journal import encoded
from loaders.okx_liquidity import _path
from loaders.okx_venue import OHLCV_ID,DAILY_ID,METRICS_ID
from tools.okx_overnight.f_finish_f4_canonical import validate_tail

MIB=1024**2
TABLES={
    'series':('id','market','instrument','kind','interval','rows','first_ms','last_ms',
        'base','quote','expiry_ms','source_complete','source_disposition'),
    'parts':('series_id','path','sha','bytes','rows','first_ms','last_ms'),
    'coverage':('series_id','start_ms','end_ms','expected','observed','missing'),
    'universe':('preset','effective_from_ms','effective_to_ms','instrument','ranking_day_ms','proof_verified'),
}
CAPS={'series':1000,'parts':150000,'coverage':4096000,'universe':2000000}


def signature(info):return info.st_dev,info.st_ino,info.st_size,info.st_mtime_ns,info.st_ctime_ns


def hash_file(path,*,expected_size,expected_sha=None,maximum,guard,charge):
    """Bounded streaming hash through original physical nonblocking FD."""
    require(type(expected_size) is int and 0<expected_size<=maximum,'F4_INDEX_BOUNDED_FILE_SIZE')
    if expected_sha is not None:
        require(type(expected_sha) is str and re.fullmatch('[0-9a-f]{64}',expected_sha),
            'F4_INDEX_EXACT_EXPECTED_HASH')
    path=Path(path);guard();charge('read_bytes',expected_size)
    fd=os.open(path,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK)
    try:
        before=os.fstat(fd)
        require(stat.S_ISREG(before.st_mode) and before.st_size==expected_size
            and path.resolve()==path,'F4_INDEX_PHYSICAL_REGULAR_EXACT_SIZE')
        digest=hashlib.sha256();count=0
        while True:
            guard();block=os.read(fd,min(MIB,expected_size-count+1))
            if not block:break
            count+=len(block);require(count<=expected_size,'F4_INDEX_FILE_GREW_DURING_HASH');digest.update(block)
        require(count==expected_size and signature(before)==signature(os.fstat(fd))
            ==signature(path.stat(follow_symlinks=False)),'F4_INDEX_UNCHANGED_ORIGINAL_FD_AND_PATH')
        value=digest.hexdigest()
        require(expected_sha is None or value==expected_sha,'F4_INDEX_ORIGINAL_PHYSICAL_HASH')
        return value,signature(before)
    finally:os.close(fd)


def _schema(db):
    rows=db.execute("SELECT type,name FROM sqlite_schema WHERE type IN ('table','view','trigger')").fetchall()
    require(set(rows)=={('table',name) for name in TABLES},'F4_INDEX_EXACT_ORIGINAL_FOUR_TABLES_NO_TRIGGERS')
    for table,columns in TABLES.items():
        require(tuple(row[1] for row in db.execute('PRAGMA table_info('+table+')'))==columns,
            'F4_INDEX_EXACT_ORIGINAL_COLUMNS')
    counts={table:db.execute('SELECT count(*) FROM (SELECT 1 FROM '+table+' LIMIT ?)',
        (CAPS[table]+1,)).fetchone()[0] for table in TABLES}
    require(all(type(value) is int and 0<=value<=CAPS[key] for key,value in counts.items())
        and counts['series']>0 and counts['parts']>0,'F4_INDEX_BOUNDED_OLD_METADATA_CARDINALITY')
    return counts


class TailIndex:
    """One private candidate per already released dataset per finite cycle.

    Constructor never authenticates supplied CURRENT/predecessor/certificates.
    It pins the nominated immutable bytes and preserves all their metadata.
    A helper-success/certificate hash alone never admits network or release.
    ranking_day_ms opts in to exactly ONE new daily bar per product and all
    six next-day presets, requiring EVERY eligible released USDT product.
    Default mode preserves old membership without claiming it was extended.
    """
    def __init__(self,storage,root,*,dataset_id,snapshot_sha256,index,prefix,guard,charge,
                 ranking_day_ms=None,rotating_daily=False):
        self.db=None;self.closed=False;self.touched={};self.part_identities={};self.highwater=0
        self._membership=None;self._membership_failed=False
        self._rotation=None;self._rotation_report=None
        require(type(rotating_daily) is bool and not (rotating_daily and ranking_day_ms is not None)
            and (not rotating_daily or dataset_id==DAILY_ID),
            'F4_INDEX_ROTATION_ONLY_DAILY_AND_NOT_FINITE_ONE_DAY_MODE')
        require(callable(guard) and callable(charge),'F4_INDEX_MANDATORY_ORIGINAL_METERS')
        self.guard,self.charge=guard,charge;guard()
        require(dataset_id in {OHLCV_ID,DAILY_ID,METRICS_ID} and type(snapshot_sha256) is str
            and re.fullmatch('[0-9a-f]{64}',snapshot_sha256),'F4_INDEX_EXACT_EXISTING_DATASET_SNAPSHOT')
        family='metrics' if dataset_id==METRICS_ID else 'ohlcv'
        base=f'crypto/okx/{family}/dataset={dataset_id}/'
        require(type(prefix) is str and re.fullmatch(re.escape(base)+r'snapshot=[A-Za-z0-9_-]{1,128}',prefix),
            'F4_INDEX_EXACT_NEW_DATASET_PREFIX')
        self.storage,self.root=Path(storage),Path(root)
        require(all(path.is_absolute() and path.resolve()==path and path.is_dir()
                    and not path.is_symlink() for path in (self.storage,self.root))
            and self.storage.stat().st_dev==self.root.stat().st_dev and self.root!=self.storage
            and self.storage not in self.root.parents,'F4_INDEX_PRIVATE_SAME_VOLUME_NONCANONICAL_ROOT')
        require(type(index) is dict and set(index)=={'path','sha256','bytes'}
            and type(index['path']) is str and index['path'].startswith(base)
            and index['path'].endswith('/index.sqlite') and len(index['path'])<=512,
            'F4_INDEX_PINNED_PRIOR_PUBLIC_REFERENCE')
        self.dataset_id,self.snapshot,self.old_index,self.prefix=dataset_id,snapshot_sha256,dict(index),prefix
        self.source=_path(self.storage,index['path'])
        require(self.source.stat().st_dev==self.storage.stat().st_dev,'F4_INDEX_OLD_PHYSICAL_SAME_VOLUME')
        _,self.source_identity=hash_file(self.source,expected_size=index['bytes'],expected_sha=index['sha256'],
            maximum=256*MIB,guard=guard,charge=charge)
        self.folder=self.root/prefix
        require(not self.folder.exists(),'F4_INDEX_NEW_PRIVATE_GENERATION_ONLY')
        self.folder.mkdir(mode=0o700,parents=True);self.path=self.folder/'index.sqlite'
        require(self.folder.resolve()==self.folder and self.folder.stat().st_dev==self.source_identity[0],
            'F4_INDEX_NEW_PHYSICAL_GENERATION_ON_SAME_VOLUME')
        fd=os.open(self.path,os.O_RDWR|os.O_CREAT|os.O_EXCL|os.O_NOFOLLOW,0o600);os.close(fd)
        try:
            self.db=sqlite3.connect(self.path)
            with closing(sqlite3.connect(self.source.as_uri()+'?mode=ro&immutable=1',uri=True)) as previous:
                previous.execute('PRAGMA query_only=ON');previous.execute('PRAGMA cache_size=-4096')
                self.counts=_schema(previous)
                page_size=previous.execute('PRAGMA page_size').fetchone()[0]
                require(type(page_size) is int and 512<=page_size<=65536 and page_size&(page_size-1)==0,
                    'F4_INDEX_ORIGINAL_NATIVE_PAGE_SIZE')
                self._unchanged()
                def progress(status,remaining,total):
                    guard();require(status in {sqlite3.SQLITE_OK,sqlite3.SQLITE_DONE}
                        and 0<=remaining<=total and total*page_size==index['bytes'],
                        'F4_INDEX_BOUNDED_ORIGINAL_IMMUTABLE_BACKUP')
                charge('read_bytes',index['bytes']);previous.backup(self.db,pages=256,progress=progress)
            self.db.execute('PRAGMA journal_mode=DELETE');self.db.execute('PRAGMA synchronous=FULL')
            self.db.execute('PRAGMA cache_size=-4096');self.db.execute('PRAGMA temp_store=FILE')
            require(_schema(self.db)==self.counts and self.db.execute('PRAGMA integrity_check').fetchall()==[('ok',)],
                'F4_INDEX_ORIGINAL_ALL_FOUR_TABLES_COPIED_ONCE')
            if ranking_day_ms is not None:
                require(dataset_id==DAILY_ID,'F4_INDEX_MEMBERSHIP_ONLY_DAILY_DATASET')
                from tools.okx_overnight.f_finish_f4_membership import DailyMembership
                series=self.db.execute('SELECT market,instrument,kind,interval,base,quote,expiry_ms '
                    'FROM series ORDER BY id LIMIT 1001').fetchall()
                self.charge('read_bytes',len(encoded(series)))
                self._membership=DailyMembership(ranking_day_ms,series)
            if rotating_daily:
                from tools.okx_overnight.f4_daily_rotation import DailyRotation
                self._rotation=DailyRotation(self.db,guard=guard,charge=charge)
            self._unchanged();self._account()
        except BaseException:
            if self.db is not None:self.db.close();self.db=None
            raise

    def _unchanged(self):
        self.guard();require(signature(self.source.stat(follow_symlinks=False))==self.source_identity
            and self.source.resolve()==self.source,'F4_INDEX_PRIOR_PUBLIC_INDEX_CHANGED')
        for relative,identity in self.part_identities.items():
            path=self.root/relative
            require(path.resolve()==path and signature(path.stat(follow_symlinks=False))==identity,
                'F4_INDEX_NEW_READBACK_SHARD_CHANGED_AFTER_INDEXING')

    def _account(self):
        size=sum(path.stat().st_size for path in (self.path,Path(str(self.path)+'-journal')) if path.exists())
        if size>self.highwater:self.charge('output_bytes',size-self.highwater);self.highwater=size
        self.guard()

    def append(self,windows,rows,*,certificate,overlap,shard):
        """Append ONE exact new tail; no unqualified source/overlap authority."""
        require(all(w.bootstrap is None for w in windows),
            'F4_INDEX_CONTIGUOUS_APPEND_CANNOT_ACCEPT_A_BOOTSTRAP')
        return self._append(windows,rows,certificate=certificate,overlap=overlap,shard=shard)

    def append_bootstrap(self,windows,rows,*,certificate,source_proof,shard):
        """One separately source-audited metrics island, never a fake overlap.

        Current raw/native/grid/wire audits and the actual old SDK tail are
        produced by prepare_bootstrap(). Metadata alone is not publication.
        """
        from tools.okx_overnight.f4gap_bootstrap import gap
        first=windows[0];first.request()
        require(self.dataset_id==METRICS_ID and all(w.bootstrap==first.bootstrap for w in windows)
            and first.bootstrap is not None and type(source_proof) is dict
            and source_proof.get('status')=='F4GAP_INDEPENDENT_SOURCE_AND_PINNED_OLD_TAIL_NOT_RELEASE'
            and source_proof.get('gap')==gap(first)
            and source_proof.get('group_sha256')==validate_tail(windows,rows)['group_sha256']
            and source_proof.get('snapshot_sha256')==self.snapshot
            and source_proof.get('coverage_certificate_sha256')==first.frontier.certificate_sha256
            and source_proof.get('new_rows')==len(rows)==72
            and source_proof.get('overlap_rows')==0
            and source_proof.get('consumer_released') is False,
            'F4GAP_EXACT_INDEPENDENT_AUDIT_NOT_SUPPLIED_OVERLAP_SUCCESS')
        return self._append(windows,rows,certificate=certificate,overlap=source_proof,shard=shard,
            bootstrap=source_proof['gap'])

    def _append(self,windows,rows,*,certificate,overlap,shard,bootstrap=None):
        require(self.db is not None and not self.closed,'F4_INDEX_SAME_OPEN_CANDIDATE')
        self._unchanged();shape=validate_tail(windows,rows);first=windows[0];frontier=first.frontier
        if self._membership is not None:
            require(len(rows)==1 and rows[0]['time']==self._membership.ranking_day_ms,
                'F4_INDEX_MEMBERSHIP_ONE_DAY_TAIL_ONLY_NO_UNRANKED_MULTI_DAY_EXTENSION')
        require(shape['dataset_id']==self.dataset_id and frontier.snapshot_sha256==self.snapshot
            and certificate.get('schema')=='HMD_F4_PINNED_PUBLIC_BOUNDED_TAIL_V1'
            and hashlib.sha256(encoded(certificate)).hexdigest()==frontier.certificate_sha256
            and certificate.get('snapshot_sha256')==self.snapshot and certificate.get('index')==self.old_index,
            'F4_INDEX_EXACT_FROZEN_OLD_CERTIFICATE_NOT_LATEST_OR_ACCEPTANCE')
        require(overlap.get('status')==('F4_PRIVATE_EXACT_PROJECTED_OVERLAP_NOT_RELEASE' if bootstrap is None
                else 'F4GAP_INDEPENDENT_SOURCE_AND_PINNED_OLD_TAIL_NOT_RELEASE')
            and overlap.get('snapshot_sha256')==self.snapshot
            and overlap.get('coverage_certificate_sha256')==frontier.certificate_sha256
            and overlap.get('new_rows')==len(rows) and type(overlap.get('overlap_rows')) is int
            and (overlap['overlap_rows']>0 if bootstrap is None else overlap['overlap_rows']==0)
            and overlap.get('consumer_released') is False,
            'F4_INDEX_EXACT_RECONCILED_OVERLAP_CONTEXT_NOT_SOURCE_AUTHORITY')
        inst=frontier.instrument;interval=rows[0]['interval'];key=(inst.inst_type,inst.inst_id,shape['kind'],interval)
        require(key not in self.touched,'F4_INDEX_ONE_TAIL_PER_NATIVE_SERIES_PER_CANDIDATE')
        old=self.db.execute('SELECT id,rows,first_ms,last_ms,base,quote,expiry_ms,source_complete,source_disposition '
            'FROM series WHERE market=? AND instrument=? AND kind=? AND interval=?',key).fetchall()
        require(len(old)==1 and list(old[0])==certificate.get('series_summary')
            and old[0][3]+frontier.validate()==frontier.certified_end_ms
            and tuple(old[0][4:7])==(inst.base,inst.quote,inst.expiry_ms),
            'F4_INDEX_OLD_SERIES_AND_CERTIFIED_END_EXACT_NO_TRUNCATION')
        sid=old[0][0]
        if bootstrap is not None:
            require('SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' not in old[0][8]
                and self.db.execute('SELECT 1 FROM coverage WHERE series_id=? AND end_ms>? LIMIT 1',
                    (sid,frontier.certified_end_ms)).fetchone() is None,
                'F4GAP_ONE_ISLAND_ONLY_NO_EXISTING_BOOTSTRAP_OR_HIDDEN_NEW_INTERVAL')
        require(shard.get('group_sha256')==shape['group_sha256'] and shard.get('native_codec_validated') is True
            and shard.get('amount_scale')==shape['amount_scale'] and shard.get('rows')==len(rows)
            and (shard.get('first_ms'),shard.get('last_ms'))==(rows[0]['time'],rows[-1]['time'])
            and shard.get('consumer_released') is False and shard.get('old_rows_rewritten')==0
            and type(shard.get('relative_path')) is str
            and re.fullmatch(r'[A-Za-z0-9_-]{1,128}/part-[0-9]{8}\.parquet',shard['relative_path']),
            'F4_INDEX_EXACT_NEW_TYPED_TAIL_READBACK_CONTEXT')
        relative=self.prefix+'/'+shard['relative_path'];path=self.root/relative
        require(path.resolve()==path and path.stat().st_dev==self.source_identity[0],
            'F4_INDEX_NEW_PRIVATE_TAIL_PHYSICAL_SAME_VOLUME')
        _,identity=hash_file(path,expected_size=shard.get('bytes'),expected_sha=shard.get('sha256'),
            maximum=16*MIB,guard=self.guard,charge=self.charge)
        require(self.db.execute('SELECT 1 FROM parts WHERE path=? LIMIT 1',(relative,)).fetchone() is None,
            'F4_INDEX_NEW_PART_PATH_NEVER_REPLACES_AN_OLD_REFERENCE')
        start,end=first.new_start_ms,first.end_ms;step=frontier.validate()
        prior=self.db.execute('SELECT rowid,start_ms,end_ms,expected,observed,missing FROM coverage '
            'WHERE series_id=? ORDER BY end_ms DESC LIMIT 1',(sid,)).fetchone()
        require(prior is not None and prior[2]<=start,'F4_INDEX_NEW_COVERAGE_CANNOT_OVERLAP_OLD_INTERVAL')
        with self.db:
            self.db.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',
                (sid,relative,shard['sha256'],shard['bytes'],len(rows),rows[0]['time'],rows[-1]['time']))
            if prior[2]==start and prior[5]==0 and prior[3]==prior[4]==(prior[2]-prior[1])//step:
                self.db.execute('UPDATE coverage SET end_ms=?,expected=expected+?,observed=observed+? WHERE rowid=?',
                    (end,len(rows),len(rows),prior[0]))
            else:
                require(self.db.execute('SELECT count(*) FROM coverage WHERE series_id=?',(sid,)).fetchone()[0]<4096,
                    'F4_INDEX_PUBLIC_COVERAGE_INTERVAL_CAP_NO_GAP_BRIDGING')
                self.db.execute('INSERT INTO coverage VALUES(?,?,?,?,?,?)',(sid,start,end,len(rows),len(rows),0))
            disposition=('SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' if bootstrap is not None
                or 'SOURCE_UNRESOLVED_BETWEEN_ACCEPTED_INTERVALS' in old[0][8]
                else 'PRESERVED_PRIOR_PLUS_EXACT_TAIL_NOT_FULL_HISTORY')
            self.db.execute('UPDATE series SET rows=rows+?,last_ms=?,source_complete=0,source_disposition=? WHERE id=?',
                (len(rows),rows[-1]['time'],disposition,sid))
            self._account()
        self.part_identities[relative]=identity
        self.touched[key]=dict(series_id=sid,old_rows=old[0][1],new_rows=len(rows),old_first_ms=old[0][2],
            first_new_ms=start,last_new_ms=rows[-1]['time'],group_sha256=shape['group_sha256'])
        if self._membership is not None:
            try:
                series=(*key,inst.base,inst.quote,inst.expiry_ms)
                if self._membership.eligible(series):
                    # ONE nominated closed day, not 1000 x 300 daily rows.
                    # These exact rows have already passed original projection,
                    # overlap, typed-readback context and physical shard hash.
                    for row in rows:
                        if row['time']==self._membership.ranking_day_ms:
                            self._membership.accept(row,series=series)
            except BaseException:
                self._membership_failed=True
                raise
        if self._rotation is not None:
            try:
                self._rotation.capture((*key,inst.base,inst.quote,inst.expiry_ms),rows)
            except BaseException:
                self._membership_failed=True
                raise
        require(len(self.touched)<=1000,'F4_INDEX_BOUNDED_TOUCHED_SERIES');self._account();self._unchanged()

    def finalize_daily_rotation(self,context,*,now_ms):
        """Complete ONE day only if every old/new cell is physically verified."""
        require(self.db is not None and not self.closed and self._rotation is not None
            and self._rotation_report is None and not self._membership_failed,
            'F4_INDEX_ONE_OPEN_DAILY_ROTATION_FINALIZATION')
        self._unchanged()
        try:
            self._membership,self._rotation_report=self._rotation.complete(self,context,now_ms=now_ms)
            self._unchanged()
            return self._rotation_report
        except BaseException:
            self._membership_failed=True
            raise

    def finish(self):
        require(self.db is not None and not self.closed and self.touched,'F4_INDEX_NONEMPTY_OPEN_CANDIDATE')
        require(not self._membership_failed,'F4_INDEX_FAILED_MEMBERSHIP_CANDIDATE_RETAINED')
        require(self._rotation is None or self._rotation_report is not None,
            'F4_INDEX_ROTATING_DAILY_REQUIRES_EXPLICIT_COMPLETENESS_CHECK')
        self._unchanged();counts=_schema(self.db)
        require(counts['series']==self.counts['series'] and counts['universe']==self.counts['universe']
            and counts['parts']==self.counts['parts']+len(self.touched)
            and self.db.execute('PRAGMA integrity_check').fetchall()==[('ok',)],
            'F4_INDEX_OLD_PRODUCTS_MEMBERSHIPS_AND_ALL_PARTS_PRESERVED')
        for value in self.touched.values():
            row=self.db.execute('SELECT rows,first_ms,last_ms FROM series WHERE id=?',(value['series_id'],)).fetchone()
            require(row==(value['old_rows']+value['new_rows'],value['old_first_ms'],value['last_new_ms']),
                'F4_INDEX_EVERY_OLD_ROW_COUNT_PLUS_NEW_TAIL_CONSERVED')
        membership=None
        if self._membership is not None:
            # Missing even one released eligible product refuses ALL rankings.
            # Never rescan the old Parquet or regenerate old universe history.
            membership=self._membership.build()
            additions=membership['memberships']
            for preset in {row[0] for row in additions}:
                latest=self.db.execute('SELECT MAX(effective_from_ms) FROM universe WHERE preset=?',
                    (preset,)).fetchone()[0]
                require(latest==self._membership.ranking_day_ms,
                    'F4_INDEX_MEMBERSHIP_NEXT_DAY_ONLY_NO_GAP_OR_OVERWRITE')
                previous=self.db.execute('SELECT instrument,effective_to_ms,ranking_day_ms,proof_verified '
                    'FROM universe WHERE preset=? AND effective_from_ms=? LIMIT 1001',
                    (preset,latest)).fetchall()
                self.charge('read_bytes',len(encoded(previous)))
                require(0<len(previous)<=1000 and len({row[0] for row in previous})==len(previous)
                    and all(row[1]==latest+DAY and row[2]==latest-DAY
                        and type(row[3]) is int and row[3] in (0,1) for row in previous),
                    'F4_INDEX_PRIOR_MEMBERSHIP_EXACT_CLOSED_DAY_NO_DUPLICATES')
            require(counts['universe']+len(additions)<=CAPS['universe'],
                'F4_INDEX_TOTAL_MEMBERSHIP_CAP')
            self.guard();self.charge('output_bytes',len(encoded(additions)))
            with self.db:
                self.db.executemany('INSERT INTO universe VALUES(?,?,?,?,?,?)',additions)
                self._account();self._unchanged()
            counts=_schema(self.db)
            require(counts['universe']==self.counts['universe']+len(additions),
                'F4_INDEX_EXACT_NEW_MEMBERSHIP_COUNT')
        self.db.close();self.db=None;self.closed=True;self._account();self._unchanged()
        digest,_=hash_file(self.path,expected_size=self.path.stat().st_size,maximum=256*MIB,
            guard=self.guard,charge=self.charge)
        fd=os.open(self.folder,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
        try:os.fsync(fd)
        finally:os.close(fd)
        return dict(status='F4_PRIVATE_OLD_INDEX_PRESERVED_PLUS_TYPED_TAIL_NOT_RELEASE',
            index=dict(path=self.prefix+'/index.sqlite',sha256=digest,bytes=self.path.stat().st_size),
            prior_snapshot_sha256=self.snapshot,prior_index=self.old_index,prior_metadata_counts=self.counts,
            new_metadata_counts=counts,tails=list(self.touched.values()),old_market_shards_rewritten=0,
            new_universe_rankings_created=6 if membership is not None else 0,
            daily_membership_coverage_not_extended=membership is None,
            daily_membership=membership,
            daily_rotation=self._rotation_report,
            original_source_audit_and_public_overlap_required=True,unified_shadow_reader_and_real_users_required=True,
            accepted_frontier_advanced=False,consumer_released=False,provider_gets=0,raw_deleted=0)

    def close(self):
        if self.db is not None:self.db.close();self.db=None
        self.closed=True  # Retain candidate/index/partials; no cleanup or retry.
