"""Native F2 immutable-index candidate preserving ALL old-public 1m rows.

Runs only inside an admitted worker. No launcher, ACL, acceptance, CAS or
environment mutation. Inputs must additionally pass original-global/lifecycle
and pinned published-reader/real-user gates before the controller may release.
"""
from contextlib import closing
import os
from pathlib import Path
import time

from collectors.okx.venue_bars import MINUTE,require
from collectors.okx.venue_canonical_union import complete_ranges,reconcile_old
from collectors.okx.venue_canonical_writer import write_canonical_rows,MAX_ROWS,MAX_ARROW
from collectors.okx.venue_journal import encoded
from collectors.okx.numeric_archive import sha
from loaders.okx_nonbook_io import read_verified_shard,signature
from loaders.okx_venue import CryptoOKX1m,OHLCV_ID,CORE5,expected_schema
from storage_manifest import read_release_manifest
from tools.okx_overnight.night_n2_release_data import create_index,validate_row

PREFIX='crypto/okx/ohlcv/dataset=okx_ohlcv_1m_v1/snapshot=F2-20261115-v1'
MIB=1024**2


def merge_ranges(values):
    """Union adjacent/disjoint COMPLETE observations; never bridge a gap."""
    require(isinstance(values,(list,tuple)) and len(values)<=8192,
        'F2_UNION_BOUNDED_COVERAGE_METADATA')
    ranges=sorted(values)
    # Individual old-retained runs and new full windows are complete, but may
    # be adjacent. Overlap would mean the row-level reconciliation was wrong.
    result=[]
    for start,end,expected,observed,missing in ranges:
        complete_ranges([(start,end,expected,observed,missing)])
        require(not result or result[-1][1]<=start,'F2_UNION_NO_COVERAGE_DOUBLE_COUNT')
        if result and result[-1][1]==start:
            previous=result[-1];previous[1]=end;previous[2]+=expected;previous[3]+=observed
        else:result.append([start,end,expected,observed,missing])
    require(len(result)<=4096,'F2_UNION_PUBLIC_COVERAGE_BOUND')
    return result


def _part(root,relative,*,prefix=None):
    name=Path(relative)
    require(isinstance(relative,str) and len(relative)<=512 and '\\' not in relative
        and relative.startswith('crypto/okx/ohlcv/')
        and not name.is_absolute() and '..' not in name.parts and str(name)==relative,
        'F2_UNION_SAFE_PUBLIC_PART')
    if prefix is not None:
        require(relative.startswith(prefix+'/') and len(name.parts)==len(Path(prefix).parts)+2,
            'F2_UNION_EXACT_NEW_PREFIX')
        name=Path(*name.parts[-2:])
    path=Path(root)/name
    require(path.resolve()==path and not path.is_symlink() and path.is_file()
        and path.stat().st_dev==Path(root).stat().st_dev,'F2_UNION_PHYSICAL_SAME_VOLUME_PART')
    return path


def rows(root,db,sid,*,guard,charge,prefix=None,first=None,last=None):
    """One verified <=4096-row shard at a time; full typed footer/readback."""
    import pyarrow as pa
    import pyarrow.parquet as pq
    schema=expected_schema('bars',24);previous=None
    query='SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts WHERE series_id=?'
    args=[sid]
    if first is not None:query+=' AND last_ms>=?';args.append(first)
    if last is not None:query+=' AND first_ms<=?';args.append(last)
    query+=' ORDER BY first_ms,path'
    for relative,digest,length,count,low,high in db.execute(query,args):
        guard()
        require(type(count) is int and 0<count<=MAX_ROWS and type(low) is type(high) is int
            and low<=high and (previous is None or previous<low),'F2_UNION_ORDERED_PART_INDEX')
        path=_part(root,relative,prefix=prefix);charge('read_bytes',length)
        raw=read_verified_shard(path,length=length,sha256=digest,deadline=time.monotonic()+15)
        with pq.ParquetFile(pa.BufferReader(raw)) as reader:
            require(reader.metadata.num_rows==count and 1<=reader.num_row_groups<=16
                and reader.schema_arrow.equals(schema,check_metadata=True)
                and sum(reader.metadata.row_group(i).total_byte_size for i in range(reader.num_row_groups))<=MAX_ARROW,
                'F2_UNION_EXACT_PUBLIC_NATIVE_FOOTER')
            table=reader.read(use_threads=False)
        require(table.get_total_buffer_size()<=MAX_ARROW,'F2_UNION_BOUNDED_PUBLIC_DECODE')
        charge('decode_bytes',table.get_total_buffer_size());values=table.to_pylist()
        require(len(values)==count and values[0]['time']==low and values[-1]['time']==high,
            'F2_UNION_EXACT_PHYSICAL_PART_RANGE')
        for row in values:
            require(type(row['time']) is int and (previous is None or previous<row['time']),
                'F2_UNION_NATIVE_PART_SORTED_UNIQUE')
            validate_row(row,'bars');previous=row['time']
            if (first is None or first<=previous) and (last is None or previous<=last):yield row
        guard()


def _series(db):
    values=db.execute('SELECT * FROM series ORDER BY market,instrument,kind,interval').fetchmany(257)
    require(0<len(values)<=256,'F2_UNION_BOUNDED_PUBLIC_NATIVE_SERIES')
    result={}
    for value in values:
        require(len(value)==13 and value[1]=='SWAP' and value[3:5]==('bars','1m')
            and type(value[5]) is int and value[5]>0 and value[11]==0,
            'F2_UNION_EXPLICIT_NOT_FULL_HISTORY_NATIVE_SERIES')
        key=tuple(value[i] for i in (1,2,3,4))
        require(key not in result,'F2_UNION_UNIQUE_NATIVE_SERIES')
        result[key]=value
    return result


def _link(payload,shadow,ref,*,guard,charge):
    relative,digest,length=ref
    guard();source=_part(payload,relative,prefix=PREFIX);before=source.stat()
    charge('read_bytes',length)
    read_verified_shard(source,length=length,sha256=digest,deadline=time.monotonic()+15)
    require(signature(before)==signature(source.stat()),'F2_UNION_NEW_SOURCE_UNCHANGED_BEFORE_LINK')
    target=shadow/relative;target.parent.mkdir(mode=0o700,parents=True,exist_ok=True)
    require(target.parent.resolve()==target.parent and target.parent.stat().st_dev==before.st_dev,
        'F2_UNION_NEW_LINK_PHYSICAL_SAME_DEVICE')
    os.link(source,target,follow_symlinks=False)
    after=source.stat();linked=target.stat()
    # Creating this owned hardlink intentionally changes ctime. Device/inode,
    # size and mtime must be identical; both names must now have the SAME ctime.
    require((before.st_dev,before.st_ino,before.st_size,before.st_mtime_ns)==
        (after.st_dev,after.st_ino,after.st_size,after.st_mtime_ns)
        and signature(after)==signature(linked),'F2_UNION_LINK_SAME_IMMUTABLE_PAYLOAD_INODE')
    fd=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    try:os.fsync(fd)
    finally:os.close(fd)
    guard()


def assemble(storage,old_reference,candidate_root,candidate,shadow,proof_path,*,guard,charge):
    """Build NEW four-table index + linked payload / rewritten old tails.

    The old current manifest reference must match exactly. It is never
    replaced/adopted here. All old products and times survive, either as exact
    overlaps with dual provenance evidence, or lossless retained-row shards.
    This returns a private candidate, never a consumer-release assertion.
    """
    storage,candidate_root,shadow,proof_path=map(Path,(storage,candidate_root,shadow,proof_path))
    require(storage.is_absolute() and storage.resolve()==storage
        and proof_path.is_absolute() and proof_path.resolve()==proof_path and not proof_path.exists()
        and proof_path.parent.is_dir() and proof_path.parent.stat().st_dev==storage.stat().st_dev,
        'F2_UNION_NEW_PHYSICAL_PRIVATE_EVIDENCE_PATH')
    guard();manifest=read_release_manifest(storage)
    entry=next(value for value in manifest['datasets'] if value['dataset_id']==OHLCV_ID)
    require(entry['release_index_reference']==old_reference,'F2_UNION_EXACT_OLD_CURRENT_REFERENCE')
    old_reader=CryptoOKX1m(storage_root=storage)
    require(old_reader.snapshot_id==old_reference['sha256']
        and old_reader.schema.equals(expected_schema('bars',24),check_metadata=True)
        and candidate_root.resolve()==candidate_root and shadow.resolve()==shadow
        and not shadow.exists() and shadow.parent.stat().st_dev==storage.stat().st_dev,
        'F2_UNION_OLD_PUBLISHED_READER_PHYSICAL_NEW_SHADOW')
    require(candidate.execute("SELECT 1 FROM f_windows WHERE state!='CLOSED' LIMIT 1").fetchone() is None
        and candidate.execute('SELECT count(*) FROM f_windows').fetchone()[0]>0,
        'F2_UNION_ALL_PRIVATE_WINDOWS_CLOSED')
    shadow.mkdir(mode=0o700);folder=shadow/PREFIX;folder.mkdir(mode=0o700,parents=True)
    index=folder/'index.sqlite';summaries=[];linked=0
    with closing(old_reader._db()) as old,closing(create_index(index)) as public,proof_path.open('xb') as proof:
        old_map,new_map=_series(old),_series(candidate)
        require(len(old_map)<=5 and sum(value[5] for value in old_map.values())<=273600
            and {key[1] for key in old_map}<=set(CORE5),
            'F2_UNION_FIXED_PRIOR_PUBLIC_PRESERVATION_BOUND')
        for number,key in enumerate(sorted(set(old_map)|set(new_map)),1):
            guard();previous=old_map.get(key);fresh=new_map.get(key);current=fresh or previous
            if previous and fresh:
                require(previous[8:11]==fresh[8:11],'F2_UNION_IMMUTABLE_OLD_NEW_DIMENSIONS')
            public.execute('INSERT INTO series VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                (number,*current[1:5],0,None,None,*current[8:11],0,
                 'ACCEPTED_COMPLETE_WINDOWS_AND_PRESERVED_PRIOR_SUBSET_NOT_FULL_HISTORY'))
            coverage=[];retained=0;ordinal=0
            if fresh:
                coverage=list(candidate.execute('SELECT start_ms,end_ms,expected,observed,missing '
                    'FROM coverage WHERE series_id=? ORDER BY start_ms',(fresh[0],)))
                complete_ranges(coverage)
                added=0;count=0
                for part in candidate.execute('SELECT path,sha,bytes,rows,first_ms,last_ms FROM parts '
                        'WHERE series_id=? ORDER BY first_ms,path',(fresh[0],)):
                    _link(candidate_root,shadow,part[:3],guard=guard,charge=charge)
                    public.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',(number,*part))
                    linked+=1;added+=part[3];count+=1
                    require(count<=150000,'F2_UNION_FINITE_PART_METADATA')
                require(added==fresh[5]==sum(value[3] for value in coverage),
                    'F2_UNION_NEW_COMPLETE_COVERAGE_PART_ROW_CONSERVATION')
            if previous:
                require(previous[5]<=100000,'F2_UNION_PRIOR_SINGLE_PRODUCT_BOUND')
                parent=folder/f'retained-{number:04d}';parent.mkdir(mode=0o700)
                def retain(batch):
                    nonlocal retained,ordinal
                    relative=f'{parent.name}/part-{ordinal:08d}.parquet'
                    value=write_canonical_rows(folder,relative,batch,guard=guard,charge=charge)
                    require(value['rows']==len(batch) and value['native_codec_validated'] is True,
                        'F2_UNION_LOSSLESS_OLD_ROW_SHARD_RECEIPT')
                    public.execute('INSERT INTO parts VALUES(?,?,?,?,?,?,?)',(number,
                        PREFIX+'/'+relative,value['sha256'],value['bytes'],value['rows'],
                        value['first_ms'],value['last_ms']))
                    coverage.append((value['first_ms'],value['last_ms']+MINUTE,len(batch),len(batch),0))
                    retained+=len(batch);ordinal+=1
                def overlap(value):proof.write(encoded(value)+b'\n')
                identity=(previous[2],'OKX',previous[1],'1m',*previous[8:11])
                report=reconcile_old(rows(storage,old,previous[0],guard=guard,charge=charge),
                    rows(candidate_root,candidate,fresh[0],guard=guard,charge=charge,prefix=PREFIX,
                        first=previous[6],last=previous[7]) if fresh else [],
                    list(coverage),identity=identity,fields=old_reader.schema.names,
                    expected_old_rows=previous[5],expected_first_ms=previous[6],expected_last_ms=previous[7],
                    guard=guard,validate=lambda row:validate_row(row,'bars'),retain=retain,overlap=overlap)
                require(retained==report['retained_old_rows'],'F2_UNION_OLD_RETAINED_ROW_CONSERVATION')
            else:report=dict(old_rows=0,overlap_rows=0,retained_old_rows=0,consumer_released=False)
            merged=merge_ranges(coverage)
            public.executemany('INSERT INTO coverage VALUES(?,?,?,?,?,?)',[(number,*value) for value in merged])
            before=None;count=0;first=last=None
            for low,high,size in public.execute('SELECT first_ms,last_ms,rows FROM parts '
                    'WHERE series_id=? ORDER BY first_ms,path',(number,)):
                require(before is None or before<low,'F2_UNION_FINAL_PUBLIC_SHARD_NO_OVERLAP')
                if first is None:first=low
                last=before=high;count+=size
            require(count==(fresh[5] if fresh else 0)+retained==sum(value[3] for value in merged)
                and count>0,'F2_UNION_FINAL_UNIQUE_PUBLIC_ROW_CONSERVATION')
            public.execute('UPDATE series SET rows=?,first_ms=?,last_ms=? WHERE id=?',(count,first,last,number))
            public.commit();summaries.append(dict(symbol=current[2],rows=count,first_ms=first,last_ms=last,
                prior=report,coverage_intervals=len(merged),source_history_complete=False))
        require(public.execute('PRAGMA integrity_check').fetchall()==[('ok',)]
            and {value[0] for value in public.execute("SELECT name FROM sqlite_master WHERE type='table'")}
                =={'series','parts','coverage','universe'},'F2_UNION_ONLY_DOCUMENTED_PUBLIC_TABLES')
        proof.flush();os.fsync(proof.fileno())
        require(old_reader._signature()==old_reader.index_signature
            and read_release_manifest(storage)==manifest,'F2_UNION_OLD_INDEX_MANIFEST_UNCHANGED')
    guard();charge('read_bytes',index.stat().st_size+proof_path.stat().st_size)
    return dict(status='F2_PRIVATE_PUBLIC_LAYOUT_OLD_PRESERVING_CANDIDATE_NOT_RELEASE',
        series=summaries,linked_new_parts=linked,old_products_preserved=len(old_map),
        old_rows_preserved=sum(value[5] for value in old_map.values()),
        index=dict(path=PREFIX+'/index.sqlite',sha256=sha(index),bytes=index.stat().st_size),
        old_reference=old_reference,overlap_provenance_sha256=sha(proof_path),
        old_public_overlap_checked=True,source_history_complete=False,
        installed_reader_tested=False,real_user_queries_tested=False,data_accepted=False,consumer_released=False)
