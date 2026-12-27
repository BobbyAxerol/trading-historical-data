"""Finite no-network old/serial/pipelined exact-equivalence benchmark.

At most100k records/family from two ALREADY-CAPTURED archives,256MiB total
expanded input; the prefix is NOT certified as a complete original archive.
Repackage the bounded prefix into an isolated full-CRC synthetic fixture.
"""
import argparse
from functools import partial
import io
import json
from pathlib import Path
import resource
import sys
import tarfile
import tempfile
import time
from unittest.mock import patch


def stable(result):
    return {k:v for k,v in result.items() if k not in ('seconds','cpu_seconds','peak_rss_kib')}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root',type=Path,required=True)
    parser.add_argument('--output',type=Path,required=True)
    parser.add_argument('--input-root',type=Path)
    args=parser.parse_args()
    sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
    from collectors.okx import numeric_archive as old, derivative_batch as batch, derivative_fastpath as fast
    import pyarrow as pa
    pa.set_cpu_count(1);pa.set_io_thread_count(1)
    resource.setrlimit(resource.RLIMIT_CPU,(600,600))
    started=time.monotonic();rows=[];fixture_reads=0
    packet=json.loads((args.root/'packet.json').read_text())
    inputs=[x for x in packet['inputs'] if x['day']=='2026-10-15']
    if len(inputs)!=2:raise RuntimeError('exact approved two-family sample missing')
    budget=dict(expanded=0,expanded_cap=256*old.MIB)
    args.output.mkdir(parents=True,exist_ok=False)
    for item in inputs:
        members={}; count=empty=0
        source=Path(item['raw_path'])
        if args.input_root is not None:
            source=args.input_root/source.relative_to(packet['input_root'])
        iterator=old.messages(source,item,budget)
        try:
            for ordinal,offset,ident,raw,member in iterator:
                members.setdefault(member,[]).append(raw);count+=1
                parsed=json.loads(raw);empty+=parsed['action']=='update' and not parsed['bids'] and not parsed['asks']
                if count>=100000:break
        finally:iterator.close()
        # Complete CRC belongs only to this newly created bounded fixture.
        with tempfile.TemporaryDirectory(prefix='okx-fast-bench-') as temp:
            root=Path(temp);fixture=root/'prefix.tar.gz'
            with tarfile.open(fixture,'w:gz',compresslevel=1) as archive:
                for name,records in members.items():
                    body=b''.join(records);info=tarfile.TarInfo(name);info.size=len(body)
                    archive.addfile(info,io.BytesIO(body))
            sample=dict(item,raw_path=str(fixture),raw_bytes=fixture.stat().st_size,raw_sha256=old.sha(fixture))
            results={};qualifications={};timings={}
            for label,encoder,evidence in [('baseline',old.encode_archive,batch.BookEvidence),
                ('serial',partial(fast.encode_archive,parallel=False),fast.FastBookEvidence),
                ('pipeline',fast.encode_archive,fast.FastBookEvidence)]:
                at=time.monotonic()
                def guard():
                    if time.monotonic()-started>570:raise RuntimeError('finite570s benchmark wall stop')
                with patch.object(batch,'encode_archive',encoder),patch.object(batch,'BookEvidence',evidence):
                    scan=dict(expanded=0,expanded_cap=min(64*old.MIB,256*old.MIB-budget['expanded']-fixture_reads))
                    qualifications[label]=batch.normalize_day(fixture,sample,root/label,
                        scan,guard)
                fixture_reads+=scan['expanded']
                timings[label]=time.monotonic()-at
                results[label]=json.loads((root/label/'result.json').read_text())
            for label in ('serial','pipeline'):
                if stable(results[label])!=stable(results['baseline']):raise RuntimeError('transport equivalence failed: '+label)
                a=dict(qualifications[label]);b=dict(qualifications['baseline'])
                a.pop('source_receipt_sha256');b.pop('source_receipt_sha256')
                if a!=b:raise RuntimeError('native audit equivalence failed: '+label)
            row=dict(family=item['product'],rows=count,empty_updates=empty,
                original_raw_sha256=item['raw_sha256'],original_prefix_crc_certified=False,
                seconds=timings,speedups={x:timings['baseline']/timings[x] for x in ('serial','pipeline')},
                part_sha256=qualifications['baseline']['part']['sha256'],exact_parquet_bytes_equal=True,
                all_groups_equal=True,all_native_audits_equal=True,temporary_prefix_removed=True)
            rows.append(row);print(json.dumps(row,sort_keys=True),flush=True)
    report=dict(status='BOUNDED_EQUIVALENCE_BENCHMARK_PASS',samples=rows,
        original_expanded_read_bytes=budget['expanded'],wall_seconds=time.monotonic()-started,
        expanded_read_bytes=budget['expanded']+fixture_reads,
        peak_rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        cpu_seconds=resource.getrusage(resource.RUSAGE_SELF).ru_utime+resource.getrusage(resource.RUSAGE_SELF).ru_stime,
        child_cpu_seconds=resource.getrusage(resource.RUSAGE_CHILDREN).ru_utime+resource.getrusage(resource.RUSAGE_CHILDREN).ru_stime,
        files_rewritten=0,new_provider_requests=0,shared_manifest_written=False)
    old.atomic_json(args.output/'result.json',report)


if __name__=='__main__':main()
