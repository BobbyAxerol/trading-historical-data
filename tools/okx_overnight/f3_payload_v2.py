"""Prepared full-inventory correction, NOT wired into a frozen worker.

Only a separately admitted native worker calls inspect_public. It reuses
immutable public indexes and original-file hashing, decodes one bounded group
at a time, then reserves repeated reads from measured native buffer sizes.
Returned-row size is never used as original payload or decode cost.
The stopped F3S source bundle is immutable; this additive successor requires
fresh matching qualification and separate start authority before use.
"""
from pathlib import Path
from tools.okx_overnight.f3_payload_footer import verify as verify_footer

from collectors.okx.venue_bars import require
from tools.okx_overnight.f_finish_f3_inventory import BOOK
from tools.okx_overnight.f_finish_f3_native import START,MIDNIGHT
from tools.okx_overnight.f_finish_f3_protocol import DECODE_RESERVE,GIB,MIB


def forecast(records,*,first_day_payload_bytes,two_day_payload_bytes):
    require(type(records) is list and len(records)==3
        and type(first_day_payload_bytes) is type(two_day_payload_bytes) is int
        and 0<first_day_payload_bytes<two_day_payload_bytes<=16*GIB,
        'F3_THREE_PAYLOAD_CASES_AND_BOUNDED_ORIGINAL_TWO_DAYS')
    for item in records:
        require(type(item) is dict and set(item)=={'instrument','groups','decoded_bytes'}
            and type(item['instrument']) is str and 0<len(item['instrument'])<=128
            and type(item['groups']) is type(item['decoded_bytes']) is int
            and 1<=item['groups']<=65536
            and 0<item['decoded_bytes']<=item['groups']*8*MIB,
            'F3_ACTUAL_GROUP_COUNT_AND_NATIVE_OWNED_BYTES')
    # Five replay constructors today; reserve EIGHT per witness, including
    # the pilot's extra first witness, then2x native-buffer uncertainty.
    reserve=max(DECODE_RESERVE,2*8*sum(item['decoded_bytes'] for item in [*records,records[0]]))
    require(reserve<=128*GIB,'F3_REPEAT_DECODE_BOUND_LEAVES_FULL_METADATA_HASH_HEADROOM')
    return dict(status='F3_MEASURED_DECODE_PLAN_NOT_REPLAY_ACCEPTANCE',cases=records,
        decode_reserved_bytes=reserve,constructor_passes_per_witness=8,uncertainty_factor=2,
        first_day_payload_bytes=first_day_payload_bytes,two_day_payload_bytes=two_day_payload_bytes,
        original_files_hashed=True,returned_row_size_used=False,consumer_released=False)


def inspect_public(root,cases,*,guard,charge_decode):
    """Hash before native footer/decode; retain only bounded group summaries.

    All groups for each selected member on both adjacent days are included,
    not merely groups overlapping the tiny output interval. This also covers
    bootstrap preroll and cancellation/resume. No payload or decoder cache is
    trusted from another process/attempt; native construction remains fresh.
    """
    import pyarrow.parquet as pq
    from loaders.okx_replay import _pinned_json
    from loaders.okx_derivative_books import DerivativeBookReader
    require(isinstance(root,Path) and root.resolve()==root and root.is_absolute()
        and type(cases) is list and len(cases)==3
        and callable(guard) and callable(charge_decode),'F3_ADMITTED_PAYLOAD_PLAN_CALLBACKS')
    parts={};decoded={};reports=[]
    for case in cases:
        guard();reader=DerivativeBookReader.from_released(root,case['instrument'],snapshot_id=BOOK)
        keys=set()
        try:
            for day_ref,doc,member in reader.segments:
                if doc['start_ms']>=case['end_ms']:break
                require(START<=doc['start_ms']<=MIDNIGHT and doc['end_ms']==doc['start_ms']+86400000,
                    'F3_PAYLOAD_PLAN_ONLY_ORIGINAL_FIRST_TWO_DAYS')
                reference=doc['part'];path=reference['path'];signature=(reference['bytes'],reference['sha256'],doc['start_ms'])
                require(path not in parts or parts[path]==signature,'F3_ORIGINAL_SHARED_PART_REFERENCE_CONSERVATION')
                guard();physical=reader._part(reference)  # existing original full SHA check
                parts[path]=signature
                guard();_,full_doc=_pinned_json(root,day_ref)
                require(full_doc['part']==reference and full_doc['members'][case['instrument']]==member,
                    'F3_ORIGINAL_DAY_INDEX_AND_LEAN_MEMBER_REFERENCE_BINDING')
                with pq.ParquetFile(physical) as stream:
                    verify_footer(stream.metadata,full_doc['groups'],doc['groups'],member['groups'])
                    del full_doc  # do not retain the full chain during decoding
                    for group in member['groups']:
                        require(type(group) is int and 0<=group<stream.metadata.num_row_groups,
                            'F3_NATIVE_MEMBER_GROUP_BOUNDED_BY_ORIGINAL_FOOTER')
                        key=(path,group);keys.add(key)
                        if key in decoded:continue
                        guard();charge_decode(8*MIB);guard()
                        table=stream.read_row_group(group,use_threads=False)
                        size=table.get_total_buffer_size()
                        require(0<size<=8*MIB and table.num_rows==stream.metadata.row_group(group).num_rows,
                            'F3_ACTUAL_NATIVE_GROUP_BUFFER_AND_ROW_BOUND')
                        decoded[key]=size
                        del table
                        guard()
            require(keys,'F3_COMPLETE_POSITIVE_PAYLOAD_GROUP_INVENTORY')
            reports.append(dict(instrument=case['instrument'],groups=len(keys),
                decoded_bytes=sum(decoded[k] for k in keys)))
        finally:reader.close()
    first=sum(size for size,_,day in parts.values() if day==START)
    total=sum(size for size,_,_ in parts.values())
    value=forecast(reports,first_day_payload_bytes=first,two_day_payload_bytes=total)
    value['unique_groups_decoded']=len(decoded)
    value['pilot_group_decode_debit_bytes']=len(decoded)*8*MIB
    return value
