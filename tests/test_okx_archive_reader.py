import hashlib
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from collectors.okx.numeric_archive import ArchiveError, encode_archive, verified_adoption
from loaders.okx_archive import CandidateArchiveReader, OkxArchiveError, QualifiedBookState, SourceProfileUnqualified


class StateTests(unittest.TestCase):
    def profile(self):
        return dict(status='REPLAY_QUALIFIED',quantity_semantics='ABSOLUTE_DELETE_ZERO',snapshot_complete=True,
                    evidence_sha256='SYNTHETIC_UNIT_TEST_NOT_MARKET_PROOF')

    def test_unqualified_archive_never_inherits_ws_rules(self):
        for profile in ({}, {'status':'REPLAY_QUALIFIED'}):
            with self.assertRaises(SourceProfileUnqualified):QualifiedBookState(profile)

    def test_update_requires_past_bootstrap(self):
        state=QualifiedBookState(self.profile())
        with self.assertRaisesRegex(OkxArchiveError,'MISSING_BOOTSTRAP'):
            state.apply(action=1,bids=[(100,1,1)],asks=[],cursor=(0,0))

    def test_full_source_promotes_level101_and_old_output_is_immutable(self):
        state=QualifiedBookState(self.profile())
        first=state.apply(action=0,bids=[(1000-i,1,1) for i in range(150)],asks=[(1100,1,1)],cursor=(0,0))
        second=state.apply(action=1,bids=[(1000,0,0)],asks=[],cursor=(0,1))
        self.assertEqual(len(first[0]),100);self.assertEqual(first[0][0][0],1000)
        self.assertEqual(second[0][-1][0],900);self.assertEqual(first[0][-1][0],901)

    def test_snapshot_replaces_sparse_book_no_padding_liquidity(self):
        state=QualifiedBookState(self.profile())
        state.apply(action=0,bids=[(100,2,1)],asks=[(110,3,1)],cursor=(0,0))
        state.apply(action=1,bids=[],asks=[],cursor=(0,1))
        output=state.apply(action=0,bids=[(99,1,1),(0,0,0)],asks=[],cursor=(0,2))
        self.assertEqual(output,(((99,1,1),),()))

    def test_crossed_or_duplicate_cursor_does_not_partially_commit(self):
        state=QualifiedBookState(self.profile())
        state.apply(action=0,bids=[(100,1,1)],asks=[(110,1,1)],cursor=(0,0))
        with self.assertRaises(OkxArchiveError):state.apply(action=1,bids=[(111,1,1)],asks=[],cursor=(0,1))
        self.assertEqual(state.bids,{100:(1,1)})
        with self.assertRaises(OkxArchiveError):state.apply(action=1,bids=[],asks=[],cursor=(0,0))

    def test_full_book_checkpoint_resume_matches_uninterrupted_projection(self):
        state=QualifiedBookState(self.profile());binding='a'*64
        state.apply(action=0,bids=[(1000-i,1,1) for i in range(150)],asks=[(1100,2,1)],cursor=(0,0))
        saved=json.loads(json.dumps(state.checkpoint(binding=binding)))
        resumed=QualifiedBookState(self.profile());resumed.restore(saved,binding=binding)
        for index in range(1,110):
            kwargs=dict(action=1,bids=[(1001-index,0,0)],asks=[],cursor=(0,index))
            self.assertEqual(state.apply(**kwargs),resumed.apply(**kwargs))
        self.assertEqual(state.checkpoint(binding=binding),resumed.checkpoint(binding=binding))

    def test_checkpoint_rejects_changed_binding_profile_and_content_atomically(self):
        state=QualifiedBookState(self.profile());binding='a'*64
        state.apply(action=0,bids=[(100,1,1)],asks=[(110,1,1)],cursor=(0,0))
        original=state.checkpoint(binding=binding)
        for altered in (dict(original,binding='b'*64),dict(original,profile_sha256='b'*64),
                        dict(original,bids=[[99,1,1]])):
            with self.assertRaises(OkxArchiveError):state.restore(altered,binding=binding)
            self.assertEqual(state.checkpoint(binding=binding),original)

    def test_exact_state_rejects_float_and_timestamp_only_cursor(self):
        state=QualifiedBookState(self.profile())
        with self.assertRaises(OkxArchiveError):state.apply(action=0,bids=[(100.0,1,1)],asks=[],cursor=(0,0))
        with self.assertRaises(OkxArchiveError):state.apply(action=0,bids=[],asks=[],cursor='1793491200000')


try:
    import pyarrow
    HAVE_ARROW=True
except ImportError:
    HAVE_ARROW=False


@unittest.skipUnless(HAVE_ARROW,'Arrow runtime tests run in existing pinned image')
class ReaderTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.root=Path(self.tmp.name);self.raw=self.root/'raw.tar.gz'
        rows=[]
        for index in range(600):
            row=dict(instId='BETH-ETH',action='snapshot' if index==0 else 'update',
                     ts=str(1793491200000+index//3),bids=[['0.99','1.000000001','1']] if index==0 else [],asks=[])
            rows.append(json.dumps(row).encode()+b'\n')
        payload=b''.join(rows)
        with tarfile.open(self.raw,'w:gz') as archive:
            info=tarfile.TarInfo('BETH-ETH-L2orderbook-400lv-2026-11-01.data');info.size=len(payload)
            archive.addfile(info,io.BytesIO(payload))
        item=dict(product='BETH-ETH',inst_type='SPOT',day='2026-11-01',raw_sha256=hashlib.sha256(self.raw.read_bytes()).hexdigest())
        self.out=self.root/'out'
        encode_archive(self.raw,item,self.out,{'expanded':0,'expanded_cap':1024**2},lambda:None,
                       variants=(('i64',3),('decimal',3)))
        self.result=self.out/'result.json'

    def kwargs(self):
        return dict(instrument='BETH-ETH',start_ms=1793491200000,end_ms=1793491200200,
                    columns=['member_ordinal','row_offset','event_ts_ms'],target_bytes=1024)

    def test_same_timestamp_exact_cursor_resume_and_byte_bound(self):
        with CandidateArchiveReader(self.result) as reader:
            iterator=reader.iter_messages(**self.kwargs());first=next(iterator)
            token=reader.continuation;indices=first.column('row_offset').to_pylist();iterator.close()
        with CandidateArchiveReader(self.result) as reader:
            for batch in reader.iter_messages(**self.kwargs(),after=token):
                self.assertLessEqual(batch.nbytes,1024);indices.extend(batch.column('row_offset').to_pylist())
        self.assertEqual(indices,list(range(600)))

    def test_cursor_bound_to_manifest_filters_and_columns(self):
        with CandidateArchiveReader(self.result) as reader:
            iterator=reader.iter_messages(**self.kwargs());next(iterator);token=reader.continuation;iterator.close()
        with CandidateArchiveReader(self.result) as reader:
            kwargs=self.kwargs();kwargs['end_ms']+=1
            with self.assertRaises(OkxArchiveError):list(reader.iter_messages(**kwargs,after=token))

    def test_half_open_end_projection_and_pruning(self):
        with CandidateArchiveReader(self.result) as reader:
            kwargs=self.kwargs();kwargs['end_ms']=1793491200001
            batches=list(reader.iter_messages(**kwargs))
            self.assertEqual(sum(b.num_rows for b in batches),3)
            self.assertEqual(batches[0].schema.names,kwargs['columns'])
        with CandidateArchiveReader(self.result) as reader:
            kwargs=self.kwargs();kwargs['start_ms']=1793491300000;kwargs['end_ms']=1793491300001
            self.assertEqual(list(reader.iter_messages(**kwargs)),[])
            self.assertEqual(reader.stats['groups_read'],0)

    def test_no_replay_or_release_bypass_from_valid_numeric_file(self):
        with CandidateArchiveReader(self.result) as reader:
            with self.assertRaises(SourceProfileUnqualified):reader.open_stateful_archive()

    def test_context_close_and_cancel_close_handles(self):
        reader=CandidateArchiveReader(self.result)
        iterator=reader.iter_messages(**self.kwargs());next(iterator);reader.close()
        self.assertEqual(list(iterator),[])
        with CandidateArchiveReader(self.result) as reader:
            self.assertEqual(list(reader.iter_messages(**self.kwargs(),cancelled=lambda:True)),[])

    def test_mutated_file_hash_rejected(self):
        with (self.out/'i64-zstd3.parquet').open('ab') as stream:stream.write(b'x')
        with self.assertRaises(OkxArchiveError):CandidateArchiveReader(self.result)

    def test_resume_adopts_only_complete_hash_verified_parts(self):
        doc=json.loads(self.result.read_text());digest=hashlib.sha256(self.result.read_bytes()).hexdigest()
        self.assertEqual(verified_adoption(self.result,doc['raw'],digest)['rows'],600)
        with (self.out/'i64-zstd3.parquet').open('ab') as stream:stream.write(b'x')
        with self.assertRaises(ArchiveError):verified_adoption(self.result,doc['raw'],digest)


if __name__=='__main__':unittest.main()
