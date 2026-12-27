import gzip
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest

from collectors.okx.numeric_archive import ArchiveError, messages, numeric, parse_message


class NumericArchiveTests(unittest.TestCase):
    def record(self, **overrides):
        row=dict(instId='BETH-ETH',action='snapshot',ts='1793491200007',bids=[['0.9999','1.000000001','2']],asks=[])
        row.update(overrides)
        return json.dumps(row).encode()+b'\n'

    def test_exact_fixed_scale_no_context_rounding(self):
        self.assertEqual(numeric('1.000000001'),1000000001)
        self.assertEqual(numeric('0.000000001'),1)
        self.assertEqual(numeric('9223372036.854775807'),2**63-1)
        self.assertEqual(str(numeric('1.000000000000000001','decimal')),'1.000000000000000001')

    def test_precision_and_overflow_rejected_not_rounded(self):
        for value in ('0.0000000001','9223372036.854775808','NaN','Infinity','1e5','-1','x',1.2):
            with self.subTest(value=value),self.assertRaises(ArchiveError):numeric(value)

    def test_trailing_zeros_and_padding_preserved_numerically(self):
        row=parse_message(self.record(bids=[['0','0','0'],['1.00','2.0','3']]),'BETH-ETH')
        self.assertEqual(row[3],[(0,0,0),(1000000000,2000000000,3)])

    def test_source_action_and_empty_updates_preserved(self):
        row=parse_message(self.record(action='update',bids=[],asks=[]),'BETH-ETH')
        self.assertEqual(row[1],1);self.assertEqual(row[3:], [[],[]])

    def test_update_mutation_count_is_not_l400_state_depth(self):
        levels=[[str(1000+i),'0' if i<400 else '1','0' if i<400 else '1'] for i in range(800)]
        row=parse_message(self.record(action='update',bids=levels),'BETH-ETH')
        self.assertEqual(len(row[3]),800)
        with self.assertRaises(ArchiveError):parse_message(self.record(bids=levels),'BETH-ETH')
        with self.assertRaises(ArchiveError):parse_message(self.record(action='update',bids=levels*6),'BETH-ETH')

    def test_wrong_symbol_schema_and_units_never_guessed(self):
        for raw in (self.record(instId='BTC-USDT'),self.record(extra=1),self.record(action='delta'),
                    self.record(bids=[['1','2']]),self.record(ts=1793491200007)):
            with self.assertRaises(ArchiveError):parse_message(raw,'BETH-ETH')

    def test_duplicate_json_key_rejected(self):
        with self.assertRaises(ArchiveError):parse_message(b'{"instId":"BETH-ETH","instId":"ETH-USDT"}','BETH-ETH')

    def make_archive(self, root, name, content, link=False):
        path=root/'input.tar.gz'
        with tarfile.open(path,'w:gz') as t:
            m=tarfile.TarInfo(name);m.size=len(content)
            if link:m.type=tarfile.SYMTYPE;m.linkname='/etc/passwd'
            t.addfile(m,io.BytesIO(content) if not link else None)
        return path

    def test_safe_cursor_same_timestamp_and_full_crc(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=self.make_archive(Path(tmp),'BETH-ETH-L2orderbook-400lv-2026-11-01.data',self.record()*2)
            budget={'expanded':0,'expanded_cap':1024**2}
            rows=list(messages(path,dict(day='2026-11-01',inst_type='SPOT',product='BETH-ETH'),budget))
            self.assertEqual([x[:2] for x in rows],[(0,0),(0,1)])
            self.assertGreater(budget['expanded'],0)

    def test_unsafe_member_rejected(self):
        for name,link in (('../BETH-ETH.data',False),('BETH-ETH-L2orderbook-400lv-2026-11-01.data',True)):
            with tempfile.TemporaryDirectory() as tmp:
                path=self.make_archive(Path(tmp),name,self.record(),link)
                with self.assertRaises(ArchiveError):list(messages(path,dict(day='2026-11-01',inst_type='SPOT',product='BETH-ETH'),{'expanded':0,'expanded_cap':1024**2}))

    def test_expanded_budget_is_enforced(self):
        with tempfile.TemporaryDirectory() as tmp:
            path=self.make_archive(Path(tmp),'BETH-ETH-L2orderbook-400lv-2026-11-01.data',self.record())
            with self.assertRaises(ArchiveError):list(messages(path,dict(day='2026-11-01',inst_type='SPOT',product='BETH-ETH'),{'expanded':0,'expanded_cap':10}))

    def test_corrupt_or_truncated_gzip_never_certifies_full_crc(self):
        for truncate in (False,True):
            with tempfile.TemporaryDirectory() as tmp:
                path=self.make_archive(Path(tmp),'BETH-ETH-L2orderbook-400lv-2026-11-01.data',self.record())
                data=bytearray(path.read_bytes())
                if truncate:data=data[:-8]
                else:data[-8]^=1
                path.write_bytes(data)
                with self.assertRaises((OSError,EOFError)):
                    list(messages(path,dict(day='2026-11-01',inst_type='SPOT',product='BETH-ETH'),
                                  {'expanded':0,'expanded_cap':1024**2}))


if __name__=='__main__':unittest.main()
