"""Tiny diagnostic policy fixtures, not actual profile or H07 certification."""
import os
from pathlib import Path
import unittest

from tools import check_okx_h07_native_policy_20261114 as m


class H07M1DiagnosticTests(unittest.TestCase):
    def config(self):
        return dict(schema='hmd-okx-h07-m1-source-v1',caps=dict(m.CAPS),
            prep_started_epoch=m.PREP,hard_deadline_epoch=m.DEADLINE,
            manifest_sha256=m.MANIFEST,reference_sha256=m.REFERENCE,book_sha256=m.BOOK,
            reader_artifact_sha256=m.WHEEL_SHA,
            source_sha256={name:'a'*64 for name in (*m.MODULES,m.SELF)})

    def test_exact_policy_does_not_reset_other_packet_budgets(self):
        self.assertEqual(m.config(self.config())['caps']['starts'],1)
        self.assertEqual(m.CAPS['total_cpu_seconds'],sum(m.CAPS[k] for k in
            ('prep_cpu_debit','process_cpu_seconds','tail_cpu_reserve')))
        self.assertEqual(m.CAPS['total_read_bytes'],sum(m.CAPS[k] for k in
            ('prep_read_debit','process_read_bytes','tail_read_reserve')))

    def test_cap_clock_snapshot_and_code_expansion_reject(self):
        for key,value in (('caps',dict(m.CAPS,starts=2)),('hard_deadline_epoch',m.DEADLINE+1),
                ('prep_started_epoch',m.PREP+1),('manifest_sha256','b'*64),
                ('reference_sha256','b'*64),('book_sha256','b'*64),
                ('reader_artifact_sha256','b'*64),('source_sha256',{})):
            changed=self.config();changed[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):m.config(changed)

    def test_invalid_source_pin_reject(self):
        for value in ('Z'*64,'a'*63,None,1):
            changed=self.config();changed['source_sha256'][m.SELF]=value
            with self.assertRaises(ValueError):m.config(changed)

    def test_network_get_and_subprocess_do_not_become_a_capture(self):
        for event in ('socket.connect','socket.getaddrinfo','socket.sendto','subprocess.Popen','os.system'):
            with self.subTest(event=event),self.assertRaises(RuntimeError):m.io_policy(event,())

    def test_book_payload_and_canonical_write_are_forbidden(self):
        path=m.ROOT/'crypto/okx/eth_coin_derivatives/version=v1/test.parquet'
        with self.assertRaisesRegex(RuntimeError,'PAYLOAD_FORBIDDEN'):m.io_policy('open',(path,'r',os.O_RDONLY))
        for path in (m.ROOT/'_primus_metadata/release_manifest.json',Path('/tmp/h07-m1.txt')):
            with self.assertRaises(ValueError):m.io_policy('open',(path,'w',os.O_WRONLY|os.O_CREAT))

    def test_bounded_receipts_and_metadata_read_are_allowed(self):
        m.io_policy('open',(m.RUN/'result.json','x',os.O_WRONLY|os.O_CREAT|os.O_EXCL))
        m.io_policy('open',(m.ROOT/'crypto/okx/core_history/reference.parquet','r',os.O_RDONLY))
        m.io_policy('open',(m.ROOT/'crypto/okx/eth_coin_derivatives/day.json','r',os.O_RDONLY))

    def test_remove_rename_and_temporary_outputs_are_not_cleanup_authority(self):
        for event in ('os.remove','os.rename','os.mkdir','os.rmdir'):
            with self.assertRaises(RuntimeError):m.io_policy(event,())


if __name__=='__main__':unittest.main()
