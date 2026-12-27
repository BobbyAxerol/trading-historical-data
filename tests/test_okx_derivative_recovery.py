"""Nov10 grant preserves old accounting and permits no data-scope mutation."""
import copy
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx import derivative_batch
from collectors.okx.derivative_batch import (AttemptLedger, digest_json,
    extended_packet, manifest_read_packet, output_ledger, READ_PIN_OLD, READ_PIN_NEW)
from collectors.okx.numeric_archive import ArchiveError, atomic_json, sha


class RecoveryGrantTests(unittest.TestCase):
    def fixture(self,root):
        packet=dict(deadline_epoch=1000,deadline_utc='2026-11-10T12:00:00+00:00',
            source_zip_sha256='frozen',inputs=['same'],manifest_sha256=derivative_batch.READ_PIN_OLD,
            limits=dict(cpu_seconds=48000,wall_seconds=43200,expanded_bytes=512*1024**3,
                        output_bytes=32*1024**3,free_floor_bytes=105*1024**3))
        atomic_json(root/'packet.json',packet);(root/'source.zip').write_bytes(b'original-source')
        ledger=AttemptLedger(root/'ledger.json',packet,now=lambda:0);ledger.begin()
        ledger.finish(cpu_seconds=4128.431211,wall_seconds=4492.5674,expanded_bytes=12431017984,success=False)
        recovery=root/'recovery-20261110';recovery.mkdir()
        (recovery/'prior-ledger.json').write_bytes((root/'ledger.json').read_bytes())
        atomic_json(recovery/'prior-attempt-result.json',dict(attempt=1,success=False,expanded_bytes=12431017984,
            error='ArchiveError: monitor blocked for300s: MONITORED_CONTROLS_BLOCKED'))
        (root/'attempt-1.log').write_bytes(b'prior-log');(recovery/'source.zip').write_bytes(b'new-reviewed-code')
        names=['packet.json','source.zip','recovery-20261110/prior-ledger.json',
               'recovery-20261110/prior-attempt-result.json','attempt-1.log','recovery-20261110/source.zip']
        grant=dict(status='OWNER_APPROVED_DERIVATIVES30_RECOVERY_20261110',original_plan_sha256=digest_json(packet),
            cpu_seconds_total=96000,wall_seconds_total=108000,deadline_utc='2026-11-12T12:00:00+00:00',
            evidence_sha256={name:sha(root/name) for name in names})
        atomic_json(root/'budget-extension-20261110.json',grant)
        return packet,grant

    def test_only_reviewed_ceilings_change_without_mutating_original(self):
        with tempfile.TemporaryDirectory() as tmp:
            p,g=self.fixture(Path(tmp));before=copy.deepcopy(p);effective=extended_packet(p,g)
            self.assertEqual(p,before)
            self.assertEqual(effective['inputs'],p['inputs'])
            self.assertEqual(effective['limits']['output_bytes'],p['limits']['output_bytes'])
            self.assertEqual(effective['limits']['cpu_seconds'],96000)
            self.assertEqual(effective['limits']['wall_seconds'],108000)
            for field,value in [('cpu_seconds_total',96001),('wall_seconds_total',108001),('deadline_utc','2026-11-13T12:00:00+00:00')]:
                bad=dict(g,**{field:value})
                with self.assertRaises(ArchiveError):extended_packet(p,bad)

    def test_resume_debits_original_cpu_wall_expanded_and_binding(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p,g=self.fixture(root);ledger=output_ledger(root)
            self.assertEqual(ledger.binding,digest_json(p))
            remaining=ledger.begin()
            self.assertEqual(remaining['cpu_seconds'],91871)
            self.assertAlmostEqual(remaining['wall_seconds'],103507.4326)
            self.assertEqual(remaining['expanded'],12431017984)
            self.assertEqual(ledger.state['attempts'],2)
            ledger.finish(cpu_seconds=10,wall_seconds=11,expanded_bytes=12431018000,success=False)
            resumed=output_ledger(root)
            self.assertAlmostEqual(resumed.state['cpu_seconds'],4138.431211)
            self.assertEqual(resumed.state['packet_sha256'],digest_json(p))

    def test_tampered_prior_evidence_or_missing_pin_rejected(self):
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p,g=self.fixture(root)
            (root/'attempt-1.log').write_bytes(b'tampered')
            with self.assertRaises(ArchiveError):output_ledger(root)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp);p,g=self.fixture(root);g['evidence_sha256'].pop('attempt-1.log')
            atomic_json(root/'budget-extension-20261110.json',g)
            with self.assertRaises(ArchiveError):output_ledger(root)

    def test_counter_reset_or_unclean_attempt_cannot_use_grant(self):
        for mutate in (lambda l:l.update(cpu_seconds=0),lambda l:l.update(status='RUNNING')):
            with tempfile.TemporaryDirectory() as tmp:
                root=Path(tmp);self.fixture(root);l=json.loads((root/'ledger.json').read_text());mutate(l)
                atomic_json(root/'ledger.json',l)
                with self.assertRaises(ArchiveError):output_ledger(root)

    def pin_fixture(self, root):
        packet,grant=self.fixture(root)
        folder=root/'manifest-read-pin-20261110';folder.mkdir()
        for name,body in [('source.zip',b'read-pin-reviewed-code'),('bootstrap.py',b'bootstrap'),
                          ('previous-manifest.json',b'old'),('manifest.json',b'new')]:
            (folder/name).write_bytes(body)
        names=['budget-extension-20261110.json','recovery-20261110/source.zip']
        names += ['manifest-read-pin-20261110/'+name for name in
                  ('source.zip','bootstrap.py','previous-manifest.json','manifest.json')]
        pin=dict(status='OWNER_APPROVED_MANIFEST_READ_PIN_20261110',
            original_plan_sha256=digest_json(packet),
            previous_manifest_sha256=derivative_batch.READ_PIN_OLD,
            manifest_sha256=derivative_batch.READ_PIN_NEW,
            evidence_sha256={name:sha(root/name) for name in names})
        atomic_json(root/'manifest-read-pin-20261110.json',pin)
        return packet,pin

    def test_exact_read_pin_changes_only_manifest_and_keeps_old_packet(self):
        with tempfile.TemporaryDirectory() as tmp:
            p,g=self.fixture(Path(tmp));effective=extended_packet(p,g);before=copy.deepcopy(effective)
            pin=dict(status='OWNER_APPROVED_MANIFEST_READ_PIN_20261110',
                original_plan_sha256=digest_json(p),previous_manifest_sha256=READ_PIN_OLD,
                manifest_sha256=READ_PIN_NEW)
            updated=manifest_read_packet(effective,pin,digest_json(p))
            self.assertEqual(effective,before)
            expected=copy.deepcopy(before);expected['manifest_sha256']=READ_PIN_NEW
            self.assertEqual(updated,expected)
            for change in ({'manifest_sha256':'latest'},{'original_plan_sha256':'other'},
                           {'previous_manifest_sha256':READ_PIN_NEW},{'status':'approved'}):
                with self.assertRaises(ArchiveError):
                    manifest_read_packet(effective,dict(pin,**change),digest_json(p))

    def test_read_pin_preserves_original_binding_counters_and_completed(self):
        import hashlib
        with tempfile.TemporaryDirectory() as tmp, patch.multiple(derivative_batch,
                READ_PIN_OLD=hashlib.sha256(b'old').hexdigest(),
                READ_PIN_NEW=hashlib.sha256(b'new').hexdigest()):
            root=Path(tmp);p,pin=self.pin_fixture(root);ledger=output_ledger(root)
            self.assertEqual(ledger.binding,digest_json(p))
            self.assertEqual(ledger.packet['manifest_sha256'],pin['manifest_sha256'])
            self.assertEqual(ledger.packet['limits']['cpu_seconds'],96000)
            self.assertEqual(ledger.state['cpu_seconds'],4128.431211)
            ledger.begin();ledger.finish(cpu_seconds=1,wall_seconds=1,expanded_bytes=12431017984,success=False)
            self.assertEqual(output_ledger(root).state['attempts'],2)
            self.assertEqual(output_ledger(root).state['packet_sha256'],digest_json(p))
            # Same content authority cannot be silently rewritten/removed after consumption.
            pin['note']='changed receipt';atomic_json(root/'manifest-read-pin-20261110.json',pin)
            with self.assertRaises(ArchiveError):output_ledger(root)
            (root/'manifest-read-pin-20261110.json').unlink()
            with self.assertRaises(ArchiveError):output_ledger(root)

    def test_read_pin_rejects_tampered_or_incomplete_evidence(self):
        import hashlib
        for mutation in ('source','manifest','grant','missing'):
            with tempfile.TemporaryDirectory() as tmp, patch.multiple(derivative_batch,
                    READ_PIN_OLD=hashlib.sha256(b'old').hexdigest(),
                    READ_PIN_NEW=hashlib.sha256(b'new').hexdigest()):
                root=Path(tmp);p,pin=self.pin_fixture(root)
                if mutation=='missing':
                    pin['evidence_sha256'].pop('manifest-read-pin-20261110/bootstrap.py')
                    atomic_json(root/'manifest-read-pin-20261110.json',pin)
                else:
                    target={'source':'manifest-read-pin-20261110/source.zip',
                            'manifest':'manifest-read-pin-20261110/manifest.json',
                            'grant':'budget-extension-20261110.json'}[mutation]
                    if mutation=='grant':
                        grant=json.loads((root/target).read_text());grant['note']='tampered'
                        atomic_json(root/target,grant)
                    else:
                        (root/target).write_bytes(b'tampered')
                with self.assertRaises(ArchiveError):output_ledger(root)


if __name__=='__main__':unittest.main()
