"""Pure proposed W1 worker/profile checks, not actual native attestation."""
import base64
import io
import unittest
from unittest.mock import patch
import zipfile

from tools.okx_overnight import h07_native_worker as w


class NativeWorkerTests(unittest.TestCase):
    def test_known_broken_public_artifact_cannot_admit_worker(self):
        with self.assertRaisesRegex(ValueError,'KNOWN_PUBLIC_RC12_MIDNIGHT_DEFECT'):
            w.require_qualified_reader_candidate()

    def security(self,**changes):
        args=dict(params=dict(username='bobby'),relative=w.PHASE+'/'+w.NAME+'bobby.service',
            own=dict(w.LIMITS),phase=dict(w.LIMITS),
            parent={'cpu.max':'300000 100000','memory.max':str(8*w.GIB)},
            status=dict(NoNewPrivs='1',**{k:'0000000000000000' for k in
                ('CapEff','CapPrm','CapBnd','CapAmb')}),interfaces={'lo'},readonly=True)
        args.update(changes);return w.validate_security(**args)

    def test_qualified_synthetic_profile_has_one_shared_phase(self):
        value=self.security();self.assertEqual(value['phase'],w.PHASE)
        self.assertTrue(value['canonical_readonly'])

    def test_wrong_parent_swap_capabilities_or_network_reject(self):
        for changed in (dict(parent={'cpu.max':'400000 100000','memory.max':str(8*w.GIB)}),
                dict(own=dict(w.LIMITS,**{'memory.swap.max':'max'})),
                dict(status=dict(NoNewPrivs='0')),dict(interfaces={'lo','eth0'}),dict(readonly=False),
                dict(relative=w.PHASE+'/'+w.NAME+'another.service')):
            with self.subTest(changed=changed),self.assertRaises(ValueError):self.security(**changed)

    def test_source_zip_is_finite_and_exact_before_any_module_exec(self):
        for data in ('A'*100001,'not-base64!'):
            with self.assertRaises(ValueError):
                w.frozen_sources(dict(source_zip_b64=data,source_zip_sha256='a'*64))
        stream=io.BytesIO()
        with zipfile.ZipFile(stream,'w') as archive:archive.writestr('../escape.py','raise RuntimeError()')
        raw=stream.getvalue()
        params=dict(source_zip_b64=base64.b64encode(raw).decode(),
            source_zip_sha256=w.hashlib.sha256(raw).hexdigest(),source_sha256={})
        with self.assertRaisesRegex(ValueError,'EXACT_BOUNDED_SOURCE'):w.frozen_sources(params)

    def test_no_hidden_whole_chain_payload_in_case_generation(self):
        at=w.START+12*3600000
        held=dict(day_ms=w.START,start_ms=at)
        chosen={role:dict(instrument='ETH-USD-261127-'+strike+'-C',
            member=dict(snapshots=[dict(ts_ms=at-1),dict(ts_ms=at+1)]))
            for role,strike in (('inside','2000'),('outside','9000'))}
        ref=dict(path='indexes/ETH-USD-optionchain-2026-10-06.json',sha256='a'*64)
        name=chosen['outside']['instrument']
        book=dict(instruments={name:dict(segments=[ref])})
        doc=dict(members={name:dict(first_ms=w.START+86400000+5)})
        with patch('loaders.okx_derivative_books.resolve_bundle',return_value=(book,w.BOOK)), \
                patch('loaders.okx_replay._pinned_json',return_value=(None,doc)):
            cases=w.payload_cases(w.ROOT,held,chosen,guard=lambda:None)
        self.assertEqual([c['start_ms'] for c in cases[:2]],[at-1,at-1])
        self.assertEqual(cases[2]['end_ms']-cases[2]['start_ms'],7)
        self.assertEqual(cases[2]['instrument'],name)

    def test_crossday_far_future_start_is_not_silently_widened(self):
        at=w.START+12*3600000;name='ETH-USD-261127-9000-C'
        held=dict(day_ms=w.START,start_ms=at)
        chosen={role:dict(instrument=name,member=dict(snapshots=[dict(ts_ms=at-1)])) for role in ('inside','outside')}
        ref=dict(path='indexes/ETH-USD-optionchain-2026-10-06.json',sha256='a'*64)
        book=dict(instruments={name:dict(segments=[ref])})
        doc=dict(members={name:dict(first_ms=w.START+86400000+60000)})
        with patch('loaders.okx_derivative_books.resolve_bundle',return_value=(book,w.BOOK)), \
                patch('loaders.okx_replay._pinned_json',return_value=(None,doc)):
            with self.assertRaisesRegex(ValueError,'BOUNDED_CROSSDAY'):w.payload_cases(w.ROOT,held,chosen,guard=lambda:None)


if __name__=='__main__':unittest.main()
