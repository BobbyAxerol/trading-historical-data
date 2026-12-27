"""Actual runtime configuration function against generated immutable witnesses."""
import copy
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch
from tools.okx_overnight import f4single_successor as a,f4r_context as c,f_finish_budget as f
from tools.okx_overnight.f4r_authority import immutable_record

class RuntimeBindingTests(unittest.TestCase):
    def fixture(self):
        db=sqlite3.connect(':memory:');self.addCleanup(db.close)
        witness=dict(parent_sha256='a'*64,source_commit='b'*40,source_sha256='c'*64,
            failed_sha256='d'*64,provider_requests=0,market_started=False,now_ms=1795529000000)
        pin=immutable_record(db,a.CORRECTION_TABLE,witness)
        return db,dict(authority=witness,sha256=pin)
    def test_receipt_without_binding_joins_real_immutable_row(self):
        db,receipt=self.fixture()
        with patch.dict(os.environ,{c.KEY:c.SINGLE_CORRECTED_NAME}),\
                patch.object(a,'authority',return_value=({'binding':'e'*64},'f'*64)):
            self.assertEqual(a.runtime_binding(db,receipt),'e'*64)
        self.assertNotIn('binding',receipt['authority'])
    def test_tampered_or_projected_receipt_rejected(self):
        db,receipt=self.fixture()
        for change in ('body','pin','extra'):
            wrong=copy.deepcopy(receipt)
            if change=='body':wrong['authority']['binding']='e'*64
            elif change=='pin':wrong['sha256']='f'*64
            else:wrong['extra']=True
            with patch.dict(os.environ,{c.KEY:c.SINGLE_CORRECTED_NAME}),\
                    patch.object(a,'authority',return_value=({'binding':'e'*64},'f'*64)):
                with self.assertRaises(f.Refused):a.runtime_binding(db,wrong)
    def test_parent_authority_failure_cannot_be_bypassed(self):
        db,receipt=self.fixture()
        with patch.object(a,'authority',side_effect=f.Refused('PARENT')):
            with self.assertRaises(f.Refused):a.runtime_binding(db,receipt)
    def test_actual_runtime_approved_config_with_correction_receipt(self):
        from tools.okx_overnight import f4_production18_runtime as r
        db,receipt=self.fixture()
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp);stage=root/'stage';stage.mkdir();source=b'generated fixture only'
            (stage/'source.zip').write_bytes(source)
            cfg=dict(schema='HMD_F4_PRODUCTION_CONFIG_20261118_V1',deadline_epoch=r.DEADLINE,
                first_preparation_epoch=r.FIRST,finite_token=r.WORKER_TOKEN,
                activation_binding='e'*64,source_path=str(stage/'source.zip'),
                source_zip_sha256=hashlib.sha256(source).hexdigest())
            (root/'authority.json').write_text(json.dumps(receipt))
            (root/'production-config.json').write_text(json.dumps(cfg))
            with patch.dict(os.environ,{c.KEY:c.SINGLE_CORRECTED_NAME}),\
                    patch.object(r,'CONTEXT',{'name':c.SINGLE_CORRECTED_NAME}),\
                    patch.object(r,'ROOT',root),patch.object(r,'STAGE',stage),\
                    patch.object(r,'original_db',return_value=db),\
                    patch.object(a,'authority',return_value=({'binding':'e'*64},'f'*64)):
                self.assertEqual(r.approved_config(),cfg)
                cfg['activation_binding']='a'*64
                (root/'production-config.json').write_text(json.dumps(cfg))
                with self.assertRaises(Exception):r.approved_config()

if __name__=='__main__':unittest.main()
