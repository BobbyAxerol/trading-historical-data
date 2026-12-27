"""Generated F3 reader pointers, not an authenticated predecessor or release."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.history_ingest import encoded
from tests.test_storage_manifest import manifest
from tools.okx_overnight import f_finish_f3w_projection as p


def previous():
    value=manifest();template=value['datasets'][0]
    for name,pin in p.TARGETS.items():
        value['datasets'].append(dict(deepcopy(template),dataset_id=name,
            release_index_reference=dict(path='crypto/okx/'+name+'/bundle.json',sha256=pin),
            snapshot_catalog_reference=dict(path='retained/catalogue.jsonl',sha256='b'*64),
            reader_artifact_reference=dict(path='retained/primus_historical_market_data-0.1.0rc12-py3-none-any.whl',
                sha256='c'*64,version='0.1.0rc12'),reader_version='0.1.0rc12'))
    value['retained_quarantine']=['spot-'+str(n) for n in range(66)]+['delivery-'+str(n) for n in range(4)]
    return value


class ProjectionTests(unittest.TestCase):
    def call(self,value=None,**changed):
        raw=encoded(value or previous())+b'\n'
        args=dict(expected_previous_sha256=hashlib.sha256(raw).hexdigest(),
            wheel=dict(path=p.PREFIX+'/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
                sha256='d'*64,version='0.1.0rc13'),
            qualification=dict(path=p.PREFIX+'/qualification.json',sha256='e'*64),
            stamp='2026-11-15T16:00:00+00:00');args.update(changed)
        return p.project(raw,**args)

    def test_only_two_reader_pointers_change_all_source_masks_and_other_entries_survive(self):
        old=previous();before=deepcopy(old);result=self.call(old)
        self.assertEqual(old,before);new=result['manifest']
        self.assertEqual(new['datasets'][0],old['datasets'][0])
        self.assertEqual(new['retained_quarantine'],old['retained_quarantine'])
        for i,entry in enumerate(new['datasets'][1:],1):
            self.assertEqual(entry['reader_version'],'0.1.0rc13')
            for key in old['datasets'][i].keys()-{'reader_artifact_reference','reader_version'}:
                self.assertEqual(entry[key],old['datasets'][i][key])
        for key in old.keys()-{'datasets','updated_at'}:self.assertEqual(old[key],new[key])
        self.assertEqual(result['changed_dataset_ids'],sorted(p.TARGETS))
        self.assertEqual(result['manifest_sha256'],hashlib.sha256(result['manifest_bytes']).hexdigest())
        self.assertFalse(result['consumer_released']);self.assertFalse(result['manifest_changed'])
        self.assertFalse(result['actual_two_user_gate']);self.assertEqual(result['quarantine_unmasked'],0)

    def test_wrong_predecessor_hash_never_adopts_latest_manifest(self):
        with self.assertRaisesRegex(QualificationError,'PREDECESSOR_BYTES'):
            self.call(expected_previous_sha256='f'*64)

    def test_missing_target_or_changed_snapshot_cannot_become_a_reader_only_patch(self):
        for mode in ('missing','changed','draft'):
            value=previous()
            if mode=='missing':value['datasets'].pop()
            elif mode=='changed':value['datasets'][1]['release_index_reference']['sha256']='0'*64
            else:value['status']='draft'
            with self.subTest(mode=mode),self.assertRaises((ValueError,RuntimeError)):self.call(value)

    def test_already_declared_version_is_not_reused_even_in_unrelated_dataset(self):
        for field in ('reader_version','reader_artifact_reference'):
            value=previous()
            value['datasets'][0][field]=('0.1.0rc13' if field=='reader_version' else dict(version='0.1.0rc13'))
            with self.subTest(field=field),self.assertRaises(QualificationError):self.call(value)

    def test_original_absence_of_flat_reader_version_is_preserved(self):
        value=previous()
        for entry in value['datasets'][1:]:entry.pop('reader_version')
        result=self.call(value)
        self.assertTrue(all('reader_version' not in entry for entry in result['manifest']['datasets'][1:]))

    def test_legacy_two_field_artifact_plus_flat_version_is_upgraded_without_touching_payload(self):
        value=previous();entry=value['datasets'][1]
        entry['reader_artifact_reference'].pop('version');entry['reader_version']='0.1.0rc8'
        result=self.call(value)['manifest']['datasets'][1]
        self.assertEqual(result['reader_version'],result['reader_artifact_reference']['version'])
        self.assertEqual(result['release_index_reference'],entry['release_index_reference'])

    def test_code_or_qualification_cannot_escape_own_public_prefix(self):
        for path in ('../qualification.json','other/qualification.json',p.PREFIX+'/other.json'):
            with self.subTest(path=path),self.assertRaises((ValueError,RuntimeError)):
                self.call(qualification=dict(path=path,sha256='e'*64))
        wheel=dict(path='other/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
            sha256='d'*64,version='0.1.0rc13')
        with self.assertRaises(QualificationError):self.call(wheel=wheel)

    def test_malformed_or_timezone_free_stamp_refuses(self):
        for stamp in ('','wrong','2026-11-15T16:00:00'):
            with self.subTest(stamp=stamp),self.assertRaises(QualificationError):self.call(stamp=stamp)

    def test_predicted_cas_hash_equals_actual_atomic_writer_bytes_not_compact_json(self):
        from storage_manifest import write_release_manifest
        result=self.call()
        with tempfile.TemporaryDirectory() as directory:
            path=write_release_manifest(Path(directory),result['manifest'])
            self.assertEqual(path.read_bytes(),result['manifest_bytes'])
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(),result['manifest_sha256'])

    def test_actual_fractional_quantile_metadata_keeps_original_number_types(self):
        value=previous()
        value['datasets'][0]['query_contract']=dict(default_quantile=0.75,
            supported_quantiles=[0.5,0.6,0.75,0.9,0.95],price='1234.123456789012345678901234567890')
        original=deepcopy(value);result=self.call(value)
        observed=json.loads(result['manifest_bytes'])['datasets'][0]
        self.assertEqual(observed,original['datasets'][0])
        self.assertIs(type(observed['query_contract']['default_quantile']),float)
        self.assertIs(type(observed['query_contract']['supported_quantiles'][0]),float)
        self.assertEqual(value,original)

    def test_fractional_projection_equals_real_canonical_writer_bytes(self):
        from storage_manifest import write_release_manifest
        value=previous();value['datasets'][0]['query_contract']={'default_quantile':0.75}
        result=self.call(value)
        with tempfile.TemporaryDirectory() as directory:
            path=write_release_manifest(Path(directory),result['manifest'])
            self.assertEqual(path.read_bytes(),result['manifest_bytes'])

    def test_duplicate_and_nonfinite_original_tokens_are_never_normalized_away(self):
        value=previous();raw=encoded(value)
        args=dict(wheel={'path':p.PREFIX+'/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',
                         'sha256':'d'*64,'version':'0.1.0rc13'},
                  qualification={'path':p.PREFIX+'/qualification.json','sha256':'e'*64},stamp='2026-11-17T14:00:00Z')
        for changed in (b'{"duplicate":1,"duplicate":2}',raw[:-1]+b',"x":NaN}',raw[:-1]+b',"x":Infinity}',raw[:-1]+b',"x":1e999}'):
            with self.subTest(raw=changed[:40]),self.assertRaises((ValueError,RuntimeError)):
                p.project(changed,expected_previous_sha256=hashlib.sha256(changed).hexdigest(),**args)


if __name__=='__main__':unittest.main()
