"""Source-only probe fixtures; not an actual Linux-user/Parquet acceptance."""
import copy
from decimal import Decimal
import errno
import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from tools.okx_overnight import n03_probe as n

PREFIX=str(n.STORAGE)+'/crypto/okx/nonbook_history/version=v1/snapshot=synthetic'


class Table:
    def __init__(self,values,owned=1024):self.values=values;self.num_rows=len(values);self.owned=owned
    def get_total_buffer_size(self):return self.owned
    def to_pylist(self):return self.values


class N03ProbeTests(unittest.TestCase):
    def config(self,**overrides):
        result=dict(mode='endpoint',username='thanhvuong',uid=1001,deadline_epoch=n.DEADLINE,
            artifact=PREFIX+'/primus_historical_market_data-0.1.0rc11-py3-none-any.whl',
            artifact_sha256='a'*64,snapshot_sha256='b'*64,public_files=[PREFIX+'/'+name for name in
                ('primus_historical_market_data-0.1.0rc11-py3-none-any.whl','release.json','index.sqlite','part-00000001.parquet')],
            public_directories=[PREFIX,str(n.STORAGE),str(n.STORAGE/'_primus_metadata')],cases=[dict(kind='trades',instrument='ETH-USDT-SWAP',bar=None,
                start_ms=0,end_ms=60000,coverage_rows=100)])
        result['public_files'].append(str(n.STORAGE/'_primus_metadata/release_manifest.json'))
        result.update(overrides);return result

    def row(self,trade='9'):
        return dict(venue='OKX',instrument='ETH-USDT-SWAP',series_kind='trades',bar=None,event_ts_ms=1,
            known_from_ms=1,capacity_observed=False,trade_id=trade,event_key=hashlib.sha256(trade.encode()).hexdigest(),
            price=Decimal('2000.123456789012345678'),quantity=Decimal('0.0060349999999999996'))

    def security(self):
        own={'cpu.max':'100000 100000','memory.max':str(2*1024**3),'memory.swap.max':'0','pids.max':'128'}
        return dict(relative=n.PHASE_CGROUP+'/primus-hmd-okx-n-20261113-n03-a1-endpoint-thanhvuong.service',
            status=dict(NoNewPrivs='1',**{key:'0000000000000000' for key in ('CapEff','CapPrm','CapBnd','CapAmb')}),
            interfaces={'lo'},own=own,phase=dict(own),parent={'cpu.max':'300000 100000','memory.max':str(8*1024**3)})

    def test_user_probe_requires_actual_finite_offline_unit_and_shared_phase_limits(self):
        result=n.security(self.config(),**self.security())
        self.assertEqual(result['aggregate_cpus'],1);self.assertEqual(result['aggregate_memory_bytes'],2*1024**3)
        self.assertTrue(result['all_capabilities_dropped']);self.assertEqual(result['network_interfaces'],['lo'])

    def test_env_claims_or_another_user_unit_do_not_substitute_for_actual_cgroup(self):
        for relative in ('/',n.PHASE_CGROUP+'/other.service',
            n.PHASE_CGROUP+'/primus-hmd-okx-n-20261113-n03-a1-endpoint-bobby.service'):
            args=self.security();args['relative']=relative
            with self.assertRaisesRegex(ValueError,'ACTUAL_FINITE_PHASE_UNIT_CGROUP'):n.security(self.config(),**args)

    def test_capability_network_swap_or_aggregate_limit_drift_refused(self):
        variants=[]
        for key in ('NoNewPrivs','CapEff','CapPrm','CapBnd','CapAmb'):
            args=self.security();args['status'][key]='0' if key=='NoNewPrivs' else '0000000000000001';variants.append(args)
        args=self.security();args['interfaces']={'lo','eth0'};variants.append(args)
        for scope,key,value in [('phase','memory.max',str(4*1024**3)),('own','memory.swap.max',str(1024**3)),
            ('parent','cpu.max','400000 100000')]:
            args=self.security();args[scope][key]=value;variants.append(args)
        for args in variants:
            with self.assertRaises(ValueError):n.security(self.config(),**args)

    def page(self,values=None,**overrides):
        table=Table(values if values is not None else [self.row('9'),self.row('10')])
        result=dict(snapshot_id='b'*64,rows=table.num_rows,bytes=table.owned,table=table,cursor='not used here')
        result.update(overrides);return result

    def check_page(self,page):return n.page_values(page,self.config()['cases'][0],snapshot_sha256='b'*64)

    def test_explicit_endpoint_and_acl_modes_are_configuration_not_runtime_pass(self):
        with (patch.object(n.Path,'open',side_effect=AssertionError('no live file read')),
            patch.object(n.Path,'mkdir',side_effect=AssertionError('no activation'))):
            self.assertEqual(n.config(self.config(),now=1),Path(self.config()['artifact']))
            n.config(self.config(mode='acl',cases=[]),now=1)

    def test_unknown_fields_user_modes_bool_uid_or_weak_pins_refused(self):
        for changes in (dict(extra=True),dict(username='root'),dict(mode='install'),dict(uid=True),
            dict(snapshot_sha256='latest'),dict(artifact_sha256='a'*63)):
            with self.subTest(changes=changes),self.assertRaises(ValueError):n.config(self.config(**changes),now=1)

    def test_no_new_phase_deadline_from_probe_call_or_nonfinite_clock(self):
        for deadline in (n.DEADLINE+1,60,float('nan'),float('inf'),True):
            with self.assertRaisesRegex(ValueError,'FIXED_PHASE_DEADLINE'):
                n.config(self.config(deadline_epoch=deadline),now=1)

    def test_no_arbitrary_other_dataset_private_or_escaping_public_path(self):
        for artifact in ('/tmp/reader.whl',str(n.STORAGE)+'/crypto/okx/orderbook/x.whl',
            PREFIX+'/../primus_historical_market_data-0.1.0rc11-py3-none-any.whl'):
            with self.assertRaises(ValueError):n.config(self.config(artifact=artifact),now=1)
        for files in ([*self.config()['public_files'],str(n.PRIVATE)],
            [*self.config()['public_files'],PREFIX+'other/release.json']):
            with self.assertRaises(ValueError):n.config(self.config(public_files=files),now=1)

    def test_query_span_count_cadence_and_unique_instruments_are_bounded(self):
        case=self.config()['cases'][0]
        for cases in ([],[case]*9,[case,case],[dict(case,end_ms=86400001)],
            [dict(case,start_ms=True)],[dict(case,bar='5m')],[dict(case,kind='rfq')]):
            with self.subTest(cases=cases),self.assertRaises(ValueError):n.config(self.config(cases=cases),now=1)
        with self.assertRaises(ValueError):n.config(self.config(mode='acl'),now=1)

    def test_user_denials_cannot_omit_payload_manifest_or_canonical_parent_directories(self):
        params=self.config()
        for value in params['public_files']:
            changed=copy.deepcopy(params);changed['public_files'].remove(value)
            with self.assertRaises(ValueError):n.config(changed,now=1)
        for value in params['public_directories']:
            changed=copy.deepcopy(params);changed['public_directories'].remove(value)
            with self.assertRaises(ValueError):n.config(changed,now=1)

    def test_exact_decimal_half_open_rows_and_numeric_id_order(self):
        keys=self.check_page(self.page());self.assertEqual([key[2] for key in keys],['9','10'])
        self.assertEqual(len(keys),2)

    def test_float_knowledge_lower_bound_wrong_identity_or_half_open_end_refused(self):
        for changes in (dict(price=2000.1),dict(quantity=float('nan')),dict(known_from_ms=0),
            dict(venue='OTHER'),dict(event_ts_ms=60000),dict(event_ts_ms=True),dict(capacity_observed=True),
            dict(instrument='BTC-USDT-SWAP'),dict(trade_id=1.5),dict(event_key='not a hash')):
            with self.subTest(changes=changes),self.assertRaises(ValueError):
                self.check_page(self.page([dict(self.row(),**changes)]))

    def test_snapshot_owned_bytes_row_count_and_duplicates_fail_closed(self):
        for page in (self.page(snapshot_id='c'*64),self.page(bytes=256*1024+1),self.page(rows=1),
            self.page([]),self.page([self.row(),self.row()]),self.page([self.row('10'),self.row('9')])):
            with self.assertRaises(ValueError):self.check_page(page)

    def test_actual_permission_errno_is_required_not_readonly_mount_or_missing_file(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'existing';path.write_bytes(b'fixture')
            for error in (errno.EACCES,errno.EPERM):
                with patch.object(n.os,'open',side_effect=OSError(error,'synthetic')):n.deny_file_write(path)
            for error in (errno.ENOENT,errno.EROFS,errno.EIO):
                with patch.object(n.os,'open',side_effect=OSError(error,'synthetic')):
                    with self.assertRaisesRegex(ValueError,'NOT_NATIVE_ACL'):n.deny_file_write(path)

    def test_unexpected_write_access_closes_without_touching_content_or_creating_file(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'existing';path.write_bytes(b'fixture');before=path.stat()
            with self.assertRaisesRegex(ValueError,'UNEXPECTEDLY_WRITABLE'):n.deny_file_write(path)
            self.assertEqual(path.read_bytes(),b'fixture');self.assertEqual(path.stat().st_mtime_ns,before.st_mtime_ns)
            self.assertEqual(list(root.iterdir()),[path])
            with self.assertRaisesRegex(ValueError,'EXISTING_FILE'):n.deny_file_write(root/'missing')

    def test_wrong_actual_user_stops_before_wheel_open_query_or_environment_change(self):
        with patch.object(n.os,'getuid',return_value=9999),patch.object(n.time,'time',return_value=1):
            with self.assertRaisesRegex(ValueError,'OWN_LINUX_USER_POOL_AND_VENV'):n.run(self.config())

    def test_frozen_argv_switches_user_before_own_pool_chdir_without_shell_or_login(self):
        params=self.config();source=b'# synthetic probe body, not executed\n'
        with patch.object(n.time,'time',return_value=1):
            command=n.command(params,source,source_sha256=hashlib.sha256(source).hexdigest())
        self.assertEqual(command[:6],['sudo','-n','-u','thanhvuong','--','/home/thanhvuong/pool_alpha/.venv/bin/python'])
        self.assertEqual(command[6:9],['-I','-B','-c'])
        self.assertTrue(command[9].startswith("import os;os.chdir('/home/thanhvuong/pool_alpha')"))
        self.assertNotIn('/srv/primus/src',command[9]);self.assertNotIn('bash',command)
        with patch.object(n.time,'time',return_value=1):
            with self.assertRaisesRegex(ValueError,'FROZEN_SOURCE_PIN'):n.command(params,source,source_sha256='0'*64)


if __name__=='__main__':unittest.main()
