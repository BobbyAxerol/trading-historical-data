"""Generated F3 probe configuration and semantics, not real-user evidence."""
from pathlib import Path
import tempfile
import unittest

from tools.okx_overnight import f_finish_f3w_probe as p


def parameters(user='bobby',mode='shadow'):
    uid={'bobby':1000,'thanhvuong':1001}[user]
    wheel=dict(path=p.PREFIX+'/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',sha256='a'*64,version='0.1.0rc13')
    return dict(mode=mode,username=user,uid=uid,gid=uid,groups=sorted({uid,996}),
        deadline_epoch=p.DEADLINE,artifact_reference=wheel,manifest_sha256='b'*64,
        canonical_manifest_sha256='c'*64,
        reference_checks=[dict(as_of_ms=n+60000,event_ms=n,known_ms=n+60000,price='2000')
            for n in (1735689540000,1735693140000,1736294340000,1791158340000,1792454340000,1793750340000)],
        negative_checks=[1735689599999,1750000000000,1793750460000],
        noon=dict(start_ms=1791201600000,end_ms=1791252000000,
            instruments=['ETH-USD-261009-2000-C','ETH-USD-261009-1000-C'],selected=1),
        midnight=dict(instrument='ETH-USD-261009-2050-C',start_ms=1791244800000,
            end_ms=1791244860000,bootstrap_preroll_days=1),
        replay=dict(instrument='ETH-USD-261009-2000-C',start_ms=1791201600000,end_ms=1791201600001),
        public_files=[str(p.STORAGE/wheel['path']),str(p.STORAGE/p.PREFIX/'qualification.json'),
            str(p.STORAGE/'_primus_metadata/release_manifest.json'),
            str(p.STORAGE/'crypto/okx/original/day.json'),str(p.STORAGE/'crypto/okx/original/part.parquet')])


def selection(midnight=False):
    params=parameters();case=params['midnight' if midnight else 'noon'];at=case['start_ms'];end=case['end_ms']
    names=[case['instrument']] if midnight else case['instruments']
    rows=[];proofs={}
    for i,name in enumerate(names):
        inside=not midnight and i==0
        rows.append(dict(instrument=name,first_observed_ms=at-1,nominal_expiry_ms=end+1000,
            strike='2000' if inside else '1000',entry_eligible=inside,held_pin=True,
            identity_basis='PAST_ARCHIVE_PRESENCE_AND_NATIVE_ID_NOT_HISTORICAL_FACTOR_VINTAGE',
            reference_event_ms=at-60000,reference_known_ms=at))
        proofs[name]=dict(status='QUALIFIED_NATIVE_REPLAY_INVENTORY_PREFLIGHT',start_ms=at,end_ms=end,
            source_days=(end-1)//86400000-at//86400000+1,payload_rehashed=False,
            quote_freshness_through_interval_proven=False,venue_sequence_continuity=False,
            integrity_and_freshness_checked_at_payload_read=True,bootstrap_preroll_days=int(midnight))
    value=dict(status='NATIVE_ID_ATM_SELECTION_NOT_FACTOR_OR_FILL_CERTIFICATION',policy='atm20_native_identity',
        reference_snapshot_id=p.CORE,book_snapshot_id=p.BOOK,as_of_ms=at,book_payload_bytes_read=0,
        historical_factor_vintages=False,economic_conversion=False,automatic_executable_full_chain=False,
        instruments=rows,held_coverage=proofs,reference=dict(event_ms=at-60000,known_ms=at,price='2000',
            availability='MODELED_CONFIRMED_BAR_CLOSE_NOT_OBSERVED_PUBLICATION'))
    return value,dict(at=at,held=names,end=end,selected=None if midnight else 1,midnight=midnight)


class ProbeTests(unittest.TestCase):
    def test_both_exact_real_users_and_views_configure_without_io(self):
        for user in ('bobby','thanhvuong'):
            for mode in ('shadow','post'):
                params=parameters(user,mode)
                self.assertEqual(p.config(params,now=p.DEADLINE-3600),p.STORAGE/params['artifact_reference']['path'])

    def test_unapproved_identity_scope_hash_or_expired_clock_refuses(self):
        for key,value in (('uid',0),('mode','install'),('username','root'),('manifest_sha256','x'*64),
                ('groups',[1001]),('deadline_epoch',p.DEADLINE+1)):
            params=parameters();params[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):p.config(params,now=p.DEADLINE-3600)

    def test_shadow_is_unit_local_bind_of_same_lake_and_proposed_file_not_copy(self):
        source=Path(p.__file__).read_bytes();params=parameters('thanhvuong')
        proposed='/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3W-v1/closeout-1/publication/proposed-manifest.json'
        command=p.native_argv(params,source,source_sha256=p.sha(source),proposed_path=proposed,now=p.DEADLINE-3600)
        binds=[arg for arg in command if arg.startswith('--property=BindReadOnlyPaths=')]
        self.assertEqual(binds,['--property=BindReadOnlyPaths='+str(p.STORAGE)+':'+str(p.SHADOW)+' '+proposed+':'+str(p.SHADOW/'_primus_metadata/release_manifest.json')])
        self.assertIn('--property=ReadWritePaths='+str(p.STORAGE),command)
        self.assertIn('--uid=1001',command);self.assertIn('/home/thanhvuong/pool_alpha/.venv/bin/python',command)
        self.assertIn('--property=PrivateNetwork=yes',command);self.assertIn('--property=NoNewPrivileges=yes',command)
        self.assertFalse(any(arg.startswith('--property=BindReadOnlyPaths=') for arg in
            p.native_argv(dict(params,mode='post'),source,source_sha256=p.sha(source),
                proposed_path=proposed,now=p.DEADLINE-3600)))

    def test_wrong_frozen_program_or_manifest_bind_never_launches(self):
        source=Path(p.__file__).read_bytes()
        with self.assertRaises(ValueError):p.native_argv(parameters(),source,source_sha256='0'*64,
            proposed_path='/tmp/other',now=p.DEADLINE-3600)
        with self.assertRaises(ValueError):p.native_argv(parameters(),source,source_sha256=p.sha(source),
            proposed_path='/tmp/other',now=p.DEADLINE-3600)

    def test_installed_queries_use_own_default_interpreter_not_wheel_path_prepend(self):
        source=Path(p.__file__).read_bytes();params=parameters('bobby','post')
        proposed='/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3W-v1/closeout-1/publication/proposed-manifest.json'
        command=p.native_argv(params,source,source_sha256=p.sha(source),proposed_path=proposed,
            now=p.DEADLINE-3600,installed=True,venv='.venv-hmd-reader')
        self.assertIn('/home/bobby/pool_alpha/.venv-hmd-reader/bin/python',command)
        self.assertIn("scope['installed_main']('.venv-hmd-reader')",command[-2])
        self.assertFalse(any(arg.startswith('--property=BindReadOnlyPaths=') for arg in command))
        with self.assertRaises(ValueError):p.native_argv(dict(params,mode='shadow'),source,
            source_sha256=p.sha(source),proposed_path=proposed,now=p.DEADLINE-3600,installed=True)

    def test_other_users_or_noninstalled_probe_cannot_switch_environment(self):
        source=Path(p.__file__).read_bytes()
        proposed='/mnt/primus_market_data_01/primus/historical-market-data/state/okx_historical/phase_f_finish/20261117-F3W-v1/closeout-1/publication/proposed-manifest.json'
        for user,installed in (('thanhvuong',True),('bobby',False)):
            with self.assertRaises(ValueError):p.native_argv(parameters(user,'post'),source,
                source_sha256=p.sha(source),proposed_path=proposed,now=p.DEADLINE-3600,
                installed=installed,venv='.venv-hmd-reader')

    def test_inside_outside_and_midnight_causal_selection_checks(self):
        for midnight in (False,True):
            value,args=selection(midnight);self.assertEqual(len(p.selection(value,**args)),64)

    def test_forged_future_bootstrap_freshness_and_missing_held_are_rejected(self):
        for mode in ('future','bootstrap','freshness','missing','eligible','source_days'):
            value,args=selection(True);name=args['held'][0]
            if mode=='future':value['instruments'][0]['first_observed_ms']=args['at']+1
            elif mode=='bootstrap':value['held_coverage'][name]['bootstrap_preroll_days']=0
            elif mode=='freshness':value['held_coverage'][name]['quote_freshness_through_interval_proven']=True
            elif mode=='missing':value['instruments']=[]
            elif mode=='eligible':value['instruments'][0]['entry_eligible']=True
            else:value['held_coverage'][name]['source_days']=2
            with self.subTest(mode=mode),self.assertRaises(ValueError):p.selection(value,**args)

    def test_generated_native_case_input_is_not_itself_user_or_host_attestation(self):
        params=parameters();first=params['noon'];mid=params['midnight']
        native=dict(status='F3_REFERENCE_POLICY_HELD_REPLAY_CANDIDATE_NOT_EXECUTION_ATTESTATION',
            reference_snapshot_sha256=p.CORE,book_snapshot_sha256=p.BOOK,
            reference=dict(rows=53282,intervals=[dict(reader_checks=params['reference_checks'][:3]),
                dict(reader_checks=params['reference_checks'][3:])],
                negative_coverage_probes=[dict(as_of_ms=at) for at in params['negative_checks']]),
            held=[{key:first[key] for key in ('start_ms','end_ms','instruments')}]*30,
            period=dict(day_reports=[dict(reader_comparisons=[dict(as_of_ms=first['start_ms'],selected=first['selected'])])]),
            midnight_held=mid,payload=[params['replay']]*3)
        result=p.cases(native)
        self.assertEqual(result,{key:params[key] for key in result})
        self.assertNotIn('actual_two_user_gate',result)

    def test_native_acl_check_does_not_truncate_even_unexpected_writable_generated_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'generated';path.write_bytes(b'preserved')
            with self.assertRaisesRegex(ValueError,'UNEXPECTED_WRITE'):p.deny_write(path)
            self.assertEqual(path.read_bytes(),b'preserved')


if __name__=='__main__':unittest.main()
