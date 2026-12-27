"""Generated TOML/record cases only; no real installation/user evidence."""
from copy import deepcopy
import io
import tomllib
import unittest
import zipfile

from tools.okx_overnight import f_finish_f3_env as p


def fixture(user='bobby'):
    old='0.1.0rc6' if user=='bobby' else '0.1.0rc4'
    name='primus_historical_market_data-'+old+'-py3-none-any.whl'
    path='/home/'+user+'/pool_alpha/wheels/'+name
    project=('[project]\nname = "research"\ndependencies = [\n'
        '    "quantbt-engine==1.0.8",\n    "'+p.NAME+' @ file://'+path+'",\n]\n').encode()
    lock=('version = 1\n[[package]]\nname = "research"\nversion = "1"\n'
        '[package.metadata]\nrequires-dist = [\n'
        '    { name = "'+p.NAME+'", path = "'+path+'" },\n]\n'
        '[[package]]\nname = "'+p.NAME+'"\nversion = "'+old+'"\n'
        'source = { path = "'+path+'" }\n'
        'dependencies = [{ name = "duckdb" }, { name = "pandas" }, { name = "pyarrow" }]\n'
        'wheels = [{ filename = "'+name+'", hash = "sha256:'+'a'*64+'" }]\n'
        '[package.metadata]\nrequires-dist = [\n'
        '    { name = "duckdb", specifier = "==1.5.5" },\n'
        '    { name = "pandas", specifier = "==2.3.3" },\n'
        '    { name = "pyarrow", specifier = "==24.0.0" },\n]\n'
        '[[package]]\nname = "quantbt-engine"\nversion = "1.0.8"\n'
        'source = { registry = "https://pypi.org/simple" }\n').encode()
    wheel=dict(path=str(p.PUBLIC/p.FILENAME),sha256='b'*64,version=p.VERSION)
    return project,lock,dict(user=user,wheel=wheel)


class EnvironmentTests(unittest.TestCase):
    def test_both_users_only_hmd_pin_changes_keep_quantbt_and_native_graph(self):
        for user in ('bobby','thanhvuong'):
            project,lock,kw=fixture(user);value=p.plan(project,lock,**kw)
            self.assertFalse(value['environment_changed']);self.assertEqual(value['other_packages'],2)
            changes=value['changes'];self.assertEqual(len(changes),2)
            self.assertIn('quantbt-engine==1.0.8',changes[0]['after_bytes'].decode())
            after=tomllib.loads(changes[1]['after_bytes'].decode())
            self.assertEqual(after['package'][-1],tomllib.loads(lock.decode())['package'][-1])
            self.assertEqual(after['package'][1]['version'],p.VERSION)
            self.assertEqual(after['package'][1]['wheels'][0]['hash'],'sha256:'+'b'*64)
            self.assertEqual(changes[0]['before_sha256'],p.sha(project))

    def test_alternate_user_or_wheel_is_not_authorized(self):
        project,lock,kw=fixture()
        for key,value in (('user','root'),('wheel',dict(kw['wheel'],path='/tmp/reader.whl')),
                ('wheel',dict(kw['wheel'],sha256='z'*64)),('wheel',dict(kw['wheel'],version='9'))):
            with self.subTest(key=key),self.assertRaises(ValueError):p.plan(project,lock,**dict(kw,**{key:value}))

    def test_duplicate_or_missing_direct_requirement_refuses(self):
        project,lock,kw=fixture()
        for modified in (project.replace(b'quantbt-engine==1.0.8',b'primus-historical-market-data>=0'),
                project.replace(b'primus-historical-market-data @',b'other @')):
            with self.assertRaises(ValueError):p.plan(modified,lock,**kw)

    def test_wrong_native_requirement_or_wheel_hash_refuses(self):
        project,lock,kw=fixture()
        for modified in (lock.replace(b'==24.0.0',b'>=24.0.0'),
                lock.replace(b'sha256:'+b'a'*64,b'unknown'),
                lock.replace(b'name = "pandas" },',b'name = "numpy" },')):
            with self.assertRaises(ValueError):p.plan(project,modified,**kw)

    def test_unexpected_old_path_occurrence_cannot_be_blindly_rewritten(self):
        project,lock,kw=fixture();old=tomllib.loads(lock.decode())['package'][1]['source']['path']
        with self.assertRaises(ValueError):p.plan(project,lock+('\n# '+old+'\n').encode(),**kw)

    def test_original_lock_source_must_be_same_users_existing_wheel(self):
        project,lock,kw=fixture()
        with self.assertRaises(ValueError):p.plan(project,lock.replace(b'/home/bobby/',b'/home/thanhvuong/'),**kw)

    def test_installer_never_syncs_or_upgrades_dependencies_or_uses_network(self):
        _,_,kw=fixture()
        for user,env in (('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')):
            command=p.install_argv(user=user,venv=env,wheel=kw['wheel'])
            self.assertEqual(command[1:3],['pip','install'])
            for flag in ('--no-deps','--offline','--no-index','--no-build','--no-cache','--no-python-downloads'):
                self.assertIn(flag,command)
            self.assertNotIn('sync',command);self.assertNotIn('--upgrade',command)
        with self.assertRaises(ValueError):p.install_argv(user='thanhvuong',venv='.venv-hmd-reader',wheel=kw['wheel'])
        self.assertIn('--check',p.lock_check_argv('bobby'))

    def wheel(self,members=('data_loader.py','loaders/__init__.py')):
        out=io.BytesIO()
        with zipfile.ZipFile(out,'w') as archive:
            for name in members:archive.writestr(name,b'# generated\n')
        return out.getvalue()

    def test_existing_console_records_legal_other_dist_collision_not_legal(self):
        p.collision_check(self.wheel(),other_records=[b'../../../bin/tool,,\nother.py,,\n'],
            existing_files=['data_loader.py'],old_reader_files=['data_loader.py'])
        for record in (b'data_loader.py,,\n',b'old_hmd.py,,\n',b'./data_loader.py,,\n',b'x/../data_loader.py,,\n'):
            with self.assertRaises(ValueError):p.collision_check(self.wheel(),other_records=[record],
                existing_files=['data_loader.py'],old_reader_files=['data_loader.py','old_hmd.py'])

    def test_unowned_file_and_traversal_wheel_are_not_overwritten(self):
        with self.assertRaises(ValueError):p.collision_check(self.wheel(),other_records=[],
            existing_files=['data_loader.py'],old_reader_files=[])
        for name in ('../outside.py','/absolute.py','wheel.data/purelib/out.py'):
            with self.assertRaises(ValueError):p.collision_check(self.wheel([name]),other_records=[],
                existing_files=[],old_reader_files=[])

    def test_duplicate_record_or_wheel_member_refuses(self):
        with self.assertRaises(ValueError):p.record_names(b'a,,\na,,\n')
        with self.assertWarns(UserWarning):raw=self.wheel(['a.py','a.py'])
        with self.assertRaises(ValueError):p.collision_check(raw,other_records=[],existing_files=[],old_reader_files=[])

    def test_before_after_retains_every_other_distribution_record(self):
        before={p.NAME:dict(version='0.1.0rc4'), 'quantbt-engine':dict(version='1.0.8',record='x')}
        after=deepcopy(before);after[p.NAME]['version']=p.VERSION
        self.assertEqual(p.compare_dependencies(before,after)['other_distributions'],1)
        after['quantbt-engine']['record']='changed'
        with self.assertRaises(ValueError):p.compare_dependencies(before,after)

    def test_finalization_never_renews_clock_or_forgets_prior_user_query_costs(self):
        reg=dict(phase_started_epoch=1000,deadline_epoch=29800,
            caps=dict(finalization_cpu_seconds=9000,finalization_read_bytes=128*1024**3))
        completion=dict(status='F3_PENDING_QUALIFIED_CODE_ONLY_ENV_FINALIZATION',failure=None,
            published_manifest=True,actual_terminal_known=True,original_reservation_pending=True,
            reservation_settled=False,existing_environments_upgraded=False,phase_deadline_epoch=29800,
            finished_epoch=2000,publication_cpu_seconds=1000,publication_read_reserved_bytes=64*1024**3)
        self.assertFalse(p.finalization_fit(reg,completion,now=2100)['new_reservation'])
        for changed in (dict(publication_cpu_seconds=5001),dict(publication_read_reserved_bytes=0),
                dict(original_reservation_pending=False),dict(reservation_settled=True),dict(actual_terminal_known=False)):
            with self.subTest(changed=changed),self.assertRaises(ValueError):
                p.finalization_fit(reg,dict(completion,**changed),now=2100)
        with self.assertRaises(ValueError):p.finalization_fit(reg,completion,now=24000)


if __name__=='__main__':unittest.main()
