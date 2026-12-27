"""Generated kernel facts only; no real worker/profile/commissioning PASS."""
import hashlib
import io
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from collectors.okx import commissioning_kernel as k
from collectors.okx.commissioning_readiness import ExecutionProfile, execution_evidence
from tests import test_okx_commissioning_readiness as fixtures


class KernelFactsTests(unittest.TestCase):
    def setUp(self):
        self.identity = SimpleNamespace(st_dev=2048, st_ino=99, st_size=5,
            st_mtime_ns=1794690000123456789, st_ctime_ns=1794690000987654321,
            st_mode=0o100444)
        self.files = {
            '/proc/self/status': 'NoNewPrivs:\t1\nCapEff:\t0000000000000000\n'
                'CapPrm:\t0000000000000000\nCapBnd:\t0000000000000000\n',
            '/proc/self/cgroup': '0::/\n',
            '/sys/fs/cgroup/cpu.max': '100000 100000\n',
            '/sys/fs/cgroup/memory.max': str(2*1024**3)+'\n',
            '/sys/fs/cgroup/memory.swap.max': '0\n',
            '/sys/fs/cgroup/pids.max': '128\n',
            '/sys/fs/cgroup/memory.events': 'low 0\nhigh 0\noom 0\noom_kill 0\n',
            '/proc/self/net/dev': 'header1\nheader2\n lo: 0 0\n',
        }

    def collect(self, **changes):
        files=dict(self.files, **changes)
        def read(path, cap):
            value=files[str(path)];self.assertLessEqual(len(value.encode()),cap)
            return value
        with patch.object(k, '_source', return_value=k._signature(self.identity)), \
                patch.object(k, '_read', side_effect=read), \
                patch.object(k.Path, 'stat', return_value=self.identity), \
                patch.object(k.os, 'readlink', side_effect=lambda p: {
                    '/proc/self/ns/net':'net:[4]', '/proc/self/ns/pid':'pid:[5]',
                    '/proc/self/ns/ipc':'ipc:[6]'}[p]), \
                patch.object(k.os, 'getuid', return_value=1000), \
                patch.object(k.os, 'geteuid', return_value=1000), \
                patch.object(k.os, 'uname', return_value=SimpleNamespace(nodename='a'*12)), \
                patch.object(k.os, 'statvfs', return_value=SimpleNamespace(f_flag=k.os.ST_RDONLY)):
            return k.kernel_facts('b'*64)

    def test_collected_fields_feed_existing_validator_not_a_new_profile_or_acceptance(self):
        doc, _, expected=fixtures.ExecutionEvidenceTests().fixture()
        facts=self.collect();result=execution_evidence(doc,facts,**expected)
        self.assertFalse(result['actual_collection_attested'])
        for key in ('actual_collection_attested','commissioned','permanent_updater'):
            self.assertIs(facts[key],False)
        self.assertEqual(facts['source_signature'][3:],
            [1794690000123456789,1794690000987654321])
        self.assertIs(type(facts['collected_epoch_ns']),int)

    def test_root_and_nested_unified_cgroup_paths(self):
        self.assertEqual(k._cgroup('0::/\n'),Path('/sys/fs/cgroup'))
        self.assertEqual(k._cgroup('0::/primus.slice/docker-dead.scope\n'),
            Path('/sys/fs/cgroup/primus.slice/docker-dead.scope'))

    def test_live_rest_venue_and_archive_profiles_reuse_the_same_validator(self):
        for cpus,memory in ((1,1024**3),(2,2*1024**3)):
            with self.subTest(cpus=cpus,memory=memory):
                facts=self.collect(**{'/sys/fs/cgroup/cpu.max':f'{cpus*100000} 100000\n',
                    '/sys/fs/cgroup/memory.max':str(memory)+'\n',
                    '/proc/self/net/dev':'header\nheader\n lo: 0\n eth0: 0\n'})
                doc,_,expected=fixtures.ExecutionEvidenceTests().fixture('bridge')
                doc['HostConfig'].update(NanoCpus=cpus*1000000000,
                    Memory=memory,MemorySwap=memory)
                expected['profile']=ExecutionProfile(cpus,memory,'bridge')
                result=execution_evidence(doc,facts,**expected)
                self.assertFalse(result['live_canary_qualified'])

    def test_cgroup_traversal_hybrid_duplicate_and_ambiguous_paths_refuse(self):
        for value in ('0::/../host\n','0::/a/../b\n','0::/a//b\n',
                '0::/a/./b\n','0::relative\n','0::/\n1:memory:/\n',
                '0::/\n0::/\n','0::/space here\n','0:://a\n',''):
            with self.subTest(value=value),self.assertRaises(QualificationError):k._cgroup(value)

    def test_status_and_oom_duplicates_or_noninteger_counters_refuse(self):
        with self.assertRaises(QualificationError):k._fields('CapEff: 0\nCapEff: 1\n')
        for text in ('oom_kill 0.0\n','oom_kill -1\n','oom_kill 0\noom_kill 1\n','oom 0\n'):
            with self.subTest(text=text),self.assertRaises(QualificationError):k._events(text)

    def test_memory_oom_is_observed_not_fabricated_zero(self):
        facts=self.collect(**{'/sys/fs/cgroup/memory.events':'oom_kill 1\n'})
        self.assertEqual(facts['cgroup']['oom_kill'],1)
        doc, _, expected=fixtures.ExecutionEvidenceTests().fixture()
        with self.assertRaises(QualificationError):execution_evidence(doc,facts,**expected)

    def test_missing_or_malformed_security_fields_refuse_collection(self):
        for status in ('CapEff: 0\n','NoNewPrivs: yes\nCapEff: 0\nCapPrm: 0\nCapBnd: 0\n',
                self.files['/proc/self/status'].replace('0000000000000000','bad')):
            with self.subTest(status=status),self.assertRaises(QualificationError):
                self.collect(**{'/proc/self/status':status})

    def test_interface_names_not_counts_and_duplicate_names_refuse(self):
        self.assertEqual(k._interfaces('head\nhead\n eth0: 0\n lo: 0\n'),['eth0','lo'])
        for text in ('head\nhead\n lo: 0\n lo: 1\n','head\nhead\n malformed\n','head\nhead\n'):
            with self.assertRaises(QualificationError):k._interfaces(text)

    def test_read_is_bounded_even_when_virtual_stat_size_is_zero(self):
        for value in (b'',b'a'*5):
            with patch.object(k.Path,'open',return_value=io.BytesIO(value)),self.assertRaises(QualificationError):
                k._read('/virtual',4)
        with patch.object(k.Path,'open',return_value=io.BytesIO(b'abcd')):
            self.assertEqual(k._read('/virtual',4),'abcd')

    def test_source_content_hash_exact_identity_and_integer_ns(self):
        body=b'abcde';pin=hashlib.sha256(body).hexdigest()
        with patch.object(k.Path,'stat',return_value=self.identity), \
                patch.object(k.Path,'is_symlink',return_value=False), \
                patch.object(k.Path,'open',return_value=io.BytesIO(body)):
            signature=k._source('/source.zip',pin)
        self.assertEqual(signature,k._signature(self.identity))
        for value in signature:self.assertIs(type(value),int)

    def test_source_hash_stat_drift_symlink_oversize_or_declared_pin_refuse(self):
        pin=hashlib.sha256(b'abcde').hexdigest()
        for changed in (dict(st_mtime_ns=self.identity.st_mtime_ns+1),dict(st_size=6)):
            after=SimpleNamespace(**dict(vars(self.identity),**changed))
            with patch.object(k.Path,'stat',side_effect=[self.identity,after]), \
                    patch.object(k.Path,'is_symlink',return_value=False), \
                    patch.object(k.Path,'open',return_value=io.BytesIO(b'abcde')), \
                    self.assertRaises(QualificationError):k._source('/source.zip',pin)
        for value in ('wrong','A'*64,True):
            with self.assertRaises(QualificationError):k._source('/source.zip',value)
        for identity,symlink in ((self.identity,True),
                (SimpleNamespace(**dict(vars(self.identity),st_size=k.SOURCE_CAP+1)),False)):
            with patch.object(k.Path,'stat',return_value=identity), \
                    patch.object(k.Path,'is_symlink',return_value=symlink), \
                    self.assertRaises(QualificationError):k._source('/source.zip',pin)

    def test_missing_metadata_or_wrong_source_bytes_never_fall_back_to_declared_facts(self):
        with patch.object(k.Path,'open',side_effect=FileNotFoundError), \
                self.assertRaises(FileNotFoundError):k._read('/missing',64)
        with patch.object(k.Path,'stat',return_value=self.identity), \
                patch.object(k.Path,'is_symlink',return_value=False), \
                patch.object(k.Path,'open',return_value=io.BytesIO(b'abcde')), \
                self.assertRaises(QualificationError):k._source('/source.zip','b'*64)
    def test_readonly_kernel_collection_does_not_import_native_libraries(self):
        import ast
        code=ast.parse(Path(k.__file__).read_text())
        names=[node.names[0].name for node in ast.walk(code) if isinstance(node,ast.Import)]
        self.assertFalse(set(names)&{'pandas','pyarrow','duckdb','requests','subprocess'})


if __name__=='__main__':unittest.main()
