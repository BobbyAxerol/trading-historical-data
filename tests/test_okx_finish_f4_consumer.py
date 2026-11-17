"""Finite configuration/pagination fixtures, NOT real installed-user evidence."""
from copy import deepcopy
from decimal import Decimal
import unittest

from tools.okx_overnight import f_finish_f4_consumer as c


def parameters():
    value=dict(username='bobby',uid=1000,gid=1000,groups=[996,1000],venv='.venv',mode='baseline',
        cycle='a'*64,manifest_sha256='b'*64,canonical_manifest_sha256='b'*64,
        references={name:dict(path='crypto/okx/'+name+'/release.json',sha256='c'*64) for name in c.IDS},
        artifact_reference=dict(path='crypto/okx/reader/primus_historical_market_data-0.1.0rc13-py3-none-any.whl',sha256='d'*64,version='0.1.0rc13'),
        deadline_epoch=c.FINISH,probe_source_sha256='e'*64,authenticator_sha256='f'*64)
    value['reader_artifact_references']={key:deepcopy(value['artifact_reference']) for key in c.IDS}
    return value


class ConsumerTests(unittest.TestCase):
    def test_all_three_existing_environments_and_private_shadow_view(self):
        for user,venv in (('bobby','.venv'),('bobby','.venv-hmd-reader'),('thanhvuong','.venv')):
            p=parameters();p.update(username=user,uid=1000 if user=='bobby' else 1001,
                gid=1000 if user=='bobby' else 1001,groups=[996,1000 if user=='bobby' else 1001],venv=venv)
            root,name=c.config(p,now=c.FINISH-600)
            self.assertEqual(root,c.STORAGE);self.assertTrue(name.startswith('primus-hmd-okx-f4-user-'))
            p['mode']='shadow';root,_=c.config(p,now=c.FINISH-600)
            self.assertEqual(root,c.STORAGE/('crypto/okx/reader_qualification/f4-'+p['cycle']+'/_reader_shadow'))

    def test_scope_identity_environment_pin_and_deadline_changes_refuse(self):
        for key,value in (('uid',True),('gid',0),('groups',[1000,1000]),('venv','other'),('mode','latest'),
                ('cycle','A'*64),('deadline_epoch',float('inf')),('deadline_epoch',c.FINISH+1)):
            p=parameters();p[key]=value
            with self.subTest(key=key),self.assertRaises(ValueError):c.config(p,now=c.FINISH-600)
        p=parameters();p['references'].pop(c.IDS[-1])
        with self.assertRaisesRegex(ValueError,'ALL_SIX'):c.config(p,now=c.FINISH-600)
        p=parameters();p['artifact_reference']['version']='0.1.0rc14'
        with self.assertRaisesRegex(ValueError,'UNCHANGED'):c.config(p,now=c.FINISH-600)

    def test_distinct_historical_release_readers_preserved_without_environment_downgrade(self):
        p=parameters()
        for key,version in zip(c.IDS,('0.1.0rc12','0.1.0rc12','0.1.0rc12','0.1.0rc13','0.1.0rc9','0.1.0rc9')):
            p['reader_artifact_references'][key]['version']=version
        c.config(p,now=c.FINISH-600)
        self.assertEqual(p['artifact_reference']['version'],'0.1.0rc13')
        p['reader_artifact_references'][c.IDS[0]]['version']='0.1.0rc14'
        with self.assertRaisesRegex(ValueError,'HISTORICAL_READER'):c.config(p,now=c.FINISH-600)

    def test_relative_paths_and_finite_exact_financial_values(self):
        for path in ('/srv/a','../a','a/../b','a//b','a/./b','a\\b','a\x00b'):
            with self.subTest(path=path),self.assertRaises(ValueError):c.relative(path)
        self.assertEqual(c.exact([Decimal('-0.00'),None,False,123]),[{'decimal':'-0.00'},None,False,123])
        for value in (1.1,Decimal('NaN'),b'bytes'):
            with self.assertRaises(ValueError):c.exact([value])

    def test_shadow_acl_checks_use_canonical_rw_alias_not_readonly_bind(self):
        p=parameters();p['mode']='shadow'
        root,_=c.config(p,now=c.FINISH-600);files=c.public_acl_files(p)
        self.assertTrue(all(c.STORAGE in path.parents and root not in path.parents for path in files))
        self.assertFalse(any('_reader_shadow' in str(path) for path in files))
        p['references'][c.IDS[-1]]=deepcopy(p['references'][c.IDS[-2]])
        self.assertEqual(len(c.public_acl_files(p)),7)

    def test_nomination_sql_requires_prior_original_reader_index_authentication(self):
        from pathlib import Path
        import tempfile
        with tempfile.TemporaryDirectory() as temp:
            root=Path(temp).resolve();index=root/'locator.sqlite';index.write_bytes(b'not-sqlite')
            with self.assertRaisesRegex(ValueError,'AUTHENTICATED_SDK_BEFORE_INDEX_SQL'):
                c.selector(root,c.IDS[4],dict(index=dict(path='locator.sqlite',bytes=10)))

    def test_cursor_cancel_resume_exact_and_query_mutation_rejected(self):
        class Table:
            def __init__(self,rows):self.rows=rows;self.num_rows=len(rows)
            def get_total_buffer_size(self):return 32
            def to_pylist(self):return self.rows
        class Reader:
            def page(self,*,start_ms,end_ms,max_rows,max_bytes,cursor=None):
                if cursor is not None and end_ms!=3:raise ValueError('cursor bound to another query')
                rows=[{'time':1},{'time':2}][1 if cursor else 0:]
                return dict(table=Table(rows[:max_rows]),cursor='next' if max_rows==1 and not cursor else None)
        rows,report=c.page_probe(Reader(),dict(start_ms=1,end_ms=3),lambda:None)
        self.assertEqual(rows,[{'time':1},{'time':2}]);self.assertTrue(report['cursor_resumed'])

    def test_argv_never_installs_or_fetches_and_authenticates_both_sources(self):
        p=parameters();source=b'pass';original=b'# original'
        p.update(probe_source_sha256=c.digest(source),authenticator_sha256=c.digest(original))
        argv=c.native_argv(p,source,original,now=c.FINISH-600)
        self.assertIn('--property=PrivateNetwork=yes',argv);self.assertIn('--property=Slice=primus-build.slice',argv)
        self.assertIn('/home/bobby/pool_alpha/.venv/bin/python',argv)
        self.assertFalse(any('BindReadOnlyPaths' in v for v in argv))
        with self.assertRaisesRegex(ValueError,'FROZEN_SOURCES'):c.native_argv(p,b'changed',original,now=c.FINISH-600)
        with self.assertRaisesRegex(ValueError,'SHADOW_ONLY'):c.native_argv(p,source,original,now=c.FINISH-600,proposed_path='/tmp/bad')


if __name__=='__main__':unittest.main()
