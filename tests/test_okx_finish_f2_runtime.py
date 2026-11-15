"""Generated Docker/config fixtures only, not actual profile attestation."""
from copy import deepcopy
import unittest

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import f_finish_f2_runtime as r


def fixture():
    reg=dict(source_zip_sha256='a'*64,registration_sha256='b'*64)
    host=dict(NanoCpus=2*10**9,Memory=4*r.q.GIB,MemorySwap=4*r.q.GIB,PidsLimit=128,
        ReadonlyRootfs=True,NetworkMode='none',CgroupParent='primus-build.slice',CapDrop=['ALL'],
        SecurityOpt=['no-new-privileges'],RestartPolicy=dict(Name='no'),
        LogConfig=dict(Type='json-file',Config={'max-size':'2m','max-file':'2'}),
        Tmpfs={'/tmp':'rw,nosuid,noexec,size=32m'})
    actual=dict(Id='c'*64,Name='/'+r.NAME,Image=r.IMAGE,RestartCount=0,HostConfig=host,
        Config=dict(User='1000:1000',Entrypoint=['python'],Cmd=r.bootstrap('a'*64,'b'*64),
            Env=['PYTHONDONTWRITEBYTECODE=1','OMP_NUM_THREADS=1','OPENBLAS_NUM_THREADS=1',
                'TMPDIR=/out/_scratch/fixtures']),
        Mounts=[dict(Type='bind',Source=str(path),Destination=target,RW=not readonly)
            for path,target,readonly in r.bindings()],
        State=dict(Running=True,OOMKilled=False,Dead=False,Paused=False,Restarting=False,Error='',
            Pid=123,ExitCode=0,Status='running'))
    return reg,actual


class F2RuntimeTests(unittest.TestCase):
    def test_exact_frozen_generated_profile_and_command(self):
        reg,actual=fixture();self.assertTrue(r.actual_profile(actual,reg,actual['Id'])['Running'])
        command=r.argv('a'*64,'b'*64)
        self.assertEqual(command[:5],['sudo','-n','docker','run','-d'])
        self.assertEqual(command[command.index('--pull')+1],'never')
        self.assertNotIn('--rm',command);self.assertIn(r.IMAGE,command)
        compile(r.bootstrap('a'*64,'b'*64)[-1],'<F2 bootstrap>','exec')

    def test_any_kernel_intent_drift_is_refused(self):
        for key,value in (('Memory',8*r.q.GIB),('MemorySwap',-1),('NanoCpus',3*10**9),
                ('NetworkMode','bridge'),('ReadonlyRootfs',False),('Privileged',True),
                ('RestartPolicy',dict(Name='always')),('PidMode','host')):
            reg,actual=fixture();actual['HostConfig'][key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):r.actual_profile(actual,reg,actual['Id'])

    def test_source_command_identity_oom_and_extra_mount_cannot_be_adopted(self):
        for change in (lambda v:v.update(Id='d'*64),lambda v:v.update(Image='sha256:'+'d'*64),
                lambda v:v.update(RestartCount=1),lambda v:v['State'].update(OOMKilled=True),
                lambda v:v['State'].update(Running='false'),
                lambda v:v['State'].update(Pid=0),
                lambda v:v['Config'].update(Cmd=['-c','pass']),
                lambda v:v['Mounts'].append(dict(Type='bind',Source='/var/run/docker.sock',
                    Destination='/docker.sock',RW=True))):
            reg,actual=fixture();change(actual)
            with self.assertRaises(QualificationError):r.actual_profile(actual,reg,'c'*64)

    def test_original_input_prior_storage_and_control_are_readonly(self):
        values={target:readonly for _,target,readonly in r.bindings()}
        self.assertTrue(all(values[name] for name in ('/input','/prior','/storage','/control','/source.zip')))
        self.assertFalse(values['/out'])
        self.assertEqual(len([p for p in values if p.startswith('/lease-')]),4)
        for value in ('../bad','a'*63,'A'*64):
            with self.assertRaises(QualificationError):r.bootstrap(value,'b'*64)


if __name__=='__main__':unittest.main()
