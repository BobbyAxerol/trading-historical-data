"""Literal N04 service contracts only; no systemd, Docker or runtime writes."""
import unittest
from tools.okx_overnight import n04_services as c


class ServiceTests(unittest.TestCase):
    def test_exact_four_names_and_no_slice_file_or_existing_unit_edit(self):
        result=c.descriptors()
        expected={'/etc/systemd/system/primus-hmd-okx-eth-'+mode+'-incremental.'+suffix
            for mode in ('rest','archive') for suffix in ('service','timer')}
        self.assertEqual(set(result['files']),expected)
        self.assertEqual(result['persistent_file_count'],4)
        self.assertEqual(result['additional_persistent_slice_files'],0)
        self.assertEqual(result['status'],'SOURCE_DESCRIPTORS_NOT_INSTALLED_OR_ENABLED')

    def test_worker_and_root_controller_share_one_owned_recapped_slice(self):
        for mode,cpu,memory in (('rest',100,1024**3),('archive',200,2*1024**3)):
            text=c.service(mode);p=c.profile(mode)
            self.assertIn('Slice='+p['slice'],text)
            self.assertIn('set-property --runtime '+p['slice'],text)
            self.assertIn('CPUQuota='+str(cpu)+'%',text)
            self.assertIn('MemoryMax='+str(memory),text)
            self.assertIn('MemorySwapMax=0',text)
            self.assertIn('TasksMax=128',text)
            self.assertNotIn('set-property --runtime primus-build.slice',text)

    def test_controller_no_network_caps_home_or_arbitrary_exec_hooks(self):
        for mode in ('rest','archive'):
            text=c.service(mode)
            for value in ('NoNewPrivileges=yes','CapabilityBoundingSet=','AmbientCapabilities=',
                    'PrivateNetwork=yes','RestrictAddressFamilies=AF_UNIX','ProtectHome=yes',
                    'ProtectSystem=strict','Restart=no','ReadWritePaths='+c.STATE):
                self.assertIn(value+'\n',text)
            self.assertIn('/usr/bin/python3 -I -B '+c.CONTROL+'/control.py --mode '+mode,text)
            for forbidden in ('/bin/sh','sudo','EnvironmentFile','--privileged','/home/bobby','docker compose'):
                self.assertNotIn(forbidden,text)

    def test_schedules_no_backlog_reset_catchup_storm_or_restart_loop(self):
        self.assertIn('OnCalendar=*-*-* *:00/15:00 UTC',c.timer('rest'))
        self.assertIn('OnCalendar=*-*-* 03:00:00 UTC',c.timer('archive'))
        for mode in ('rest','archive'):
            self.assertIn('Persistent=false',c.timer(mode))
            self.assertNotIn('Restart=always',c.service(mode))
            self.assertIn('ConditionPathExists='+c.CONTROL+'/accepted.json',c.service(mode))

    def test_unknown_mode_cannot_render_injected_command_or_path(self):
        for bad in ('REST','all','rest;systemctl stop anything','../rest',''):
            with self.assertRaises(ValueError):c.service(bad)


if __name__=='__main__':unittest.main()
