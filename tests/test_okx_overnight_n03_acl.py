"""Pure ACL byte fixtures: no kernel ACL grant or user/account mutation."""
import struct
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from collectors.okx.catalog import QualificationError
from tools.okx_overnight import n03_acl as n


class N03AclTests(unittest.TestCase):
    def encode(self,entries):return struct.pack('<I',2)+b''.join(struct.pack('<HHI',*entry) for entry in entries)

    def test_mode_only_file_and_directory_add_reader_without_owner_group_other_expansion(self):
        for directory,mode in [(False,0o600),(False,0o644),(True,0o750),(True,0o700)]:
            before=n.effective(n.decode(None,mode));raw=n.read_projection(None,mode,directory=directory)
            after=n.effective(n.decode(raw,mode));self.assertEqual(after[(n.GROUP,996)],5 if directory else 4)
            self.assertTrue(all(after[key]==permission for key,permission in before.items()))

    def test_widened_mask_does_not_activate_previously_masked_user_or_group_write(self):
        entries=[(n.USER_OBJ,7,n.UNDEFINED),(n.USER,7,1001),(n.GROUP_OBJ,7,n.UNDEFINED),
            (n.GROUP,7,1002),(n.MASK,0,n.UNDEFINED),(n.OTHER,0,n.UNDEFINED)]
        raw=self.encode(entries);after=n.effective(n.decode(n.read_projection(raw,0o700,directory=True),0o700))
        self.assertEqual(after[(n.GROUP,996)],5)
        for key in [(n.USER,1001),(n.GROUP,1002),(n.GROUP_OBJ,n.UNDEFINED)]:self.assertEqual(after[key],0)

    def test_reader_write_is_removed_only_for_declared_reader_principal(self):
        entries=[(n.USER_OBJ,7,n.UNDEFINED),(n.GROUP_OBJ,6,n.UNDEFINED),(n.GROUP,7,996),
            (n.GROUP,6,1001),(n.MASK,7,n.UNDEFINED),(n.OTHER,4,n.UNDEFINED)]
        before=n.effective(entries);after=n.effective(n.decode(n.read_projection(self.encode(entries),0o774,directory=False),0o774))
        self.assertEqual(after[(n.GROUP,996)],4)
        self.assertTrue(all(after[key]==value for key,value in before.items() if key!=(n.GROUP,996)))

    def test_canonical_projection_is_idempotent_and_does_not_need_default_acl(self):
        first=n.read_projection(None,0o750,directory=True);second=n.read_projection(first,0o750,directory=True)
        self.assertEqual(first,second);self.assertEqual(n.NAME,'system.posix_acl_access')

    def test_unknown_tag_version_duplicate_mask_or_incomplete_acl_is_rejected(self):
        base=[(n.USER_OBJ,7,n.UNDEFINED),(n.GROUP_OBJ,5,n.UNDEFINED),(n.OTHER,0,n.UNDEFINED)]
        variants=[b'bad',struct.pack('<I',3)+self.encode(base)[4:],self.encode(base+[(99,7,n.UNDEFINED)]),
            self.encode(base+[(n.GROUP,4,996)]),self.encode(base+[base[0]]),
            self.encode(base+[(n.MASK,7,n.UNDEFINED),(n.MASK,4,n.UNDEFINED)])]
        for raw in variants:
            with self.assertRaises(QualificationError):n.read_projection(raw,0o750,directory=True)

    def test_grant_uses_same_open_inode_fd_for_xattr_not_reopened_path(self):
        # A tiny NEW fixture only: native get/setxattr are replaced entirely;
        # no ACL or permissions are changed on any real file.
        with tempfile.TemporaryDirectory(prefix='hmd-acl-fixture-') as directory:
            path=Path(directory)/'fixture';path.write_bytes(b'fixture')
            proposed=n.read_projection(None,path.stat().st_mode,directory=False)
            calls=[]
            def get(fd,name):
                self.assertIs(type(fd),int);self.assertEqual(name,n.NAME);calls.append(fd)
                if len(calls)==1:raise OSError(n.errno.ENODATA,'fixture absent xattr')
                return proposed
            with patch.object(n.os,'getxattr',side_effect=get),patch.object(n.os,'setxattr') as setter:
                result=n.grant_read(path,guard=lambda:None)
            setter.assert_called_once_with(calls[0],n.NAME,proposed)
            self.assertEqual(calls[0],calls[1]);self.assertTrue(result['payload_identity_unchanged'])


if __name__=='__main__':unittest.main()
