"""Tiny stdlib byte-read fixtures; no codecs, build slot or live store."""
import hashlib
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from loaders import okx_nonbook_io as n


class NonbookIOTests(unittest.TestCase):
    def read(self,path,raw,**overrides):
        options=dict(length=len(raw),sha256=hashlib.sha256(raw).hexdigest(),deadline=time.monotonic()+10)
        options.update(overrides);return n.read_verified_shard(path,**options)

    def test_one_physical_open_exact_bytes_and_bounded_read_calls(self):
        raw=b'fixture bytes!'*(n.MIB//10)
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'part.parquet';path.write_bytes(raw);calls=[];real_open=os.fdopen
            class Recording:
                def __init__(self,stream):self.stream=stream
                def __enter__(self):return self
                def __exit__(self,*args):self.stream.close()
                def fileno(self):return self.stream.fileno()
                def read(self,size):calls.append(size);return self.stream.read(size)
            with patch.object(n.os,'open',wraps=os.open) as opened,patch.object(n.os,'fdopen',
                side_effect=lambda *args:Recording(real_open(*args))):
                self.assertEqual(self.read(path,raw),raw)
            self.assertEqual(opened.call_count,1)
            self.assertGreater(len(calls),1);self.assertLessEqual(max(calls),n.MIB)

    def test_size_hash_or_corrupt_bytes_never_decode(self):
        raw=b'fixture'
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'part.parquet';path.write_bytes(raw)
            for changes in (dict(length=1),dict(sha256='0'*64),dict(length=0),
                dict(length=16*n.MIB+1),dict(length=True),dict(sha256='not a hash')):
                with self.subTest(changes=changes),self.assertRaisesRegex(ValueError,'SHA256/size'):
                    self.read(path,raw,**changes)

    def test_missing_expired_or_nonfinite_deadline_never_opens_payload(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'part.parquet';path.write_bytes(b'x')
            for deadline in (0,float('nan'),float('inf'),True):
                with patch.object(n.os,'open',side_effect=AssertionError('must not open payload')):
                    with self.assertRaisesRegex(ValueError,'deadline'):self.read(path,b'x',deadline=deadline)

    def test_symlink_relative_path_or_directory_refused(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'part.parquet';path.write_bytes(b'x');link=root/'linked';link.symlink_to(path)
            for candidate in (link,Path('relative.parquet'),root):
                with self.assertRaisesRegex(ValueError,'physical path|SHA256/size'):self.read(candidate,b'x')

    def test_same_bytes_replacement_during_read_is_not_immutable(self):
        raw=b'fixture'
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);path=root/'part.parquet';other=root/'replacement';path.write_bytes(raw);other.write_bytes(raw)
            real_open=os.fdopen
            class Replacing:
                def __init__(self,stream):self.stream=stream;self.changed=False
                def __enter__(self):return self
                def __exit__(self,*args):self.stream.close()
                def fileno(self):return self.stream.fileno()
                def read(self,size):
                    value=self.stream.read(size)
                    if not self.changed:os.replace(other,path);self.changed=True
                    return value
            with patch.object(n.os,'fdopen',side_effect=lambda *args:Replacing(real_open(*args))):
                with self.assertRaisesRegex(ValueError,'changed during read'):self.read(path,raw)

    def test_growth_during_read_cannot_expand_past_declared_length(self):
        raw=b'fixture'
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'part.parquet';path.write_bytes(raw);real_open=os.fdopen
            class Growing:
                def __init__(self,stream):self.stream=stream;self.changed=False
                def __enter__(self):return self
                def __exit__(self,*args):self.stream.close()
                def fileno(self):return self.stream.fileno()
                def read(self,size):
                    if not self.changed:
                        with path.open('ab') as changed:changed.write(b'growth')
                        self.changed=True
                    return self.stream.read(size)
            with patch.object(n.os,'fdopen',side_effect=lambda *args:Growing(real_open(*args))):
                with self.assertRaisesRegex(ValueError,'SHA256/size'):self.read(path,raw)

    def test_tiny_file_and_empty_file_are_distinct(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'part.parquet';path.write_bytes(b'x');self.assertEqual(self.read(path,b'x'),b'x')
            path.write_bytes(b'')
            with self.assertRaisesRegex(ValueError,'SHA256/size'):self.read(path,b'')


if __name__=='__main__':unittest.main()
