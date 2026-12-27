"""Offline download-budget tests; all payloads synthetic."""
import io
from pathlib import Path
import tempfile
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.client import BudgetExceeded
from collectors.okx.sampling import download_one


class Response(io.BytesIO):
    status=200
    def __init__(self,raw,length):
        super().__init__(raw);self.headers={} if length is None else {"Content-Length":str(length)}


class Opener:
    def __init__(self,response):self.response=response
    def open(self,request,timeout):return self.response


class TestH02SampleDownload(unittest.TestCase):
    def test_exact_length_hash_private_mode_and_no_extraction(self):
        with tempfile.TemporaryDirectory() as tmp:
            result=download_one({"url":"https://static.okx.com/test.tar.gz"},Path(tmp)/"one",10,opener=Opener(Response(b"12345",5)))
            self.assertEqual(result["compressed_bytes"],5)
            self.assertEqual(Path(result["raw_path"]).read_bytes(),b"12345")
            self.assertEqual(Path(result["raw_path"]).stat().st_mode & 0o777,0o640)

    def test_unknown_or_oversized_length_never_reads_body(self):
        for length in [None,11]:
            with tempfile.TemporaryDirectory() as tmp:
                response=Response(b"12345",length)
                with self.assertRaises(BudgetExceeded):download_one({"url":"https://static.okx.com/test.tar.gz"},Path(tmp)/"one",10,opener=Opener(response))
                self.assertEqual(list(Path(tmp).iterdir()),[])

    def test_truncated_transfer_preserves_unaccepted_partial(self):
        with tempfile.TemporaryDirectory() as tmp:
            with self.assertRaises(QualificationError):download_one({"url":"https://static.okx.com/test.tar.gz"},Path(tmp)/"one",10,opener=Opener(Response(b"123",5)))
            self.assertEqual((Path(tmp)/"one.partial").read_bytes(),b"123")
            self.assertEqual(len(list(Path(tmp).glob("*.tar.gz"))),0)


if __name__=="__main__":unittest.main()
