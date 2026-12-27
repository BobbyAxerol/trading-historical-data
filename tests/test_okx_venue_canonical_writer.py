"""Generated pure contract tests only, no Arrow or original store access."""
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
import unittest

from collectors.okx.catalog import QualificationError
from collectors.okx.venue_canonical_batches import MinuteBatches
from collectors.okx.venue_canonical_writer import validate_batch, MAX_ROWS, MAX_ARROW, MAX_FILE
from collectors.okx.venue_journal import encoded
from tests.test_okx_venue_canonical_batches import complete_chain, add, result


def fixture():
    parts, batches = complete_chain(), []
    sink = MinuteBatches(parts[0][3],emit=batches.append,max_rows=2)
    for part in parts:add(sink,part)
    sink.finish(result(parts))
    return parts[0][3],batches


class CanonicalBatchContractTests(unittest.TestCase):
    def test_writer_ceiling_matches_existing_public_reader(self):
        self.assertEqual(MAX_ARROW,16*1024**2)
        self.assertEqual(MAX_FILE,16*1024**2)

    def test_every_private_batch_validates_without_release_claim(self):
        request,batches = fixture()
        self.assertEqual([validate_batch(b,request)['rows'] for b in batches],[2,2,1])
        for batch in batches:
            value=validate_batch(batch,request)
            self.assertFalse(value['native_codec_validated'])
            self.assertFalse(value['data_accepted'])
            self.assertFalse(value['consumer_released'])

    def test_exact_batch_context_and_byte_counts(self):
        request,batches=fixture()
        for key,value in [('binding','f'*64),('ordinal',True),('ordinal',-1),
                          ('status','ACCEPTED'),('consumer_released',True),
                          ('encoded_row_bytes',1),('first_ms',0),('last_ms',0)]:
            batch=deepcopy(batches[0]);batch[key]=value
            with self.subTest(key=key),self.assertRaises(QualificationError):
                validate_batch(batch,request)

    def test_rows_duplicate_reverse_and_count_bound(self):
        request,batches=fixture()
        for rows in ([],list(reversed(batches[0]['rows'])),[batches[0]['rows'][0]]*2,
                     [batches[0]['rows'][0]]*(MAX_ROWS+1)):
            batch=deepcopy(batches[0]);batch['rows']=rows
            with self.assertRaises(QualificationError):validate_batch(batch,request)

    def test_quantity_units_exact_decimal_provenance_and_closed_clock(self):
        request,batches=fixture()
        for key,value in [('volume',Decimal('10')),('quote_volume',1.0),
                          ('volume_native_unit','ETH'),('volume_unit','CONTRACTS'),
                          ('source_sha256','x'),('known_from_ms',0),('open',Decimal('NaN'))]:
            batch=deepcopy(batches[0]);batch['rows'][0][key]=value
            batch['encoded_row_bytes']=sum(len(encoded(row)) for row in batch['rows'])
            with self.subTest(key=key),self.assertRaises(QualificationError):
                validate_batch(batch,request)

    def test_listing_cannot_be_overridden(self):
        request,batches=fixture()
        changed=replace(request,instrument={**request.instrument,'listed_ms':request.end_ms})
        from collectors.okx.venue_page_acceptance import request_binding
        batch=deepcopy(batches[0]);batch['binding']=request_binding(changed)[0]
        with self.assertRaisesRegex(QualificationError,'PRE_LISTING'):
            validate_batch(batch,changed)


if __name__ == '__main__':unittest.main()
