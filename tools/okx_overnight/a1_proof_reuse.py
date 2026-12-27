"""Reuse an AUTHENTIC exact prefix via unchanged DB/WAL/input/semantic hashes.

No newly guessed row-count checkpoint: the prior proof compared every row.
Every source part is still hash/schema/value checked by the unchanged build
pipeline. Avoid sorting/fetching the same retained DB solely to re-prove an
already authenticated prefix; originals remain read-only, including WAL.
"""
import json
from pathlib import Path

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sha
from tools.okx_overnight.a1_db_prefix import clone_pair


class AuthenticatedPrefix:
    def __init__(self, original, *, proof, proof_sha256, input_pin, semantic_pins,
                 source_root, proof_path, guard, charge, fit, copy_limit):
        self.original = Path(original); self.guard = guard; self.charge = charge; self.fit = fit
        self.copy_limit = copy_limit; self.path = Path(proof_path); self.count = 0
        self.position = self.groups = 0; self.proved = False; self.proof_sha256 = proof_sha256
        source = Path(proof)
        require(source.stat().st_size <= 1024**2 and sha(source) == proof_sha256,
            'A1_REUSE_AUTHENTIC_PINNED_PROOF')
        self.prior = json.loads(source.read_bytes())
        p = self.prior
        require(p['status'] == 'EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE'
            and p['input_inventory_sha256'] == input_pin and p['original_opened_for_write'] is False
            and type(p['rows']) is int and p['rows'] > 0
            and type(p['source_groups']) is int and p['source_groups'] > 0
            and len(p['exact_stream_sha256']) == 64 and p['consumer_released'] is False,
            'A1_REUSE_EXACT_PREFIX_NOT_ACCEPTANCE')
        require(isinstance(semantic_pins, dict) and len(semantic_pins) == 7
            and set(semantic_pins) == {
                'tools/okx_overnight/a1_pipeline.py', 'tools/okx_overnight/a1_exact.py',
                'tools/okx_overnight/a1_db_prefix.py', 'collectors/okx/nonbook_archive.py',
                'collectors/okx/nonbook_input.py', 'collectors/okx/history_storage.py',
                'collectors/okx/core_history.py'}, 'A1_REUSE_EXACT_SEMANTIC_MODULES')
        require(all(sha(Path(source_root)/name) == pin for name, pin in semantic_pins.items()),
            'A1_REUSE_IDENTICAL_MAPPING_SEMANTICS')
        self.semantic_pins = semantic_pins
        originals = p['originals']
        require(1 <= len(originals) <= 2 and [x['name'] for x in originals] ==
            [self.original.name] + ([self.original.name+'.wal'] if len(originals) == 2 else []),
            'A1_REUSE_EXACT_DB_WAL_PAIR')

    def prepare(self, scratch):
        self.copied = clone_pair(self.original, Path(scratch)/'reconciliation.duckdb',
            guard=self.guard, charge=self.charge, limit=self.copy_limit)
        # Includes original signature AND byte-for-byte hashes, not path/count
        # inference. WAL may replay ONLY on this new exact verified copy.
        require(self.copied == self.prior['originals'], 'A1_REUSE_DB_WAL_BYTES_CHANGED')

    def open(self, db, stack, interrupts):
        require(db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'")
            .fetchall() == [('events',)], 'A1_REUSE_EXACT_TABLE')
        self.count = db.execute('SELECT count(*) FROM events').fetchone()[0]
        require(type(self.count) is int and self.count == self.prior['rows'], 'A1_REUSE_EXACT_PROVED_COUNT')
        # No SELECT * ORDER BY over27.9M already-proved rows; transitive proof
        # above binds exactly the bytes/mapping used by the original comparison.

    def consume(self, db, table, start):
        self.guard()
        require(start == self.position, 'A1_REUSE_MONOTONIC_SOURCE_ORDINAL')
        if self.position >= self.count:
            require(self.proved, 'A1_REUSE_PROOF_BEFORE_APPEND')
            self.position += table.num_rows
            return False
        require(self.position+table.num_rows <= self.count, 'A1_REUSE_ATOMIC_GROUP_BOUNDARY')
        if self.position == 0:
            db.register('_prefix_schema', table)
            try:
                require([(v[0], v[1]) for v in db.execute('DESCRIBE events').fetchall()] ==
                    [(v[0], v[1]) for v in db.execute('DESCRIBE _prefix_schema').fetchall()],
                    'A1_REUSE_EXACT_SCHEMA')
            finally: db.unregister('_prefix_schema')
        # build() has already checked the authentic receipt/whole part SHA,
        # full original schema and EVERY incoming row with exact_checker.
        self.position += table.num_rows; self.groups += 1
        if self.position == self.count:
            require(self.groups == self.prior['source_groups'], 'A1_REUSE_EXACT_GROUP_PARTITION')
            proof = dict(status='AUTHENTIC_PREFIX_REUSED_IDENTICAL_BYTES_INPUTS_SEMANTICS',
                rows=self.count, source_groups=self.groups,
                input_inventory_sha256=self.prior['input_inventory_sha256'],
                prior_prefix_proof_sha256=self.proof_sha256,
                original_comparison_stream_sha256=self.prior['exact_stream_sha256'],
                originals=self.copied, semantic_pins=self.semantic_pins,
                source_prefix_revalidated_by_unchanged_pipeline=True,
                original_opened_for_write=False, new_db_full_row_comparison=False,
                consumer_released=False)
            atomic_json(self.path, proof)
            self.fit(proof)  # durable remaining-fit MUST precede first append
            self.proved = True
        return True

    def finish(self):
        require(self.proved and self.position >= self.count, 'A1_REUSE_INCOMPLETE_PREFIX')
