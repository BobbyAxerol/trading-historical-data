"""DR1 exact retained-prefix proof. Never open the original DuckDB/WAL.

Only a separately hashed copy may replay WAL. No filename/row-count inference,
partial overwrite, full rebuild fallback, network, publication or retry.
"""
import hashlib
import json
import os
from pathlib import Path
import stat

from collectors.okx.nonbook_t1 import require
from collectors.okx.numeric_archive import atomic_json, sync_dir
from tools.okx_overnight.a1_inventory import signature

MIB = 1024**2


def file_hash(path, guard):
    digest = hashlib.sha256()
    with Path(path).open('rb') as handle:
        while block := handle.read(4*MIB):
            guard();digest.update(block)
    return digest.hexdigest()


def clone_pair(original, destination, *, guard, charge, limit):
    """Hash while copying, rehash both copies and originals; refuse mutation.

    Caller reserves disk/read/CPU before entering. Source files are opened only
    O_RDONLY|O_NOFOLLOW. A missing WAL is explicit, never guessed from a glob.
    """
    original, destination = Path(original), Path(destination)
    require(original.resolve() == original and destination.resolve() == destination
            and not destination.exists(), 'DR1_PHYSICAL_NEW_COPY')
    entries = [original]
    wal = original.with_name(original.name+'.wal')
    if wal.exists():entries.append(wal)
    require(sum(p.stat().st_size for p in entries) <= limit, 'DR1_COPY_SIZE_CAP')
    proofs = []
    for source in entries:
        guard();before = signature(source)
        require(stat.S_ISREG(source.lstat().st_mode) and not source.is_symlink(), 'DR1_ORIGINAL_REGULAR')
        target = destination if source == original else destination.with_name(destination.name+'.wal')
        require(not target.exists(), 'DR1_NO_COPY_OVERWRITE')
        charge(3*before[2])
        digest = hashlib.sha256()
        with os.fdopen(os.open(source, os.O_RDONLY|os.O_NOFOLLOW), 'rb') as src, target.open('xb') as dst:
            require(signature(source) == before, 'DR1_ORIGINAL_CHANGED')
            while block := src.read(4*MIB):
                guard();digest.update(block);dst.write(block)
            dst.flush();os.fsync(dst.fileno())
        pin = digest.hexdigest()
        require(signature(source) == before and target.stat().st_size == before[2]
                and file_hash(target, guard) == pin and file_hash(source, guard) == pin
                and signature(source) == before, 'DR1_ORIGINAL_OR_COPY_CHANGED')
        proofs.append(dict(name=source.name, original_signature=before, sha256=pin, bytes=before[2]))
    sync_dir(destination.parent)
    return proofs


class VerifiedPrefix:
    """Compare EVERY retained row to the freshly checked ordered source stream.

    The first forward INSERT is forbidden until the complete prefix matches
    and the caller's measured remaining-fit gate has passed durably. Prefix
    must end at an atomic source Arrow-group boundary. No point lookups/LRU.
    """
    def __init__(self, original, *, input_pin, proof_path, guard, charge, fit, copy_limit):
        self.original = Path(original);self.input_pin = input_pin
        self.proof_path = Path(proof_path);self.guard = guard;self.charge = charge
        self.fit = fit;self.copy_limit = copy_limit;self.proved = False;self.count = 0
        self.position = 0;self.digest = hashlib.sha256();self.cursor = None;self.groups = 0

    def prepare(self, scratch):
        self.copy_proof = clone_pair(self.original, Path(scratch)/'reconciliation.duckdb',
            guard=self.guard, charge=self.charge, limit=self.copy_limit)

    def open(self, db, stack, interrupts):
        require(db.execute("SELECT table_name FROM information_schema.tables WHERE table_schema='main'").fetchall()
                == [('events',)], 'DR1_EXACT_RETAINED_TABLE')
        self.count = db.execute('SELECT count(*) FROM events').fetchone()[0]
        require(type(self.count) is int and self.count > 0, 'DR1_NONEMPTY_PREFIX_REQUIRED')
        self.cursor = db.cursor()
        stack.callback(self.cursor.close)
        if interrupts is not None:stack.enter_context(interrupts.connection(self.cursor))
        self.cursor.execute('SET threads=2');self.cursor.execute("SET memory_limit='1GB'")
        # Same bounded spill directory/limit as the parent connection.
        self.cursor.execute('SELECT * FROM events ORDER BY _ingest_ordinal')

    def consume(self, db, table, start):
        """True means skip this already committed exact group; False -> append."""
        self.guard()
        require(start == self.position, 'DR1_MONOTONIC_SOURCE_ORDINAL')
        if self.position >= self.count:
            require(self.proved, 'DR1_PREFIX_PROOF_BEFORE_APPEND')
            self.position += table.num_rows
            return False
        require(self.position+table.num_rows <= self.count, 'DR1_PREFIX_NOT_AT_GROUP_BOUNDARY')
        if self.position == 0:
            db.register('_prefix_schema', table)
            try:
                retained = [(r[0],r[1]) for r in db.execute('DESCRIBE events').fetchall()]
                incoming = [(r[0],r[1]) for r in db.execute('DESCRIBE _prefix_schema').fetchall()]
                require(retained == incoming, 'DR1_EXACT_RETAINED_SCHEMA')
            finally:db.unregister('_prefix_schema')
        expected = [tuple(row[name] for name in table.column_names) for row in table.to_pylist()]
        actual = self.cursor.fetchmany(table.num_rows)
        require(actual == expected, 'DR1_SOURCE_PREFIX_VALUE_ORDINAL_DIGEST_MISMATCH')
        self.digest.update(json.dumps(expected, default=str, separators=(',',':'), allow_nan=False).encode())
        self.position += table.num_rows;self.groups += 1
        if self.position == self.count:
            require(self.cursor.fetchone() is None, 'DR1_EXTRA_PREFIX_ROWS')
            self.cursor.close();self.cursor = None
            proof = dict(status='EXACT_SOURCE_PREFIX_MATCH_NOT_FULL_ACCEPTANCE', rows=self.count,
                source_groups=self.groups, input_inventory_sha256=self.input_pin,
                exact_stream_sha256=self.digest.hexdigest(), originals=self.copy_proof,
                original_opened_for_write=False, consumer_released=False)
            atomic_json(self.proof_path, proof)
            # This callback writes its own fit receipt and must raise on fail.
            self.fit(proof)
            self.proved = True
        return True

    def finish(self):
        require(self.proved and self.position >= self.count, 'DR1_INCOMPLETE_PREFIX_PROOF')
