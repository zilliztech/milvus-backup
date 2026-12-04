import json
import os
import subprocess

import numpy as np
import pandas as pd
import pytest

from base.client_base import TestcaseBase
from base.collection_wrapper import ApiCollectionWrapper
from common import common_func as cf
from common import common_type as ct
from common.common_type import CaseLabel
from utils.util_log import test_log as log

# ---------------------------------------------------------------------------
# CLI helper
# ---------------------------------------------------------------------------
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
BINARY = os.path.join(REPO_ROOT, "milvus-backup")


def run_l0compact(name, output=None, expect_success=True):
    """Invoke the `milvus-backup l0compact` CLI from the repo root."""
    cmd = [BINARY, "l0compact", "-n", name] + (["-o", output] if output else [])
    proc = subprocess.run(
        cmd, cwd=REPO_ROOT, capture_output=True, text=True, timeout=300
    )
    log.info(f"l0compact rc={proc.returncode} out={proc.stdout} err={proc.stderr}")
    if expect_success:
        assert proc.returncode == 0, proc.stderr
    return proc


c_name_prefix = "l0compact"
backup_prefix = "l0c_backup"
default_dim = ct.default_dim


class TestL0Compact(TestcaseBase):
    """E2E regression suite for the `milvus-backup l0compact` CLI.

    L0 segments are a binlog-format concept: snapshot backups on 3.0+ do not
    record them and the `l0compact` CLI only operates on binlog backups, so the
    suite skips up-front on snapshot-format servers before any data prep.
    """

    @pytest.fixture(autouse=True)
    def _require_binlog_server(self, init_client):
        if self.is_snapshot_server():
            pytest.skip("l0compact operates on binlog-format backups only")

    # ------------------------------------------------------------------
    # small building blocks (kept DRY, parameterized by pk type / scope)
    # ------------------------------------------------------------------
    @staticmethod
    def _schema(string_pk):
        if string_pk:
            return cf.gen_string_pk_default_collection_schema()
        return cf.gen_default_collection_schema()

    @staticmethod
    def _pk_field(string_pk):
        return (
            ct.default_string_field_name
            if string_pk
            else ct.default_int64_field_name
        )

    @staticmethod
    def _pk_val(i, string_pk):
        return str(i) if string_pk else i

    def _pk_expr(self, ids, string_pk):
        if string_pk:
            vals = ", ".join(f'"{i}"' for i in ids)
        else:
            vals = ", ".join(str(i) for i in ids)
        return f"{self._pk_field(string_pk)} in [{vals}]"

    @staticmethod
    def _gen_data(start, nb, string_pk):
        """Generate a dataframe whose PKs are the contiguous range [start, start+nb)."""
        if not string_pk:
            return cf.gen_default_dataframe_data(nb=nb, start=start)
        return pd.DataFrame(
            {
                ct.default_int64_field_name: [i for i in range(start, start + nb)],
                ct.default_float_field_name: [
                    np.float32(i) for i in range(start, start + nb)
                ],
                ct.default_string_field_name: [
                    str(i) for i in range(start, start + nb)
                ],
                ct.default_float_vec_field_name: cf.gen_vectors(nb, default_dim),
            }
        )

    def _new_collection(self, string_pk=False, extra_partitions=None):
        self._connect()
        name = cf.gen_unique_str(c_name_prefix)
        coll_w = self.init_collection_wrap(name=name, schema=self._schema(string_pk))
        for p in extra_partitions or []:
            coll_w.create_partition(partition_name=p)
        return coll_w, name

    @staticmethod
    def _insert_segment(coll_w, start, nb, string_pk, partition_name=None):
        """Insert one contiguous PK range and flush it into its own sealed segment."""
        df = TestL0Compact._gen_data(start, nb, string_pk)
        coll_w.insert(df, partition_name=partition_name)
        coll_w.flush()

    def _index_and_load(self, coll_w):
        try:
            coll_w.create_index(ct.default_float_vec_field_name, ct.default_flat_index)
        except Exception as e:
            log.warning(f"create_index skipped: {e}")
        coll_w.load()

    def _delete_pks(self, coll_w, ids, string_pk, partition_name=None):
        """Delete a set of PKs, then flush so the deletes seal into L0."""
        coll_w.delete(self._pk_expr(ids, string_pk), partition_name=partition_name)
        coll_w.flush()

    def _connect_existing(self, name):
        """Wrap an already-existing (restored) collection and register it for teardown."""
        w = ApiCollectionWrapper()
        w.init_collection(name=name)
        self.collection_object_list.append(w)
        return w

    def _backup(self, name):
        bk = cf.gen_unique_str(backup_prefix)
        res = self.client.create_backup(
            {"async": False, "backup_name": bk, "collection_names": [name]}
        )
        log.info(f"create_backup {bk}: {res}")
        backup = self.client.get_backup(bk)
        if backup["data"].get("format") == "snapshot":
            pytest.skip("l0compact operates on binlog-format backups only")
        return bk

    def _restore(self, backup_name, src_name, suffix):
        res = self.client.restore_backup(
            {
                "async": False,
                "backup_name": backup_name,
                "collection_names": [src_name],
                "collection_suffix": suffix,
                "useV2Restore": True,
            }
        )
        log.info(f"restore_backup {backup_name} suffix {suffix}: {res}")
        restored = src_name + suffix
        return self._connect_existing(restored), restored

    def _assert_pk_state(
        self, w, string_pk, absent_ids=None, present_ids=None, expected_count=None
    ):
        """Assert the restored collection reflects the deletes exactly."""
        pk_field = self._pk_field(string_pk)
        self._index_and_load(w)
        if expected_count is not None:
            res, _ = w.query("", output_fields=["count(*)"])
            count = res[0]["count(*)"]
            log.info(f"restored count={count}, expected={expected_count}")
            assert count == expected_count, f"count {count} != expected {expected_count}"
        if absent_ids:
            res, _ = w.query(
                self._pk_expr(absent_ids, string_pk), output_fields=[pk_field]
            )
            assert len(res) == 0, f"deleted PKs still present: {res}"
        if present_ids:
            res, _ = w.query(
                self._pk_expr(present_ids, string_pk), output_fields=[pk_field]
            )
            got = {r[pk_field] for r in res}
            expected = {self._pk_val(i, string_pk) for i in present_ids}
            assert expected.issubset(got), f"surviving PKs missing: {expected - got}"

    def _wash_restore_assert(
        self,
        name,
        string_pk=False,
        absent_ids=None,
        present_ids=None,
        expected_count=None,
    ):
        """The core reused flow: backup -> l0compact -> restore(_l0c) -> assert."""
        bk = self._backup(name)
        run_l0compact(bk, bk + "_l0c")
        w, restored = self._restore(bk + "_l0c", name, "_l0c")
        self._assert_pk_state(
            w,
            string_pk,
            absent_ids=absent_ids,
            present_ids=present_ids,
            expected_count=expected_count,
        )
        return bk, w, restored

    @staticmethod
    def _read_full_meta(backup_name):
        """Read full_meta.json from MinIO via the object API."""
        from minio import Minio
        from minio.error import S3Error

        key = f"backup/{backup_name}/meta/full_meta.json"
        client = Minio(
            "localhost:9000",
            access_key="minioadmin",
            secret_key="minioadmin",
            secure=False,
        )
        try:
            resp = client.get_object("a-bucket", key)
        except S3Error as e:
            if e.code in ("NoSuchKey", "NoSuchBucket"):
                pytest.skip(f"a-bucket/{key} absent (backup layout differs): {e}")
            raise
        try:
            return json.loads(resp.read())
        finally:
            resp.close()
            resp.release_conn()

    @staticmethod
    def _meta_has_l0(meta):
        """True if the backup meta contains any L0 segment."""
        for coll in meta.get("collection_backups", []):
            if coll.get("l0_segments"):
                return True
            for part in coll.get("partition_backups", []):
                for seg in part.get("segment_backups", []):
                    if seg.get("is_l0"):
                        return True
        return False

    # ==================================================================
    # 1. Int64 PK: multi-segment + partition-level & cross-partition L0 +
    #    non-existent PK deletes + structural meta check + idempotency
    # ==================================================================
    @pytest.mark.tags(CaseLabel.L2)
    def test_l0compact_int64_comprehensive_and_idempotency(self):
        coll_w, name = self._new_collection(extra_partitions=["part_a", "part_b"])
        # Two disjoint sealed segments in part_a ([0, 500), [500, 1000)) and one in part_b ([1000, 1500))
        self._insert_segment(coll_w, 0, 500, False, partition_name="part_a")
        self._insert_segment(coll_w, 500, 500, False, partition_name="part_a")
        self._insert_segment(coll_w, 1000, 500, False, partition_name="part_b")
        self._index_and_load(coll_w)

        # Partition-level L0 spanning both segments in part_a + non-existent PKs (no over-deletion)
        part_deleted = [10, 20, 510, 520]
        non_existent = list(range(5000, 5020))
        self._delete_pks(
            coll_w, part_deleted + non_existent, False, partition_name="part_a"
        )

        # Collection-level cross-partition L0 spanning part_a and part_b
        cross_deleted = list(range(100, 120)) + list(range(1100, 1120))
        self._delete_pks(coll_w, cross_deleted, False, partition_name=None)

        absent = [10, 20, 100, 119, 510, 520, 1100, 1119]
        present = [0, 9, 21, 99, 120, 499, 500, 509, 521, 999, 1000, 1099, 1120, 1499]
        expected_count = 1500 - len(part_deleted) - len(cross_deleted)

        bk, _, _ = self._wash_restore_assert(
            name,
            string_pk=False,
            absent_ids=absent,
            present_ids=present,
            expected_count=expected_count,
        )

        # Structural check: source backup has L0 segments, washed backup has none.
        src_meta = self._read_full_meta(bk)
        washed_meta = self._read_full_meta(bk + "_l0c")
        assert self._meta_has_l0(src_meta), "source backup should contain L0 segments"
        assert not self._meta_has_l0(
            washed_meta
        ), "l0compacted backup must contain no L0 segments"

        # Idempotency: washing an already-washed (L0-free) backup must still succeed.
        run_l0compact(bk + "_l0c", bk + "_l0c2")
        w2, _ = self._restore(bk + "_l0c2", name, "_l0c2")
        self._assert_pk_state(
            w2,
            False,
            absent_ids=absent,
            present_ids=present,
            expected_count=expected_count,
        )

    # ==================================================================
    # 2. VarChar PK
    # ==================================================================
    @pytest.mark.tags(CaseLabel.L2)
    def test_l0compact_varchar_pk(self):
        coll_w, name = self._new_collection(string_pk=True)
        self._insert_segment(coll_w, 0, 2000, True)
        self._index_and_load(coll_w)
        deleted = list(range(100, 200))
        self._delete_pks(coll_w, deleted, True)
        self._wash_restore_assert(
            name,
            string_pk=True,
            absent_ids=[100, 150, 199],
            present_ids=[0, 99, 200, 1999],
            expected_count=2000 - len(deleted),
        )

    # ==================================================================
    # 3. No-L0 negative control (clean backup must be untouched)
    # ==================================================================
    @pytest.mark.tags(CaseLabel.L2)
    def test_l0compact_no_l0_negative_control(self):
        coll_w, name = self._new_collection()
        self._insert_segment(coll_w, 0, 1000, False)
        bk = self._backup(name)
        run_l0compact(bk, bk + "_l0c")
        _, restored = self._restore(bk + "_l0c", name, "_l0c")
        self.compare_collections(name, restored, verify_by_query=True)
