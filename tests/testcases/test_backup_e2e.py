import pytest
from pymilvus import db

from base.client_base import TestcaseBase
from common import common_func as cf
from common.common_type import CaseLabel
from utils.util_log import test_log as log

c_name_prefix = "e2e_backup"
backup_prefix = "backup"


class TestE2e(TestcaseBase):
    """End-to-end coverage for backup/restore lifecycle, strategies, async polling, and CRUD."""

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_backup_default_and_per_seg(self):
        """Sync scoped backup, default + explicit per_seg restore, get/list/delete CRUD."""
        name_origin = cf.gen_unique_str(c_name_prefix)
        back_up_name = cf.gen_unique_str(backup_prefix)
        suffix = "_bak"
        per_seg_suffix = "_per_seg"
        created_backups = [back_up_name]

        self.prepare_data(name_origin, nb=1000)

        res = self.client.create_backup(
            {
                "async": False,
                "backup_name": back_up_name,
                "collection_names": [name_origin],
            }
        )
        log.info(f"create_backup: {res}")
        assert res.get("code", 0) == 0
        assert res.get("msg") == "success"

        list_res = self.client.list_backup()
        all_backups = [r["name"] for r in list_res.get("data", [])]
        assert back_up_name in all_backups

        backup = self.client.get_backup(back_up_name)
        assert backup["data"]["state_code"] == 2
        assert backup["data"]["name"] == back_up_name
        backup_collections = [
            b["collection_name"] for b in backup["data"]["collection_backups"]
        ]
        assert backup_collections == [name_origin]

        # Default (auto) strategy restore + get_restore verification.
        res = self.client.restore_backup(
            {
                "async": False,
                "backup_name": back_up_name,
                "collection_names": [name_origin],
                "collection_suffix": suffix,
            }
        )
        log.info(f"restore_backup (auto): {res}")
        assert res.get("code", 0) == 0
        assert res.get("msg") == "success"
        restore_id = res["data"]["id"]
        assert self.client.get_restore(restore_id)["data"]["state_code"] == 2

        listed, _ = self.utility_wrap.list_collections()
        assert name_origin + suffix in listed
        self.compare_collections(
            name_origin, name_origin + suffix, verify_by_query=True
        )

        # Explicit per_seg strategy requires a binlog-format backup: reuse the
        # backup directly on 2.6, or take a dedicated binlog backup on 3.0+.
        per_seg_backup = back_up_name
        if backup["data"].get("format") == "snapshot":
            per_seg_backup = cf.gen_unique_str(backup_prefix)
            created_backups.append(per_seg_backup)
            binlog_res = self.client.create_backup(
                {
                    "async": False,
                    "backup_name": per_seg_backup,
                    "collection_names": [name_origin],
                    "format": "binlog",
                }
            )
            assert binlog_res.get("code", 0) == 0
            assert binlog_res.get("msg") == "success"

        res = self.client.restore_backup(
            {
                "async": False,
                "backup_name": per_seg_backup,
                "collection_names": [name_origin],
                "collection_suffix": per_seg_suffix,
                "strategy": "per_seg",
            }
        )
        log.info(f"restore_backup (per_seg): {res}")
        assert res.get("code", 0) == 0
        assert res.get("msg") == "success"
        per_seg_restore_id = res["data"]["id"]
        assert self.client.get_restore(per_seg_restore_id)["data"]["state_code"] == 2

        listed, _ = self.utility_wrap.list_collections()
        assert name_origin + per_seg_suffix in listed
        self.compare_collections(
            name_origin, name_origin + per_seg_suffix, verify_by_query=True
        )

        for bk in created_backups:
            del_res = self.client.delete_backup(bk)
            assert del_res.get("code", 0) == 0
            assert del_res.get("msg") == "success"

        remaining = [r["name"] for r in self.client.list_backup().get("data", [])]
        for bk in created_backups:
            assert bk not in remaining

    @pytest.mark.tags(CaseLabel.L0)
    def test_milvus_backup_async_and_all_collections(self):
        """Real async=True on create_backup & restore_backup, wildcard DB backup, unscoped restore, and multi-backup list/delete."""
        self._connect()
        db_name = cf.gen_unique_str("db_e2e")
        db.create_database(db_name)
        suffix = "_async_bak"
        back_up_1 = cf.gen_unique_str(backup_prefix)
        back_up_2 = cf.gen_unique_str(backup_prefix)

        try:
            db.using_database(db_name)
            names_origin = []
            for is_binary in [False, True]:
                coll_name = cf.gen_unique_str(c_name_prefix)
                self.prepare_data(
                    name=coll_name,
                    db_name=db_name,
                    nb=1000,
                    is_binary=is_binary,
                    auto_id=False,
                )
                names_origin.append(coll_name)

            # Create two async backups (wildcard all-collections in isolated db_name
            # so parallel xdist workers in default DB cannot race on collection drops).
            for bk in [back_up_1, back_up_2]:
                res = self.client.create_backup(
                    {
                        "async": True,
                        "backup_name": bk,
                        "db_collections": {db_name: []},
                    }
                )
                log.info(f"async create_backup {bk}: {res}")
                assert res.get("code", 0) == 0
                assert self.client.wait_create_backup_complete(bk) is True

            # Verify multi-backup list_backup & get_backup metadata.
            all_backups = {r["name"] for r in self.client.list_backup().get("data", [])}
            assert {back_up_1, back_up_2}.issubset(all_backups)

            backup_meta = self.client.get_backup(back_up_1)
            assert backup_meta["data"]["state_code"] == 2
            backed_up_colls = {
                b["collection_name"] for b in backup_meta["data"]["collection_backups"]
            }
            assert set(names_origin) == backed_up_colls

            # Real async=True unscoped restore (restores every collection in the backup).
            res = self.client.restore_backup(
                {
                    "async": True,
                    "backup_name": back_up_1,
                    "collection_suffix": suffix,
                }
            )
            log.info(f"async restore_backup: {res}")
            assert res.get("code", 0) == 0
            restore_id = res["data"]["id"]
            assert self.client.wait_restore_complete(restore_id) is True
            assert self.client.get_restore(restore_id)["data"]["state_code"] == 2

            db.using_database(db_name)
            listed, _ = self.utility_wrap.list_collections()
            for coll_name in names_origin:
                assert coll_name + suffix in listed
                self.compare_collections(
                    coll_name, coll_name + suffix, verify_by_query=True
                )

            for bk in [back_up_1, back_up_2]:
                del_res = self.client.delete_backup(bk)
                assert del_res.get("code", 0) == 0
                assert del_res.get("msg") == "success"

            remaining = {r["name"] for r in self.client.list_backup().get("data", [])}
            assert not ({back_up_1, back_up_2} & remaining)
        finally:
            db.using_database("default")
