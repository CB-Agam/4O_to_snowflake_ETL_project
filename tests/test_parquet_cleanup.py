import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pyarrow.parquet as pq

from etl.parallel_parquet_export import export_table_to_parquet_parallel
from etl.source_extract import build_full_table_query
from etl.table_upload_lock import acquire_table_upload_lock, release_table_upload_lock
from scripts.extract_table_to_parquet import _source_mapping
from scripts.upload_parquet_exports import _parquet_info, _upload_file


class ParquetCleanupTests(unittest.TestCase):
    def test_extracts_batches_and_preserves_metadata(self):
        cursor = Mock()
        cursor.fetchone.return_value = (2,)
        cursor.fetchmany.side_effect = [[(1, "Alice")], [(2, "Bob")], []]
        connection = Mock()
        connection.cursor.return_value = cursor
        columns_cursor = Mock()
        columns_cursor.columns.return_value = [
            SimpleNamespace(table_name="Account Contacts", column_name="ID", type_name="INTEGER"),
            SimpleNamespace(table_name="Account Contacts", column_name="Name", type_name="VARCHAR"),
        ]
        metadata_connection = Mock()
        metadata_connection.cursor.return_value = columns_cursor
        mapping = _source_mapping(
            metadata_connection, source_table_name="Account Contacts", target_table="ACCOUNT_CONTACTS"
        )
        with tempfile.TemporaryDirectory() as directory:
            worker_connection_factory = Mock()
            result = export_table_to_parquet_parallel(
                connection, mapping, directory, "batch",
                connection_factory=worker_connection_factory, fetch_size=1, worker_count=2,
            )
            table = pq.read_table(result.file_path)
            self.assertEqual(table.to_pylist(), [{"ID": "1", "Name": "Alice"}, {"ID": "2", "Name": "Bob"}])
            self.assertEqual(_parquet_info(result.file_path), ("batch", "ACCOUNT_CONTACTS", ["ID", "Name"], 2))
            self.assertEqual(result.worker_count, 2)
            self.assertEqual(cursor.execute.call_args_list[1].args[0], "SELECT [ID], [Name] FROM [Account Contacts]")
            worker_connection_factory.assert_not_called()
        columns_cursor.columns.assert_called_once_with(table="Account Contacts")

    def test_source_query_keeps_text_casts_for_timestamps(self):
        mapping = [
            {"source_table": "My Table", "source_column": "Created On", "target_column": "Created On", "source_data_type": "VARCHAR"},
            {"source_table": "My Table", "source_column": "Date", "target_column": "Date", "source_data_type": "DATE"},
            {"source_table": "My Table", "source_column": "Name", "target_column": "Name", "source_data_type": "VARCHAR"},
        ]
        self.assertEqual(
            build_full_table_query(mapping),
            "SELECT CAST([Created On] AS VARCHAR), CAST([Date] AS VARCHAR), [Name] FROM [My Table]",
        )

    def test_upload_file_stages_and_replaces_target(self):
        cursor = Mock()
        connection = Mock()
        connection.cursor.return_value = cursor

        def execute(query, *args):
            if query.startswith("PUT "):
                cursor.description = [("status",)]
                cursor.fetchall.return_value = [("UPLOADED",)]
            elif query.startswith("COPY INTO "):
                cursor.description = [("rows_loaded",), ("errors_seen",)]
                cursor.fetchall.return_value = [(2, 0)]
            return cursor

        cursor.execute.side_effect = execute
        lock = {"owner": "owner"}
        with (
            tempfile.TemporaryDirectory() as directory,
            patch("scripts.upload_parquet_exports.acquire_table_upload_lock", return_value=lock) as acquire,
            patch("scripts.upload_parquet_exports.release_table_upload_lock") as release,
        ):
            loaded = _upload_file(connection, "DB", "SCHEMA", Path(directory) / "file.parquet", "ACCOUNT_CONTACTS", ["ID"], 2)

        self.assertEqual(loaded, 2)
        acquire.assert_called_once_with(cursor, connection, "DB", "SCHEMA", "ACCOUNT_CONTACTS_PARQUET_RAW")
        release.assert_called_once_with(cursor, connection, lock, "ACCOUNT_CONTACTS_PARQUET_RAW")
        queries = [call.args[0] for call in cursor.execute.call_args_list]
        self.assertTrue(any(query.startswith('CREATE OR REPLACE TABLE "DB"."SCHEMA"."ACCOUNT_CONTACTS" COPY GRANTS') for query in queries))
        self.assertTrue(any(query.startswith("DROP TABLE IF EXISTS") for query in queries))
        self.assertTrue(any(query.startswith("DROP STAGE IF EXISTS") for query in queries))
        cursor.close.assert_called_once_with()

    def test_upload_lock_reuses_existing_strategy_and_owner(self):
        cursor = Mock()
        cursor.execute.return_value = cursor
        cursor.fetchall.return_value = [("KEY_TIMESTAMP",)]
        cursor.fetchone.return_value = (1,)
        cursor.rowcount = 1
        connection = Mock()
        with patch("etl.table_upload_lock.uuid4", return_value="owner"):
            lock = acquire_table_upload_lock(cursor, connection, "DB", "SCHEMA", "ACCOUNT_CONTACTS_PARQUET_RAW")
        self.assertEqual(lock["state_table"], '"DB"."SCHEMA"."ETL_TABLE_UPLOAD_LOCKS"')
        self.assertIn('CREATE TABLE IF NOT EXISTS "DB"."SCHEMA"."ETL_TABLE_UPLOAD_LOCKS"', cursor.execute.call_args_list[0].args[0])
        self.assertEqual(lock["strategy"], "KEY_TIMESTAMP")
        self.assertEqual(cursor.execute.call_args_list[-1].args[1], ("owner", 24, "ACCOUNT_CONTACTS_PARQUET_RAW", "KEY_TIMESTAMP"))
        release_table_upload_lock(cursor, connection, lock, "ACCOUNT_CONTACTS_PARQUET_RAW")
        self.assertEqual(cursor.execute.call_args.args[1], ("ACCOUNT_CONTACTS_PARQUET_RAW", "owner"))
        self.assertEqual(connection.commit.call_count, 2)

    def test_upload_lock_uses_default_strategy_and_rejects_held_lock(self):
        cursor = Mock()
        cursor.execute.return_value = cursor
        cursor.fetchall.return_value = []
        cursor.fetchone.return_value = (1,)
        cursor.rowcount = 0
        connection = Mock()
        with self.assertRaises(RuntimeError):
            acquire_table_upload_lock(cursor, connection, "DB", "SCHEMA", "TABLE_PARQUET_RAW")
        self.assertEqual(cursor.execute.call_args_list[2].args[1], ("TABLE_PARQUET_RAW", "ROW_HASH"))
        self.assertEqual(cursor.execute.call_args.args[1][-1], "ROW_HASH")
        connection.rollback.assert_called_once_with()
        connection.commit.assert_not_called()


if __name__ == "__main__":
    unittest.main()
