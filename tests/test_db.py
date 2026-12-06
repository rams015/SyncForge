import sqlite3
import tempfile
import unittest
from pathlib import Path

from syncforge.db import apply_migrations, connect


class TestDatabaseMigrations(unittest.TestCase):
    def test_connect_pragmas_and_row_factory(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"
            conn = connect(db_path)
            try:
                self.assertIs(conn.row_factory, sqlite3.Row)
                journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
                foreign_keys = conn.execute("PRAGMA foreign_keys;").fetchone()[0]
                self.assertEqual(journal_mode.lower(), "wal")
                self.assertEqual(foreign_keys, 1)
            finally:
                conn.close()

    def test_apply_migrations_and_idempotency(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            db_path = Path(tmpdir) / "test.db"

            applied_first = apply_migrations(db_path)
            self.assertEqual(applied_first, [1, 2, 3])

            applied_second = apply_migrations(db_path)
            self.assertEqual(applied_second, [])

            conn = connect(db_path)
            try:
                versions = [
                    row["version"]
                    for row in conn.execute("SELECT version FROM schema_version ORDER BY version;").fetchall()
                ]
                self.assertEqual(versions, [1, 2, 3])

                tables = {
                    row["name"]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table';"
                    ).fetchall()
                }
                self.assertTrue(
                    {"schema_version", "blobs", "files", "versions", "namespaces", "idempotency_keys"}.issubset(tables)
                )

                indexes = {
                    row["name"]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='index';"
                    ).fetchall()
                }
                self.assertIn("idx_versions_blob", indexes)
            finally:
                conn.close()

    def test_failed_migration_rolls_back(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            db_path = tmp_path / "test.db"
            mig_dir = tmp_path / "migrations"
            mig_dir.mkdir()
            (mig_dir / "001_bad.sql").write_text(
                "CREATE TABLE t1 (id INTEGER PRIMARY KEY);\nCREATE TABLE bad_table (;",
                encoding="utf-8",
            )

            with self.assertRaises(sqlite3.Error):
                apply_migrations(db_path, migrations_dir=mig_dir)

            conn = connect(db_path)
            try:
                tables = {
                    row["name"]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table';"
                    ).fetchall()
                }
                self.assertNotIn("t1", tables)
                versions = conn.execute("SELECT version FROM schema_version;").fetchall()
                self.assertEqual(versions, [])
            finally:
                conn.close()


if __name__ == "__main__":
    unittest.main()
