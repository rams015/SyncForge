import os
import sqlite3
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from syncforge.config import Settings

APP_DIR = Path(__file__).resolve().parent.parent
DEFAULT_DB_PATH = APP_DIR / "syncforge.db"
MIGRATIONS_DIR = Path(__file__).resolve().parent / "migrations"


def _resolve_db_path(db_path: "str | Path | Settings | None" = None) -> Path:
    if db_path is not None:
        if hasattr(db_path, "data_dir"):
            return Path(db_path.data_dir) / "syncforge.db"
        return Path(db_path)
    env_path = os.environ.get("SYNCFORGE_DB_PATH")
    if env_path:
        return Path(env_path)
    return DEFAULT_DB_PATH


def connect(db_path: "str | Path | Settings | None" = None) -> sqlite3.Connection:
    """Open a SQLite connection with Row factory, WAL mode, busy_timeout, and foreign keys."""
    path = _resolve_db_path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA busy_timeout=5000;")
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def _parse_version(migration_path: Path) -> int:
    prefix = migration_path.stem.split("_", 1)[0]
    try:
        return int(prefix)
    except ValueError as exc:
        raise ValueError(f"Invalid migration filename (expected numeric prefix): {migration_path.name}") from exc


def apply_migrations(
    db_path: str | Path | None = None,
    migrations_dir: str | Path | None = None,
) -> list[int]:
    """Apply any unapplied SQL migrations in order and record them in schema_version."""
    mig_dir = Path(migrations_dir) if migrations_dir is not None else MIGRATIONS_DIR
    if not mig_dir.exists():
        return []

    migrations = sorted(
        ((_parse_version(p), p) for p in mig_dir.glob("*.sql")),
        key=lambda item: (item[0], item[1].name),
    )

    conn = connect(db_path)
    applied_now: list[int] = []
    try:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_version (
                version INTEGER PRIMARY KEY,
                applied_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )
        conn.commit()

        rows = conn.execute("SELECT version FROM schema_version;").fetchall()
        applied_versions = {row["version"] for row in rows}

        for version, sql_path in migrations:
            if version in applied_versions:
                continue
            sql = sql_path.read_text(encoding="utf-8")
            try:
                conn.executescript(f"BEGIN;\n{sql}\n")
                conn.execute("INSERT INTO schema_version (version) VALUES (?);", (version,))
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            applied_versions.add(version)
            applied_now.append(version)
    finally:
        conn.close()

    return applied_now
