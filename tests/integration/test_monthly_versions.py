"""Corrections must survive both completion markers and a staged retry."""

from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from config import Config, LoadingStrategy
from database import Database
from downloader import RemoteFile
from main import main


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize(
    "strategy,interrupted", [("replace", True), ("replace", False), ("upsert", True), ("upsert", False)]
)
def test_correction_replays_changed_archive(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    strategy: LoadingStrategy,
    interrupted: bool,
    workers: int,
) -> None:
    url, offline, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        temp_dir=str(tmp_path),
        loading_strategy=strategy,
        retry_attempts=1,
        download_workers=1,
        process_workers=workers,
        keep_files=True,
    )
    version = "v1"

    def token(file: RemoteFile) -> str:
        return version if file.name == "Empresas0.zip" else "v1"

    with patch.object(RemoteFile, "version_token", new=property(token)):
        if interrupted:
            offline.set()
            with pytest.raises(SystemExit):
                main(cfg)
            offline.clear()
        else:
            main(cfg)
        downloads.clear()
        version = "v2"
        member = source_files["Empresas0.zip"]
        member["0.EMPRECSV.csv"] = member["0.EMPRECSV.csv"].replace("Café Brasil", "Corrected")
        main(cfg)
        with empty_db.connect() as conn, conn.cursor() as cur:
            cur.execute("SELECT razao_social FROM empresas WHERE cnpj_basico = '00000001'")
            assert cur.fetchall() == [("Corrected",)]
        assert "/2024-01/Empresas0.zip" in downloads
        assert "/2024-01/Cnaes.zip" not in downloads
        downloads.clear()
        main(cfg)
        assert downloads == []


def test_legacy_markers_require_explicit_refresh_even_with_cached_files(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    caplog: pytest.LogCaptureFixture,
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(database_url=empty_db.database_url, base_url=url, temp_dir=str(tmp_path), keep_files=True)
    main(cfg)
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE processed_files DROP COLUMN source_version")
    downloads.clear()
    source_files["Cnaes.zip"]["CNAECSV.csv"] = '"0111301";"Fresh"\n'
    main(cfg)
    assert downloads == []
    assert "--force" in caplog.text
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--force"])
    main(cfg)
    assert "/2024-01/Cnaes.zip" in downloads
    assert empty_db.monthly_versions("2024-01") == dict.fromkeys(source_files, "")
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT descricao FROM cnaes")
        assert cur.fetchall() == [("Fresh",)]


def test_non_owner_keeps_legacy_tracking_until_upgrade(empty_db: Database, caplog: pytest.LogCaptureFixture) -> None:
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE processed_files DROP COLUMN source_version")
        cur.execute("GRANT SELECT, INSERT, DELETE ON processed_files TO PUBLIC")
        cur.execute("SET ROLE pg_read_all_data")
    assert empty_db.monthly_versions("2024-01") is None
    assert "ALTER TABLE processed_files" in caplog.text
    empty_db.mark_processed("2024-01", "Cnaes.zip")
    assert empty_db.get_processed_files("2024-01") == {"Cnaes.zip"}


def test_overlapping_run_records_the_last_loaded_version(empty_db: Database) -> None:
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("GRANT SELECT, INSERT, DELETE ON processed_files TO PUBLIC")
        cur.execute("SET ROLE pg_read_all_data")
    for version in ("v2", "v2", "v1"):
        empty_db.mark_processed("2024-01", "Cnaes.zip", version)
        assert empty_db.monthly_versions("2024-01") == {"Cnaes.zip": version}


def test_restricted_loader_finishes_a_month_on_the_legacy_schema(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE processed_files DROP COLUMN source_version")
        cur.execute("GRANT SELECT, INSERT, UPDATE ON cnaes, empresas TO PUBLIC")
        cur.execute("GRANT SELECT, INSERT, DELETE ON processed_files TO PUBLIC")
    restricted = f"{empty_db.database_url}?options=-c%20role%3Dpg_read_all_data"
    cfg = Config(database_url=restricted, base_url=url, temp_dir=str(tmp_path))
    main(cfg)
    assert empty_db.get_processed_files("2024-01") == set(source_files)
    downloads.clear()
    main(cfg)
    assert downloads == []


def test_progress_upgrade_runs_before_this_run_reads_progress(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
) -> None:
    url, _, _ = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE processed_files DROP COLUMN source_version")
    upgrade = Database.monthly_versions
    held: list[object] = []

    def record_locks(db: Database, directory: str) -> dict[str, str] | None:
        with db.connect().cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND relation = 'processed_files'::regclass"
            )
            held.append(cur.fetchone())
        return upgrade(db, directory)

    with patch.object(Database, "monthly_versions", record_locks):
        main(Config(database_url=empty_db.database_url, base_url=url, temp_dir=str(tmp_path)))
    assert held == [(0,)]
    assert empty_db.monthly_versions("2024-01") == dict.fromkeys(source_files, "")
