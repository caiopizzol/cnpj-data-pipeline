"""A monthly replacement must write real rows before retiring previous data."""

from collections.abc import Generator
from pathlib import Path
from threading import Event
from unittest.mock import patch

import msgspec
import polars as pl
import pytest

from config import Config
from database import Database
from main import main

Batch = tuple[pl.DataFrame, str, list[str]]


@pytest.fixture
def source_files() -> dict[str, dict[str, str]]:
    return {"Empresas1.zip": {"1.EMPRECSV.csv": '"00000002";"New";"2062";"49";"50,00";"03";""\n'}}


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("failure", ["unavailable", "malformed", "wrong_table", "copy_rejected", "short_second_row"])
def test_replace_waits_for_a_valid_batch(
    workers: int,
    failure: str,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url, offline, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path),
        loading_strategy="replace",
        process_workers=workers,
        retry_attempts=1,
    )
    with empty_db.connect().cursor() as cur:
        cur.execute("INSERT INTO empresas (cnpj_basico, razao_social) VALUES ('99999999', 'Old')")
        cur.execute("INSERT INTO cnaes (codigo) VALUES ('9999999')")
    empty_db.mark_processed("2023-12", "Empresas1.zip")
    archive = source_files["Empresas1.zip"]
    valid = archive["1.EMPRECSV.csv"]
    if failure == "unavailable":
        offline.set()
    elif failure == "short_second_row":
        archive["1.EMPRECSV.csv"] = valid + "00000006;Incomplete\n"
    elif failure == "wrong_table":
        archive.clear()
        archive["CNAECSV.csv"] = '"0111301";"New activity"\n'
    elif failure == "copy_rejected":
        archive["1.EMPRECSV.csv"] = valid.replace("00000002", "123456789")
    else:
        archive["1.EMPRECSV.csv"] = "bad;row\n"
    with pytest.raises(SystemExit) as error:
        main(cfg)
    assert error.value.code == 1
    assert downloads == ["/2024-01/Empresas1.zip"]
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT cnpj_basico FROM empresas")
        assert cur.fetchall() == [("99999999",)]
        cur.execute("SELECT codigo FROM cnaes")
        assert cur.fetchall() == [("9999999",)]
    assert empty_db.get_processed_files("2023-12") == {"Empresas1.zip"}
    assert empty_db.get_processed_files("2024-01") == set()
    empty_db.connect().commit()

    offline.clear()
    archive.clear()
    archive["1.EMPRECSV.csv"] = valid
    main(cfg)
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT cnpj_basico FROM empresas")
        assert cur.fetchall() == [("00000002",)]
    assert empty_db.get_processed_files("2024-01") == {"Empresas1.zip"}


@pytest.mark.parametrize("workers", [1, 2])
def test_return_to_previous_month_replays_replaced_shards(
    workers: int, empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cfg = Config(
        database_url=empty_db.database_url,
        temp_dir=str(tmp_path),
        loading_strategy="replace",
        process_workers=workers,
    )
    downloads: list[str] = []

    def download(directory: str, name: str) -> list[Path]:
        downloads.append(name)
        path = tmp_path / f"{name}.EMPRECSV.csv"
        company = "3" if directory == "2024-02" else name[-5]
        path.write_text(f'"0000000{company}";"Company";"2062";"49";"50,00";"03";""\n')
        return [path]

    def load(month: str, expected: list[str]) -> None:
        files = ["Empresas0.zip"] if month == "2024-02" else ["Empresas0.zip", "Empresas1.zip"]
        downloads.clear()
        monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", month, "--accept-layout-change"])
        with (
            patch("main.Downloader.get_available_directories", return_value=["2024-01", "2024-02"]),
            patch("main.Downloader.get_directory_files", return_value=files),
            patch("main.Downloader._download_and_extract", side_effect=download),
        ):
            main(cfg)
        assert sorted(downloads) == expected
        with empty_db.connect().cursor() as cur:
            cur.execute("SELECT cnpj_basico FROM empresas ORDER BY cnpj_basico")
            assert cur.fetchall() == ([("00000003",)] if month == "2024-02" else [("00000000",), ("00000001",)])
        empty_db.connect().commit()

    empty_db.mark_processed("2024-01", "Cnaes.zip")
    empty_db.mark_processed("regimes-tributarios@v1", "entidades-lucro-real.zip")
    load("2024-01", ["Empresas0.zip", "Empresas1.zip"])
    load("2024-02", ["Empresas0.zip"])
    load("2024-01", ["Empresas0.zip", "Empresas1.zip"])
    load("2024-01", [])
    empty_db.mark_processed("2023-12", "Empresas9.zip")
    empty_db.mark_processed("2023-12", "Unknown.zip")
    empty_db.mark_processed("2024-01", "Unknown.zip")
    load("2024-01", ["Empresas0.zip", "Empresas1.zip"])
    assert empty_db.get_processed_files("2023-12") == {"Unknown.zip"}
    assert empty_db.get_processed_files("2024-01") == {"Cnaes.zip", "Empresas0.zip", "Empresas1.zip", "Unknown.zip"}
    assert empty_db.get_processed_files("2024-02") == set()
    assert empty_db.get_processed_files("regimes-tributarios@v1") == {"entidades-lucro-real.zip"}

    empty_db.mark_processed("2024-02", "Empresas0.zip")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01", "--force", "--accept-layout-change"])
    with (
        patch("main.Downloader.get_available_directories", return_value=["2024-01", "2024-02"]),
        patch("main.Downloader.get_directory_files", return_value=["Empresas0.zip", "Empresas1.zip"]),
        patch("main.Downloader._download_and_extract", side_effect=OSError("offline")),
        pytest.raises(SystemExit) as error,
    ):
        main(cfg)
    assert error.value.code == 1
    assert empty_db.get_processed_files("2024-01") == {"Empresas0.zip", "Empresas1.zip"}
    assert empty_db.get_processed_files("2024-02") == {"Empresas0.zip"}
    load("2024-02", ["Empresas0.zip"])


@pytest.mark.parametrize("workers", [1, 2])
def test_retry_publishes_a_fully_staged_month_without_downloading(
    workers: int,
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url, _, downloads = source_server
    report = tmp_path / "report.json"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01", "--monthly-report", str(report)])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        loading_strategy="replace",
        process_workers=workers,
        retry_attempts=1,
    )
    with patch.object(Database, "publish_stage", side_effect=OSError("connection lost")):
        with pytest.raises(SystemExit):
            main(cfg)
    assert downloads == ["/2024-01/Empresas1.zip"]

    downloads.clear()
    main(cfg)

    assert downloads == []
    assert empty_db.get_processed_files("2024-01") == {"Empresas1.zip"}
    result = msgspec.json.decode(report.read_bytes(), type=dict[str, object])
    assert (result["status"], result["skipped"]) == ("loaded", ["Empresas1.zip"])


def test_publish_survives_a_connection_dropped_while_workers_stage(
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    url, _, _ = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path),
        loading_strategy="replace",
        process_workers=2,
        retry_attempts=1,
    )

    def drop_main_connection(*args: object, **options: object) -> Generator[Batch]:
        with empty_db.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
                "WHERE datname = current_database() AND pid = (SELECT pid FROM pg_stat_activity "
                "WHERE datname = current_database() AND state = 'idle' AND pid <> pg_backend_pid() "
                "ORDER BY backend_start LIMIT 1)"
            )
            assert cur.fetchall() == [(True,)]
        yield pl.DataFrame({"cnpj_basico": ["00000002"]}), "empresas", ["cnpj_basico"]

    with patch("main.process_file", side_effect=drop_main_connection):
        main(cfg)

    assert empty_db.get_processed_files("2024-01") == {"Empresas1.zip"}


@pytest.mark.parametrize("workers", [1, 2])
def test_duplicate_listing_fails_before_downloading(
    workers: int, empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    cfg = Config(
        database_url=empty_db.database_url, temp_dir=str(tmp_path), loading_strategy="replace", process_workers=workers
    )
    with (
        patch("main.Downloader.get_latest_directory", return_value="2024-01"),
        patch("main.Downloader.get_directory_files", return_value=["Empresas0.zip", "Empresas0.zip"]),
        patch("main.Downloader._download_and_extract") as download,
        pytest.raises(SystemExit),
    ):
        main(cfg)
    download.assert_not_called()


def test_forced_replace_rejects_a_listing_that_lost_loaded_archives(
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01", "--force"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    empty_db.mark_processed("2024-01", "Empresas0.zip")
    empty_db.mark_processed("2024-01", "Socios0.zip")
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path),
        loading_strategy="replace",
    )
    with pytest.raises(SystemExit):
        main(cfg)
    assert "missing archives already loaded for 2024-01: Empresas0.zip, Socios0.zip." in caplog.text
    assert downloads == []
    assert empty_db.get_processed_files("2024-01") == {"Empresas0.zip", "Socios0.zip"}
