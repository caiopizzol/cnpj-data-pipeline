"""An upsert uses the same winner regardless of download completion order."""

from collections.abc import Callable
from pathlib import Path
from threading import Event
from typing import Literal
from unittest.mock import patch

import pytest

from config import Config
from database import Database
from main import SourceArchive, main


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize(
    ("strategy", "loaded", "first", "last"),
    [
        ("upsert", [], "Empresas0.zip", "Empresas1.zip"),
        ("upsert", ["Empresas1.zip"], "Empresas0.zip", "Empresas1.zip"),
        ("replace", ["Empresas1.zip"], "Empresas0.zip", "Empresas1.zip"),
        ("replace", ["Empresas0.zip"], "Empresas1.zip", "Empresas2.zip"),
    ],
)
def test_archive_order_survives_parallel_downloads_and_retry(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
    strategy: Literal["upsert", "replace"],
    loaded: list[str],
    first: str,
    last: str,
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    cfg = Config(
        database_url=empty_db.database_url,
        base_url="https://example.org",
        temp_dir=str(tmp_path),
        loading_strategy=strategy,
        process_workers=workers,
        download_workers=2,
    )
    for name in loaded:
        empty_db.mark_processed("2024-01", name)
    finished = Event()

    def download(directory: str, name: str) -> list[Path]:
        path = tmp_path / f"{name}.EMPRECSV.csv"
        path.write_text(f'"00000001";"{name}";"2062";"49";"50,00";"03";""\n')
        if name == first:
            assert finished.wait(timeout=2)
        else:
            finished.set()
        return [path]

    with (
        patch("main.Downloader.get_latest_directory", return_value="2024-01"),
        patch("main.Downloader.get_directory_files", return_value=sorted({*loaded, first, last}, reverse=True)),
        patch("main.Downloader._download_and_extract", side_effect=download),
    ):
        main(cfg)
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT razao_social FROM empresas")
        assert cur.fetchall() == [(last,)]


def run_two_workers(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, files: list[str], load: Callable[[str], None]
) -> tuple[list[str], bool]:
    """Run with a substitute loader. Return the downloaded archives and whether the run succeeded."""
    downloads: list[str] = []

    def download(directory: str, name: str) -> list[Path]:
        downloads.append(name)
        return [tmp_path / name]

    def load_archive(archive: SourceArchive, *args: object, **kwargs: object) -> None:
        load(archive.filename)

    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    cfg = Config(
        database_url=db.database_url, base_url="https://example.org", temp_dir=str(tmp_path), process_workers=2
    )
    with (
        patch("main.Downloader.get_latest_directory", return_value="2024-01"),
        patch("main.Downloader.get_directory_files", return_value=files),
        patch("main.Downloader._download_and_extract", side_effect=download),
        patch("main.load_postgres_archive", side_effect=load_archive),
    ):
        try:
            main(cfg)
        except SystemExit:
            return downloads, False
    return downloads, True


def test_workers_load_another_table_while_one_is_busy(
    empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    other_table = Event()

    def load(name: str) -> None:
        if name == "Socios0.zip":
            other_table.set()
        elif name == "Estabelecimentos0.zip":
            assert other_table.wait(timeout=2)

    files = ["Estabelecimentos0.zip", "Estabelecimentos1.zip", "Socios0.zip"]
    downloads, succeeded = run_two_workers(empty_db, tmp_path, monkeypatch, files, load)
    assert succeeded
    assert sorted(downloads) == files


def test_failed_archive_stops_later_archives_of_its_table(
    empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    loads: list[str] = []

    def load(name: str) -> None:
        loads.append(name)
        raise OSError("rejected")

    files = [f"Empresas{i}.zip" for i in range(6)]
    downloads, succeeded = run_two_workers(empty_db, tmp_path, monkeypatch, files, load)
    assert not succeeded
    assert loads == ["Empresas0.zip"]
    assert set(downloads) <= {"Empresas0.zip", "Empresas1.zip"}
