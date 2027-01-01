"""An upsert uses the same winner regardless of download completion order."""

from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from config import Config
from database import Database
from main import main


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("resume", [False, True])
def test_archive_order_survives_parallel_downloads_and_retry(
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
    resume: bool,
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    cfg = Config(
        database_url=empty_db.database_url,
        base_url="https://example.org",
        temp_dir=str(tmp_path),
        process_workers=workers,
        download_workers=2,
    )
    first, last = "Empresas0.zip", "Empresas1.zip"
    if resume:
        empty_db.mark_processed("2024-01", last)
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
        patch("main.Downloader.get_directory_files", return_value=[last, first]),
        patch("main.Downloader._download_and_extract", side_effect=download),
    ):
        main(cfg)
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT razao_social FROM empresas")
        assert cur.fetchall() == [(last,)]
