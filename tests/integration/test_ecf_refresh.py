"""Exercise publication of successive ECF snapshots through the CLI."""

from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from config import Config, LoadingStrategy, OutputFormat
from database import Database
from downloader import RemoteFile
from main import main

ARCHIVES = {
    "entidades-lucro-real.zip": "Lucro Real.csv",
    "entidades-lucro-presumido.zip": "Lucro Presumido 2024.csv",
    "entidades-lucro-arbitrado.zip": "Lucro Arbitrado.csv",
    "entidades-imunes-e-isentas.zip": "imunes-e-isentas-2025.csv",
}


@pytest.mark.parametrize("output", ["postgres", "parquet"])
def test_ecf_refresh_replays_restored_version_and_rejects_missing_archive(
    output: OutputFormat, tmp_path: Path, empty_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf"])
    cfg = Config(
        database_url=empty_db.database_url,
        temp_dir=str(tmp_path / "cache"),
        parquet_output_dir=str(tmp_path),
        output_format=output,
        process_workers=2,
        parquet_typed_output=True,
        loading_strategy="replace",
    )
    empty_db.mark_processed("2026-12", "Empresas0.zip")
    parquet = tmp_path / "regimes_tributarios.parquet"

    def load(version: int, archives: list[str]) -> None:
        entries = [RemoteFile(name, etag=str(version)) for name in archives]

        def download(directory: str, name: str) -> list[Path]:
            assert directory == ""
            path = tmp_path / ARCHIVES[name]
            form = {
                "Lucro Real.csv": "LUCRO REAL/ARBITRADO",
                "Lucro Arbitrado.csv": "LUCRO REAL/ARBITRADO",
                "Lucro Presumido 2024.csv": "LUCRO PRESUMIDO",
                "imunes-e-isentas-2025.csv": "ISENTO DO IRPJ",
            }[path.name]
            path.write_text(
                "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
                f"2024,00000001000100,0,{form},{version}\n",
                encoding="utf-8",
            )
            return [path]

        with (
            patch("main.Downloader.get_directory_file_metadata", return_value=entries),
            patch("main.Downloader._download_and_extract", side_effect=download),
        ):
            main(cfg)

    def snapshot() -> tuple[int, int]:
        if output == "parquet":
            table = pl.read_parquet(parquet)
            return table.height, int(table["quantidade_de_escrituracoes"].sum())
        with empty_db.connect().cursor() as cur:
            cur.execute("SELECT count(*), sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
            row = cur.fetchone()
            empty_db.connect().commit()
            assert row is not None
            return row[0], row[1]

    for version in [1, 2, 1]:
        load(version, list(ARCHIVES))
        assert snapshot() == (3, 3 * version)

    with pytest.raises(SystemExit) as error:
        load(3, list(ARCHIVES)[:-1])
    assert error.value.code == 1
    assert snapshot() == (3, 3)
    assert empty_db.get_processed_files("2026-12") == {"Empresas0.zip"}


@pytest.mark.parametrize("strategy,workers", [("upsert", 1), ("replace", 2)])
def test_ecf_publishes_only_complete_snapshots(
    strategy: LoadingStrategy, workers: int, tmp_path: Path, empty_db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf"])
    cfg = Config(
        database_url=empty_db.database_url,
        temp_dir=str(tmp_path),
        loading_strategy=strategy,
        process_workers=workers,
        keep_files=True,
    )
    archives = list(ARCHIVES)

    def load(release: str) -> None:
        entries = [RemoteFile(name, etag=release) for name in archives]

        def download(directory: str, name: str) -> list[Path]:
            path = tmp_path / ARCHIVES[name]
            index = archives.index(name)
            form = ["LUCRO REAL", "LUCRO PRESUMIDO", "LUCRO ARBITRADO", "ISENTO DO IRPJ"][index]
            rows = f"2024,0000000{index + 1}000100,0,{form},1\n"
            if index == 1 and release == "A":
                rows += "2023,00000005000100,0,LUCRO PRESUMIDO,1\n"
            if index == 0 and release != "A":
                rows += "2023,00000005000100,0,LUCRO REAL,1\n"
            if index == 3 and release == "conflict":
                rows += "2023,00000005000100,0,LUCRO REAL,2\n"
            if index == 3 and release == "empty":
                rows = ""
            if index == 3 and release == "empty-archive":
                return []
            if index == 3 and release == "broken":
                raise ValueError("last archive is corrupt")
            path.write_text("ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n" + rows)
            return [path]

        with (
            patch("main.Downloader.get_directory_file_metadata", return_value=entries),
            patch("main.Downloader._download_and_extract", side_effect=download),
        ):
            main(cfg)

    def snapshot() -> tuple[list[tuple[object, ...]], list[tuple[object, ...]]]:
        with empty_db.connect() as conn, conn.cursor() as cur:
            cur.execute(
                "SELECT ano, cnpj, forma_de_tributacao, quantidade_de_escrituracoes "
                "FROM regimes_tributarios ORDER BY ano, cnpj"
            )
            rows = cur.fetchall()
            cur.execute("SELECT directory, filename FROM processed_files ORDER BY directory, filename")
            return rows, cur.fetchall()

    load("A")
    original = snapshot()
    load("B")
    published = snapshot()
    assert len(published[0]) == 5
    assert published[0][0] == (2023, "00000005000100", "LUCRO REAL", 1)
    assert (tmp_path / "Lucro Real.csv").is_file()
    with (
        patch(
            "main.Downloader.get_directory_file_metadata",
            return_value=[RemoteFile(name, etag="B") for name in archives],
        ),
        patch("main.Downloader.download_archives") as downloads,
    ):
        main(cfg)
        downloads.assert_not_called()
    for invalid in ["conflict", "broken", "empty", "empty-archive"]:
        with pytest.raises(SystemExit) as error:
            load(invalid)
        assert error.value.code == 1
        assert snapshot() == published
    with (
        patch(
            "main.Downloader.get_directory_file_metadata",
            return_value=[RemoteFile(name, etag="C") for name in archives],
        ),
        patch("main.Downloader.download_archives"),
        pytest.raises(SystemExit) as error,
    ):
        main(cfg)
    assert error.value.code == 1
    assert snapshot() == published
    load("A")
    assert snapshot() == original
