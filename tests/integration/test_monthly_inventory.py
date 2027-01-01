"""Monthly inventories are checked before any table can change."""

from pathlib import Path
from threading import Event
from unittest.mock import patch

import pytest

from config import Config, LoadingStrategy
from database import Database
from main import main


@pytest.mark.parametrize("strategy", ["replace", "upsert"])
@pytest.mark.parametrize(
    "listing", [[], ["Unknown.zip"], ["Cnaes.zip", "Empresas0.zip"], ["Empresas0.zip", "Empresas1.zip"]]
)
def test_incomplete_listing_cannot_retire_history(
    empty_db: Database,
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    strategy: LoadingStrategy,
    listing: list[str],
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--force"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    cfg = Config(database_url=empty_db.database_url, base_url=url, temp_dir=str(tmp_path), loading_strategy=strategy)
    previous = {"Cnaes.zip", "Empresas0.zip", "Empresas1.zip"}
    for name in previous:
        empty_db.mark_processed("2023-12", name)
    with patch("main.Downloader.get_directory_files", return_value=listing), pytest.raises(SystemExit):
        main(cfg)
    assert downloads == []
    assert empty_db.get_processed_files("2023-12") == previous
    assert empty_db.get_processed_files("2024-01") == set()
    empty_db.connect().commit()
    main(cfg)
    assert empty_db.get_processed_files("2024-01") == previous


@pytest.mark.parametrize("strategy", ["replace", "upsert"])
def test_one_off_correction_is_not_expected_in_other_months(
    empty_db: Database,
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    strategy: LoadingStrategy,
) -> None:
    url, _, _ = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monthly = {"Cnaes.zip", "Empresas0.zip", "Empresas1.zip"}
    for name in monthly | {"Empresas0-RF0819000032530.zip"}:
        empty_db.mark_processed("2023-08", name)
    main(Config(database_url=empty_db.database_url, base_url=url, temp_dir=str(tmp_path), loading_strategy=strategy))
    assert empty_db.get_processed_files("2024-01") == monthly


@pytest.mark.parametrize("strategy", ["replace", "upsert"])
def test_mirror_shards_with_other_names_stay_expected(
    empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, strategy: LoadingStrategy
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    for name in ("Empresas-0.zip", "Empresas-1.zip"):
        empty_db.mark_processed("2023-12", name)
    with (
        patch("main.Downloader.get_latest_directory", return_value="2024-01"),
        patch("main.Downloader.get_directory_files", return_value=["Empresas-0.zip"]),
        patch("main.run_postgres") as run,
        pytest.raises(SystemExit),
    ):
        main(
            Config(
                database_url=empty_db.database_url,
                base_url="https://example.org",
                temp_dir=str(tmp_path),
                loading_strategy=strategy,
            )
        )
    run.assert_not_called()


def test_first_official_month_needs_all_shards(
    empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    cfg = Config(database_url=empty_db.database_url, temp_dir=str(tmp_path))
    files = [
        "Cnaes.zip",
        "Motivos.zip",
        "Municipios.zip",
        "Naturezas.zip",
        "Paises.zip",
        "Qualificacoes.zip",
        "Simples.zip",
    ]
    files += [f"{family}{i}.zip" for family in ("Empresas", "Estabelecimentos", "Socios") for i in range(10)]
    with (
        patch("main.Downloader.get_latest_directory", return_value="2024-01"),
        patch("main.Downloader.get_directory_files", side_effect=[files[:-1], files]),
        patch("main.run_postgres") as run,
    ):
        with pytest.raises(SystemExit):
            main(cfg)
        run.assert_not_called()
        main(cfg)
        run.assert_called_once()
