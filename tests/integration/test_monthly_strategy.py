"""Implicit upsert must not silently accumulate removed records across months."""

from pathlib import Path
from threading import Event

import pytest

from config import Config
from database import Database
from main import main


def test_implicit_upsert_requires_a_choice_before_a_new_month(
    empty_db: Database,
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("DATABASE_URL", empty_db.database_url)
    monkeypatch.setenv("BASE_URL", url)
    monkeypatch.setenv("TEMP_DIR", str(tmp_path))
    monkeypatch.delenv("LOADING_STRATEGY", raising=False)
    empty_db.mark_processed("2023-12", "Empresas0.zip")
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("INSERT INTO empresas (cnpj_basico) VALUES ('99999999')")
    with pytest.raises(SystemExit):
        main(Config.from_env())
    assert "LOADING_STRATEGY is not set" in caplog.text
    assert not downloads
    caplog.clear()
    monkeypatch.setenv("LOADING_STRATEGY", "upsert")
    main(Config.from_env())
    assert "former partners" in caplog.text
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM empresas")
        assert cur.fetchone() == (3,)
    downloads.clear()
    monkeypatch.delenv("LOADING_STRATEGY")
    main(Config.from_env())
    assert not downloads
    monkeypatch.setenv("LOADING_STRATEGY", "replace")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--force"])
    main(Config.from_env())
    with empty_db.connect() as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM empresas")
        assert cur.fetchone() == (2,)


@pytest.mark.parametrize("forced", [False, True])
def test_implicit_strategy_allows_first_month_and_same_month_rerun(
    empty_db: Database,
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    forced: bool,
) -> None:
    url, _, downloads = source_server
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("DATABASE_URL", empty_db.database_url)
    monkeypatch.setenv("BASE_URL", url)
    monkeypatch.setenv("TEMP_DIR", str(tmp_path))
    monkeypatch.delenv("LOADING_STRATEGY", raising=False)
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    empty_db.mark_processed("regimes-tributarios@latest", "entidades-lucro-real.zip")
    main()
    assert len(downloads) == 3
    downloads.clear()
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", *(["--force"] if forced else [])])
    main()
    assert len(downloads) == (3 if forced else 0)


def test_implicit_strategy_allows_corrections_to_a_month_loaded_beside_older_ones(
    empty_db: Database,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    monkeypatch.setenv("DATABASE_URL", empty_db.database_url)
    monkeypatch.setenv("BASE_URL", url)
    monkeypatch.setenv("TEMP_DIR", str(tmp_path))
    monkeypatch.delenv("LOADING_STRATEGY", raising=False)
    for name in source_files:
        empty_db.mark_processed("2023-12", name)
        empty_db.mark_processed("2024-01", name, "superseded" if name == "Empresas1.zip" else "")
    main(Config.from_env())
    assert downloads == ["/2024-01/Empresas1.zip"]
    assert "former partners" in caplog.text
