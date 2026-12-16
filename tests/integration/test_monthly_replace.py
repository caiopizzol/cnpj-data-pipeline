"""A monthly replacement must write real rows before retiring previous data."""

from pathlib import Path
from threading import Event

import pytest

from config import Config
from database import Database
from main import main


@pytest.fixture
def source_files() -> dict[str, dict[str, str]]:
    return {"Empresas1.zip": {"1.EMPRECSV.csv": '"00000002";"New";"2062";"49";"50,00";"03";""\n'}}


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("failure", ["unavailable", "malformed"])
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
    empty_db.mark_processed("2023-12", "Empresas1.zip")
    archive = source_files["Empresas1.zip"]
    valid = archive["1.EMPRECSV.csv"]
    if failure == "unavailable":
        offline.set()
    else:
        archive["1.EMPRECSV.csv"] = "bad;row\n"
    with pytest.raises(SystemExit) as error:
        main(cfg)
    assert error.value.code == 1
    assert downloads == ["/2024-01/Empresas1.zip"]
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT cnpj_basico FROM empresas")
        assert cur.fetchall() == [("99999999",)]
    assert empty_db.get_processed_files("2023-12") == {"Empresas1.zip"}
    assert empty_db.get_processed_files("2024-01") == set()
    empty_db.connect().commit()

    offline.clear()
    archive["1.EMPRECSV.csv"] = valid
    main(cfg)
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT cnpj_basico FROM empresas")
        assert cur.fetchall() == [("00000002",)]
    assert empty_db.get_processed_files("2024-01") == {"Empresas1.zip"}
