"""Private archive storage and record-level evidence independent of database access."""

import csv
import gzip
from pathlib import Path

import msgspec
import pytest

from config import Config
from file_types import COLUMNS
from main import main
from processor import LayoutDriftError, process_file
from source_store import SourceStore, private_directory


@pytest.mark.parametrize("flag", ["--list", "--monthly-report", "--ecf-report", "--source-dir", "temp", "output"])
def test_conflicting_destinations_fail_before_loading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flag: str
) -> None:
    root = tmp_path / "private"
    work = tmp_path / "temp"
    output = tmp_path / "output"
    args = ["cnpj-pipeline", "--source-dir", str(root)]
    if flag == "--list":
        args.append("--list")
    elif flag in ("--monthly-report", "--ecf-report"):
        args.extend([flag, str(root / "report.json")])
        if flag == "--ecf-report":
            args.append("--ecf")
    elif flag == "--source-dir":
        root.mkdir()
        root.chmod(0o755)
    elif flag == "temp":
        work = root / "nested"
    else:
        root.symlink_to(output, target_is_directory=True)
    cfg = Config(
        database_url="",
        temp_dir=str(work),
        output_format="postgres" if flag == "--ecf-report" else "parquet",
        parquet_output_dir=str(output),
    )
    monkeypatch.setattr("sys.argv", args)
    with pytest.raises(SystemExit) as exc:
        main(cfg)
    assert exc.value.code == 1
    assert not work.exists() and not output.exists()


def test_archive_reuse_requires_private_regular_file_and_matching_checksum(tmp_path: Path) -> None:
    root = tmp_path / "private"
    work = tmp_path / "work"
    work.mkdir()
    private_directory(root, work, None, None)
    archive = work / "source.zip"
    archive.write_bytes(b"source")
    with SourceStore(root, work, "2024-02", "postgres", "test") as store:
        digest = store.retain("source.zip", archive)
        target = root / f"{digest}.zip"
        inode = target.stat().st_ino
        assert store.retain("source.zip", archive) == digest
        assert target.stat().st_ino == inode
        target.chmod(0o600)
        with pytest.raises(ValueError, match="read-only"):
            store.retain("source.zip", archive)
        target.write_bytes(b"corrupt")
        target.chmod(0o400)
        with pytest.raises(ValueError, match="checksum"):
            store.retain("source.zip", archive)
        assert target.read_bytes() == b"corrupt"
        target.unlink()
        target.symlink_to(archive)
        with pytest.raises(ValueError, match="regular"):
            store.retain("source.zip", archive)
        assert set(root.iterdir()) == {store.directory, target}


@pytest.mark.parametrize(
    ("kind", "rows", "expected"),
    [
        ("SOCIOCSV", [{}, {"cnpj_cpf_do_socio": "00000000000000"}], {"cnpj_cpf_do_socio.missing": [1]}),
        (
            "ESTABELE",
            [{"pais": "1", "cep": "1234567"}, {"uf": "ZZ", "cep": "bad", "identificador_matriz_filial": "invalid"}],
            {
                "pais.padded": [1],
                "cep.padded": [1],
                "cep.invalid_format": [2],
                "uf.invalid_format": [2],
                "identificador_matriz_filial.cast_loss": [2],
            },
        ),
    ],
)
def test_change_locators(tmp_path: Path, kind: str, rows: list[dict[str, str]], expected: dict[str, list[int]]) -> None:
    file = tmp_path / f"{kind}.csv"
    with file.open("w", encoding="latin1", newline="") as stream:
        csv.DictWriter(stream, fieldnames=COLUMNS[kind], delimiter=";").writerows(rows)
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    with SourceStore(root, tmp_path, "2024-02", "parquet", "test") as store:
        store.retain("archive.zip", file)
        with store.member("archive.zip", file) as trace:
            assert list(process_file(file, typed=True, trace=trace))
    (member,) = store.directory.glob("member-*.jsonl.gz")
    with gzip.open(member, "rb") as content:
        next(content)
        events = [msgspec.json.decode(line, type=dict[str, object]) for line in content]
    assert {event["rule"]: event["records"] for event in events} == expected


@pytest.mark.parametrize(
    ("content", "error"),
    [
        ("secret|data", LayoutDriftError),
        ("secret,data,one,two,three", LayoutDriftError),
        ("ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n2024,secret,0,REAL,1", ValueError),
    ],
)
def test_ecf_rejections_keep_location_without_values(tmp_path: Path, content: str, error: type[ValueError]) -> None:
    file = tmp_path / "Lucro Real.csv"
    file.write_text(content + "\n")
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    with pytest.raises(error) as exc, SourceStore(root, tmp_path, "ecf", "parquet", "test") as store:
        store.retain("archive.zip", file)
        with store.member("archive.zip", file) as trace:
            list(process_file(file, trace=trace))
    assert "secret" not in str(exc.value)
    (member,) = store.directory.glob("member-*.jsonl.gz")
    with gzip.open(member, "rb") as stream:
        next(stream)
        events = [msgspec.json.decode(line, type=dict[str, object]) for line in stream]
    assert "secret" not in str(events)
    if error is LayoutDriftError:
        assert events == [{"rejected": "LayoutDriftError", "record": 1}]
    else:
        assert events[0] == {"rule": "cnpj.rejected", "first": 2, "last": 2}


@pytest.mark.parametrize("typed", [True, False])
def test_detailed_ecf_warns_on_original_filing_numbers_before_grouping(tmp_path: Path, typed: bool) -> None:
    file = tmp_path / "Imunes e Isentas.csv"
    file.write_text(
        "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|cod_tipo_entidade|tipo_entidade|"
        "sit_especial|cnae|cod_nat|f0000_ano\n"
        "00000003000100||0|0101|0601|IMUNE||||||oops\n"
        "00000003000100||0|0602|1231|IMUNE||||||oops\n"
    )
    root = tmp_path / "private"
    root.mkdir(mode=0o700)
    with SourceStore(root, tmp_path, "ecf", "parquet", "test") as store:
        store.retain("archive.zip", file)
        with store.member("archive.zip", file) as trace:
            (batch,) = process_file(file, trace=trace, typed=typed)
    assert len(batch[0]) == 1
    (member,) = store.directory.glob("member-*.jsonl.gz")
    with gzip.open(member, "rb") as stream:
        next(stream)
        events = [msgspec.json.decode(line, type=dict[str, object]) for line in stream]
    assert {"rule": "ano.invalid_format", "first": 2, "last": 3} in events
    assert ({"rule": "ano.cast_loss", "first": 2, "last": 3} in events) == typed
