"""Verify ZIP and logical CSV recovery with real downloads and both destinations."""

import csv
import gzip
import hashlib
import io
import re
from datetime import datetime
from importlib.metadata import version
from pathlib import Path
from threading import Event
from typing import TypedDict
from zipfile import ZIP_STORED, ZipFile

import msgspec
import polars as pl
import pytest

from config import Config, OutputFormat
from database import Database
from main import main
from parquet_writer import Manifest as ParquetManifest
from tests.expect import Expect, pretty


class Manifest(TypedDict):
    status: str
    archives: dict[str, str]
    release: str
    output: str


def manifest(path: Path) -> Manifest:
    return msgspec.json.decode((path / "manifest.json").read_bytes(), type=Manifest)


def traces(path: Path) -> dict[str, list[dict[str, object]]]:
    members: dict[str, list[dict[str, object]]] = {}
    for member in path.glob("member-*.jsonl.gz"):
        with gzip.open(member, "rb") as stream:
            header = msgspec.json.decode(next(stream), type=dict[str, str])
            assert set(header) == {"archive", "member", "sha256"}
            assert manifest(path)["archives"][header["archive"]] == header["sha256"]
            members[header["member"]] = [msgspec.json.decode(line, type=dict[str, object]) for line in stream]
    return members


class Locator(TypedDict):
    table: str
    group: int
    variant: int
    archive: str
    member: str
    record: int


def duplicates(path: Path) -> list[Locator]:
    locations: list[Locator] = []
    with gzip.open(path / "duplicate-keys.jsonl.gz", "rb") as stream:
        for line in stream:
            raw = msgspec.json.decode(line, type=dict[str, object])
            location = msgspec.convert(raw, type=Locator)
            assert location.keys() == raw.keys()
            locations.append(location)
    return locations


def source_output(run: Path, locations: list[Locator], files: dict[str, dict[str, str]]) -> str:
    meta = msgspec.json.decode((run / "manifest.json").read_bytes(), type=dict[str, object])
    assert meta["pipeline"] == version("cnpj-data-pipeline")
    meta["pipeline"] = "<installed version>"
    groups: dict[int, int] = {}
    variants: dict[int, dict[int, int]] = {}
    normalized: list[Locator] = []
    for item in sorted(locations, key=lambda row: (row["archive"], row["member"], row["record"])):
        group = groups.setdefault(item["group"], len(groups) + 1)
        labels = variants.setdefault(group, {})
        variant = labels.setdefault(item["variant"], len(labels) + 1)
        normalized.append({**item, "group": group, "variant": variant})
    return pretty(files) + pretty({"manifest": meta, "traces": traces(run), "duplicates": normalized})


def parquet_manifest(path: Path) -> str:
    data = path.read_bytes()
    saved = msgspec.json.decode(data, type=ParquetManifest)
    assert saved["pipelineVersion"] == version("cnpj-data-pipeline")
    datetime.strptime(saved["exportedAt"], "%Y-%m-%dT%H:%M:%SZ")
    for table in saved["tables"].values():
        assert table["sizeBytes"] == (path.parent / table["file"]).stat().st_size
    assert saved["totals"]["sizeBytes"] == sum(table["sizeBytes"] for table in saved["tables"].values())
    report = msgspec.json.decode(data, type=dict[str, object])
    report.update(pipelineVersion="<installed version>", exportedAt="<UTC>")
    return re.sub(r'("sizeBytes": )\d+', r'\1"<verified bytes>"', pretty(report))


MONTHLY = {
    "Empresas0.zip": {
        "nested/0.EMPRECSV.csv": (
            '"00000001";"Café\nTest";"2062";"49";"1.234,56";"01";""\n"00000002";"Other";"2062";"49";"-1,20";"01";""\n'
        )
    },
    "Empresas1.zip": {
        "1.EMPRECSV.csv": (
            '"00000001";"Changed";"2062";"49";"1.234,56";"01";""\n"00000002";"Other";"2062";"49";"-1,20";"01";""\n'
        )
    },
    "Simples.zip": {
        "SIMPLESCSV.csv": '"00000001";"S";"20240132";"20241231";"N";"00000000";""\n'
        '"00000002";"S";"20240301";"20250101";"N";"0";""\n'
    },
}


@pytest.mark.parametrize("source_compression", [ZIP_STORED])
@pytest.mark.parametrize("source_files", [MONTHLY])
@pytest.mark.parametrize("output", ["postgres", "parquet"])
def test_archive_recovery_and_resume(
    expect: Expect,
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    output: OutputFormat,
) -> None:
    url, _, downloads = source_server
    root = tmp_path / "restricted"
    report = tmp_path / "counts.json"
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url,
        temp_dir=str(tmp_path / "temp"),
        output_format=output,
        parquet_output_dir=str(tmp_path / "parquet"),
        parquet_typed_output=True,
        process_workers=2,
        retry_attempts=1,
    )
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--source-dir", str(root), "--monthly-report", str(report)])
    main(cfg)
    assert root.stat().st_mode & 0o777 == 0o700
    (run,) = root.glob("run-*")
    meta = manifest(run)
    assert meta["status"] == "completed"
    assert meta["output"] == output
    assert meta["release"] == "2024-01"
    assert set(meta["archives"]) == set(MONTHLY)
    assert not list(Path(cfg.temp_dir).rglob("*.zip"))
    for archive, sha in meta["archives"].items():
        path = root / f"{sha}.zip"
        assert path.stat().st_mode & 0o777 == 0o400
        assert hashlib.sha256(path.read_bytes()).hexdigest() == sha
        assert sha in report.read_text()
        with ZipFile(path) as original:
            for name, content in MONTHLY[archive].items():
                assert original.read(name) == content.encode("latin1")
    by_member = traces(run)
    with ZipFile(root / (meta["archives"]["Empresas0.zip"] + ".zip")) as original:
        with original.open("nested/0.EMPRECSV.csv") as stream:
            rows = list(csv.reader(io.TextIOWrapper(stream, encoding="latin1", newline=""), delimiter=";"))
    assert rows[1][4] == "-1,20"
    assert "00000001" not in str(by_member) and "Café" not in str(by_member)
    assert "data_exclusao_do_simples" not in str(by_member["SIMPLESCSV.csv"])
    if output == "parquet":
        expect("manifests/monthly", pretty(MONTHLY) + parquet_manifest(tmp_path / "parquet/manifest.json"))

    locations = duplicates(run)
    expect(f"sources/monthly-{output}", source_output(run, locations, MONTHLY))
    assert len(locations) == 4 and {item["table"] for item in locations} == {"empresas"}
    assert len({item["group"] for item in locations}) == 2
    for n in (1, 2):
        pair = [item for item in locations if item["record"] == n]
        assert {(item["archive"], item["member"]) for item in pair} == {
            ("Empresas0.zip", "nested/0.EMPRECSV.csv"),
            ("Empresas1.zip", "1.EMPRECSV.csv"),
        }
        assert len({item["group"] for item in pair}) == 1
        assert len({item["variant"] for item in pair}) == (2 if n == 1 else 1)

    downloads.clear()
    main(cfg)
    assert downloads == []
    (second,) = set(root.glob("run-*")) - {run}
    assert manifest(second)["archives"] == {}
    assert traces(second) == {}
    assert manifest(run) == meta and traces(run) == by_member


STANDARD = "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
ECF = {
    "entidades-lucro-real.zip": {"Lucro Real.csv": STANDARD + "2024,00.000.001/0001-00,0,REAL,3\n"},
    "entidades-lucro-arbitrado.zip": {"Lucro Arbitrado.csv": STANDARD + "2024,00000001000100,0,REAL,3\n"},
    "entidades-lucro-presumido.zip": {"Lucro Presumido.csv": STANDARD + "2023,00000002000100,0,PRESUMIDO,1\n"},
    "entidades-imunes-e-isentas.zip": {
        "nested/Imunes e Isentas.csv": (
            "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|cod_tipo_entidade|tipo_entidade|"
            "sit_especial|cnae|cod_nat|f0000_ano\n"
            "00000003000100|Private|0|0101|0601|IMUNE||||||2025\n"
            "00000003000100|Private|0|0602|1231|IMUNE||||||2025\n"
        )
    },
}


@pytest.mark.parametrize("source_compression", [ZIP_STORED])
@pytest.mark.parametrize("source_files", [ECF])
@pytest.mark.parametrize("output", ["postgres", "parquet"])
def test_detailed_and_overlapping_ecf_sources_remain_distinct(
    expect: Expect,
    source_server: tuple[str, Event, list[str]],
    empty_db: Database,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    output: OutputFormat,
) -> None:
    url, _, _ = source_server
    root = tmp_path / "sources"
    cfg = Config(
        database_url=empty_db.database_url,
        base_url=url + "/2024-01",
        temp_dir=str(tmp_path / "downloads"),
        output_format=output,
        parquet_output_dir=str(tmp_path / "out"),
        parquet_typed_output=True,
        process_workers=2,
        retry_attempts=1,
    )
    report = tmp_path / "ecf.json"
    flags = ["--ecf-report", str(report)] if output == "postgres" else []
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--ecf", "--source-dir", str(root), *flags])
    main(cfg)
    (run,) = root.glob("run-*")
    meta = manifest(run)
    assert meta["status"] == "completed" and set(meta["archives"]) == set(ECF)
    assert meta["release"].startswith("regimes-tributarios@")
    records = traces(run)
    assert "Private" not in str(records)
    locations = duplicates(run)
    expect(f"sources/ecf-{output}", source_output(run, locations, ECF))
    if output == "parquet":
        expect("manifests/ecf", pretty(ECF) + parquet_manifest(tmp_path / "out/manifest-ecf.json"))
    assert len(locations) == 4 and {item["table"] for item in locations} == {"regimes_tributarios"}
    groups = {item["group"] for item in locations}
    assert len(groups) == 2 and all(item["variant"] == 1 for item in locations)
    assert {
        frozenset((item["member"], item["record"]) for item in locations if item["group"] == group) for group in groups
    } == {
        frozenset({("nested/Imunes e Isentas.csv", 2), ("nested/Imunes e Isentas.csv", 3)}),
        frozenset({("Lucro Arbitrado.csv", 2), ("Lucro Real.csv", 2)}),
    }
    if output == "postgres":
        assert meta["archives"]["entidades-imunes-e-isentas.zip"] in report.read_text()
        with empty_db.connect().cursor() as cur:
            cur.execute("SELECT count(*), sum(quantidade_de_escrituracoes) FROM regimes_tributarios")
            assert cur.fetchone() == (3, 6)
    else:
        result = pl.read_parquet(tmp_path / "out/regimes_tributarios.parquet")
        assert result.height == 3
        assert result["quantidade_de_escrituracoes"].sum() == 6


@pytest.mark.parametrize(
    "source_files", [{"Cnaes.zip": {"CNAECSV.csv": '0000001;"multi\nline"\n0000002;private;extra\n'}}]
)
def test_rejected_record_keeps_archive_without_payload_or_success(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, _, _ = source_server
    root = tmp_path / "source"
    cfg = Config(
        database_url="",
        base_url=url,
        output_format="parquet",
        parquet_output_dir=str(tmp_path / "out"),
        temp_dir=str(tmp_path / "temp"),
    )
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--source-dir", str(root)])
    with pytest.raises(SystemExit):
        main(cfg)
    (run,) = root.glob("run-*")
    assert manifest(run)["status"] == "failed"
    assert traces(run)["CNAECSV.csv"] == [{"rejected": "LayoutDriftError", "record": 2}]
    assert len(list(root.glob("*.zip"))) == 1
    assert not (tmp_path / "out/manifest.json").exists()


@pytest.mark.parametrize(
    "source_files",
    [{"Cnaes.zip": {"./nested//CNAECSV.csv": '0000001;"a"\n0000001;"b"\n'}}],
)
def test_locators_keep_the_exact_member_name(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, _, _ = source_server
    root = tmp_path / "source"
    cfg = Config(
        database_url="",
        base_url=url,
        output_format="parquet",
        parquet_output_dir=str(tmp_path / "out"),
        temp_dir=str(tmp_path / "temp"),
    )
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--source-dir", str(root)])
    main(cfg)
    (run,) = root.glob("run-*")
    (member,) = traces(run)
    with ZipFile(next(root.glob("*.zip"))) as original:
        assert original.read(member) == b'0000001;"a"\n0000001;"b"\n'
    assert [row["member"] for row in duplicates(run)] == [member, member]


@pytest.mark.parametrize(
    "source_files",
    [{"Cnaes.zip": {"CNAECSV.csv": '0000001;"ok"\n0000002;"a\x00b"\n'}}],
)
def test_postgres_nul_removal_can_be_traced(
    source_server: tuple[str, Event, list[str]], empty_db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    url, _, _ = source_server
    root = tmp_path / "source"
    cfg = Config(database_url=empty_db.database_url, base_url=url, temp_dir=str(tmp_path / "temp"))
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--source-dir", str(root)])
    main(cfg)
    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT descricao FROM cnaes WHERE codigo = '0000002'")
        assert cur.fetchone() == ("ab",)
    (run,) = root.glob("run-*")
    assert traces(run)["CNAECSV.csv"] == [{"rule": "descricao.nul_byte", "first": 2, "last": 2}]


@pytest.mark.parametrize("source_files", [{"Cnaes.zip": {"README.txt": "unexpected"}}])
@pytest.mark.parametrize("keep", [True, False])
def test_unrecognized_zip_kept_outside_cache(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, keep: bool
) -> None:
    url, _, _ = source_server
    root = tmp_path / "source"
    cfg = Config(
        database_url="",
        base_url=url,
        output_format="parquet",
        parquet_output_dir=str(tmp_path / "out"),
        temp_dir=str(tmp_path / "temp"),
        keep_files=keep,
    )
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--source-dir", str(root)])
    with pytest.raises(SystemExit):
        main(cfg)
    (run,) = root.glob("run-*")
    meta = manifest(run)
    assert meta["status"] == "failed"
    archive = root / (meta["archives"]["Cnaes.zip"] + ".zip")
    with ZipFile(archive) as original:
        assert original.read("README.txt") == b"unexpected"
    assert not list(Path(cfg.temp_dir).rglob("*.zip"))
    assert not (tmp_path / "out/manifest.json").exists()
