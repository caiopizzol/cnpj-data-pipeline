"""Tests for Parquet writer."""

import json
from pathlib import Path
from unittest.mock import MagicMock, patch

import msgspec
import polars as pl
import pyarrow.parquet as pq
import pytest

from parquet_writer import Manifest, ParquetWriter
from tests.mocks import mock_member


@pytest.fixture
def output_dir(tmp_path: Path):
    return tmp_path / "parquet_output"


@pytest.fixture
def writer(output_dir: Path):
    return ParquetWriter(output_dir)


@pytest.fixture
def sample_empresas():
    return pl.DataFrame(
        {
            "cnpj_basico": ["00000000", "11111111", "22222222"],
            "razao_social": ["EMPRESA A", "EMPRESA B", "EMPRESA C"],
            "capital_social": ["1000.00", "2000.00", "3000.00"],
        }
    )


@pytest.fixture
def sample_estabelecimentos():
    return pl.DataFrame(
        {
            "cnpj_basico": ["00000000", "11111111", "22222222", "33333333"],
            "cnpj_ordem": ["0001", "0001", "0001", "0001"],
            "uf": ["SP", "SP", "RJ", "MG"],
            "municipio": ["7107", "7107", "6001", "4123"],
        }
    )


class TestWriteBatch:
    def test_writes_single_file(self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()

        path = output_dir / "empresas.parquet"
        assert path.exists()
        assert pl.read_parquet(str(path)).height == 3

    def test_returns_row_count(self, writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
        rows = writer.write_batch(sample_empresas, "empresas")
        assert rows == 3

    def test_accumulates_rows_in_same_file(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        """Multiple batches go to the same file."""
        writer.write_batch(sample_empresas, "empresas")
        writer.write_batch(sample_empresas, "empresas")
        writer.close()

        table = pl.read_parquet(str(output_dir / "empresas.parquet"))
        assert table.height == 6
        assert writer.stats["empresas"].rows == 6

    def test_estabelecimentos_writes_single_file(
        self, writer: ParquetWriter, sample_estabelecimentos: pl.DataFrame, output_dir: Path
    ) -> None:
        """Estabelecimentos goes to a single file (no UF partitioning)."""
        writer.write_batch(
            sample_estabelecimentos,
            "estabelecimentos",
        )
        writer.close()

        assert (output_dir / "estabelecimentos.parquet").exists()
        table = pl.read_parquet(str(output_dir / "estabelecimentos.parquet"))
        assert table.height == 4


class TestFlushTable:
    def test_returns_flushed_file_path(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        path = writer.flush_table("empresas")

        assert path == output_dir / "empresas.parquet"
        assert path is not None
        assert path.exists()

    def test_returns_none_for_unknown_table(self, writer: ParquetWriter) -> None:
        assert writer.flush_table("nonexistent") is None

    def test_clears_writer_after_flush(self, writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
        writer.write_batch(sample_empresas, "empresas")

        assert writer.flush_table("empresas") is not None
        assert writer.flush_table("empresas") is None

    def test_tracks_file_size(self, writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.flush_table("empresas")

        assert writer.stats["empresas"].size_bytes > 0
        assert writer.stats["empresas"].file == "empresas.parquet"


class TestClose:
    def test_closes_all_writers(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, sample_estabelecimentos: pl.DataFrame
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.write_batch(sample_estabelecimentos, "estabelecimentos")

        writer.close()
        assert writer.stats["empresas"].size_bytes > 0
        assert writer.stats["estabelecimentos"].size_bytes > 0
        assert writer.flush_table("empresas") is None
        assert writer.flush_table("estabelecimentos") is None

    def test_computes_file_sizes(self, writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()

        assert writer.stats["empresas"].size_bytes > 0


class TestWriteManifest:
    @pytest.mark.parametrize(
        "metadata, expected",
        [
            (None, "unknown"),
            ("[project]", "unknown"),
            ("project.version = 42", "unknown"),
            ('project.version = "1.2.3"', "1.2.3"),
        ],
    )
    def test_pipeline_version_from_project_metadata(
        self,
        writer: ParquetWriter,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        metadata: str | None,
        expected: str,
    ) -> None:
        monkeypatch.setattr("parquet_writer.__file__", str(tmp_path / "parquet_writer.py"))
        if metadata is not None:
            (tmp_path / "pyproject.toml").write_text(metadata)
        else:
            from importlib.metadata import PackageNotFoundError

            def missing_distribution(name: str) -> str:
                raise PackageNotFoundError(name)

            monkeypatch.setattr("parquet_writer.distribution_version", missing_distribution)
        writer.close()
        assert writer.write_manifest()["pipelineVersion"] == expected

    def test_writes_manifest_json(
        self,
        writer: ParquetWriter,
        sample_empresas: pl.DataFrame,
        sample_estabelecimentos: pl.DataFrame,
        output_dir: Path,
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.write_batch(
            sample_estabelecimentos,
            "estabelecimentos",
        )
        writer.close()
        writer.write_manifest()

        manifest_path = output_dir / "manifest.json"
        assert manifest_path.exists()

        saved = msgspec.json.decode(manifest_path.read_bytes(), type=Manifest)
        assert saved["totals"]["rows"] == 7
        assert saved["totals"]["files"] > 0
        assert saved["totals"]["sizeBytes"] > 0
        assert "empresas" in saved["tables"]
        assert "estabelecimentos" in saved["tables"]

    def test_manifest_has_exported_at(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()
        manifest = writer.write_manifest()

        assert "exportedAt" in manifest
        assert manifest["exportedAt"].endswith("Z")

    def test_manifest_has_pipeline_and_schema_versions(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        """Manifest metadata includes pipeline and layout versions, not a physical schema fingerprint."""
        writer.write_batch(sample_empresas, "empresas")
        writer.close()
        manifest = writer.write_manifest()

        assert "pipelineVersion" in manifest
        assert manifest["pipelineVersion"]
        assert "schemaVersion" in manifest
        assert manifest["schemaVersion"] == "2"

    def test_manifest_records_source_month_when_provided(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()
        manifest = writer.write_manifest(source_month="2024-11")

        assert manifest["sourceMonth"] == "2024-11"

    def test_manifest_source_month_optional(
        self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path
    ) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()
        manifest = writer.write_manifest()

        assert "sourceMonth" in manifest
        assert manifest["sourceMonth"] is None


class TestThreadSafety:
    def test_concurrent_writes_produce_correct_row_count(self, writer: ParquetWriter, output_dir: Path) -> None:
        """Multiple threads writing simultaneously should not lose data."""
        import threading

        errors: list[Exception] = []

        def write_batch(thread_id: int):
            try:
                df = pl.DataFrame(
                    {
                        "codigo": [f"{thread_id:03d}{i:04d}" for i in range(100)],
                        "descricao": [f"Thread {thread_id} item {i}" for i in range(100)],
                    }
                )
                writer.write_batch(df, "cnaes")
            except Exception as e:
                errors.append(e)

        threads = [threading.Thread(target=write_batch, args=(i,)) for i in range(10)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        writer.close()

        assert not errors, f"Errors during concurrent writes: {errors}"

        table = pl.read_parquet(str(output_dir / "cnaes.parquet"))
        assert table.height == 1000
        assert writer.stats["cnaes"].rows == 1000


class TestZstdCompression:
    def test_output_uses_zstd(self, writer: ParquetWriter, sample_empresas: pl.DataFrame, output_dir: Path) -> None:
        writer.write_batch(sample_empresas, "empresas")
        writer.close()

        meta = pq.ParquetFile(str(output_dir / "empresas.parquet")).metadata
        compression = meta.row_group(0).column(0).compression
        assert compression == "ZSTD"


def test_abort_releases_other_writers_after_close_failure(writer: ParquetWriter) -> None:
    failed = MagicMock(spec_set=pq.ParquetWriter)
    mock_member(failed, "close").side_effect = OSError("disk full")
    other = MagicMock(spec_set=pq.ParquetWriter)
    with patch("parquet_writer.pq.ParquetWriter", side_effect=[failed, other]):
        writer.write_batch(pl.DataFrame({"codigo": ["01"]}), "cnaes")
        writer.write_batch(pl.DataFrame({"codigo": ["02"]}), "motivos")
        writer.abort()
        writer.abort()
    mock_member(failed, "close").assert_called_once()
    mock_member(other, "close").assert_called_once()


@pytest.mark.parametrize("typed", [False, True])
def test_finalized_table_records_resume_provenance(output_dir: Path, typed: bool) -> None:
    writer = ParquetWriter(output_dir, source_month="2024-01", typed=typed)
    writer.write_batch(pl.DataFrame({"codigo": ["01"]}), "cnaes")
    writer.close()
    with pq.ParquetFile(output_dir / "cnaes.parquet") as exported:
        metadata = exported.metadata.metadata
        assert metadata is not None
        assert metadata[b"cnpj.sourceMonth"] == b"2024-01"
        assert metadata[b"cnpj.schemaVersion"] == b"2"
        assert metadata[b"cnpj.typed"] == str(typed).lower().encode()
    resumed = ParquetWriter(output_dir, source_month="2024-01", typed=typed)
    resumed.include_existing_table("cnaes")
    assert resumed.stats["cnaes"].rows == 1


def test_resume_rejects_empty_table(output_dir: Path) -> None:
    writer = ParquetWriter(output_dir, source_month="2024-01")
    writer.write_batch(pl.DataFrame({"codigo": []}, schema={"codigo": pl.String}), "cnaes")
    writer.close()
    resumed = ParquetWriter(output_dir, source_month="2024-01")
    with pytest.raises(ValueError, match="cnaes.parquet: empty table"):
        resumed.include_existing_table("cnaes")
    assert not resumed.stats


@pytest.mark.parametrize("existing", [False, True])
def test_failed_manifest_write_preserves_published_manifest(tmp_path: Path, existing: bool) -> None:
    writer = ParquetWriter(tmp_path, source_month="2026-08")
    writer.close()
    manifest_path = tmp_path / "manifest.json"
    previous = b'{"previous": true}'
    if existing:
        manifest_path.write_bytes(previous)
    original = Path.write_text

    def fail_after_partial_write(path: Path, data: str) -> int:
        original(path, data[:10])
        raise OSError("disk full")

    with patch.object(Path, "write_text", fail_after_partial_write):
        with pytest.raises(OSError, match="disk full"):
            writer.write_manifest(source_month="2026-08")
    if existing:
        assert manifest_path.read_bytes() == previous
    else:
        assert not manifest_path.exists()


def test_failed_manifest_replace_preserves_previous_and_can_retry(tmp_path: Path) -> None:
    writer = ParquetWriter(tmp_path, source_month="2026-08")
    writer.close()
    previous = writer.write_manifest(source_month="2026-08")
    with patch.object(Path, "replace", side_effect=OSError("replace failed")):
        with pytest.raises(OSError, match="replace failed"):
            writer.write_manifest(source_month="2026-08")
    assert json.loads((tmp_path / "manifest.json").read_text()) == previous
    result = writer.write_manifest(source_month="2026-08")
    assert json.loads((tmp_path / "manifest.json").read_text()) == result


def test_custom_manifest_filename_preserves_monthly_manifest(tmp_path: Path) -> None:
    monthly = ParquetWriter(tmp_path, source_month="2024-11")
    monthly.write_batch(pl.DataFrame({"codigo": ["01"]}), "cnaes")
    monthly.close()
    monthly_manifest = monthly.write_manifest(source_month="2024-11")

    ecf = ParquetWriter(tmp_path, source_month="regimes-tributarios@abc123")
    ecf.write_batch(
        pl.DataFrame(
            {
                "ano": ["2024"],
                "cnpj": ["00000001000100"],
                "cnpj_basico": ["00000001"],
                "cnpj_da_scp": ["0"],
                "forma_de_tributacao": ["LUCRO REAL"],
                "quantidade_de_escrituracoes": ["1"],
            }
        ),
        "regimes_tributarios",
    )
    ecf.close()
    ecf_manifest = ecf.write_manifest(source_month="regimes-tributarios@abc123", filename="manifest-ecf.json")

    assert json.loads((tmp_path / "manifest.json").read_text()) == monthly_manifest
    assert json.loads((tmp_path / "manifest-ecf.json").read_text()) == ecf_manifest
    assert ecf.table_provenance("regimes_tributarios")["cnpj.sourceMonth"] == "regimes-tributarios@abc123"


def test_ecf_refresh_withdraws_only_its_manifest_once_the_table_is_valid(tmp_path: Path) -> None:
    table = "regimes_tributarios"
    monthly, ecf = tmp_path / "manifest.json", tmp_path / "manifest-ecf.json"
    monthly.write_text("monthly")
    ecf.write_text("previous")

    invalid = ParquetWriter(tmp_path, source_month="regimes-tributarios@new")
    invalid.write_batch(pl.DataFrame({"ano": [None]}, schema={"ano": pl.String}), table)
    with pytest.raises(ValueError, match="Missing ECF tax year"):
        invalid.flush_table(table)
    assert ecf.read_text() == "previous"

    revised = ParquetWriter(tmp_path, source_month="regimes-tributarios@new")
    row = {"ano": "2024", "cnpj": "00000001000100", "cnpj_da_scp": "0", "forma_de_tributacao": "LUCRO REAL"}
    revised.write_batch(pl.DataFrame([row]), table)
    revised.flush_table(table)
    assert not ecf.exists()
    assert monthly.read_text() == "monthly"


@pytest.mark.parametrize("typed", [True, False])
def test_ecf_deduplicates_across_batches_without_collapsing_different_forms_or_scps(
    tmp_path: Path, typed: bool
) -> None:
    writer = ParquetWriter(tmp_path, source_month="regimes-tributarios@abc123", typed=typed)
    table = "regimes_tributarios"
    rows = pl.DataFrame(
        {
            "ano": ["2024", "2024", "2024", "2023"],
            "cnpj": ["00000001000100"] * 4,
            "cnpj_basico": ["00000001"] * 4,
            "cnpj_da_scp": ["0", "0", "00000002000100", "0"],
            "forma_de_tributacao": [
                "LUCRO REAL/ARBITRADO",
                "LUCRO REAL",
                "LUCRO REAL/ARBITRADO",
                "LUCRO REAL/ARBITRADO",
            ],
            "quantidade_de_escrituracoes": ["1", "1", "1", "2"],
        }
    )
    if typed:
        rows = rows.with_columns(pl.col("ano", "quantidade_de_escrituracoes").cast(pl.Int32))
    writer.write_batch(rows, table)
    writer.write_batch(rows.head(1), table)
    writer.close()
    path = tmp_path / f"{table}.parquet"
    assert pl.read_parquet(path).sort(rows.columns).equals(rows.sort(rows.columns))
    assert writer.stats[table].rows == 4
    assert writer.stats[table].size_bytes == path.stat().st_size
    assert writer.table_provenance(table) == writer.provenance

    previous = path.read_bytes()
    writer = ParquetWriter(tmp_path, source_month="regimes-tributarios@new", typed=typed)
    writer.write_batch(rows, table)
    writer.write_batch(
        rows.head(1).with_columns(pl.lit(5 if typed else "5").alias("quantidade_de_escrituracoes")), table
    )
    with pytest.raises(ValueError, match="Conflicting ECF"):
        writer.close()
    assert path.read_bytes() == previous


def test_ecf_missing_year_cannot_replace_published_table(tmp_path: Path) -> None:
    table = "regimes_tributarios"
    path = tmp_path / f"{table}.parquet"
    path.write_bytes(b"previous")
    writer = ParquetWriter(tmp_path, source_month="regimes-tributarios@new")
    writer.write_batch(pl.DataFrame({"ano": [None]}, schema={"ano": pl.String}), table)
    with pytest.raises(ValueError, match="Missing ECF tax year"):
        writer.close()
    assert path.read_bytes() == b"previous"


@pytest.mark.parametrize("year", [True, 2024.5])
def test_invalid_ecf_year_type_preserves_published_table(tmp_path: Path, year: bool | float) -> None:
    table = "regimes_tributarios"
    path = tmp_path / f"{table}.parquet"
    path.write_bytes(b"previous")
    writer = ParquetWriter(tmp_path, source_month="regimes-tributarios@new")
    writer.write_batch(pl.DataFrame({"ano": [year]}), table)
    with pytest.raises(ValueError, match="text or integer ECF tax year"):
        writer.close()
    assert path.read_bytes() == b"previous"


def test_only_closed_writers_can_publish(writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
    writer.write_batch(sample_empresas, "empresas")
    with pytest.raises(RuntimeError, match="closed"):
        writer.write_manifest()
    assert not (writer.output_dir / "manifest.json").exists()
    writer.flush_table("empresas")
    with pytest.raises(RuntimeError, match="finalized"):
        writer.write_batch(sample_empresas, "empresas")
    writer.close()
    writer.close()
    with pytest.raises(RuntimeError, match="closed"):
        writer.write_batch(sample_empresas, "empresas")
    with pytest.raises(RuntimeError, match="closed"):
        writer.include_existing_table("empresas")
    assert writer.write_manifest()["totals"]["rows"] == len(sample_empresas)


@pytest.mark.parametrize("error", [OSError, KeyboardInterrupt])
def test_failed_flush_cannot_be_published(
    writer: ParquetWriter, sample_empresas: pl.DataFrame, error: type[BaseException]
) -> None:
    writer.write_batch(sample_empresas, "empresas")
    with patch.object(Path, "replace", side_effect=error), pytest.raises(error):
        writer.close()
    with pytest.raises(RuntimeError, match="aborted"):
        writer.close()
    with pytest.raises(RuntimeError, match="aborted"):
        writer.write_batch(sample_empresas, "empresas")
    with pytest.raises(RuntimeError, match="aborted"):
        writer.write_manifest()
    assert not (writer.output_dir / "manifest.json").exists()


def test_failed_batch_aborts_writer(writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
    writer.write_batch(sample_empresas, "empresas")
    with pytest.raises(RuntimeError, match="Already writing"):
        writer.include_existing_table("empresas")
    with pytest.raises(ValueError, match="schema"):
        writer.write_batch(pl.DataFrame({"other": [1]}), "empresas")
    with pytest.raises(RuntimeError, match="aborted"):
        writer.write_manifest()
    assert not (writer.output_dir / "empresas.parquet").exists()


def test_interrupted_batch_cannot_publish_earlier_rows(writer: ParquetWriter, sample_empresas: pl.DataFrame) -> None:
    writer.write_batch(sample_empresas, "empresas")
    with patch.object(pq.ParquetWriter, "write_table", side_effect=KeyboardInterrupt), pytest.raises(KeyboardInterrupt):
        writer.write_batch(sample_empresas, "empresas")
    with pytest.raises(RuntimeError, match="aborted"):
        writer.close()
    assert not (writer.output_dir / "empresas.parquet").exists()


def test_failed_resume_cannot_publish_incomplete_manifest(output_dir: Path, sample_empresas: pl.DataFrame) -> None:
    original = ParquetWriter(output_dir, source_month="2024-01")
    original.write_batch(sample_empresas, "empresas")
    original.close()
    original.write_manifest(source_month="2024-01")
    manifest = output_dir / "manifest.json"
    previous = manifest.read_bytes()

    resumed = ParquetWriter(output_dir, source_month="2024-02")
    with pytest.raises(ValueError, match="cnpj.sourceMonth"):
        resumed.include_existing_table("empresas")
    with pytest.raises(RuntimeError, match="aborted"):
        resumed.close()
    with pytest.raises(RuntimeError, match="aborted"):
        resumed.write_manifest(source_month="2024-02")
    assert manifest.read_bytes() == previous


def test_legacy_footer_requires_one_refresh_when_archives_are_known(output_dir: Path) -> None:
    table = pl.DataFrame({"codigo": ["001"]})
    original = ParquetWriter(output_dir, source_month="2024-01")
    original.write_batch(table, "cnaes")
    original.close()

    current = ParquetWriter(output_dir, source_month="2024-01")
    current.set_sources("cnaes", {"Cnaes.zip": ""})
    assert not current.include_existing_table("cnaes")
    assert current.stats == {}
    current.write_batch(table, "cnaes")
    current.close()

    resumed = ParquetWriter(output_dir, source_month="2024-01")
    resumed.set_sources("cnaes", {"Cnaes.zip": ""})
    assert resumed.include_existing_table("cnaes")
    assert resumed.stats["cnaes"].rows == 1
