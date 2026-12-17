"""Tests for main module."""

import errno
import sys
import time
import zipfile
from collections.abc import Generator, Iterator
from dataclasses import replace
from pathlib import Path
from typing import TypeVar
from unittest.mock import MagicMock, patch

import msgspec
import polars as pl
import pytest

from config import Config, ParquetOutput, PostgresOutput
from database import Database
from downloader import Downloader, RemoteFile
from main import (
    ECF_MANIFEST_FILENAME,
    ecf_tracking_directory,
    get_file_priority,
    group_files_by_dependency,
    main,
    parquet_worker,
    parse_args,
    pg_worker,
    run_lock,
)
from parquet_writer import Manifest, ParquetWriter
from tests.mocks import mock_member

T = TypeVar("T")


def downloads(items: list[T]) -> Generator[T]:
    """A download double shaped like the real generator methods, which main() closes."""
    yield from items


@pytest.fixture
def cfg(tmp_path: Path) -> Config:
    return Config(
        database_url="postgresql://test", temp_dir=str(tmp_path), parquet_output_dir=str(tmp_path / "parquet")
    )


class TestGetFilePriority:
    """Test sorting priority within the configured logical loading order."""

    def test_reference_tables_first(self) -> None:
        """Reference tables should have lowest priority values (processed first)."""
        assert get_file_priority("CNAECSV.D51213") < get_file_priority("EMPRECSV.D51213")
        assert get_file_priority("PAISCSV.D51213") < get_file_priority("ESTABELE.D51213")

    def test_sort_priority_within_loading_order(self) -> None:
        """Sorting ranks empresas before estabelecimentos before socios; the latter two share a worker group."""
        empresas = get_file_priority("EMPRECSV.D51213")
        estabelecimentos = get_file_priority("ESTABELE.D51213")
        socios = get_file_priority("SOCIOCSV.D51213")

        assert empresas < estabelecimentos
        assert estabelecimentos < socios

    def test_unknown_file_sorts_last(self) -> None:
        """Unknown file types should sort after all known types."""
        assert get_file_priority("UNKNOWN.csv") == 999
        assert get_file_priority("UNKNOWN.csv") > get_file_priority("SIMPLESCSV.D51213")
        assert get_file_priority("UNKNOWN.csv") > get_file_priority("entidades-lucro-real.zip")

    def test_ecf_files_sort_after_empresas(self) -> None:
        """ECF ZIP and CSV files should rank after empresas."""
        empresas = get_file_priority("EMPRECSV.D51213")
        for filename in (
            "entidades-imunes-e-isentas.zip",
            "entidades-lucro-arbitrado.zip",
            "entidades-lucro-presumido.zip",
            "entidades-lucro-real.zip",
            "Lucro Real.csv",
        ):
            assert empresas < get_file_priority(filename)


class TestGroupFilesByDependency:
    """Test dependency grouping for parallel processing."""

    def test_groups_reference_files(self) -> None:
        """Reference files should all be in group 0."""
        files = ["Cnaes.zip", "Motivos.zip", "Paises.zip"]
        groups = group_files_by_dependency(files)
        assert len(groups[0]) == 3
        assert len(groups[1]) == 0
        assert len(groups[2]) == 0

    def test_groups_by_dependency_level(self) -> None:
        """Files should be grouped by their logical loading level."""
        files = ["Cnaes.zip", "Empresas0.zip", "Estabele0.zip", "Socios0.zip"]
        groups = group_files_by_dependency(files)
        assert groups[0] == ["Cnaes.zip"]
        assert groups[1] == ["Empresas0.zip"]
        assert sorted(groups[2]) == sorted(["Estabele0.zip", "Socios0.zip"])

    def test_multiple_files_same_type(self) -> None:
        """Multiple files of the same type should be in the same group."""
        files = ["Empresas0.zip", "Empresas1.zip", "Empresas2.zip"]
        groups = group_files_by_dependency(files)
        assert len(groups[1]) == 3

    def test_unknown_files_excluded(self) -> None:
        """Unknown file types should not appear in any group."""
        files = ["Unknown.zip", "Cnaes.zip"]
        groups = group_files_by_dependency(files)
        assert len(groups[0]) == 1
        assert all(len(g) == 0 for g in groups[1:])

    def test_groups_ecf_files_in_dependent_group(self) -> None:
        """ECF ZIP archives should be placed in dependency group 2."""
        files = [
            "entidades-imunes-e-isentas.zip",
            "entidades-lucro-arbitrado.zip",
            "entidades-lucro-presumido.zip",
            "entidades-lucro-real.zip",
        ]
        groups = group_files_by_dependency(files)
        assert groups[0] == []
        assert groups[1] == []
        assert groups[2] == files


class TestParseArgs:
    """Test the public command-line arguments."""

    @patch("sys.argv", ["main.py", "--month", "2024-11", "--force"])
    def test_parses_month_and_force(self) -> None:
        args = parse_args()

        assert args.list is False
        assert args.month == "2024-11"
        assert args.force is True


class TestMain:
    """Test main pipeline orchestration."""

    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_list_mode_never_touches_database(self, mock_args: MagicMock, mock_downloader_cls: MagicMock) -> None:
        """--list should print months and never create a Database."""
        mock_args.return_value = MagicMock(list=True, month=None, force=False)
        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_available_directories").return_value = ["2024-01", "2024-02"]
        mock_downloader_cls.return_value = mock_downloader

        with patch("database.Database", spec_set=True) as mock_db_cls:
            main()

            mock_db_cls.assert_not_called()

    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_second_run_on_same_temp_dir_exits_untouched(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        """A run already holding TEMP_DIR makes a second run exit before touching downloads or the database."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(cfg, output_format="postgres")

        with run_lock(cfg.temp_dir), pytest.raises(SystemExit) as exc_info:
            main(cfg=cfg)

        assert exc_info.value.code == 1
        mock_downloader_cls.assert_not_called()
        mock_db_cls.assert_not_called()

    @pytest.mark.parametrize("locked", [False, True])
    def test_windows_lock_uses_msvcrt(self, cfg: Config, monkeypatch: pytest.MonkeyPatch, locked: bool) -> None:
        """On Windows the lock is a non-blocking msvcrt byte lock; a held lock refuses the run."""
        msvcrt = MagicMock(LK_NBLCK=2, locking=MagicMock())
        if locked:
            mock_member(msvcrt, "locking").side_effect = PermissionError("locked")
        monkeypatch.setattr(sys, "platform", "win32")
        monkeypatch.setitem(sys.modules, "msvcrt", msvcrt)

        if locked:
            with pytest.raises(SystemExit), run_lock(cfg.temp_dir):
                pass
        else:
            with run_lock(cfg.temp_dir):
                pass

        args = mock_member(msvcrt, "locking").call_args.args
        assert args[1:] == (2, 1)

    def test_lock_failure_other_than_contention_is_raised(self, cfg: Config, monkeypatch: pytest.MonkeyPatch) -> None:
        """A filesystem that cannot lock must fail loudly, not report a run that does not exist."""
        fcntl = MagicMock(LOCK_EX=2, LOCK_NB=4, flock=MagicMock())
        mock_member(fcntl, "flock").side_effect = OSError(errno.ENOLCK, "No locks available")
        monkeypatch.setattr(sys, "platform", "linux")
        monkeypatch.setitem(sys.modules, "fcntl", fcntl)

        with pytest.raises(OSError, match="No locks available"), run_lock(cfg.temp_dir):
            pass

    @pytest.mark.parametrize(
        "setting,value",
        [
            ("DATABASE_URL", ""),
            ("DATABASE_URL", "  "),
            ("RETRY_ATTEMPTS", "0"),
            ("RETRY_ATTEMPTS", "-1"),
            ("PARQUET_OUTPUT_DIR", "  "),
        ],
    )
    def test_invalid_destination_exits_before_loading(
        self, setting: str, value: str, tmp_path: Path, caplog: pytest.LogCaptureFixture
    ) -> None:
        env = {
            "TEMP_DIR": str(tmp_path),
            "OUTPUT_FORMAT": "parquet" if setting == "PARQUET_OUTPUT_DIR" else "postgres",
            "DATABASE_URL": "postgresql://test",
            setting: value,
        }
        with (
            patch.dict("os.environ", env, clear=True),
            patch("sys.argv", ["cnpj-pipeline"]),
            patch("main.Downloader", spec_set=True) as downloader,
            patch("database.Database") as database,
            pytest.raises(SystemExit) as error,
        ):
            main()
        assert error.value.code == 1
        assert setting in caplog.text
        database.assert_not_called()
        mock_member(mock_member(downloader, "return_value"), "get_latest_directory").assert_not_called()

    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_invalid_month_exits(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        """Invalid --month should exit with code 1."""
        mock_args.return_value = MagicMock(list=False, month="2099-01", force=False)
        cfg = replace(cfg, output_format="postgres", database_url="postgresql://test")
        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_available_directories").return_value = ["2024-01", "2024-02"]
        mock_downloader_cls.return_value = mock_downloader

        with pytest.raises(SystemExit) as exc_info:
            main(cfg=cfg)

        assert exc_info.value.code == 1

    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_force_clears_processed_files(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        """--force should call clear_processed_files before processing."""
        mock_args.return_value = MagicMock(list=False, month=None, force=True)
        cfg = replace(
            cfg, output_format="postgres", database_url="postgresql://test", batch_size=500000, keep_files=False
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_archives").return_value = downloads([])
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = {"Cnaes.zip"}
        mock_db_cls.return_value = mock_db

        main(cfg=cfg)

        mock_member(mock_db, "clear_processed_files").assert_called_once_with("2024-01")

    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_no_pending_files_returns_early(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        """When all files are processed, should return without downloading."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(cfg, output_format="postgres", database_url="postgresql://test")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = {"Cnaes.zip"}
        mock_db_cls.return_value = mock_db

        main(cfg=cfg)

        mock_member(mock_downloader, "download_archives").assert_not_called()

    @patch("main.process_file")
    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_mark_processed_failure_skips_explicit_csv_unlink(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_db_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """A failed mark_processed skips the explicit unlink; cleanup is mocked here."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="postgres",
            database_url="postgresql://test",
            batch_size=500000,
            keep_files=False,
            process_workers=1,
            loading_strategy="upsert",
        )

        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_archives").return_value = downloads([([csv_file], "Cnaes.zip")])
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = set()
        mock_member(mock_db, "mark_processed").side_effect = Exception("DB write failed")
        mock_db_cls.return_value = mock_db

        mock_process_file.return_value = iter(
            [
                (pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"]),
            ]
        )

        with pytest.raises(SystemExit):
            main(cfg=cfg)

        assert csv_file.exists()

    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_always_disconnects_and_cleans_up(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        """disconnect and cleanup should always be called, even on error."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(cfg, output_format="postgres", database_url="postgresql://test")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").side_effect = Exception("network error")
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_db_cls.return_value = mock_db

        with pytest.raises(SystemExit):
            main(cfg=cfg)

        mock_member(mock_db, "disconnect").assert_called_once()
        mock_member(mock_downloader, "cleanup").assert_called_once()


class TestParquetOutput:
    """Test parquet output format path."""

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_writes_parquet_and_manifest(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Parquet mode should write parquet files and manifest without touching database."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=False,
            process_workers=1,
        )

        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_files").return_value = downloads([(csv_file, "Cnaes.zip")])
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter(
            [(pl.DataFrame({"codigo": ["001"], "descricao": ["Test"]}), "cnaes", ["codigo", "descricao"])]
        )

        main(cfg=cfg)

        parquet_dir = tmp_path / "parquet"
        assert (parquet_dir / "cnaes.parquet").exists()
        assert (parquet_dir / "manifest.json").exists()
        assert not csv_file.exists()

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_does_not_require_database_url(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Parquet mode should work without DATABASE_URL."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            database_url="",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=True,
            process_workers=1,
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_files").return_value = downloads(
            [(tmp_path / "CNAECSV.D51213", "Cnaes.zip")]
        )
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        main(cfg=cfg)

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_estabelecimentos_single_file(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Estabelecimentos should be written to a single file."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=True,
            process_workers=1,
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Estabele.zip"]
        mock_member(mock_downloader, "download_files").return_value = (
            item for item in [(tmp_path / "ESTABELE.D51213", "Estabele.zip")]
        )
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter(
            [
                (
                    pl.DataFrame({"cnpj_basico": ["00000000", "11111111"], "uf": ["SP", "RJ"]}),
                    "estabelecimentos",
                    ["cnpj_basico", "uf"],
                )
            ]
        )

        main(cfg=cfg)

        assert (tmp_path / "parquet" / "estabelecimentos.parquet").exists()

    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_cleans_up_on_error(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, tmp_path: Path, cfg: Config
    ) -> None:
        """Parquet mode should always call downloader.cleanup on error."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(cfg, output_format="parquet", post_file_command="", parquet_output_dir=str(tmp_path / "parquet"))

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").side_effect = Exception("network error")
        mock_downloader_cls.return_value = mock_downloader

        with pytest.raises(SystemExit):
            main(cfg=cfg)

        mock_member(mock_downloader, "cleanup").assert_called_once()

    @patch("main.subprocess", spec_set=True)
    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_post_file_command_runs_per_table(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        mock_subprocess: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """POST_FILE_COMMAND should run once per table after all its files are processed."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="echo",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=True,
            process_workers=1,
        )

        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_files").return_value = downloads([(csv_file, "Cnaes.zip")])
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter(
            [(pl.DataFrame({"codigo": ["001"], "descricao": ["Test"]}), "cnaes", ["codigo", "descricao"])]
        )

        main(cfg=cfg)

        mock_member(mock_subprocess, "run").assert_called_once()
        args: tuple[object, ...] = mock_member(mock_subprocess, "run").call_args.args
        call_args = msgspec.convert(args[0], type=list[str])
        assert call_args[0] == "echo"
        assert "cnaes.parquet" in call_args[-1]


class TestPgWorker:
    """Test pg_worker function."""

    @patch("database.Database")
    @patch("main.process_file")
    def test_downloads_processes_and_marks_file(
        self, mock_process_file: MagicMock, mock_db_cls: MagicMock, tmp_path: Path
    ) -> None:
        """pg_worker should download, process, mark processed, and delete CSV."""
        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").return_value = [csv_file]

        mock_db = MagicMock(spec_set=Database)
        mock_db_cls.return_value = mock_db

        cfg = Config(database_url="postgresql://test")
        cfg = replace(
            cfg, database_url="postgresql://test", loading_strategy="upsert", batch_size=500000, keep_files=False
        )

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        output = cfg.destination()
        assert isinstance(output, PostgresOutput)
        pg_worker("Cnaes.zip", "2024-01", mock_downloader, output)

        mock_member(mock_db, "bulk_upsert").assert_called_once()
        mock_member(mock_db, "mark_processed").assert_called_once_with("2024-01", "Cnaes.zip")
        mock_member(mock_db, "disconnect").assert_called_once()
        assert not csv_file.exists()

    @patch("database.Database")
    @patch("main.process_file")
    def test_uses_bulk_insert_for_replace(
        self, mock_process_file: MagicMock, mock_db_cls: MagicMock, tmp_path: Path
    ) -> None:
        """pg_worker should use bulk_insert when loading_strategy is replace."""
        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").return_value = [csv_file]

        mock_db = MagicMock(spec_set=Database)
        mock_db_cls.return_value = mock_db

        cfg = Config(database_url="postgresql://test")
        cfg = replace(
            cfg, database_url="postgresql://test", loading_strategy="replace", batch_size=500000, keep_files=False
        )

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        output = cfg.destination()
        assert isinstance(output, PostgresOutput)
        pg_worker("Cnaes.zip", "2024-01", mock_downloader, output)

        mock_member(mock_db, "bulk_insert").assert_called_once()
        mock_member(mock_db, "bulk_upsert").assert_not_called()

    @patch("database.Database")
    @patch("main.process_file")
    def test_passes_pre_truncated_to_database(
        self, mock_process_file: MagicMock, mock_db_cls: MagicMock, tmp_path: Path
    ) -> None:
        """pg_worker should pass pre_truncated to Database constructor."""
        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").return_value = [csv_file]

        mock_db = MagicMock(spec_set=Database)
        mock_db_cls.return_value = mock_db

        cfg = Config(database_url="postgresql://test")
        cfg = replace(
            cfg,
            database_url="postgresql://test",
            loading_strategy="replace",
            batch_size=500000,
            keep_files=False,
            retry_attempts=3,
            retry_delay=5,
        )

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        output = cfg.destination()
        assert isinstance(output, PostgresOutput)
        pg_worker("Cnaes.zip", "2024-01", mock_downloader, output, pre_truncated={"cnaes"})

        mock_db_cls.assert_called_once_with("postgresql://test", pre_truncated={"cnaes"}, retry_attempts=3)

    @patch("database.Database")
    def test_disconnects_on_error(self, mock_db_cls: MagicMock) -> None:
        """pg_worker should always call db.disconnect(), even on error."""
        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").side_effect = Exception("download failed")

        mock_db = MagicMock(spec_set=Database)
        mock_db_cls.return_value = mock_db

        cfg = Config(database_url="postgresql://test")
        cfg = replace(cfg, database_url="postgresql://test")

        with pytest.raises(Exception, match="download failed"):
            output = cfg.destination()
            assert isinstance(output, PostgresOutput)
            pg_worker("Cnaes.zip", "2024-01", mock_downloader, output)

        mock_member(mock_db, "disconnect").assert_called_once()


class TestParquetWorker:
    """Test parquet_worker function."""

    @patch("main.process_file")
    def test_downloads_and_writes_batches(self, mock_process_file: MagicMock, tmp_path: Path) -> None:
        """parquet_worker should download, process, and write to parquet."""
        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").return_value = [csv_file]
        mock_parquet = MagicMock(spec_set=ParquetWriter)

        cfg = Config(database_url="postgresql://test")
        cfg = replace(cfg, batch_size=500000, keep_files=False)

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        output = replace(cfg, output_format="parquet").destination()
        assert isinstance(output, ParquetOutput)
        parquet_worker("Cnaes.zip", "2024-01", mock_downloader, mock_parquet, output)

        mock_member(mock_parquet, "write_batch").assert_called_once()
        assert not csv_file.exists()

    @patch("main.process_file")
    def test_keeps_file_when_configured(self, mock_process_file: MagicMock, tmp_path: Path) -> None:
        """parquet_worker should not delete CSV when keep_files is True."""
        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "download_file").return_value = [csv_file]
        mock_parquet = MagicMock(spec_set=ParquetWriter)

        cfg = Config(database_url="postgresql://test")
        cfg = replace(cfg, batch_size=500000, keep_files=True)

        mock_process_file.return_value = iter([(pl.DataFrame({"codigo": ["001"]}), "cnaes", ["codigo"])])

        output = replace(cfg, output_format="parquet").destination()
        assert isinstance(output, ParquetOutput)
        parquet_worker("Cnaes.zip", "2024-01", mock_downloader, mock_parquet, output)

        assert csv_file.exists()


class TestParallelProcessing:
    """Test workers > 1 code paths."""

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_parquet_parallel_produces_output(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """With workers > 1 in parquet mode, files should still be processed correctly."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=False,
            process_workers=2,
        )

        csv_file = tmp_path / "CNAECSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(mock_downloader, "download_file").return_value = [csv_file]
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter(
            [(pl.DataFrame({"codigo": ["001"], "descricao": ["Test"]}), "cnaes", ["codigo", "descricao"])]
        )

        main(cfg=cfg)

        assert (tmp_path / "parquet" / "cnaes.parquet").exists()
        mock_member(mock_downloader, "download_file").assert_called()

    @patch("main.pg_worker")
    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_postgres_parallel_submits_workers(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_db_cls: MagicMock,
        mock_pg_worker: MagicMock,
        cfg: Config,
    ) -> None:
        """With workers > 1 in postgres mode, pg_worker should be submitted to executor."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="postgres",
            database_url="postgresql://test",
            batch_size=500000,
            keep_files=False,
            process_workers=2,
            loading_strategy="upsert",
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip", "Motivos.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = set()
        mock_db_cls.return_value = mock_db

        mock_pg_worker.return_value = None

        main(cfg=cfg)

        assert mock_pg_worker.call_count == 2

    @patch("main.pg_worker")
    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_parallel_worker_failure_aborts_pipeline(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_db_cls: MagicMock,
        mock_pg_worker: MagicMock,
        cfg: Config,
    ) -> None:
        """A failing worker aborts the pipeline after the current group finishes."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="postgres",
            database_url="postgresql://test",
            batch_size=500000,
            keep_files=False,
            process_workers=2,
            loading_strategy="upsert",
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip", "Motivos.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = set()
        mock_db_cls.return_value = mock_db

        mock_pg_worker.side_effect = [Exception("worker crashed"), None]

        with pytest.raises(SystemExit):
            main(cfg=cfg)


class TestPreTruncation:
    """Test when parallel workers can truncate tables."""

    @patch("main.pg_worker")
    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_replace_strategy_defers_truncation(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_db_cls: MagicMock,
        mock_pg_worker: MagicMock,
        cfg: Config,
    ) -> None:
        """Parallel replace coordinates truncation at the first valid batch."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="postgres",
            database_url="postgresql://test",
            batch_size=500000,
            keep_files=False,
            process_workers=2,
            loading_strategy="replace",
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Empresas0.zip", "Empresas1.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = set()
        mock_db_cls.return_value = mock_db
        mock_pg_worker.return_value = None

        main(cfg=cfg)

        mock_member(mock_db, "truncate_tables").assert_not_called()
        assert mock_pg_worker.call_count == 2
        for call in mock_pg_worker.call_args_list:
            assert call.kwargs["replace_from"] is mock_db

    @patch("main.pg_worker")
    @patch("database.Database")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_upsert_strategy_does_not_truncate(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_db_cls: MagicMock,
        mock_pg_worker: MagicMock,
        cfg: Config,
    ) -> None:
        """With workers > 1 and upsert strategy, tables should NOT be truncated."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="postgres",
            database_url="postgresql://test",
            batch_size=500000,
            keep_files=False,
            process_workers=2,
            loading_strategy="upsert",
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_db = MagicMock(spec_set=Database)
        mock_member(mock_db, "get_processed_files").return_value = set()
        mock_db_cls.return_value = mock_db
        mock_pg_worker.return_value = None

        main(cfg=cfg)

        mock_member(mock_db, "truncate_tables").assert_not_called()


def create_existing_export(output: Path) -> None:
    writer = ParquetWriter(output, source_month="2024-01")
    writer.set_sources("cnaes", {"Cnaes.zip": ""})
    writer.write_batch(pl.DataFrame({"codigo": ["0111301"], "descricao": ["Arroz"]}), "cnaes")
    writer.close()


class TestParquetResume:
    """Test parquet resume/skip logic for already-exported tables."""

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_skips_already_exported_table(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Tables with existing parquet files should be skipped entirely."""
        parquet_dir = tmp_path / "parquet"
        parquet_dir.mkdir()
        create_existing_export(parquet_dir)

        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(parquet_dir),
            batch_size=500000,
            keep_files=False,
            process_workers=1,
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_downloader_cls.return_value = mock_downloader

        main(cfg=cfg)

        mock_member(mock_downloader, "download_files").assert_not_called()
        mock_process_file.assert_not_called()

    @patch("main.process_file")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_processes_only_missing_tables(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_process_file: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Only tables without existing parquet files should be processed."""
        parquet_dir = tmp_path / "parquet"
        parquet_dir.mkdir()
        create_existing_export(parquet_dir)

        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(parquet_dir),
            batch_size=500000,
            keep_files=True,
            process_workers=1,
        )

        csv_file = tmp_path / "MOTICSV.D51213"
        csv_file.write_text("data")

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip", "Motivos.zip"]
        mock_member(mock_downloader, "download_files").return_value = downloads([(csv_file, "Motivos.zip")])
        mock_downloader_cls.return_value = mock_downloader

        mock_process_file.return_value = iter(
            [(pl.DataFrame({"codigo": ["001"], "descricao": ["Test"]}), "motivos", ["codigo", "descricao"])]
        )

        main(cfg=cfg)

        mock_process_file.assert_called_once()
        assert (parquet_dir / "motivos.parquet").exists()

    @patch("main.parquet_worker")
    @patch("main.Downloader")
    @patch("main.parse_args")
    def test_parallel_parquet_worker_failure_aborts(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        mock_parquet_worker: MagicMock,
        tmp_path: Path,
        cfg: Config,
    ) -> None:
        """Parallel parquet worker failure should abort the pipeline."""
        mock_args.return_value = MagicMock(list=False, month=None, force=False)
        cfg = replace(
            cfg,
            output_format="parquet",
            post_file_command="",
            parquet_output_dir=str(tmp_path / "parquet"),
            batch_size=500000,
            keep_files=False,
            process_workers=2,
        )

        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(mock_downloader, "get_directory_files").return_value = ["Cnaes.zip", "Motivos.zip"]
        mock_downloader_cls.return_value = mock_downloader

        mock_parquet_worker.side_effect = [Exception("worker crashed"), None]

        with pytest.raises(SystemExit):
            main(cfg=cfg)


@pytest.mark.parametrize("workers", [1, 2])
def test_parquet_write_failure_stops_export(workers: int, cfg: Config, tmp_path: Path) -> None:
    cfg = replace(cfg, output_format="parquet", process_workers=workers, post_file_command="publish")
    source = tmp_path / "CNAECSV.csv"
    source.write_text("0111301;Cultivo de arroz\n", encoding="ISO-8859-1")

    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as downloader_cls,
        patch("parquet_writer.ParquetWriter", spec_set=True) as writer_cls,
        patch("main.subprocess.run") as publish,
    ):
        downloader = mock_member(downloader_cls, "return_value")
        mock_member(downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(downloader, "get_directory_files").return_value = ["Cnaes.zip", "Empresas0.zip"]
        mock_member(downloader, "download_file").return_value = [source]
        mock_member(downloader, "download_files").return_value = downloads([(source, "Cnaes.zip")])
        writer = mock_member(writer_cls, "return_value")
        mock_member(writer, "write_batch").side_effect = OSError("disk full")

        with pytest.raises(SystemExit) as error:
            main(cfg=cfg)

        assert error.value.code == 1
        mock_member(writer, "write_batch").assert_called_once()
        mock_member(writer, "flush_table").assert_not_called()
        mock_member(writer, "write_manifest").assert_not_called()
        publish.assert_not_called()
        mock_member(downloader, "cleanup").assert_called_once()
        assert source.exists()
        if workers == 1:
            mock_member(downloader, "download_files").assert_called_once_with("2024-01", ["Cnaes.zip"])
        else:
            mock_member(downloader, "download_file").assert_called_once_with("2024-01", "Cnaes.zip")


@pytest.mark.parametrize("workers", [1, 2])
def test_empty_parquet_input_does_not_publish_a_file(workers: int, cfg: Config, tmp_path: Path) -> None:
    """An empty source must not be published as a complete export."""
    cfg = replace(cfg, output_format="parquet", process_workers=workers, post_file_command="publish")
    source = tmp_path / "CNAECSV.csv"
    source.write_text("", encoding="ISO-8859-1")

    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as downloader_cls,
        patch("main.subprocess.run") as publish,
    ):
        downloader = mock_member(downloader_cls, "return_value")
        mock_member(downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(downloader, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(downloader, "download_file").return_value = [source]
        mock_member(downloader, "download_files").return_value = downloads([(source, "Cnaes.zip")])

        with pytest.raises(SystemExit) as error:
            main(cfg=cfg)
        assert error.value.code == 1

        publish.assert_not_called()
        mock_member(downloader, "cleanup").assert_called_once()
        assert not (Path(cfg.parquet_output_dir) / "cnaes.parquet").exists()
        assert not (Path(cfg.parquet_output_dir) / "manifest.json").exists()
        assert source.exists()


@pytest.mark.parametrize("keep_files", [False, True])
def test_postgres_marks_success_before_optional_cleanup(keep_files: bool, cfg: Config, tmp_path: Path) -> None:
    cfg = replace(cfg, keep_files=keep_files)
    source = tmp_path / "CNAECSV.csv"
    source.write_text("0111301;Cultivo de arroz\n", encoding="ISO-8859-1")
    downloader = MagicMock(spec_set=Downloader)
    mock_member(downloader, "download_file").return_value = [source]

    with patch("database.Database", spec_set=True) as db_cls:
        db = mock_member(db_cls, "return_value")

        def mark_processed(directory: str, filename: str) -> None:
            assert source.exists()
            assert (directory, filename) == ("2024-01", "Cnaes.zip")
            mock_member(db, "bulk_upsert").assert_called_once()

        mock_member(db, "mark_processed").side_effect = mark_processed
        output = cfg.destination()
        assert isinstance(output, PostgresOutput)
        pg_worker("Cnaes.zip", "2024-01", downloader, output)

        mock_member(db, "mark_processed").assert_called_once()
        mock_member(db, "disconnect").assert_called_once()
        assert source.exists() is keep_files


@pytest.mark.parametrize("workers", [1, 2])
def test_parquet_retry_after_later_shard_failure(workers: int, cfg: Config, tmp_path: Path) -> None:
    cfg = replace(cfg, output_format="parquet", process_workers=workers)
    source = tmp_path / "CNAECSV.csv"

    def extracted(*args: str) -> Iterator[Path]:
        source.write_text("0111301;Arroz\n")
        yield source
        raise OSError("later shard failed")

    def sequential(directory: str, files: list[str]) -> Iterator[tuple[Path, str]]:
        for path in extracted():
            yield path, files[0]

    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as cls,
    ):
        dl = mock_member(cls, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2024-01"
        mock_member(dl, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(dl, "download_file").side_effect = extracted
        mock_member(dl, "download_files").side_effect = sequential
        with pytest.raises(SystemExit):
            main(cfg)
        output = Path(cfg.parquet_output_dir)
        assert not (output / "cnaes.parquet").exists()
        assert not (output / "manifest.json").exists()
        assert (output / "cnaes.parquet.partial").exists()

        source.write_text("0111301;Arroz\n0111302;Milho\n")
        mock_member(dl, "download_file").side_effect = None
        mock_member(dl, "download_file").return_value = [source]
        mock_member(dl, "download_files").side_effect = None
        mock_member(dl, "download_files").return_value = downloads([(source, "Cnaes.zip")])
        main(cfg)
        assert pl.read_parquet(output / "cnaes.parquet").height == 2
        assert not (output / "cnaes.parquet.partial").exists()
        manifest = msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest)
        assert manifest["tables"]["cnaes"]["rows"] == 2


def test_resumed_manifest_includes_existing_and_new_tables(cfg: Config, tmp_path: Path) -> None:
    cfg = replace(cfg, output_format="parquet")
    output = Path(cfg.parquet_output_dir)
    output.mkdir()
    create_existing_export(output)
    source = tmp_path / "MOTICSV.csv"
    source.write_text("01;Extincao\n")
    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as cls,
    ):
        dl = mock_member(cls, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2024-01"
        mock_member(dl, "get_directory_files").return_value = ["Cnaes.zip", "Motivos.zip"]
        mock_member(dl, "download_files").return_value = downloads([(source, "Motivos.zip")])
        main(cfg)
        first = msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest)
        assert set(first["tables"]) == {"cnaes", "motivos"}
        assert first["totals"]["rows"] == 2
        assert first["totals"]["sizeBytes"] == sum(p.stat().st_size for p in output.glob("*.parquet"))
        mock_member(dl, "download_files").reset_mock()
        main(cfg)
        second = msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest)
        assert second["tables"] == first["tables"]
        assert second["totals"] == first["totals"]
        mock_member(dl, "download_files").assert_not_called()


def test_parquet_resume_rejects_unreadable_file(cfg: Config) -> None:
    cfg = replace(cfg, output_format="parquet")
    output = Path(cfg.parquet_output_dir)
    output.mkdir()
    (output / "cnaes.parquet").write_bytes(b"truncated")
    (output / "manifest.json").write_text("previous manifest")
    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as cls,
    ):
        dl = mock_member(cls, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2024-01"
        mock_member(dl, "get_directory_files").return_value = ["Cnaes.zip"]
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        assert (output / "manifest.json").read_text() == "previous manifest"
        mock_member(dl, "download_files").assert_not_called()
        mock_member(dl, "cleanup").assert_called_once()


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("empty_archive", [False, True])
def test_empty_postgres_source_is_not_marked(workers: int, empty_archive: bool, cfg: Config, tmp_path: Path) -> None:
    cfg = replace(cfg, process_workers=workers)
    source = tmp_path / "CNAECSV.csv"
    source.write_text("")
    paths = [] if empty_archive else [source]
    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as dl_cls,
        patch("database.Database", spec_set=True) as db_cls,
    ):
        dl = mock_member(dl_cls, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2024-01"
        mock_member(dl, "get_directory_files").return_value = ["Cnaes.zip"]
        mock_member(dl, "download_file").return_value = paths
        mock_member(dl, "download_archives").return_value = downloads([(paths, "Cnaes.zip")])
        db = mock_member(db_cls, "return_value")
        mock_member(db, "get_processed_files").return_value = []
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        mock_member(db, "mark_processed").assert_not_called()
        mock_member(db, "bulk_upsert").assert_not_called()
        assert source.exists()
        mock_member(dl, "cleanup").assert_called_once()


@pytest.mark.parametrize("mismatch", ["month", "typed", "schema", "legacy"])
def test_parquet_resume_rejects_incompatible_output_before_processing(
    mismatch: str, cfg: Config, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = replace(cfg, output_format="parquet")
    output = Path(cfg.parquet_output_dir)
    output.mkdir()
    existing = output / "empresas.parquet"
    data = pl.DataFrame({"cnpj_basico": ["12345678"]})
    if mismatch == "legacy":
        data.write_parquet(existing)
    else:
        writer = ParquetWriter(
            output, source_month="2023-12" if mismatch == "month" else "2024-01", typed=mismatch == "typed"
        )
        if mismatch == "schema":
            writer.provenance["cnpj.schemaVersion"] = "old"
        writer.write_batch(data, "empresas")
        writer.close()
    previous_file = existing.read_bytes()
    manifest = output / "manifest.json"
    manifest.write_text("previous manifest")
    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as cls,
    ):
        dl = mock_member(cls, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2024-01"
        mock_member(dl, "get_directory_files").return_value = ["Cnaes.zip", "Empresas0.zip"]
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        mock_member(dl, "download_file").assert_not_called()
        mock_member(dl, "download_files").assert_not_called()
    assert "Cannot resume empresas.parquet" in caplog.text
    assert "fresh output directory" in caplog.text
    assert existing.read_bytes() == previous_file
    assert manifest.read_text() == "previous manifest"
    assert not (output / "cnaes.parquet").exists()


@pytest.mark.parametrize("output_format", ["postgres", "parquet"])
def test_reports_unsupported_source_archives(cfg: Config, caplog: pytest.LogCaptureFixture, output_format: str) -> None:
    cfg = replace(cfg, output_format=output_format)
    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("main.Downloader", spec_set=True) as downloader_cls,
        patch("database.Database"),
        patch("main.run_postgres"),
        patch("main.run_parquet"),
    ):
        downloader = mock_member(downloader_cls, "return_value")
        mock_member(downloader, "get_latest_directory").return_value = "2024-01"
        mock_member(downloader, "get_directory_files").return_value = ["Cnaes.zip", "Regimes.zip"]
        main(cfg)
    assert "Skipping unsupported source files: Regimes.zip" in caplog.text


def test_failed_load_waits_for_in_flight_downloads_before_releasing_the_lock(cfg: Config) -> None:
    """A load failure must not release TEMP_DIR while another download is still writing to it."""
    cfg = replace(cfg, output_format="postgres", download_workers=2)
    finished: list[str] = []

    def stream(self: Downloader, url: str, filename: str, zip_path: Path, part_path: Path) -> None:
        if filename == "Empresas1.zip":
            time.sleep(0.5)
            finished.append(filename)
        with zipfile.ZipFile(zip_path, "w") as z:
            z.writestr("EMPRECSV", "1;x\n")

    with (
        patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False)),
        patch("database.Database"),
        patch.object(Downloader, "_download_zip_once", stream),
        patch.object(Downloader, "get_latest_directory", return_value="2024-01"),
        patch.object(Downloader, "get_directory_files", return_value=["Empresas0.zip", "Empresas1.zip"]),
        patch("main.load_postgres_archive", side_effect=RuntimeError("load failed")),
        pytest.raises(SystemExit),
    ):
        main(cfg)

    assert finished == ["Empresas1.zip"], "main returned while a download was still running"


class TestEcfMode:
    """Test standalone --ecf CLI mode for PostgreSQL and Parquet outputs."""

    @patch("sys.argv", ["main.py", "--ecf", "--force"])
    def test_parse_args_accepts_ecf_flag(self) -> None:
        args = parse_args()
        assert args.ecf is True
        assert args.force is True
        assert args.month is None
        assert args.list is False

    @patch("database.Database", spec_set=True)
    @patch("main.Downloader", spec_set=True)
    @patch("main.parse_args")
    def test_ecf_and_month_combination_exits(
        self, mock_args: MagicMock, mock_downloader_cls: MagicMock, mock_db_cls: MagicMock, cfg: Config
    ) -> None:
        mock_args.return_value = MagicMock(list=False, month="2024-11", force=False, ecf=True)

        with pytest.raises(SystemExit) as exc_info:
            main(cfg=cfg)

        assert exc_info.value.code == 1
        mock_downloader_cls.assert_not_called()
        mock_db_cls.assert_not_called()

    @patch("main.Downloader", spec_set=True)
    @patch("main.parse_args")
    def test_ecf_list_mode_prints_only_ecf_zips_without_touching_database(
        self,
        mock_args: MagicMock,
        mock_downloader_cls: MagicMock,
        cfg: Config,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        mock_args.return_value = MagicMock(list=True, month=None, force=False, ecf=True)
        mock_downloader = MagicMock(spec_set=Downloader)
        mock_member(mock_downloader, "get_directory_files").return_value = [
            "entidades-lucro-real.zip",
            "entidades-imunes-e-isentas.zip",
            "outro-arquivo.zip",
        ]
        mock_downloader_cls.return_value = mock_downloader

        with patch("database.Database", spec_set=True) as mock_db_cls:
            main(cfg=cfg)
            mock_db_cls.assert_not_called()

        mock_downloader_cls.assert_called_once_with(cfg, share_token=cfg.ecf_share_token)
        mock_member(mock_downloader, "get_directory_files").assert_called_once_with("")
        output = capsys.readouterr().out
        assert "Available ECF files:" in output
        assert "entidades-imunes-e-isentas.zip" in output
        assert "entidades-lucro-real.zip" in output
        assert "outro-arquivo.zip" not in output

    @pytest.mark.parametrize("workers", [1, 2])
    @pytest.mark.parametrize("strategy", ["upsert", "replace"])
    def test_ecf_postgres_uses_root_download_and_isolated_tracking_directory(
        self,
        workers: int,
        strategy: str,
        cfg: Config,
        tmp_path: Path,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        cfg = replace(
            cfg, output_format="postgres", loading_strategy=strategy, process_workers=workers, keep_files=False
        )

        csv_path = tmp_path / "Lucro Real.csv"
        csv_path.write_text(
            "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
            "2024,00.000.049/0001-44,0,LUCRO REAL,1\n",
            encoding="utf-8",
        )

        with (
            patch("main.ECF_ZIP_PREFIXES", ("ENTIDADES-LUCRO-REAL",)),
            patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=True, ecf=True)),
            patch("main.Downloader", spec_set=True) as mock_downloader_cls,
            patch("database.Database", spec_set=True) as mock_db_cls,
        ):
            mock_downloader = mock_member(mock_downloader_cls, "return_value")
            remote_files = [
                RemoteFile(name="entidades-lucro-real.zip", etag='"etag-lr-1"'),
                RemoteFile(name="renuncia-irpj-csll.zip", etag='"etag-other"'),
            ]
            mock_member(mock_downloader, "get_directory_file_metadata").return_value = remote_files
            mock_member(mock_downloader, "download_file").return_value = [csv_path]
            mock_member(mock_downloader, "download_archives").return_value = downloads(
                [([csv_path], "entidades-lucro-real.zip")]
            )

            mock_db = mock_member(mock_db_cls, "return_value")
            mock_member(mock_db, "get_processed_files").return_value = set()

            main(cfg=cfg)

        expected_tracking = ecf_tracking_directory([remote_files[0]])
        assert expected_tracking.startswith("regimes-tributarios@")
        mock_downloader_cls.assert_called_once_with(cfg, share_token=cfg.ecf_share_token, force_download=True)
        mock_member(mock_downloader, "get_directory_file_metadata").assert_called_once_with("")
        mock_member(mock_downloader, "get_latest_directory").assert_not_called()
        mock_member(mock_db, "ensure_schema").assert_called_once_with(include_ecf=True)
        mock_member(mock_db, "clear_processed_files").assert_not_called()
        mock_member(mock_db, "ecf_snapshot").assert_called_once_with(
            "regimes-tributarios",
            expected_tracking,
            ["entidades-lucro-real.zip"],
            replace=strategy == "replace",
            report=False,
        )
        assert "Skipping unsupported source files: renuncia-irpj-csll.zip" in caplog.text
        mock_member(mock_downloader, "download_archives").assert_called_once_with("", ["entidades-lucro-real.zip"])
        mock_member(mock_db, "stage_ecf_batch").assert_called_once()
        staged: tuple[object, ...] = mock_member(mock_db, "stage_ecf_batch").call_args.args
        assert isinstance(staged[0], pl.DataFrame)
        assert staged[0]["cnpj_basico"].to_list() == ["00000049"]

    def test_ecf_exits_when_no_ecf_archives_are_found(self, cfg: Config) -> None:
        cfg = replace(cfg, output_format="parquet")
        with (
            patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)),
            patch("main.Downloader", spec_set=True) as mock_downloader_cls,
        ):
            mock_downloader = mock_member(mock_downloader_cls, "return_value")
            mock_member(mock_downloader, "get_directory_file_metadata").return_value = [
                RemoteFile(name="unrelated.zip")
            ]

            with pytest.raises(SystemExit) as exc_info:
                main(cfg=cfg)

        assert exc_info.value.code == 1
        mock_member(mock_downloader, "cleanup").assert_called_once()

    def test_ecf_parquet_writes_isolated_manifest_and_preserves_monthly_manifest(
        self, cfg: Config, tmp_path: Path
    ) -> None:
        cfg = replace(cfg, output_format="parquet", parquet_typed_output=True, process_workers=1, keep_files=False)

        output = Path(cfg.parquet_output_dir)
        monthly = ParquetWriter(output, source_month="2024-11", typed=True)
        monthly.write_batch(pl.DataFrame({"codigo": ["0111301"], "descricao": ["Cultivo"]}), "cnaes")
        monthly.close()
        monthly_manifest = monthly.write_manifest(source_month="2024-11")

        csv_2019 = tmp_path / "Lucro Presumido 2019.csv"
        csv_2020 = tmp_path / "Lucro Presumido 2020.csv"
        header = "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
        csv_2019.write_text(header + "2019,00.000.049/0001-44,0,LUCRO PRESUMIDO,1\n", encoding="utf-8")
        csv_2020.write_text(header + "2020,00.000.049/0001-44,3477793000122,LUCRO PRESUMIDO,2\n", encoding="utf-8")

        with (
            patch("main.ECF_ZIP_PREFIXES", ("ENTIDADES-LUCRO-PRESUMIDO",)),
            patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)),
            patch("main.Downloader", spec_set=True) as mock_downloader_cls,
        ):
            mock_downloader = mock_member(mock_downloader_cls, "return_value")
            remote = [RemoteFile(name="entidades-lucro-presumido.zip", etag='"etag-lp-1"')]
            mock_member(mock_downloader, "get_directory_file_metadata").return_value = remote
            mock_member(mock_downloader, "download_files").return_value = downloads(
                [
                    (csv_2019, "entidades-lucro-presumido.zip"),
                    (csv_2020, "entidades-lucro-presumido.zip"),
                ]
            )

            main(cfg=cfg)

        parquet_file = output / "regimes_tributarios.parquet"
        assert parquet_file.exists()
        df = pl.read_parquet(parquet_file)
        assert df.height == 2
        assert df["ano"].to_list() == [2019, 2020]
        assert df["cnpj_basico"].to_list() == ["00000049", "00000049"]
        assert df["cnpj_da_scp"].to_list() == ["0", "03477793000122"]

        assert msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest) == monthly_manifest
        ecf_manifest = msgspec.json.decode((output / ECF_MANIFEST_FILENAME).read_bytes(), type=Manifest)
        assert ecf_manifest["sourceMonth"] == ecf_tracking_directory(remote)
        assert ecf_manifest["tables"]["regimes_tributarios"]["rows"] == 2
        assert not csv_2019.exists()
        assert not csv_2020.exists()

    def test_ecf_parquet_refreshes_on_updated_etag_and_force(
        self, cfg: Config, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """End-to-end local WebDAV ECF Parquet run: resume on same ETag, refresh on new ETag or --force."""
        from http.server import BaseHTTPRequestHandler, HTTPServer
        from io import BytesIO
        from threading import Thread

        pipe_header = (
            "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|"
            "cod_tipo_entidade|tipo_entidade|sit_especial|cnae|cod_nat|f0000_ano\n"
        )
        server_etag = '"imunes-v1"'
        server_rows = (
            "20.314.256/0001-80|IGREJA V1|0|01/01/2020|31/12/2020|IMUNE DE IRPJ|"
            "4|ASSOCIACAO CIVIL|NORMAL|9491000|3220|2020\n"
        )
        server_downloads: list[str] = []

        class EcfHandler(BaseHTTPRequestHandler):
            def do_PROPFIND(self) -> None:
                body = (
                    '<?xml version="1.0"?><d:multistatus xmlns:d="DAV:">'
                    "<d:response><d:href>/entidades-imunes-e-isentas.zip</d:href>"
                    f"<d:propstat><d:prop><d:getetag>{server_etag}</d:getetag></d:prop></d:propstat>"
                    "</d:response></d:multistatus>"
                ).encode()
                self.send_response(207)
                self.send_header("Content-Type", "application/xml")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self) -> None:
                server_downloads.append(self.path)
                buf = BytesIO()
                with zipfile.ZipFile(buf, "w") as zf:
                    zf.writestr("imunes-e-isentas-2019-2020.csv", (pipe_header + server_rows).encode("utf-8"))
                payload = buf.getvalue()
                self.send_response(200)
                self.send_header("Content-Type", "application/zip")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, format: str, *args: object) -> None:
                pass

        monkeypatch.setattr("main.ECF_ZIP_PREFIXES", ("ENTIDADES-IMUNES-E-ISENTAS",))
        monkeypatch.setenv("NO_PROXY", "127.0.0.1")
        monkeypatch.setenv("no_proxy", "127.0.0.1")

        with HTTPServer(("127.0.0.1", 0), EcfHandler) as server:
            thread = Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                cfg = replace(
                    cfg,
                    base_url=f"http://127.0.0.1:{server.server_port}",
                    output_format="parquet",
                    parquet_typed_output=True,
                    keep_files=True,
                    process_workers=1,
                )

                with patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)):
                    main(cfg=cfg)
                output = Path(cfg.parquet_output_dir)
                assert server_downloads == ["/entidades-imunes-e-isentas.zip"]
                df1 = pl.read_parquet(output / "regimes_tributarios.parquet")
                assert df1["quantidade_de_escrituracoes"].to_list() == [1]

                server_downloads.clear()
                with patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)):
                    main(cfg=cfg)
                assert server_downloads == []

                server_etag = '"imunes-v2"'
                server_rows = (
                    "20.314.256/0001-80|IGREJA V2|0|01/01/2020|30/06/2020|IMUNE DE IRPJ|"
                    "4|ASSOCIACAO CIVIL|CISAO PARCIAL|9491000|3220|2020\n"
                    "20.314.256/0001-80|IGREJA V2|0|01/07/2020|31/12/2020|IMUNE DE IRPJ|"
                    "4|ASSOCIACAO CIVIL|NORMAL|9491000|3220|2020\n"
                )
                with patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)):
                    main(cfg=cfg)
                assert server_downloads == ["/entidades-imunes-e-isentas.zip"]
                df2 = pl.read_parquet(output / "regimes_tributarios.parquet")
                assert df2["quantidade_de_escrituracoes"].to_list() == [2]

                server_downloads.clear()
                with patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=True, ecf=True)):
                    main(cfg=cfg)
                assert server_downloads == ["/entidades-imunes-e-isentas.zip"]
            finally:
                server.shutdown()
                thread.join(timeout=5)

    def test_ecf_postgres_recognizes_updated_etag_with_new_tracking_directory(
        self, cfg: Config, tmp_path: Path
    ) -> None:
        cfg = replace(cfg, output_format="postgres", process_workers=1)
        csv_path = tmp_path / "Lucro Real.csv"
        csv_path.write_text(
            "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
            "2024,00.000.049/0001-44,0,LUCRO REAL,1\n",
            encoding="utf-8",
        )

        v1 = [RemoteFile(name="entidades-lucro-real.zip", etag='"v1"')]
        v2 = [RemoteFile(name="entidades-lucro-real.zip", etag='"v2"')]
        dir_v1 = ecf_tracking_directory(v1)
        dir_v2 = ecf_tracking_directory(v2)
        assert dir_v1 != dir_v2
        assert ecf_tracking_directory([RemoteFile(name="entidades-lucro-real.zip")]) != ecf_tracking_directory(
            [RemoteFile(name="entidades-lucro-presumido.zip")]
        )

        processed_by_dir: dict[str, set[str]] = {dir_v1: {"entidades-lucro-real.zip"}}

        def get_processed(directory: str) -> set[str]:
            return processed_by_dir.get(directory, set())

        with (
            patch("main.ECF_ZIP_PREFIXES", ("ENTIDADES-LUCRO-REAL",)),
            patch("main.parse_args", return_value=MagicMock(list=False, month=None, force=False, ecf=True)),
            patch("main.Downloader", spec_set=True) as mock_downloader_cls,
            patch("database.Database", spec_set=True) as mock_db_cls,
        ):
            mock_downloader = mock_member(mock_downloader_cls, "return_value")
            mock_member(mock_downloader, "get_directory_file_metadata").return_value = v2
            mock_member(mock_downloader, "download_archives").return_value = downloads(
                [([csv_path], "entidades-lucro-real.zip")]
            )
            mock_db = mock_member(mock_db_cls, "return_value")
            mock_member(mock_db, "get_processed_files").side_effect = get_processed

            main(cfg=cfg)

        mock_member(mock_db, "ecf_snapshot").assert_called_once_with(
            "regimes-tributarios", dir_v2, ["entidades-lucro-real.zip"], replace=False, report=False
        )


@pytest.mark.parametrize("output_format", ["postgres", "parquet"])
def test_monthly_run_excludes_ecf_before_replace_and_export(cfg: Config, output_format: str) -> None:
    cfg = replace(cfg, output_format=output_format, loading_strategy="replace", process_workers=2)
    with (
        patch("sys.argv", ["cnpj-pipeline"]),
        patch("main.Downloader", spec_set=True) as downloader,
        patch("database.Database", spec_set=True) as database,
        patch("main.run_postgres") as postgres,
        patch("main.run_parquet") as parquet,
    ):
        dl = mock_member(downloader, "return_value")
        mock_member(dl, "get_latest_directory").return_value = "2026-12"
        mock_member(dl, "get_directory_files").return_value = ["Empresas0.zip", "entidades-lucro-real.zip"]
        mock_member(mock_member(database, "return_value"), "get_processed_files").return_value = set()
        main(cfg)
        runner = postgres if output_format == "postgres" else parquet
        assert runner.call_args.args[0] == ["Empresas0.zip"]


def test_ecf_tracking_includes_files_without_version_metadata() -> None:
    first = RemoteFile("entidades-lucro-presumido.zip", etag="a")
    second = RemoteFile("entidades-lucro-real.zip")
    assert ecf_tracking_directory([first, second]) != ecf_tracking_directory([first])
    assert ecf_tracking_directory([first, second]) == ecf_tracking_directory([second, first])


@pytest.mark.parametrize("output_format", ["postgres", "parquet"])
def test_incomplete_ecf_listing_stops_before_force_or_replace(cfg: Config, output_format: str) -> None:
    cfg = replace(cfg, output_format=output_format, loading_strategy="replace")
    with (
        patch("sys.argv", ["cnpj-pipeline", "--ecf", "--force"]),
        patch("main.Downloader", spec_set=True) as downloader,
        patch("database.Database", spec_set=True) as database,
        patch("main.run_postgres") as postgres,
        patch("main.run_parquet") as parquet,
    ):
        mock_member(mock_member(downloader, "return_value"), "get_directory_file_metadata").return_value = [
            RemoteFile("entidades-lucro-presumido.zip"),
            RemoteFile("entidades-lucro-arbitrado.zip"),
            RemoteFile("entidades-lucro-real.zip"),
        ]
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        mock_member(mock_member(database, "return_value"), "clear_processed_files").assert_not_called()
        postgres.assert_not_called()
        parquet.assert_not_called()


@pytest.mark.parametrize("typed", [False, True])
def test_truncated_ecf_row_preserves_previous_export(cfg: Config, tmp_path: Path, typed: bool) -> None:
    cfg = replace(cfg, output_format="parquet", parquet_typed_output=typed)
    archive = "entidades-lucro-real.zip"
    csv = tmp_path / "Lucro Real.csv"
    header = "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
    row = "2024,00000001000100,0,LUCRO REAL"
    with (
        patch("sys.argv", ["cnpj-pipeline", "--ecf"]),
        patch("main.ECF_ZIP_PREFIXES", ("ENTIDADES-LUCRO-REAL",)),
        patch("main.Downloader", spec_set=True) as downloader,
    ):
        source = mock_member(downloader, "return_value")
        mock_member(source, "get_directory_file_metadata").return_value = [RemoteFile(archive, etag="v1")]
        mock_member(source, "download_files").return_value = downloads([(csv, archive)])
        csv.write_text(header + row + ",1\n")
        main(cfg)
        table = Path(cfg.parquet_output_dir) / "regimes_tributarios.parquet"
        manifest = table.with_name(ECF_MANIFEST_FILENAME)
        previous = table.read_bytes(), manifest.read_bytes()

        mock_member(source, "get_directory_file_metadata").return_value = [RemoteFile(archive, etag="v2")]
        mock_member(source, "download_files").return_value = downloads([(csv, archive)])
        csv.write_text(header + row + "\n")
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        assert (table.read_bytes(), manifest.read_bytes()) == previous


def test_missing_output_writer_fails_before_processing(cfg: Config, caplog: pytest.LogCaptureFixture) -> None:
    cfg = replace(cfg, output_format="parquet")
    with (
        patch("sys.argv", ["cnpj-pipeline"]),
        patch.object(Downloader, "get_latest_directory", return_value="2026-12"),
        patch.object(Downloader, "get_directory_files", return_value=["Empresas0.zip"]),
        patch("parquet_writer.ParquetWriter", return_value=None),
        patch("main.run_postgres") as postgres,
        pytest.raises(SystemExit) as error,
    ):
        main(cfg)
    assert error.value.code == 1
    assert "No output selected" in caplog.text
    postgres.assert_not_called()


def test_worker_cannot_complete_a_zip_without_members(cfg: Config) -> None:
    source = MagicMock(spec_set=Downloader)
    mock_member(source, "download_file").return_value = []
    output = cfg.destination()
    assert isinstance(output, PostgresOutput)
    with patch("database.Database", spec_set=True) as database:
        with pytest.raises(ValueError, match="No recognized source files"):
            pg_worker("Cnaes.zip", "2024-01", source, output)
        mock_member(mock_member(database, "return_value"), "mark_processed").assert_not_called()


@pytest.mark.parametrize("workers", [1, 2])
@pytest.mark.parametrize("cached_zip", [False, True])
def test_parquet_reports_empty_archive_without_publishing(
    workers: int, cached_zip: bool, cfg: Config, caplog: pytest.LogCaptureFixture
) -> None:
    cfg = replace(cfg, output_format="parquet", process_workers=workers, keep_files=True)
    archive = Path(cfg.temp_dir) / "2024-01.Cnaes.zip"
    if cached_zip:
        with zipfile.ZipFile(archive, "w") as source:
            source.writestr("notes.txt", "No CSV here")
    with (
        patch("sys.argv", ["cnpj-pipeline"]),
        patch.object(Downloader, "get_latest_directory", return_value="2024-01"),
        patch.object(Downloader, "get_directory_files", return_value=["Cnaes.zip"]),
        pytest.raises(SystemExit) as error,
    ):
        if cached_zip:
            main(cfg)
        else:
            with patch.object(Downloader, "_download_and_extract", return_value=[]):
                main(cfg)
    assert error.value.code == 1
    assert "No recognized source files" in caplog.text
    assert "Cnaes.zip" in caplog.text
    assert not archive.exists()
    assert not (Path(cfg.parquet_output_dir) / "manifest.json").exists()
