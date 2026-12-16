"""Tests for config module."""

from unittest.mock import patch

import pytest

from config import Config


class TestFromEnv:
    """Test Config.from_env() environment variable parsing."""

    def test_defaults_when_no_env_vars(self) -> None:
        """All fields should have sensible defaults when env vars are absent."""
        with patch.dict("os.environ", {}, clear=True):
            cfg = Config.from_env()

        assert cfg.database_url == ""
        assert cfg.batch_size == 500000
        assert cfg.temp_dir == "./temp"
        assert cfg.download_workers == 4
        assert cfg.process_workers == 1
        assert cfg.retry_attempts == 3
        assert cfg.retry_delay == 5
        assert cfg.connect_timeout == 30
        assert cfg.read_timeout == 300
        assert cfg.stall_timeout == 30
        assert cfg.stall_degrade_threshold == 3
        assert cfg.progress_log_interval == 30
        assert cfg.keep_files is False
        assert cfg.loading_strategy == "upsert"
        assert cfg.output_format == "postgres"
        assert cfg.parquet_output_dir == "./parquet"
        assert cfg.parquet_typed_output is False
        assert cfg.post_file_command == ""

    def test_env_vars_override_defaults(self) -> None:
        """Environment variables should override default values."""
        env = {
            "DATABASE_URL": "postgres://custom:5432/db",
            "BATCH_SIZE": "100000",
            "DOWNLOAD_WORKERS": "8",
            "PROCESS_WORKERS": "4",
            "RETRY_ATTEMPTS": "5",
            "STALL_TIMEOUT": "12",
            "STALL_DEGRADE_THRESHOLD": "2",
            "PROGRESS_LOG_INTERVAL": "45",
        }
        with patch.dict("os.environ", env, clear=True):
            cfg = Config.from_env()

        assert cfg.database_url == "postgres://custom:5432/db"
        assert cfg.batch_size == 100000
        assert cfg.download_workers == 8
        assert cfg.process_workers == 4
        assert cfg.retry_attempts == 5
        assert cfg.stall_timeout == 12
        assert cfg.stall_degrade_threshold == 2
        assert cfg.progress_log_interval == 45

    def test_int_coercion(self) -> None:
        """Integer env vars should be correctly coerced."""
        env = {
            "BATCH_SIZE": "1000",
            "CONNECT_TIMEOUT": "60",
            "READ_TIMEOUT": "120",
            "STALL_TIMEOUT": "15",
            "STALL_DEGRADE_THRESHOLD": "4",
            "PROGRESS_LOG_INTERVAL": "0",
        }
        with patch.dict("os.environ", env, clear=True):
            cfg = Config.from_env()

        assert cfg.batch_size == 1000
        assert cfg.connect_timeout == 60
        assert cfg.read_timeout == 120
        assert cfg.stall_timeout == 15
        assert cfg.stall_degrade_threshold == 4
        assert cfg.progress_log_interval == 0

    def test_invalid_int_raises(self) -> None:
        """Non-numeric integer env vars should raise ValueError."""
        with patch.dict("os.environ", {"BATCH_SIZE": "abc"}, clear=True):
            with pytest.raises(ValueError):
                Config.from_env()

    def test_keep_files_boolean_parsing(self) -> None:
        """KEEP_DOWNLOADED_FILES should parse 'true' (case-insensitive) as True."""
        with patch.dict("os.environ", {"KEEP_DOWNLOADED_FILES": "true"}, clear=True):
            assert Config.from_env().keep_files is True

        with patch.dict("os.environ", {"KEEP_DOWNLOADED_FILES": "True"}, clear=True):
            assert Config.from_env().keep_files is True

        with patch.dict("os.environ", {"KEEP_DOWNLOADED_FILES": "TRUE"}, clear=True):
            assert Config.from_env().keep_files is True

        with patch.dict("os.environ", {"KEEP_DOWNLOADED_FILES": "false"}, clear=True):
            assert Config.from_env().keep_files is False

        with patch.dict("os.environ", {"KEEP_DOWNLOADED_FILES": "yes"}, clear=True):
            assert Config.from_env().keep_files is False

    def test_string_lowering(self) -> None:
        """LOADING_STRATEGY and OUTPUT_FORMAT should be lowercased."""
        env = {"LOADING_STRATEGY": "REPLACE", "OUTPUT_FORMAT": "PARQUET"}
        with patch.dict("os.environ", env, clear=True):
            cfg = Config.from_env()

        assert cfg.loading_strategy == "replace"
        assert cfg.output_format == "parquet"

    def test_parquet_typed_output_boolean_parsing(self) -> None:
        """PARQUET_TYPED_OUTPUT should parse 'true' case-insensitively."""
        with patch.dict("os.environ", {"PARQUET_TYPED_OUTPUT": "true"}, clear=True):
            assert Config.from_env().parquet_typed_output is True

        with patch.dict("os.environ", {"PARQUET_TYPED_OUTPUT": "TRUE"}, clear=True):
            assert Config.from_env().parquet_typed_output is True

        with patch.dict("os.environ", {"PARQUET_TYPED_OUTPUT": "false"}, clear=True):
            assert Config.from_env().parquet_typed_output is False

        with patch.dict("os.environ", {"PARQUET_TYPED_OUTPUT": "yes"}, clear=True):
            assert Config.from_env().parquet_typed_output is False

    def test_base_url_and_share_token_override(self) -> None:
        """BASE_URL and SHARE_TOKEN should be overridable via env."""
        env = {"BASE_URL": "https://custom.server/webdav", "SHARE_TOKEN": "custom_token"}
        with patch.dict("os.environ", env, clear=True):
            cfg = Config.from_env()

        assert cfg.base_url == "https://custom.server/webdav"
        assert cfg.share_token == "custom_token"

    def test_ecf_share_token_default_and_override(self) -> None:
        """ECF_SHARE_TOKEN should default to the RFB ECF share and allow override."""
        with patch.dict("os.environ", {}, clear=True):
            default_cfg = Config.from_env()
        assert default_cfg.ecf_share_token == "MPPfFit7g7zdA8C"

        with patch.dict("os.environ", {"ECF_SHARE_TOKEN": "custom_ecf_token"}, clear=True):
            custom_cfg = Config.from_env()
        assert custom_cfg.ecf_share_token == "custom_ecf_token"


@pytest.mark.parametrize(
    "name,value",
    [
        ("OUTPUT_FORMAT", "parqet"),
        ("LOADING_STRATEGY", "replcae"),
        ("BATCH_SIZE", "0"),
        ("DOWNLOAD_WORKERS", "0"),
        ("PROCESS_WORKERS", "-1"),
    ],
)
def test_rejects_settings_that_silently_change_or_stall_the_load(name: str, value: str) -> None:
    with patch.dict("os.environ", {name: value}, clear=True):
        with pytest.raises(ValueError, match=name):
            Config.from_env()


def test_run_settings_are_immutable_and_output_specific() -> None:
    from dataclasses import FrozenInstanceError, replace

    from config import ParquetOutput, PostgresOutput

    config = Config(database_url="postgresql://test")
    with pytest.raises(FrozenInstanceError):
        setattr(config, "output_format", "bad")
    with pytest.raises(ValueError, match="PROCESS_WORKERS"):
        replace(config, process_workers=0)
    pg = config.destination()
    assert isinstance(pg, PostgresOutput)
    assert not hasattr(pg, "parquet_output_dir")
    with pytest.raises(ValueError, match="worker"):
        replace(pg, process_workers=0)
    parquet = replace(config, output_format="parquet").destination()
    assert isinstance(parquet, ParquetOutput)
    assert not hasattr(parquet, "database_url")
    with pytest.raises(ValueError, match="PARQUET_OUTPUT_DIR"):
        replace(parquet, parquet_output_dir=" ")
