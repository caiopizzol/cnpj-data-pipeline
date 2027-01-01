"""Configuration for CNPJ data pipeline."""

import os
from dataclasses import dataclass
from typing import Literal

from dotenv import load_dotenv

LoadingStrategy = Literal["upsert", "replace"]
OutputFormat = Literal["postgres", "parquet"]


def output_format(value: str) -> OutputFormat:
    if value == "postgres" or value == "parquet":
        return value
    raise ValueError("OUTPUT_FORMAT must be postgres or parquet")


def loading_strategy(value: str) -> LoadingStrategy:
    if value == "upsert" or value == "replace":
        return value
    raise ValueError("LOADING_STRATEGY must be upsert or replace")


@dataclass(frozen=True)
class RunSettings:
    batch_size: int
    process_workers: int
    keep_files: bool

    def __post_init__(self) -> None:
        if self.batch_size < 1 or self.process_workers < 1:
            raise ValueError("Invalid batch size or worker count")


@dataclass(frozen=True)
class PostgresOutput(RunSettings):
    database_url: str
    loading_strategy: LoadingStrategy
    retry_attempts: int

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.database_url.strip():
            raise ValueError("DATABASE_URL not set (required for postgres output)")
        if self.retry_attempts < 1:
            raise ValueError("RETRY_ATTEMPTS must be positive for postgres output")
        loading_strategy(self.loading_strategy)


@dataclass(frozen=True)
class ParquetOutput(RunSettings):
    parquet_output_dir: str
    parquet_typed_output: bool
    post_file_command: str

    def __post_init__(self) -> None:
        super().__post_init__()
        if not self.parquet_output_dir.strip():
            raise ValueError("PARQUET_OUTPUT_DIR must not be empty")


@dataclass(frozen=True)
class Config:
    """Pipeline configuration with sensible defaults."""

    database_url: str
    batch_size: int = 100000
    temp_dir: str = "./temp"
    download_workers: int = 4
    process_workers: int = 1
    retry_attempts: int = 3
    retry_delay: int = 5
    connect_timeout: int = 30
    read_timeout: int = 300
    stall_timeout: int = 30
    stall_degrade_threshold: int = 3
    progress_log_interval: int = 30
    keep_files: bool = False
    loading_strategy: LoadingStrategy = "upsert"
    output_format: OutputFormat = "postgres"
    parquet_output_dir: str = "./parquet"
    parquet_typed_output: bool = False
    post_file_command: str = ""
    base_url: str = "https://arquivos.receitafederal.gov.br/public.php/webdav"
    share_token: str = "YggdBLfdninEJX9"
    ecf_share_token: str = "MPPfFit7g7zdA8C"
    require_strategy_choice: bool = False

    def __post_init__(self) -> None:
        output_format(self.output_format)
        loading_strategy(self.loading_strategy)
        for name, value in {
            "BATCH_SIZE": self.batch_size,
            "DOWNLOAD_WORKERS": self.download_workers,
            "PROCESS_WORKERS": self.process_workers,
        }.items():
            if value < 1:
                raise ValueError(f"{name} must be positive")

    def destination(self) -> PostgresOutput | ParquetOutput:
        if self.output_format == "parquet":
            return ParquetOutput(
                self.batch_size,
                self.process_workers,
                self.keep_files,
                self.parquet_output_dir,
                self.parquet_typed_output,
                self.post_file_command,
            )
        return PostgresOutput(
            self.batch_size,
            self.process_workers,
            self.keep_files,
            self.database_url,
            self.loading_strategy,
            self.retry_attempts,
        )

    @classmethod
    def from_env(cls) -> "Config":
        """Create config from environment variables."""
        load_dotenv()
        return cls(
            database_url=os.getenv("DATABASE_URL", ""),
            batch_size=int(os.getenv("BATCH_SIZE", "100000")),
            temp_dir=os.getenv("TEMP_DIR", "./temp"),
            download_workers=int(os.getenv("DOWNLOAD_WORKERS", "4")),
            process_workers=int(os.getenv("PROCESS_WORKERS", "1")),
            retry_attempts=int(os.getenv("RETRY_ATTEMPTS", "3")),
            retry_delay=int(os.getenv("RETRY_DELAY", "5")),
            connect_timeout=int(os.getenv("CONNECT_TIMEOUT", "30")),
            read_timeout=int(os.getenv("READ_TIMEOUT", "300")),
            stall_timeout=int(os.getenv("STALL_TIMEOUT", "30")),
            stall_degrade_threshold=int(os.getenv("STALL_DEGRADE_THRESHOLD", "3")),
            progress_log_interval=int(os.getenv("PROGRESS_LOG_INTERVAL", "30")),
            keep_files=os.getenv("KEEP_DOWNLOADED_FILES", "false").lower() == "true",
            loading_strategy=loading_strategy(os.getenv("LOADING_STRATEGY", "upsert").lower()),
            require_strategy_choice="LOADING_STRATEGY" not in os.environ,
            output_format=output_format(os.getenv("OUTPUT_FORMAT", "postgres").lower()),
            parquet_output_dir=os.getenv("PARQUET_OUTPUT_DIR", "./parquet"),
            parquet_typed_output=os.getenv("PARQUET_TYPED_OUTPUT", "false").lower() == "true",
            post_file_command=os.getenv("POST_FILE_COMMAND", ""),
            base_url=os.getenv("BASE_URL", "https://arquivos.receitafederal.gov.br/public.php/webdav"),
            share_token=os.getenv("SHARE_TOKEN", "YggdBLfdninEJX9"),
            ecf_share_token=os.getenv("ECF_SHARE_TOKEN", "MPPfFit7g7zdA8C"),
        )
