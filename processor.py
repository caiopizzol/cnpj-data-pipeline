"""CSV processing and transformation for CNPJ data files using Polars."""

import csv
import hashlib
import logging
from collections import Counter
from collections.abc import Callable, Generator, Iterable, Iterator
from datetime import date
from functools import partial
from itertools import chain
from pathlib import Path
from typing import Literal, TextIO

import polars as pl

from file_types import COLUMNS, DATE_COLUMNS, ECF_DETAILED_COLUMNS, FILE_MAPPINGS, NUMERIC_COLUMNS, OUTPUT_COLUMNS
from file_types import get_file_type as get_file_type

logger = logging.getLogger(__name__)

Trace = Callable[[int, str, pl.Series], None]
Mark = Callable[[str, pl.Series], None]
FilingKeys = Callable[[pl.DataFrame, int], None]


_HEADER_UTF8_FILE_TYPES = {"REGIMETRIBUTARIOCSV"}


def _csv_separator(file_type: str) -> str:
    return "," if file_type in _HEADER_UTF8_FILE_TYPES else ";"


class LayoutDriftError(ValueError):
    """Raised when the CSV width or ECF header differs from the expected schema."""


def _detect_ecf_layout(utf8_file: Path) -> Literal["standard", "detailed"] | None:
    """Detect and validate the ECF CSV layout (5-column comma or 12-column pipe).

    Returns ``None`` for empty files so Polars handles them uniformly.
    Raises ``LayoutDriftError`` when the header matches neither known ECF layout.
    """
    with open(utf8_file, encoding="utf-8-sig", newline="") as f:
        first_line = f.readline()
    if first_line == "":
        return None

    if "|" in first_line:
        header = [col.strip().lower() for col in first_line.rstrip("\r\n").split("|")]
        if header == ECF_DETAILED_COLUMNS:
            return "detailed"
        raise LayoutDriftError(
            f"Layout drift in {utf8_file.name} (REGIMETRIBUTARIOCSV), record 1: "
            f"expected {len(ECF_DETAILED_COLUMNS)} pipe-delimited columns "
            f"{ECF_DETAILED_COLUMNS}, got {len(header)}. "
            f"Receita Federal may have changed the file layout - update "
            f"ECF_DETAILED_COLUMNS in file_types.py before re-running."
        )

    first_row = next(csv.reader([first_line], delimiter=","))
    expected = len(COLUMNS["REGIMETRIBUTARIOCSV"])
    actual = len(first_row)
    if actual != expected:
        raise LayoutDriftError(
            f"Layout drift in {utf8_file.name} (REGIMETRIBUTARIOCSV), record 1: "
            f"expected {expected} columns, got {actual}. "
            f"Receita Federal may have changed the file layout - update "
            f"COLUMNS['REGIMETRIBUTARIOCSV'] in file_types.py before re-running."
        )
    if [field.strip().lower() for field in first_row] != COLUMNS["REGIMETRIBUTARIOCSV"]:
        raise LayoutDriftError(
            f"Layout drift in {utf8_file.name}, record 1: expected header {COLUMNS['REGIMETRIBUTARIOCSV']}"
        )
    return "standard"


def _check_quotes(raw: str, row: list[str]) -> None:
    """Reject bare quotes that csv.reader accepts but can shift Polars batch boundaries."""
    start = 0
    for field in row:
        if raw.startswith('"', start):
            start += 2 + field.count('"')
        elif '"' in field:
            raise csv.Error("quote in unquoted field")
        start += len(field) + 1


def _check_records(
    lines: Iterable[str],
    path: Path,
    file_type: str,
    *,
    detailed: bool = False,
    destination: TextIO | None = None,
    ecf_years: Counter[str] | None = None,
    trace: Trace | None = None,
) -> None:
    raw: list[str] = []

    def record_lines() -> Iterator[str]:
        for line in lines:
            if destination is not None:
                destination.write(line)
            raw.append(line)
            yield line

    columns = ECF_DETAILED_COLUMNS if detailed else COLUMNS[file_type]
    expected = len(columns)
    is_ecf = file_type == "REGIMETRIBUTARIOCSV"
    reader = csv.reader(
        record_lines(),
        delimiter="|" if detailed else _csv_separator(file_type),
        quotechar=None if detailed else '"',
        strict=True,
    )
    record = 1
    try:
        for row in reader:
            if is_ecf and raw[-1].endswith("\r"):
                raise csv.Error("ECF records must end with LF or CRLF")
            if len(row) != expected:
                raise LayoutDriftError(
                    f"Layout drift in {path.name} ({file_type}), record {record}: "
                    f"expected {expected} columns, got {len(row)}."
                )
            fields = "".join(row) if not detailed or trace else ""
            if trace and "\x00" in fields:
                for column, value in zip(columns, row, strict=True):
                    if "\x00" in value:
                        trace(record, f"{column}.nul_byte", pl.Series([True]))
            if not detailed and '"' in fields:
                _check_quotes("".join(raw), row)
            if ecf_years is not None and is_ecf and record > 1:
                year = row[-1 if detailed else 0].strip()
                if len(year) != 4 or not year.isascii() or not year.isdigit() or year.startswith("0"):
                    raise LayoutDriftError(f"Invalid ECF year in {path.name}, record {record}")
                ecf_years[year] += 1
            raw.clear()
            record += 1
    except csv.Error as exc:
        raise LayoutDriftError(f"Layout drift in {path.name} ({file_type}), record {record}: {exc}") from exc


def check_layout(
    utf8_file: Path, file_type: str, *, ecf_years: Counter[str] | None = None, trace: Trace | None = None
) -> Literal["standard", "detailed"] | None:
    """Validate the header and every logical CSV record before loading any batch."""
    layout = _detect_ecf_layout(utf8_file) if file_type == "REGIMETRIBUTARIOCSV" else None
    with open(utf8_file, encoding="utf-8-sig", newline="") as source:
        _check_records(source, utf8_file, file_type, detailed=layout == "detailed", ecf_years=ecf_years, trace=trace)
    return layout


def convert_encoding(file_path: Path, file_type: str | None = None, *, trace: Trace | None = None) -> Path:
    """Validate monthly records during conversion, avoiding another pass over the file.

    The copy's name is fixed so that a retry replaces the one a killed run left behind.
    """
    utf8_file = file_path.with_name(f"{file_path.name}.utf8.partial")
    utf8_file.unlink(missing_ok=True)
    try:
        with open(file_path, encoding="ISO-8859-1") as infile, open(utf8_file, "x", encoding="UTF-8") as outfile:
            if file_type is None:
                outfile.writelines(infile)
            else:
                _check_records(infile, file_path, file_type, destination=outfile, trace=trace)
    except BaseException:
        utf8_file.unlink(missing_ok=True)
        raise
    return utf8_file


def _coalesce(groups: Iterable[list[pl.DataFrame]], batch_size: int) -> Iterator[pl.DataFrame]:
    """Join reader chunks until each batch has at least ``batch_size`` rows, except the last.

    Polars sizes chunks from the file and thread count and ignores the requested batch size.
    """
    pending: list[pl.DataFrame] = []
    rows = 0
    for df in chain.from_iterable(groups):
        pending.append(df)
        rows += df.height
        if rows >= batch_size:
            yield pl.concat(pending, rechunk=True)
            pending, rows = [], 0
    if rows:
        yield pl.concat(pending, rechunk=True)


def process_file(
    file_path: Path,
    batch_size: int = 50000,
    typed: bool = False,
    *,
    ecf_years: Counter[str] | None = None,
    as_of: date | None = None,
    changes: Counter[str] | None = None,
    trace: Trace | None = None,
    filing_keys: FilingKeys | None = None,
) -> Generator[tuple[pl.DataFrame, str, list[str]], None, None]:
    """Process a CSV file and yield batches as Polars DataFrames.

    Args:
        file_path: CSV file to process.
        batch_size: Target rows per batch. Batches can run over it, and the last one can be short.
        ecf_years: Optional counter of input records by year before ECF grouping.
        as_of: Inclusive upper date bound for monthly records, except scheduled exclusions.
        changes: Accumulate monthly field changes and validation warnings by field.rule.
        trace: Optional callback for affected logical records in the original CSV.
        filing_keys: Observe normalized ECF rows before grouping or destination deduplication.
        typed: When true, cast date/numeric columns to their Polars
            typed forms (Date, Float64, Int32). Postgres mode leaves
            this false because the destination column types coerce
            strings during COPY; Parquet mode opts in via the
            PARQUET_TYPED_OUTPUT flag so the on-disk Parquet has the
            same shape Postgres ends up with.
    """
    file_type = get_file_type(file_path.name)
    if not file_type:
        logger.warning(f"Unknown file type: {file_path.name}")
        return

    table_name = FILE_MAPPINGS[file_type]
    input_columns = COLUMNS[file_type]
    output_columns = OUTPUT_COLUMNS[file_type]
    has_header = file_type in _HEADER_UTF8_FILE_TYPES
    separator = _csv_separator(file_type)

    utf8_file = file_path if has_header else convert_encoding(file_path, file_type, trace=trace)

    try:
        if file_type == "REGIMETRIBUTARIOCSV":
            ecf_layout = check_layout(utf8_file, file_type, ecf_years=ecf_years, trace=trace)
            if ecf_layout is None:
                return
            if ecf_layout == "detailed":
                yield from _process_detailed_ecf_file(
                    utf8_file, batch_size=batch_size, typed=typed, trace=trace, filing_keys=filing_keys
                )
                return

        try:
            reader = pl.read_csv_batched(
                utf8_file,
                separator=separator,
                has_header=has_header,
                new_columns=input_columns,
                encoding="utf8",
                infer_schema_length=0,
                null_values=[""],
                ignore_errors=False,
                low_memory=False,
                batch_size=batch_size,
            )
        except pl.exceptions.NoDataError:
            return

        first = 2 if has_header else 1
        for df in _coalesce(iter(partial(reader.next_batches, 1), None), batch_size):
            mark = partial(trace, first) if trace else None
            df = transform(df, file_type, changes=changes, mark=mark)
            if filing_keys:
                filing_keys(df, first)
            df = validate(df, file_type, as_of=as_of, changes=changes, mark=mark)
            if typed:
                df = apply_typed_casts(df, file_type, changes=changes, mark=mark)
            first += len(df)
            yield df, table_name, output_columns
    finally:
        if not has_header:
            utf8_file.unlink(missing_ok=True)


def _process_detailed_ecf_file(
    utf8_file: Path,
    batch_size: int = 50000,
    typed: bool = False,
    trace: Trace | None = None,
    filing_keys: FilingKeys | None = None,
) -> Generator[tuple[pl.DataFrame, str, list[str]], None, None]:
    """Process a 12-column pipe-delimited Imunes e Isentas ECF CSV.

    Each row in this layout represents one individual ECF filing (with
    ``dt_ini``/``dt_fin`` and ``sit_especial``) and carries no pre-aggregated
    filing count. Rows are normalized and grouped by the ``regimes_tributarios``
    composite key ``(ano, cnpj, cnpj_basico, cnpj_da_scp, forma_de_tributacao)``
    so ``quantidade_de_escrituracoes`` reflects the number of filings per entity,
    SCP, tax regime, and year — matching the 5-column aggregated ECF files.
    """
    file_type = "REGIMETRIBUTARIOCSV"
    table_name = FILE_MAPPINGS[file_type]
    output_columns = OUTPUT_COLUMNS[file_type]

    df = pl.read_csv(
        utf8_file,
        separator="|",
        has_header=True,
        new_columns=ECF_DETAILED_COLUMNS,
        quote_char=None,
        encoding="utf8",
        infer_schema_length=0,
        null_values=[""],
        ignore_errors=False,
        low_memory=False,
    )

    if df.is_empty():
        return

    mark = partial(trace, 2) if trace else None
    if mark:
        records = pl.repeat(True, len(df), eager=True)
        for name in ECF_DETAILED_COLUMNS:
            if name not in {"f0000_ano", "cnpj", "cod_scp", "forma_trib"}:
                mark(f"{name}.projected_out", records)
        mark("filing.grouped", records)
    df = df.select(
        pl.col("f0000_ano").alias("ano"),
        pl.col("cnpj"),
        pl.col("cod_scp").alias("cnpj_da_scp"),
        pl.col("forma_trib").alias("forma_de_tributacao"),
    )
    df = _transform_regime_tributario(df, mark)
    if mark:
        validate(df, file_type, mark=mark)
        if typed:
            apply_typed_casts(df, file_type, mark=mark)
    if filing_keys:
        filing_keys(df.with_columns(pl.lit("1").alias("quantidade_de_escrituracoes")), 2)
    df = (
        df.group_by(
            ["ano", "cnpj", "cnpj_basico", "cnpj_da_scp", "forma_de_tributacao"],
            maintain_order=True,
        )
        .agg(pl.len().cast(pl.Utf8).alias("quantidade_de_escrituracoes"))
        .select(output_columns)
    )

    for offset in range(0, df.height, batch_size):
        chunk = df.slice(offset, batch_size)
        if not mark:
            chunk = validate(chunk, file_type)
        if typed:
            chunk = apply_typed_casts(chunk, file_type)
        yield chunk, table_name, output_columns


def _record(changes: Counter[str] | None, key: str, count: int) -> None:
    if changes is not None and count > 0:
        changes[key] += count


def transform(
    df: pl.DataFrame, file_type: str, *, changes: Counter[str] | None = None, mark: Mark | None = None
) -> pl.DataFrame:
    """Apply transformations based on file type."""
    original = df

    if file_type == "EMPRECSV" and "capital_social" in df.columns:
        df = df.with_columns(pl.col("capital_social").str.replace_all(r"\.", "").str.replace(",", "."))
        is_negative = pl.col("capital_social").str.starts_with("-")
        invalid_count = df.filter(is_negative).height
        if invalid_count > 0:
            _record(changes, "capital_social.negative", invalid_count)
            if mark:
                mark("capital_social.negative", df.select(is_negative).to_series())
            logger.warning(f"capital_social: {invalid_count} negative values → null")
        df = df.with_columns(
            pl.when(is_negative).then(None).otherwise(pl.col("capital_social")).alias("capital_social")
        )
        if changes is not None or mark:
            normalized = df["capital_social"] != original["capital_social"]
            _record(changes, "capital_social.normalized", int(normalized.sum()))
            if mark:
                mark("capital_social.normalized", normalized)

    if file_type in DATE_COLUMNS:
        for col in DATE_COLUMNS[file_type]:
            if col in df.columns:
                df = df.with_columns(
                    pl.when((pl.col(col) == "0") | (pl.col(col) == "00000000") | (pl.col(col).is_null()))
                    .then(None)
                    .otherwise(pl.col(col))
                    .alias(col)
                )
                if mark:
                    mark(f"{col}.placeholder", original[col].is_not_null() & df[col].is_null())
                if changes is not None:
                    _record(changes, f"{col}.placeholder", df[col].null_count() - original[col].null_count())

    if file_type == "ESTABELE" and "pais" in df.columns:
        df = df.with_columns(pl.col("pais").str.zfill(3))
        if mark:
            mark("pais.padded", df["pais"] != original["pais"])
        if changes is not None:
            _record(changes, "pais.padded", int((df["pais"] != original["pais"]).sum()))

    if file_type == "ESTABELE" and "cep" in df.columns:
        needs_pad = pl.col("cep").str.contains(r"^\d{7}$")
        df = df.with_columns(pl.when(needs_pad).then(pl.col("cep").str.zfill(8)).otherwise(pl.col("cep")).alias("cep"))
        if mark:
            mark("cep.padded", df["cep"] != original["cep"])
        if changes is not None:
            _record(changes, "cep.padded", int((df["cep"] != original["cep"]).sum()))

    if file_type == "SOCIOCSV" and "cnpj_cpf_do_socio" in df.columns:
        if mark:
            mark("cnpj_cpf_do_socio.missing", df["cnpj_cpf_do_socio"].is_null())
        _record(changes, "cnpj_cpf_do_socio.missing", df["cnpj_cpf_do_socio"].null_count())
        df = df.with_columns(pl.col("cnpj_cpf_do_socio").fill_null("00000000000000"))

    if file_type == "SOCIOCSV":
        df = _add_socio_id(df)

    if file_type == "REGIMETRIBUTARIOCSV":
        df = _transform_regime_tributario(df, mark)

    return df


def _transform_regime_tributario(df: pl.DataFrame, mark: Mark | None = None) -> pl.DataFrame:
    original = df
    if "ano" in df.columns:
        df = df.with_columns(pl.col("ano").str.strip_chars().alias("ano"))

    if "cnpj" in df.columns:
        cleaned_cnpj = pl.col("cnpj").str.strip_chars().str.replace_all(r"[./-]", "").str.to_uppercase()
        df = df.with_columns(cleaned_cnpj.alias("cnpj"))
        valid = df["cnpj"].str.contains(r"^[0-9A-Z]{12}[0-9]{2}$").fill_null(False)
        if not valid.all():
            if mark:
                mark("cnpj.rejected", ~valid)
            raise ValueError("Invalid ECF CNPJ: cannot derive company root")
        df = df.with_columns(pl.col("cnpj").str.slice(0, 8).alias("cnpj_basico"))

    if "cnpj_da_scp" in df.columns:
        cleaned_scp = (
            pl.col("cnpj_da_scp").fill_null("0").str.strip_chars().str.replace_all(r"[./-]", "").str.to_uppercase()
        )
        df = df.with_columns(
            pl.when((cleaned_scp == "") | (cleaned_scp == "0"))
            .then(pl.lit("0"))
            .when(cleaned_scp.str.contains(r"^\d{1,13}$"))
            .then(cleaned_scp.str.zfill(14))
            .otherwise(cleaned_scp)
            .alias("cnpj_da_scp")
        )

    if "forma_de_tributacao" in df.columns:
        df = df.with_columns(pl.col("forma_de_tributacao").str.strip_chars().alias("forma_de_tributacao"))

    if "quantidade_de_escrituracoes" in df.columns:
        df = df.with_columns(
            pl.col("quantidade_de_escrituracoes").str.strip_chars().alias("quantidade_de_escrituracoes")
        )

    if mark:
        for name in original.columns:
            mark(f"{name}.normalized", original[name].ne_missing(df[name]))
    output_cols = OUTPUT_COLUMNS["REGIMETRIBUTARIOCSV"]
    if all(c in df.columns for c in output_cols):
        return df.select(output_cols)
    return df


_SOCIO_ID_SEP = "\x1f"


def _canonical_name_expr(col: str) -> pl.Expr:
    return (
        pl.col(col).fill_null("").str.normalize("NFC").str.replace_all(r"\s+", " ").str.strip_chars().str.to_lowercase()
    )


def _payload_to_uuid(payload: str) -> str:
    digest = hashlib.blake2b(payload.encode("utf-8"), digest_size=16).hexdigest()
    return f"{digest[:8]}-{digest[8:12]}-{digest[12:16]}-{digest[16:20]}-{digest[20:]}"


_SOCIO_ID_INPUTS = (
    "cnpj_basico",
    "identificador_de_socio",
    "cnpj_cpf_do_socio",
    "nome_socio",
    "data_entrada_sociedade",
)


def _add_socio_id(df: pl.DataFrame) -> pl.DataFrame:
    if not all(c in df.columns for c in _SOCIO_ID_INPUTS):
        return df
    payload = pl.concat_str(
        [
            pl.col("cnpj_basico").fill_null(""),
            pl.col("identificador_de_socio").fill_null(""),
            pl.col("cnpj_cpf_do_socio").fill_null(""),
            _canonical_name_expr("nome_socio"),
            pl.col("data_entrada_sociedade").cast(pl.Utf8).fill_null(""),
        ],
        separator=_SOCIO_ID_SEP,
    )
    df = df.with_columns(payload.map_elements(_payload_to_uuid, return_dtype=pl.Utf8).alias("socio_id"))
    return df.select(OUTPUT_COLUMNS["SOCIOCSV"])


_FUTURE_DATE_COLS = {"data_exclusao_do_simples", "data_exclusao_do_mei"}

_VALID_UFS = {
    "AC",
    "AL",
    "AM",
    "AP",
    "BA",
    "CE",
    "DF",
    "ES",
    "GO",
    "MA",
    "MG",
    "MS",
    "MT",
    "PA",
    "PB",
    "PE",
    "PI",
    "PR",
    "RJ",
    "RN",
    "RO",
    "RR",
    "RS",
    "SC",
    "SE",
    "SP",
    "TO",
    "EX",
}

_FORMAT_RULES: dict[str, list[tuple[str, str, str]]] = {
    "EMPRECSV": [
        ("cnpj_basico", r"^[0-9A-Z]{8}$", "8 caracteres alfanuméricos"),
        ("natureza_juridica", r"^\d{4}$", "4 dígitos"),
        ("qualificacao_responsavel", r"^\d{2}$", "2 dígitos"),
        ("porte", r"^(00|01|03|05)$", "00, 01, 03 ou 05"),
    ],
    "ESTABELE": [
        ("cnpj_basico", r"^[0-9A-Z]{8}$", "8 caracteres alfanuméricos"),
        ("cnpj_ordem", r"^[0-9A-Z]{4}$", "4 caracteres alfanuméricos"),
        ("cnpj_dv", r"^\d{2}$", "2 dígitos"),
        ("situacao_cadastral", r"^(01|02|03|04|08)$", "01, 02, 03, 04 ou 08"),
        ("cep", r"^\d{8}$", "8 dígitos"),
        ("cnae_fiscal_principal", r"^\d{7}$", "7 dígitos"),
    ],
    "SOCIOCSV": [
        ("cnpj_basico", r"^[0-9A-Z]{8}$", "8 caracteres alfanuméricos"),
        ("identificador_de_socio", r"^[123]$", "1, 2 ou 3"),
        ("faixa_etaria", r"^\d$", "1 dígito"),
    ],
    "SIMPLESCSV": [
        ("cnpj_basico", r"^[0-9A-Z]{8}$", "8 caracteres alfanuméricos"),
        ("opcao_pelo_simples", r"^[SN]$", "S ou N"),
        ("opcao_pelo_mei", r"^[SN]$", "S ou N"),
    ],
    "REGIMETRIBUTARIOCSV": [
        ("ano", r"^\d{4}$", "4 dígitos"),
        ("cnpj", r"^[0-9A-Z]{14}$", "14 caracteres alfanuméricos"),
        ("cnpj_basico", r"^[0-9A-Z]{8}$", "8 caracteres alfanuméricos"),
        ("cnpj_da_scp", r"^(0|[0-9A-Z]{14})$", "0 ou 14 caracteres alfanuméricos"),
        ("quantidade_de_escrituracoes", r"^[1-9]\d*$", "inteiro positivo"),
    ],
}


def validate(
    df: pl.DataFrame,
    file_type: str,
    *,
    as_of: date | None = None,
    changes: Counter[str] | None = None,
    mark: Mark | None = None,
) -> pl.DataFrame:
    """Validate field formats. Log invalid counts, nullify clearly broken values."""

    for col, pattern, desc in _FORMAT_RULES.get(file_type, []):
        if col not in df.columns:
            continue
        invalid = pl.col(col).is_not_null() & ~pl.col(col).str.contains(pattern)
        count = df.filter(invalid).height
        if count > 0:
            _record(changes, f"{col}.invalid_format", count)
            if mark:
                mark(f"{col}.invalid_format", df.select(invalid).to_series())
            logger.warning(f"{col}: {count} invalid values (expected {desc})")

    if file_type == "ESTABELE" and "uf" in df.columns:
        invalid_uf = pl.col("uf").is_not_null() & ~pl.col("uf").is_in(list(_VALID_UFS))
        count = df.filter(invalid_uf).height
        if count > 0:
            _record(changes, "uf.invalid_format", count)
            if mark:
                mark("uf.invalid_format", df.select(invalid_uf).to_series())
            logger.warning(f"uf: {count} invalid values (not a valid UF code)")

    if file_type in DATE_COLUMNS:
        cutoff = (as_of or date.today()).strftime("%Y%m%d")
        for col in DATE_COLUMNS[file_type]:
            if col not in df.columns:
                continue
            parsed = pl.col(col).str.to_date("%Y%m%d", strict=False)
            canonical = pl.col(col).str.contains(r"^[0-9]{8}$")
            unparseable = pl.col(col).is_not_null() & (~canonical | parsed.is_null())
            count = df.filter(unparseable).height
            if count > 0:
                _record(changes, f"{col}.invalid_date", count)
                if mark:
                    mark(f"{col}.invalid_date", df.select(unparseable).to_series())
                logger.warning(f"{col}: {count} invalid dates → null (unparseable)")
                df = df.with_columns(pl.when(unparseable).then(None).otherwise(pl.col(col)).alias(col))

            too_late = pl.lit(False) if col in _FUTURE_DATE_COLS else pl.col(col) > cutoff
            out_of_range = pl.col(col).is_not_null() & (too_late | (pl.col(col) < "19000101"))
            count = df.filter(out_of_range).height
            if count > 0:
                _record(changes, f"{col}.out_of_range", count)
                if mark:
                    mark(f"{col}.out_of_range", df.select(out_of_range).to_series())
                logger.warning(f"{col}: {count} dates out of range → null (future or before 1900)")
                df = df.with_columns(pl.when(out_of_range).then(None).otherwise(pl.col(col)).alias(col))

    return df


def apply_typed_casts(
    df: pl.DataFrame, file_type: str, *, changes: Counter[str] | None = None, mark: Mark | None = None
) -> pl.DataFrame:
    """Cast string columns to their typed Polars forms.

    Postgres mode doesn't need this - COPY coerces strings via the column
    types declared in initial.sql. Parquet preserves whatever dtype the
    DataFrame has, so without explicit casts the date/numeric columns
    land in Parquet as Utf8 strings. Consumers using DuckDB then end up
    doing lexicographic comparisons on what they assume are dates/numbers.

    The pipeline calls this after date cleanup and decimal normalization.
    Numeric casts check representability, not domain membership: for
    example, identificador_matriz_filial="9" becomes integer 9.
    Uncastable numeric strings become null because strict=False.

    Date columns supplied with pl.Null dtype cannot use str.strptime.
    Cast such columns directly to pl.Date so the on-disk Parquet schema
    stays stable across batches.
    """
    original = df
    if file_type in DATE_COLUMNS:
        for col in DATE_COLUMNS[file_type]:
            if col not in df.columns:
                continue
            col_dtype = df[col].dtype
            if col_dtype == pl.Utf8:
                df = df.with_columns(pl.col(col).str.strptime(pl.Date, "%Y%m%d", strict=False).alias(col))
            elif col_dtype == pl.Null:
                df = df.with_columns(pl.col(col).cast(pl.Date))
            if mark:
                mark(f"{col}.cast_loss", original[col].is_not_null() & df[col].is_null())
            if changes is not None:
                _record(changes, f"{col}.cast_loss", df[col].null_count() - original[col].null_count())

    for col, kind in NUMERIC_COLUMNS.get(file_type, {}).items():
        if col in df.columns:
            dtype = pl.Float64 if kind == "float" else pl.Int32
            df = df.with_columns(pl.col(col).cast(dtype, strict=False))
            if mark:
                mark(f"{col}.cast_loss", original[col].is_not_null() & df[col].is_null())
            if changes is not None:
                _record(changes, f"{col}.cast_loss", df[col].null_count() - original[col].null_count())

    return df
