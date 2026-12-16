"""Shared source fixtures and SQL helpers for integration tests."""

import os
from pathlib import Path

from psycopg2.extensions import cursor

from database import Database
from processor import process_file

ROOT = Path(__file__).resolve().parents[2]
FIXTURES_DIR = ROOT / "tests" / "fixtures"
RECIPES_DIR = ROOT / "recipes" / "postgres"

PROCESSING_ORDER = [
    "CNAECSV.csv",
    "MOTICSV.csv",
    "MUNICCSV.csv",
    "NATJUCSV.csv",
    "PAISCSV.csv",
    "QUALSCSV.csv",
    "EMPRECSV.csv",
    "ESTABELE.csv",
    "SOCIOCSV.csv",
    "SIMPLESCSV.csv",
    "REGIMETRIBUTARIOCSV.csv",
    "imunes-e-isentas-2025.csv",
]

EXPECTED_COUNTS = {
    "cnaes": 1359,
    "motivos": 63,
    "municipios": 5572,
    "naturezas_juridicas": 91,
    "paises": 255,
    "qualificacoes_socios": 68,
    "empresas": 2006,
    "estabelecimentos": 2006,
    "socios": 2000,
    "dados_simples": 2000,
    "regimes_tributarios": 9,
}

ENRICHED_SUPPLEMENTAL_MOTIVO_32 = "Inexistente De Fato – Ade/Cosar"


def postgres_url(name: str = "postgres") -> str:
    port = int(os.environ.get("CNPJ_TEST_PG_PORT", "5435"))
    return f"postgresql://postgres:postgres@127.0.0.1:{port}/{name}"


def fetch_row(cur: cursor) -> tuple[object, ...]:
    row = cur.fetchone()
    assert row is not None
    return row


def count_rows(db: Database, table: str) -> int:
    with db.connect().cursor() as cur:
        cur.execute(f"SELECT count(*) FROM {table}")
        count = fetch_row(cur)[0]
        assert isinstance(count, int)
        return count


def load_source_fixtures(db: Database) -> None:
    for name in PROCESSING_ORDER:
        for batch, table, columns in process_file(FIXTURES_DIR / name, batch_size=500000):
            db.bulk_upsert(batch, table, columns)


def apply_recipe(db: Database, name: str) -> None:
    with db.connect().cursor() as cur:
        cur.execute((RECIPES_DIR / f"{name}.sql").read_text(encoding="utf-8"))
    db.connect().commit()
