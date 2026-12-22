"""Repeated keys resolve to the last record, wherever batches and archives split."""

import polars as pl
import pytest

from database import Database

COLUMNS = ["codigo", "descricao"]


def versions(*names: str) -> pl.DataFrame:
    return pl.DataFrame({"codigo": ["001"] * len(names), "descricao": list(names)})


@pytest.mark.parametrize("split", [False, True])
def test_last_row_wins_wherever_upsert_batches_split(empty_db: Database, split: bool) -> None:
    rows = versions(*(f"Version {i}" for i in range(40)))

    for batch in rows.iter_slices(7 if split else 40):
        empty_db.bulk_upsert(batch, "cnaes", COLUMNS)

    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT codigo, descricao FROM cnaes")
        assert cur.fetchall() == [("001", "Version 39")]


@pytest.mark.parametrize("order", [["A.zip", "B.zip"], ["B.zip", "A.zip"]])
def test_replace_winner_does_not_depend_on_staging_order(empty_db: Database, order: list[str]) -> None:
    batches = {"A.zip": [versions("A1", "A2")], "B.zip": [versions("B1"), versions("B2", "B3")]}
    empty_db.prepare_stage("cnaes", "2024-01", discard=False)
    for archive in order:
        with empty_db.staged_archive("cnaes", "2024-01", archive) as stage:
            for batch in batches[archive]:
                stage(batch, "cnaes", COLUMNS)

    empty_db.publish_stage("cnaes", "2024-01", COLUMNS, ["A.zip", "B.zip"], [])

    with empty_db.connect().cursor() as cur:
        cur.execute("SELECT codigo, descricao FROM cnaes")
        assert cur.fetchall() == [("001", "B3")]
