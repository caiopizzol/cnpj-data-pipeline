import re
from io import StringIO
from typing import Protocol

import pytest
from psycopg2.extras import LoggingConnection

from database import Database
from scripts import data_quality_report
from tests.expect import Expect, transcript
from tests.integration.support import apply_recipe


class TestDataQualityReportMeasurements:
    """Verify report against prepared PostgreSQL fixtures."""

    def test_new_orphan_checks_present_and_detect_code_36(self, test_db: Database) -> None:
        """The orphan report now covers qualificacao_responsavel and the socios
        relationships. Code 36 (unverified) is a real orphan and must surface."""
        results = {r["label"]: r["orphans"] for r in data_quality_report.measure_orphan_fks(test_db.connect())}

        for label in (
            "empresas.qualificacao_responsavel ∉ qualificacoes_socios",
            "socios.pais ∉ paises",
            "socios.qualificacao_do_socio ∉ qualificacoes_socios",
            "socios.qualificacao_do_representante_legal ∉ qualificacoes_socios (≠ '00')",
        ):
            assert label in results, f"missing orphan check: {label}"

        assert results["empresas.qualificacao_responsavel ∉ qualificacoes_socios"] >= 1

    @pytest.mark.usefixtures("reference_domains_enriched")
    def test_enriched_coverage_shows_gap_closed(self, test_db: Database) -> None:
        """Enriched coverage reports monthly vs enriched orphans. Supplemental
        codes close the gap: motivo 32, pais 150/994, and qualificacao 36
        (the legacy Gerente-Delegado code, carried by fixture empresa 99000004)."""
        result = data_quality_report.measure_enriched_orphans(test_db.connect())
        assert result["available"] is True
        rows = {r["label"]: r for r in result["rows"]}

        motivo = rows["estabelecimentos.motivo_situacao_cadastral"]
        assert motivo["monthly_orphans"] > motivo["enriched_orphans"], "motivo 32 should close the gap"

        pais = rows["estabelecimentos.pais"]
        assert pais["monthly_orphans"] > pais["enriched_orphans"], "pais 150/994 should close the gap"
        assert pais["enriched_orphans"] >= 1, "spurious pais 008 must remain unresolved"

        qual = rows["empresas.qualificacao_responsavel"]
        assert qual["monthly_orphans"] > qual["enriched_orphans"], "legacy code 36 should close the gap"

    def test_enriched_coverage_absent_when_tables_missing(self, test_db: Database) -> None:
        """When the enriched tables do not exist, the measurement degrades to
        available=False instead of erroring."""
        with test_db.connect().cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS motivos_enriched")
            cur.execute("DROP TABLE IF EXISTS paises_enriched")
            cur.execute("DROP TABLE IF EXISTS qualificacoes_socios_enriched")
        test_db.connect().commit()

        result = data_quality_report.measure_enriched_orphans(test_db.connect())
        assert result == {"available": False, "rows": []}


class QueryLogger(Protocol):
    def initialize(self, logobj: StringIO) -> None: ...


def capture_queries(connection: QueryLogger) -> StringIO:
    queries = StringIO()
    connection.initialize(queries)
    return queries


@pytest.mark.parametrize("name,argv", [("default", []), ("sample", ["--sample-pct", "0.5"]), ("full", ["--full"])])
def test_quality_report(
    empty_db: Database,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    expect: Expect,
    name: str,
    argv: list[str],
) -> None:
    setup = "Empty database"
    if name == "full":
        setup = """INSERT INTO estabelecimentos (cnpj_basico, cnpj_ordem, cnpj_dv, motivo_situacao_cadastral)
VALUES ('00000000', '0001', '91', '32'), ('33000167', '0001', '01', '32'),
       ('00394460', '0058', '87', '32'), ('00000000', '0006', '04', '32'),
       ('00000000', '0018', '00', '99');
UPDATE estabelecimentos SET cep = '00000000', uf = 'EX' WHERE cnpj_ordem = '0018';
UPDATE estabelecimentos SET cep = 'abc' WHERE cnpj_ordem = '0006';
INSERT INTO empresas (cnpj_basico, capital_social) VALUES ('00000000', 999999999999), ('33000167', NULL);
INSERT INTO socios (socio_id, cnpj_basico, identificador_de_socio, cnpj_cpf_do_socio,
                    representante_legal, qualificacao_do_representante_legal)
VALUES ('00000000-0000-0000-0000-000000000001', '00000000', '2', '***123456**', '***000000**', '00')"""
        with empty_db.connect().cursor() as cursor:
            cursor.execute(setup)
        apply_recipe(empty_db, "reference_domains_enriched")
        setup += ";\nApply reference_domains_enriched"
    monkeypatch.setenv("DATABASE_URL", empty_db.database_url)
    connection = LoggingConnection(empty_db.database_url)
    queries = capture_queries(connection)

    def connect(dsn: str) -> LoggingConnection:
        assert dsn == empty_db.database_url
        return connection

    monkeypatch.setattr(data_quality_report.psycopg2, "connect", connect)
    status = data_quality_report.main(argv)
    assert connection.closed
    samples = re.findall(r"FROM (\w+) TABLESAMPLE BERNOULLI \(([\d.]+)\)", " ".join(queries.getvalue().split()))
    assert samples == ([] if name == "full" else [("estabelecimentos", "0.5" if argv else "0.1")])
    assert status == 0
    streams = capsys.readouterr()
    stdout = re.sub(r"(?m)^Generated: `\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00`", "Generated: `<UTC>`", streams.out)
    stdout = stdout.replace("  \n", "<two spaces>\n")
    command = " ".join(["data_quality_report.py", *argv])
    expect(f"quality/{name}", setup + "\n" + transcript(command, status, stdout, streams.err))
