"""Tests for processor module."""

import hashlib
import os
import tempfile
import uuid
from pathlib import Path
from unittest.mock import patch

import polars as pl
import pytest

from processor import (
    LayoutDriftError,
    apply_typed_casts,
    check_layout,
    convert_encoding,
    get_file_type,
    process_file,
    transform,
    validate,
)


class TestGetFileType:
    """Test get_file_type function."""

    def test_simples_file_type(self) -> None:
        """Test that SIMPLES filename returns SIMPLESCSV type."""
        filename = "F.K03200$W.SIMPLES.CSV.D51213"
        result = get_file_type(filename)
        assert result == "SIMPLESCSV"

    def test_simples_case_insensitive(self) -> None:
        """Test that SIMPLES matching is case insensitive."""
        test_cases = [
            "f.k03200$w.simples.csv.d51213",
            "F.K03200$W.SIMPLES.CSV.D51213",
            "file.SIMPLES.csv",
            "data.simples.CSV",
        ]

        for filename in test_cases:
            result = get_file_type(filename)
            assert result == "SIMPLESCSV", f"Failed for filename: {filename}"

    def test_other_file_types(self) -> None:
        """Test other known file type patterns."""
        test_cases = [
            ("CNAECSV.D51213", "CNAECSV"),
            ("MOTICSV.D51213", "MOTICSV"),
            ("EMPRECSV.D51213", "EMPRECSV"),
            ("ESTABELE.D51213", "ESTABELE"),
            ("SOCIOCSV.D51213", "SOCIOCSV"),
            ("MUNICCSV.D51213", "MUNICCSV"),
            ("NATJUCSV.D51213", "NATJUCSV"),
            ("PAISCSV.D51213", "PAISCSV"),
            ("QUALSCSV.D51213", "QUALSCSV"),
        ]

        for filename, expected_type in test_cases:
            result = get_file_type(filename)
            assert result == expected_type, f"Expected {expected_type} for {filename}, got {result}"

    def test_ecf_file_types(self) -> None:
        """Test that ECF tax regime CSV filenames map to REGIMETRIBUTARIOCSV."""
        test_cases = [
            "Imunes e Isentas.csv",
            "imunes e isentas.csv",
            "imunes-e-isentas-2019-2020.csv",
            "imunes-e-isentas-2025.csv",
            "Lucro Arbitrado.csv",
            "Lucro Presumido 2019.csv",
            "Lucro Presumido 2024.csv",
            "Lucro Real.csv",
        ]

        for filename in test_cases:
            result = get_file_type(filename)
            assert result == "REGIMETRIBUTARIOCSV", f"Failed for filename: {filename}"

    def test_unknown_file_type(self) -> None:
        """Test that unknown filename returns None."""
        unknown_files = ["README.txt", "config.json", "random_file.csv", "F.K03200$W.UNKNOWN.CSV.D51213"]

        for filename in unknown_files:
            result = get_file_type(filename)
            assert result is None, f"Expected None for {filename}, got {result}"


class TestTransform:
    """Test transform function for date transformations."""

    def test_transform_zero_dates_to_none_estabelecimentos(self) -> None:
        """Test that '0' and '00000000' dates become None for estabelecimentos."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "data_situacao_cadastral": ["0"],
                "data_inicio_atividade": ["00000000"],
                "data_situacao_especial": ["20230101"],
            }
        )

        result = transform(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None

        assert result["data_inicio_atividade"][0] is None

        assert result["data_situacao_especial"][0] == "20230101"

    def test_transform_zero_dates_to_none_simples(self) -> None:
        """Test that '0' and '00000000' dates become None for SIMPLES data."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "data_opcao_pelo_simples": ["0"],
                "data_exclusao_do_simples": ["00000000"],
                "data_opcao_pelo_mei": ["20230101"],
                "data_exclusao_do_mei": ["0"],
            }
        )

        result = transform(df, "SIMPLESCSV")

        assert result["data_opcao_pelo_simples"][0] is None
        assert result["data_exclusao_do_mei"][0] is None

        assert result["data_exclusao_do_simples"][0] is None

        assert result["data_opcao_pelo_mei"][0] == "20230101"

    def test_transform_zero_dates_to_none_socios(self) -> None:
        """Test that '0' and '00000000' dates become None for socios data."""
        df = pl.DataFrame({"cnpj_basico": ["12345678"], "data_entrada_sociedade": ["0"]})

        result = transform(df, "SOCIOCSV")

        assert result["data_entrada_sociedade"][0] is None

    def test_transform_null_dates_remain_none(self) -> None:
        """Test that null dates remain None."""
        df = pl.DataFrame(
            {"cnpj_basico": ["12345678"], "data_situacao_cadastral": [None], "data_inicio_atividade": [None]}
        )

        result = transform(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None
        assert result["data_inicio_atividade"][0] is None

    def test_transform_valid_dates_unchanged(self) -> None:
        """Test that valid dates are not changed."""
        valid_dates = ["20230101", "19991231", "20240615"]

        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678", "87654321", "11223344"],
                "data_situacao_cadastral": valid_dates,
                "data_inicio_atividade": valid_dates,
                "data_situacao_especial": valid_dates,
            }
        )

        result = transform(df, "ESTABELE")

        for i, expected_date in enumerate(valid_dates):
            assert result["data_situacao_cadastral"][i] == expected_date
            assert result["data_inicio_atividade"][i] == expected_date
            assert result["data_situacao_especial"][i] == expected_date

    def test_transform_no_date_columns_file_type(self) -> None:
        """Test transform with file type that has no date transformations."""
        df = pl.DataFrame({"codigo": ["123"], "descricao": ["Test"]})

        result = transform(df, "CNAECSV")

        assert result.equals(df)

    def test_transform_mixed_date_values(self) -> None:
        """Test transform with mixed valid and invalid date values."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678", "87654321", "11223344", "99887766"],
                "data_opcao_pelo_simples": ["0", "20230101", "00000000", None],
                "data_exclusao_do_simples": ["20240101", "0", "20230615", "00000000"],
            }
        )

        result = transform(df, "SIMPLESCSV")

        expected_opcao = [None, "20230101", None, None]
        expected_exclusao = ["20240101", None, "20230615", None]

        for i in range(len(expected_opcao)):
            assert result["data_opcao_pelo_simples"][i] == expected_opcao[i]
            assert result["data_exclusao_do_simples"][i] == expected_exclusao[i]

    def test_transform_capital_social(self) -> None:
        """Test that capital social is converted from Brazilian to standard decimal."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "capital_social": ["1.234.567,89"],
            }
        )

        result = transform(df, "EMPRECSV")

        assert result["capital_social"][0] == "1234567.89"

    def test_transform_negative_capital_social(self) -> None:
        """Test that negative capital social becomes null."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678", "87654321"],
                "capital_social": ["-1.000,00", "5.000,00"],
            }
        )

        result = transform(df, "EMPRECSV")

        assert result["capital_social"][0] is None
        assert result["capital_social"][1] == "5000.00"

    def test_transform_country_code_padding(self) -> None:
        """Test that country codes are zero-padded to 3 digits."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "pais": ["1"],
            }
        )

        result = transform(df, "ESTABELE")

        assert result["pais"][0] == "001"

    def test_transform_null_cpf_fill(self) -> None:
        """Test that null cnpj_cpf_do_socio is filled with zeros."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "cnpj_cpf_do_socio": [None],
            }
        )

        result = transform(df, "SOCIOCSV")

        assert result["cnpj_cpf_do_socio"][0] == "00000000000000"

    def test_transform_cep_pads_seven_digit_numeric(self) -> None:
        """7-digit all-numeric CEPs get the missing leading zero restored.
        Junk values must be left untouched so the report keeps surfacing them."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["1", "2", "3", "4", "5", "6", "7"],
                "cep": [
                    "1005010",
                    "01005010",
                    "13045000",
                    "0",
                    "       0",
                    "0000ABCD",
                    None,
                ],
            }
        )

        result = transform(df, "ESTABELE")

        assert result["cep"][0] == "01005010"
        assert result["cep"][1] == "01005010"
        assert result["cep"][2] == "13045000"
        assert result["cep"][3] == "0"
        assert result["cep"][4] == "       0"
        assert result["cep"][5] == "0000ABCD"
        assert result["cep"][6] is None

    def test_transform_regime_tributario_normalizes_cnpj_and_scp(self) -> None:
        """ECF cnpj masks are stripped, cnpj_basico is sliced, and short numeric SCPs are zero-padded."""
        df = pl.DataFrame(
            {
                "ano": [" 2024 ", "2023", "2022", "2021"],
                "cnpj": [
                    "00.000.049/0001-44",
                    "12.abc.678/0001-99",
                    "00.394.460/0058-87",
                    "11.222.333/0001-81",
                ],
                "cnpj_da_scp": [
                    "0",
                    None,
                    "3477793000122",
                    "00.394.460/0058-87",
                ],
                "forma_de_tributacao": [
                    " LUCRO REAL ",
                    "LUCRO PRESUMIDO",
                    "LUCRO ARBITRADO",
                    "ISENTO DO IRPJ",
                ],
                "quantidade_de_escrituracoes": [" 1 ", "2", "1", "1"],
            }
        )

        result = transform(df, "REGIMETRIBUTARIOCSV")

        assert result.columns == [
            "ano",
            "cnpj",
            "cnpj_basico",
            "cnpj_da_scp",
            "forma_de_tributacao",
            "quantidade_de_escrituracoes",
        ]
        assert result["ano"].to_list() == ["2024", "2023", "2022", "2021"]
        assert result["cnpj"].to_list() == [
            "00000049000144",
            "12ABC678000199",
            "00394460005887",
            "11222333000181",
        ]
        assert result["cnpj_basico"].to_list() == ["00000049", "12ABC678", "00394460", "11222333"]
        assert result["cnpj_da_scp"].to_list() == [
            "0",
            "0",
            "03477793000122",
            "00394460005887",
        ]
        assert result["forma_de_tributacao"].to_list() == [
            "LUCRO REAL",
            "LUCRO PRESUMIDO",
            "LUCRO ARBITRADO",
            "ISENTO DO IRPJ",
        ]
        assert result["quantidade_de_escrituracoes"].to_list() == ["1", "2", "1", "1"]

    def test_transform_regime_tributario_derives_basico_from_cnpj_alone(self) -> None:
        df = pl.DataFrame({"cnpj": ["12.abc.678/0001-99"]})

        result = transform(df, "REGIMETRIBUTARIOCSV")

        assert result.to_dicts() == [{"cnpj": "12ABC678000199", "cnpj_basico": "12ABC678"}]

    def test_transform_regime_tributario_without_identifiers(self) -> None:
        df = pl.DataFrame({"ano": [" 2024 "], "forma_de_tributacao": [" LUCRO REAL "]})

        result = transform(df, "REGIMETRIBUTARIOCSV")

        assert result.to_dicts() == [{"ano": "2024", "forma_de_tributacao": "LUCRO REAL"}]


class TestSocioId:
    """socio_id is a deterministic UUID over the canonical identity tuple.

    The masked CPF in cnpj_cpf_do_socio is not unique inside a company
    (issue #78), so the table PK is socio_id, not the old triple.
    """

    @staticmethod
    def _make_df(rows: list[tuple[str, str, str | None, str | None, str]]) -> pl.DataFrame:
        return pl.DataFrame(
            {
                "cnpj_basico": [r[0] for r in rows],
                "identificador_de_socio": [r[1] for r in rows],
                "nome_socio": [r[2] for r in rows],
                "cnpj_cpf_do_socio": [r[3] for r in rows],
                "qualificacao_do_socio": ["22"] * len(rows),
                "data_entrada_sociedade": [r[4] for r in rows],
                "pais": [None] * len(rows),
                "representante_legal": [None] * len(rows),
                "nome_do_representante": [None] * len(rows),
                "qualificacao_do_representante_legal": [None] * len(rows),
                "faixa_etaria": ["0"] * len(rows),
            }
        )

    def test_old_triple_collision_yields_distinct_socio_ids(self) -> None:
        """Two partners sharing the masked-CPF triple but with different names
        must produce different socio_id. This is the 2026-05 case from #78."""
        df = self._make_df(
            [
                ("01654767", "2", "ALICE SILVA", "***909016**", "20200101"),
                ("01654767", "2", "BOB SOUZA", "***909016**", "20200101"),
            ]
        )

        result = transform(df, "SOCIOCSV")

        assert result["socio_id"][0] != result["socio_id"][1]

    def test_name_casing_and_whitespace_canonicalize(self) -> None:
        """RFB cosmetic name jitter (case, double spaces) must not churn the key."""
        df = self._make_df(
            [
                ("12345678", "2", "ALICE  SILVA", "***123456**", "20200101"),
                ("12345678", "2", "alice silva", "***123456**", "20200101"),
            ]
        )

        result = transform(df, "SOCIOCSV")

        assert result["socio_id"][0] == result["socio_id"][1]

    def test_qualificacao_change_keeps_socio_id_stable(self) -> None:
        """qualificacao_do_socio is an updateable attribute, not identity.
        A partner whose qualification changes between months must upsert,
        not create a ghost row."""
        df = self._make_df(
            [
                ("12345678", "2", "ALICE SILVA", "***123456**", "20200101"),
                ("12345678", "2", "ALICE SILVA", "***123456**", "20200101"),
            ]
        )
        df = df.with_columns(pl.Series("qualificacao_do_socio", ["22", "49"]))

        result = transform(df, "SOCIOCSV")

        assert result["socio_id"][0] == result["socio_id"][1]

    def test_null_name_is_distinct_from_other_partners(self) -> None:
        """A row with NULL nome_socio must get a valid socio_id and not
        collide with a sibling partner under the same masked CPF."""
        df = self._make_df(
            [
                ("12345678", "2", None, "***123456**", "20200101"),
                ("12345678", "2", "ALICE SILVA", "***123456**", "20200101"),
            ]
        )

        result = transform(df, "SOCIOCSV")

        assert result["socio_id"][0] is not None
        assert result["socio_id"][0] != result["socio_id"][1]

    def test_raw_nome_socio_unchanged(self) -> None:
        """Canonicalization runs only against the hash input; the raw column
        must not be mutated."""
        df = self._make_df([("12345678", "2", "  ALICE   SILVA  ", "***123456**", "20200101")])

        result = transform(df, "SOCIOCSV")

        assert result["nome_socio"][0] == "  ALICE   SILVA  "

    def test_socio_id_is_uuid_string(self) -> None:
        df = self._make_df([("12345678", "2", "ALICE SILVA", "***123456**", "20200101")])

        result = transform(df, "SOCIOCSV")

        ids: list[object] = result["socio_id"].to_list()
        assert isinstance(ids[0], str)
        uuid.UUID(ids[0])

    @pytest.mark.parametrize(
        "name", ["", "alice", "ação café", "𐐨", "long" * 10_000], ids=["empty", "ascii", "accents", "unicode", "long"]
    )
    def test_preserves_existing_uuid_values(self, name: str) -> None:
        df = self._make_df([("12345678", "2", name, "***123456**", "20200101")])
        payload = "\x1f".join(["12345678", "2", "***123456**", name, "20200101"])
        expected = str(uuid.UUID(bytes=hashlib.blake2b(payload.encode("utf-8"), digest_size=16).digest()))

        assert transform(df, "SOCIOCSV")["socio_id"][0] == expected


class TestValidate:
    """Test validate function for format validation."""

    def test_validate_cnpj_basico_format(self, caplog: pytest.LogCaptureFixture) -> None:
        """cnpj_basico is 8 uppercase alphanumeric chars (0-9, A-Z) from the
        2026-07 alphanumeric CNPJ. Validation logs malformed values but keeps
        raw data (no nullify)."""
        df = pl.DataFrame({"cnpj_basico": ["12345678", "12ABC678", "ABCDEFGH", "1234", "abcd1234", None]})

        with caplog.at_level("WARNING"):
            result = validate(df, "EMPRECSV")

        assert result["cnpj_basico"][0] == "12345678"
        assert result["cnpj_basico"][1] == "12ABC678"
        assert result["cnpj_basico"][2] == "ABCDEFGH"
        assert "cnpj_basico: 2 invalid" in caplog.text
        assert result["cnpj_basico"][3] == "1234"

    def test_validate_cnpj_ordem_alphanumeric(self, caplog: pytest.LogCaptureFixture) -> None:
        """cnpj_ordem is 4 uppercase alphanumeric chars; lowercase/short warn."""
        df = pl.DataFrame({"cnpj_ordem": ["0001", "01DE", "abcd", "12", None]})

        with caplog.at_level("WARNING"):
            result = validate(df, "ESTABELE")

        assert result["cnpj_ordem"][1] == "01DE"
        assert "cnpj_ordem: 2 invalid" in caplog.text

    def test_validate_cnpj_dv_stays_numeric(self, caplog: pytest.LogCaptureFixture) -> None:
        """cnpj_dv remains 2 numeric digits even under alphanumeric CNPJ;
        an alphabetic dv is flagged."""
        df = pl.DataFrame({"cnpj_dv": ["91", "3X", None]})

        with caplog.at_level("WARNING"):
            validate(df, "ESTABELE")

        assert "cnpj_dv: 1 invalid" in caplog.text

    def test_validate_situacao_cadastral(self, caplog: pytest.LogCaptureFixture) -> None:
        """Report unknown situacao_cadastral codes without replacing them."""
        df = pl.DataFrame({"situacao_cadastral": ["02", "08", "99", None]})

        result = validate(df, "ESTABELE")

        assert result["situacao_cadastral"][2] == "99"
        assert "situacao_cadastral: 1 invalid" in caplog.text

    def test_validate_uf(self, caplog: pytest.LogCaptureFixture) -> None:
        """Report unknown UF codes without replacing them."""
        df = pl.DataFrame({"uf": ["SP", "RJ", "XX", None]})

        result = validate(df, "ESTABELE")

        assert result["uf"][2] == "XX"
        assert "uf: 1 invalid" in caplog.text

    def test_validate_opcao_simples(self, caplog: pytest.LogCaptureFixture) -> None:
        """Report unknown Simples option codes without replacing them."""
        df = pl.DataFrame({"opcao_pelo_simples": ["S", "N", "X", None]})

        result = validate(df, "SIMPLESCSV")

        assert result["opcao_pelo_simples"][2] == "X"
        assert "opcao_pelo_simples: 1 invalid" in caplog.text

    def test_validate_identificador_socio(self, caplog: pytest.LogCaptureFixture) -> None:
        """Report unknown socio identifiers without replacing them."""
        df = pl.DataFrame({"identificador_de_socio": ["1", "2", "3", "9"]})

        result = validate(df, "SOCIOCSV")

        assert result["identificador_de_socio"][3] == "9"
        assert "identificador_de_socio: 1 invalid" in caplog.text

    def test_validate_invalid_date_format_nullified(self) -> None:
        """Test that dates with invalid format (not YYYYMMDD) are nullified."""
        df = pl.DataFrame({"data_situacao_cadastral": ["20230101", "2023-01-01", "INVALID", None]})

        result = validate(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] == "20230101"
        assert result["data_situacao_cadastral"][1] is None
        assert result["data_situacao_cadastral"][2] is None
        assert result["data_situacao_cadastral"][3] is None

    def test_validate_date_invalid_month_day(self) -> None:
        """Test that dates with invalid month/day are nullified."""
        df = pl.DataFrame({"data_situacao_cadastral": ["20231301", "20230132", "20230615"]})

        result = validate(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None
        assert result["data_situacao_cadastral"][1] is None
        assert result["data_situacao_cadastral"][2] == "20230615"

    def test_validate_date_impossible_calendar_dates(self) -> None:
        """Test that impossible calendar dates (Feb 30, Apr 31) are nullified."""
        df = pl.DataFrame({"data_situacao_cadastral": ["20230229", "20230431", "20240230", "20240229", "20230115"]})

        result = validate(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None
        assert result["data_situacao_cadastral"][1] is None
        assert result["data_situacao_cadastral"][2] is None
        assert result["data_situacao_cadastral"][3] == "20240229"
        assert result["data_situacao_cadastral"][4] == "20230115"

    def test_validate_date_future_nullified(self) -> None:
        """Test that future dates are nullified."""
        df = pl.DataFrame({"data_situacao_cadastral": ["29991231", "20230101"]})

        result = validate(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None
        assert result["data_situacao_cadastral"][1] == "20230101"

    def test_validate_scheduled_exclusion_dates_kept(self) -> None:
        """Simples/MEI exclusions are scheduled ahead (e.g. year end), so future dates are real."""
        df = pl.DataFrame(
            {
                "data_opcao_pelo_simples": ["29991231"],
                "data_exclusao_do_simples": ["29991231"],
                "data_exclusao_do_mei": ["29991231"],
            }
        )

        result = validate(df, "SIMPLESCSV")

        assert result["data_opcao_pelo_simples"][0] is None
        assert result["data_exclusao_do_simples"][0] == "29991231"
        assert result["data_exclusao_do_mei"][0] == "29991231"

    def test_validate_date_before_1900_nullified(self) -> None:
        """Test that dates before 1900 are nullified."""
        df = pl.DataFrame({"data_situacao_cadastral": ["18501231", "19000101"]})

        result = validate(df, "ESTABELE")

        assert result["data_situacao_cadastral"][0] is None
        assert result["data_situacao_cadastral"][1] == "19000101"

    def test_validate_valid_data_passes(self) -> None:
        """Test that valid data passes through unchanged."""
        df = pl.DataFrame(
            {
                "cnpj_basico": ["12345678"],
                "natureza_juridica": ["2135"],
                "qualificacao_responsavel": ["50"],
                "capital_social": ["1000.00"],
                "porte": ["01"],
                "ente_federativo_responsavel": [None],
            }
        )

        result = validate(df, "EMPRECSV")

        assert result.equals(df)

    def test_validate_regime_tributario_rules(self, caplog: pytest.LogCaptureFixture) -> None:
        """Report malformed ECF fields without mutating or dropping them."""
        df = pl.DataFrame(
            {
                "ano": ["2024", "24"],
                "cnpj": ["00000049000144", "1234"],
                "cnpj_basico": ["00000049", "1234"],
                "cnpj_da_scp": ["0", "INVALID_SCP"],
                "forma_de_tributacao": ["LUCRO REAL", "LUCRO PRESUMIDO"],
                "quantidade_de_escrituracoes": ["1", "0"],
            }
        )

        with caplog.at_level("WARNING"):
            result = validate(df, "REGIMETRIBUTARIOCSV")

        assert result.equals(df)
        assert "ano: 1 invalid" in caplog.text
        assert "cnpj: 1 invalid" in caplog.text
        assert "cnpj_basico: 1 invalid" in caplog.text
        assert "cnpj_da_scp: 1 invalid" in caplog.text
        assert "quantidade_de_escrituracoes: 1 invalid" in caplog.text


class TestConvertEncoding:
    """Test encoding conversion from ISO-8859-1 to UTF-8."""

    def test_converts_iso_to_utf8(self, tmp_path: Path) -> None:
        """Test that ISO-8859-1 content is correctly converted to UTF-8."""
        iso_content = "São Paulo;Empresa Ltda;Açúcar\nRio de Janeiro;Comércio;Café"
        iso_file = tmp_path / "test.csv"
        iso_file.write_text(iso_content, encoding="ISO-8859-1")

        utf8_file = convert_encoding(iso_file)

        try:
            result = utf8_file.read_text(encoding="UTF-8")
            assert "São Paulo" in result
            assert "Açúcar" in result
            assert "Café" in result
        finally:
            utf8_file.unlink(missing_ok=True)

    def test_preserves_all_lines_during_encoding_conversion(self, tmp_path: Path) -> None:
        """Encoding conversion preserves every line of a multi-line file."""
        iso_file = tmp_path / "large.csv"
        content = "data;value\n" * 10000
        iso_file.write_text(content, encoding="ISO-8859-1")

        utf8_file = convert_encoding(iso_file)

        try:
            result = utf8_file.read_text(encoding="UTF-8")
            assert result.count("\n") == 10000
        finally:
            utf8_file.unlink(missing_ok=True)

    def test_cleans_up_temp_file_on_read_error(self, tmp_path: Path) -> None:
        """Temp file should be deleted if the source file can't be read."""
        missing_file = tmp_path / "nonexistent.csv"
        temp_file = tmp_path / "leaked.utf8.csv"

        with patch(
            "processor.tempfile.mkstemp",
            return_value=(os.open(str(temp_file), os.O_CREAT | os.O_WRONLY), str(temp_file)),
        ):
            with pytest.raises(FileNotFoundError):
                convert_encoding(missing_file)

        assert not temp_file.exists()


class TestProcessFile:
    """Test process_file function for batch processing."""

    @pytest.mark.parametrize("typed", [False, True])
    def test_preserves_company_name_accents(self, tmp_path: Path, typed: bool) -> None:
        source = tmp_path / "EMPRECSV.csv"
        source.write_text(
            '"12345678";"AÇÚCAR COMÉRCIO LTDA";"2062";"49";"100,00";"01";""\n',
            encoding="ISO-8859-1",
        )

        results = list(process_file(source, typed=typed))

        assert len(results) == 1
        df, table_name, _columns = results[0]
        assert table_name == "empresas"
        assert df["razao_social"].to_list() == ["AÇÚCAR COMÉRCIO LTDA"]

    def test_skips_unknown_file_type(self, tmp_path: Path) -> None:
        """Test that unknown file types are skipped with no output."""
        unknown_file = tmp_path / "UNKNOWN_FILE.csv"
        unknown_file.write_text("data;value", encoding="ISO-8859-1")

        results = list(process_file(unknown_file))

        assert results == []

    def test_handles_empty_csv(self, tmp_path: Path) -> None:
        """Test that empty CSV files are handled gracefully."""
        empty_file = tmp_path / "CNAECSV.csv"
        empty_file.write_text("", encoding="ISO-8859-1")

        results = list(process_file(empty_file))

        assert results == []

    def test_processes_valid_csv_in_batches(self, tmp_path: Path) -> None:
        """Test that valid CSV is processed and yields correct data."""
        cnae_file = tmp_path / "CNAECSV.csv"
        content = "0111301;Cultivo de arroz\n0111302;Cultivo de milho\n0111303;Cultivo de trigo"
        cnae_file.write_text(content, encoding="ISO-8859-1")

        results = list(process_file(cnae_file, batch_size=100))

        assert len(results) == 1
        df, table_name, _columns = results[0]
        assert table_name == "cnaes"
        assert len(df) == 3
        assert _columns == ["codigo", "descricao"]

    def test_processes_simples_file(self, tmp_path: Path) -> None:
        """Test that SIMPLES files are processed correctly."""
        simples_file = tmp_path / "F.K03200$W.SIMPLES.CSV.D51213"
        content = "12345678;S;20200101;0;N;0;0"
        simples_file.write_text(content, encoding="ISO-8859-1")

        results = list(process_file(simples_file))

        assert len(results) == 1
        df, table_name, _columns = results[0]
        assert table_name == "dados_simples"
        assert df["data_exclusao_do_simples"][0] is None

    def test_cleans_up_temp_file(self, tmp_path: Path) -> None:
        """Test that temporary UTF-8 file is deleted after processing."""
        cnae_file = tmp_path / "CNAECSV.csv"
        cnae_file.write_text("0111301;Test", encoding="ISO-8859-1")

        temp_dir = Path(tempfile.gettempdir())
        utf8_files_before = len(list(temp_dir.glob("*.utf8.csv")))

        list(process_file(cnae_file))

        utf8_files_after = len(list(temp_dir.glob("*.utf8.csv")))
        assert utf8_files_after == utf8_files_before

    def test_preserves_rows_with_small_requested_batch_size(self, tmp_path: Path) -> None:
        """All rows survive regardless of how Polars groups the requested batches."""
        cnae_file = tmp_path / "CNAECSV.csv"
        rows = [f"{i:07d};Descrição {i}" for i in range(150)]
        cnae_file.write_text("\n".join(rows), encoding="ISO-8859-1")

        results = list(process_file(cnae_file, batch_size=50))

        total_rows = sum(len(df) for df, _, _ in results)
        assert total_rows == 150
        assert len(results) >= 1

    @pytest.mark.parametrize("typed", [False, True])
    def test_processes_ecf_csv_with_header_and_keeps_source_file(self, tmp_path: Path, typed: bool) -> None:
        """ECF CSVs are UTF-8 comma-delimited with a header row and must not be deleted after reading."""
        ecf_file = tmp_path / "Lucro Presumido 2024.csv"
        ecf_file.write_text(
            "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n"
            "2024,00.000.049/0001-44,0,LUCRO PRESUMIDO,1\n"
            "2024,00.394.460/0058-87,3477793000122,LUCRO PRESUMIDO,2\n",
            encoding="utf-8",
        )

        results = list(process_file(ecf_file, typed=typed))

        assert ecf_file.exists()
        assert len(results) == 1
        df, table_name, columns = results[0]
        assert table_name == "regimes_tributarios"
        assert columns == [
            "ano",
            "cnpj",
            "cnpj_basico",
            "cnpj_da_scp",
            "forma_de_tributacao",
            "quantidade_de_escrituracoes",
        ]
        assert df.columns == columns
        assert df["cnpj"].to_list() == ["00000049000144", "00394460005887"]
        assert df["cnpj_basico"].to_list() == ["00000049", "00394460"]
        assert df["cnpj_da_scp"].to_list() == ["0", "03477793000122"]
        if typed:
            assert df["ano"].dtype == pl.Int32
            assert df["quantidade_de_escrituracoes"].dtype == pl.Int32
            assert df["ano"].to_list() == [2024, 2024]
            assert df["quantidade_de_escrituracoes"].to_list() == [1, 2]
        else:
            assert df["ano"].dtype == pl.Utf8
            assert df["quantidade_de_escrituracoes"].dtype == pl.Utf8
            assert df["ano"].to_list() == ["2024", "2024"]
            assert df["quantidade_de_escrituracoes"].to_list() == ["1", "2"]

    def test_handles_header_only_ecf_csv(self, tmp_path: Path) -> None:
        """An ECF CSV containing only the header row yields no batches."""
        ecf_file = tmp_path / "Lucro Real.csv"
        ecf_file.write_text(
            "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n",
            encoding="utf-8",
        )

        results = list(process_file(ecf_file))

        assert results == []
        assert ecf_file.exists()

    def test_handles_empty_ecf_csv(self, tmp_path: Path) -> None:
        """An empty ECF CSV yields no batches without raising layout drift."""
        ecf_file = tmp_path / "imunes-e-isentas-2025.csv"
        ecf_file.write_text("", encoding="utf-8")

        results = list(process_file(ecf_file))

        assert results == []
        assert ecf_file.exists()

    @pytest.mark.parametrize("typed", [False, True])
    def test_processes_detailed_pipe_imunes_e_isentas_csv(self, tmp_path: Path, typed: bool) -> None:
        """12-column pipe-delimited Imunes e Isentas files map to regimes_tributarios and count filings."""
        ecf_file = tmp_path / "imunes-e-isentas-2019-2020.csv"
        ecf_file.write_text(
            "\ufeffcnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|"
            "cod_tipo_entidade|tipo_entidade|sit_especial|cnae|cod_nat|f0000_ano\n"
            '20.314.256/0001-80|CLUBE "SEMPRE AMIGOS|0|01/01/2020|30/06/2020|IMUNE DE IRPJ|'
            "4|ASSOCIACAO CIVIL|CISAO PARCIAL|9491000|3220|2020\n"
            '20.314.256/0001-80|CLUBE "SEMPRE AMIGOS|0|01/07/2020|31/12/2020|IMUNE DE IRPJ|'
            "4|ASSOCIACAO CIVIL|NORMAL (SEM OCORRENCIA DE SITUACAO ESPECIAL OU EVENTO)|9491000|3220|2020\n"
            "33.468.736/0001-48|UNIDADE ESCOLAR|3477793000122|15/04/2019|31/12/2019|ISENTO DO IRPJ|"
            "2|EDUCACIONAL|NORMAL (SEM OCORRENCIA DE SITUACAO ESPECIAL OU EVENTO)|8550301|3999|2019\n",
            encoding="utf-8",
        )

        results = list(process_file(ecf_file, batch_size=1, typed=typed))

        assert ecf_file.exists()
        assert len(results) == 2
        assert all(table == "regimes_tributarios" for _, table, _ in results)
        df = pl.concat([batch for batch, _, _ in results])
        assert df.columns == [
            "ano",
            "cnpj",
            "cnpj_basico",
            "cnpj_da_scp",
            "forma_de_tributacao",
            "quantidade_de_escrituracoes",
        ]
        assert df["cnpj"].to_list() == ["20314256000180", "33468736000148"]
        assert df["cnpj_basico"].to_list() == ["20314256", "33468736"]
        assert df["cnpj_da_scp"].to_list() == ["0", "03477793000122"]
        assert df["forma_de_tributacao"].to_list() == ["IMUNE DE IRPJ", "ISENTO DO IRPJ"]
        if typed:
            assert df["ano"].to_list() == [2020, 2019]
            assert df["quantidade_de_escrituracoes"].to_list() == [2, 1]
            assert df["ano"].dtype == pl.Int32
            assert df["quantidade_de_escrituracoes"].dtype == pl.Int32
        else:
            assert df["ano"].to_list() == ["2020", "2019"]
            assert df["quantidade_de_escrituracoes"].to_list() == ["2", "1"]

    def test_handles_header_only_detailed_pipe_ecf_csv(self, tmp_path: Path) -> None:
        ecf_file = tmp_path / "imunes-e-isentas-2025.csv"
        ecf_file.write_text(
            "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|"
            "cod_tipo_entidade|tipo_entidade|sit_especial|cnae|cod_nat|f0000_ano\n",
            encoding="utf-8",
        )

        assert list(process_file(ecf_file)) == []


class TestTypedCasts:
    """apply_typed_casts brings Parquet output to type-parity with Postgres.

    Date cleanup and decimal normalization precede these casts in the
    pipeline. Numeric casts do not enforce domain membership.
    """

    def test_dates_cast_to_polars_date_for_estabele(self) -> None:
        df = pl.DataFrame(
            {
                "data_situacao_cadastral": ["20240315", None],
                "data_inicio_atividade": ["20200101", "19991231"],
                "data_situacao_especial": [None, None],
            }
        )
        out = apply_typed_casts(df, "ESTABELE")
        assert out["data_situacao_cadastral"].dtype == pl.Date
        assert out["data_inicio_atividade"].dtype == pl.Date
        assert out["data_situacao_especial"].dtype == pl.Date
        assert out["data_situacao_cadastral"][1] is None

    def test_dates_cast_for_simples_and_socios(self) -> None:
        simples = pl.DataFrame(
            {
                "data_opcao_pelo_simples": ["20200101"],
                "data_exclusao_do_simples": [None],
                "data_opcao_pelo_mei": ["20210601"],
                "data_exclusao_do_mei": [None],
            }
        )
        socios = pl.DataFrame({"data_entrada_sociedade": ["20180515"]})
        assert apply_typed_casts(simples, "SIMPLESCSV")["data_opcao_pelo_simples"].dtype == pl.Date
        assert apply_typed_casts(socios, "SOCIOCSV")["data_entrada_sociedade"].dtype == pl.Date

    def test_capital_social_cast_to_float64(self) -> None:
        df = pl.DataFrame({"capital_social": ["1234567.89", "0", None]})
        out = apply_typed_casts(df, "EMPRECSV")
        assert out["capital_social"].dtype == pl.Float64
        assert out["capital_social"][0] == 1234567.89
        assert out["capital_social"][1] == 0.0
        assert out["capital_social"][2] is None

    def test_identificador_matriz_filial_cast_to_int32(self) -> None:
        df = pl.DataFrame({"identificador_matriz_filial": ["1", "2", None]})
        out = apply_typed_casts(df, "ESTABELE")
        assert out["identificador_matriz_filial"].dtype == pl.Int32
        assert out["identificador_matriz_filial"][0] == 1
        assert out["identificador_matriz_filial"][1] == 2
        assert out["identificador_matriz_filial"][2] is None

    def test_regime_tributario_numeric_columns_cast_to_int32(self) -> None:
        df = pl.DataFrame({"ano": ["2024", None], "quantidade_de_escrituracoes": ["1", "3"]})
        out = apply_typed_casts(df, "REGIMETRIBUTARIOCSV")
        assert out["ano"].dtype == pl.Int32
        assert out["quantidade_de_escrituracoes"].dtype == pl.Int32
        assert out["ano"].to_list() == [2024, None]
        assert out["quantidade_de_escrituracoes"].to_list() == [1, 3]

    @pytest.mark.parametrize(("column", "value"), [("ano", 2024), ("quantidade_de_escrituracoes", 3)])
    def test_regime_tributario_casts_numeric_columns_independently(self, column: str, value: int) -> None:
        df = pl.DataFrame({column: [str(value)]})

        out = apply_typed_casts(df, "REGIMETRIBUTARIOCSV")

        assert out.schema == {column: pl.Int32}
        assert out[column].to_list() == [value]

    def test_noop_on_reference_table(self) -> None:
        """Reference tables have no date or numeric columns to cast."""
        df = pl.DataFrame({"codigo": ["0111301"], "descricao": ["Cultivo de arroz"]})
        out = apply_typed_casts(df, "CNAECSV")
        assert out["codigo"].dtype == pl.Utf8
        assert out["descricao"].dtype == pl.Utf8

    def test_handles_all_null_date_column(self) -> None:
        """All-null columns supplied as pl.Null must cast without string operations."""
        df = pl.DataFrame(
            {
                "data_situacao_cadastral": ["20240101"],
                "data_inicio_atividade": ["20200101"],
                "data_situacao_especial": pl.Series([None], dtype=pl.Null),
            }
        )
        out = apply_typed_casts(df, "ESTABELE")
        assert out["data_situacao_cadastral"].dtype == pl.Date
        assert out["data_inicio_atividade"].dtype == pl.Date
        assert out["data_situacao_especial"].dtype == pl.Date
        assert out["data_situacao_especial"][0] is None


class TestProcessFileTypedFlag:
    """typed=True end-to-end through process_file."""

    def test_default_keeps_strings(self, tmp_path: Path) -> None:
        """Default behavior (typed=False) preserves backward compat for v1.x
        Parquet consumers who already wrote queries against string columns."""
        simples_file = tmp_path / "F.K03200$W.SIMPLES.CSV.D51213"
        simples_file.write_text("12345678;S;20200101;0;N;0;0", encoding="ISO-8859-1")

        results = list(process_file(simples_file))
        df, _, _ = results[0]
        assert df["data_opcao_pelo_simples"].dtype == pl.Utf8

    def test_typed_flag_casts_dates(self, tmp_path: Path) -> None:
        simples_file = tmp_path / "F.K03200$W.SIMPLES.CSV.D51213"
        simples_file.write_text("12345678;S;20200101;0;N;0;0", encoding="ISO-8859-1")

        results = list(process_file(simples_file, typed=True))
        df, _, _ = results[0]
        assert df["data_opcao_pelo_simples"].dtype == pl.Date


class TestLayoutDriftDetection:
    """Check the first record's width and the ECF header's names and order."""

    def test_matching_layout_passes(self, tmp_path: Path) -> None:
        """A CSV with the expected column count must validate cleanly."""
        f = tmp_path / "good.utf8.csv"
        f.write_text("12345678;S;20200101;0;N;0;0\n", encoding="utf-8")
        check_layout(f, "SIMPLESCSV")

    def test_extra_column_raises(self, tmp_path: Path) -> None:
        """If RFB adds a column, we must fail loudly."""
        f = tmp_path / "drift.utf8.csv"
        f.write_text("12345678;S;20200101;0;N;0;0;EXTRA\n", encoding="utf-8")
        with pytest.raises(LayoutDriftError) as exc:
            check_layout(f, "SIMPLESCSV")
        assert "expected 7" in str(exc.value)
        assert "got 8" in str(exc.value)

    def test_missing_column_raises(self, tmp_path: Path) -> None:
        f = tmp_path / "short.utf8.csv"
        f.write_text("12345678;S;20200101;0;N;0\n", encoding="utf-8")
        with pytest.raises(LayoutDriftError) as exc:
            check_layout(f, "SIMPLESCSV")
        assert "expected 7" in str(exc.value)

    def test_empty_file_does_not_raise(self, tmp_path: Path) -> None:
        """Empty CSV: let Polars' NoDataError handle it, don't claim drift."""
        f = tmp_path / "empty.utf8.csv"
        f.write_text("", encoding="utf-8")
        check_layout(f, "SIMPLESCSV")

    def test_process_file_aborts_on_drift(self, tmp_path: Path) -> None:
        """End-to-end: process_file must fail BEFORE yielding any batch
        when the source layout doesn't match."""
        bad = tmp_path / "F.K03200$W.SIMPLES.CSV.D51213"
        bad.write_text("12345678;S;20200101;0;N;0;0;BOGUS\n", encoding="ISO-8859-1")
        with pytest.raises(LayoutDriftError):
            list(process_file(bad))

    def test_ecf_layout_drift_raises_on_comma_delimited_header(self, tmp_path: Path) -> None:
        """ECF CSVs use comma delimiter and expect 5 columns."""
        bad_ecf = tmp_path / "Lucro Real.csv"
        bad_ecf.write_text(
            "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes,extra\n",
            encoding="utf-8",
        )
        with pytest.raises(LayoutDriftError) as exc:
            list(process_file(bad_ecf))
        assert "expected 5" in str(exc.value)
        assert "got 6" in str(exc.value)

    def test_ecf_layout_drift_raises_on_unexpected_pipe_delimited_header(self, tmp_path: Path) -> None:
        """Pipe-delimited ECF CSVs must match the 12-column Imunes e Isentas header."""
        bad_ecf = tmp_path / "imunes-e-isentas-2025.csv"
        bad_ecf.write_text("cnpj|razao_social|cod_scp|f0000_ano\n", encoding="utf-8")
        with pytest.raises(LayoutDriftError, match="expected 12 pipe-delimited columns"):
            list(process_file(bad_ecf))

    def test_check_layout_accepts_both_ecf_formats(self, tmp_path: Path) -> None:
        standard = tmp_path / "Lucro Real.csv"
        standard.write_text("ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n", encoding="utf-8")
        detailed = tmp_path / "imunes-e-isentas-2025.csv"
        detailed.write_text(
            "cnpj|razao_social|cod_scp|dt_ini|dt_fin|forma_trib|"
            "cod_tipo_entidade|tipo_entidade|sit_especial|cnae|cod_nat|f0000_ano\n",
            encoding="utf-8",
        )

        check_layout(standard, "REGIMETRIBUTARIOCSV")
        check_layout(detailed, "REGIMETRIBUTARIOCSV")

    def test_rejects_swapped_ecf_identifiers_before_first_batch(self, tmp_path: Path) -> None:
        source = tmp_path / "Lucro Real.csv"
        source.write_text(
            "ano,cnpj_da_scp,cnpj,forma_de_tributacao,quantidade_de_escrituracoes\n"
            "2024,22222222000122,11111111000111,LUCRO REAL,1\n",
            encoding="utf-8",
        )
        with pytest.raises(LayoutDriftError, match="cnpj_da_scp"):
            next(process_file(source))

    def test_accepts_ecf_header_with_bom_mixed_case_and_whitespace(self, tmp_path: Path) -> None:
        source = tmp_path / "Lucro Real.csv"
        source.write_text(
            '" ANO ",CNPJ,Cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n'
            "2024,11111111000111,22222222000122,LUCRO REAL,1\n",
            encoding="utf-8-sig",
        )

        df, _, _ = next(process_file(source))

        assert df["cnpj_basico"].to_list() == ["11111111"]
        assert df["cnpj_da_scp"].to_list() == ["22222222000122"]


def test_ecf_rejects_short_company_identifier_before_deriving_root(tmp_path: Path) -> None:
    path = tmp_path / "Lucro Real.csv"
    path.write_text(
        "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\n2024,1234567800011,0,LUCRO REAL,1\n"
    )
    with pytest.raises(ValueError, match="Invalid ECF CNPJ"):
        next(process_file(path))


@pytest.mark.parametrize(
    ("invalid", "reason"),
    [
        ("00000006;Incomplete", "expected 7 columns, got 2"),
        ("00000006;Extra;1;2;3;4;5;6", "expected 7 columns, got 8"),
        ('00000006;"Open;1;2;3;4;5', "unexpected end"),
        ('00000006;"Bad"x;1;2;3;4;5', "expected after"),
        ('00000006;Bad"x;1;2;3;4;5', "quote in unquoted field"),
        ('00000006;Bad"x";1;2;3;4;5', "quote in unquoted field"),
    ],
)
def test_rejects_later_structural_errors_before_yielding(tmp_path: Path, invalid: str, reason: str) -> None:
    path = tmp_path / "0.EMPRECSV.csv"
    good = '00000001;"Açúcar; ""Brasil""\nLtda";2062;49;10,00;03;\n'
    path.write_text(good * 100 + invalid, encoding="iso-8859-1")
    with pytest.raises(LayoutDriftError) as exc:
        next(process_file(path, batch_size=1))
    assert path.name in str(exc.value)
    assert "record 101" in str(exc.value)
    assert reason in str(exc.value)


def test_quoted_delimiters_multiline_names_and_trailing_empty_fields(tmp_path: Path) -> None:
    path = tmp_path / "0.EMPRECSV.csv"
    path.write_text('00000001;"Açúcar; ""Brasil""\nLtda";2062;49;10,00;03;\n', encoding="iso-8859-1")
    frame, _, _ = next(process_file(path))
    assert frame["razao_social"].to_list() == ['Açúcar; "Brasil"\nLtda']
    assert frame["ente_federativo_responsavel"].to_list() == [None]


@pytest.mark.parametrize("detailed", [False, True])
def test_rejects_short_ecf_records_after_valid_header(tmp_path: Path, detailed: bool) -> None:
    from file_types import COLUMNS, ECF_DETAILED_COLUMNS

    path = tmp_path / "Lucro Real.csv"
    fields = ECF_DETAILED_COLUMNS if detailed else COLUMNS["REGIMETRIBUTARIOCSV"]
    delimiter = "|" if detailed else ","
    path.write_text(delimiter.join(fields) + "\n" + delimiter.join(["2024", "11111111000111"]), encoding="utf-8-sig")
    with pytest.raises(LayoutDriftError, match="record 2"):
        next(process_file(path))


@pytest.mark.parametrize("name", ["REGIMETRIBUTARIOCSV.csv", "imunes-e-isentas-2025.csv"])
def test_ecf_rejects_a_header_ending_that_would_swallow_the_first_filing(tmp_path: Path, name: str) -> None:
    path = tmp_path / name
    source = (Path(__file__).parent / "fixtures" / name).read_text(encoding="utf-8")
    path.write_bytes(source.replace("\n", "\r", 1).encode())
    with pytest.raises(LayoutDriftError, match="record 1.*LF or CRLF"):
        next(process_file(path))


def test_standard_ecf_validates_quotes_across_physical_lines(tmp_path: Path) -> None:
    path = tmp_path / "Lucro Real.csv"
    valid = (
        "ano,cnpj,cnpj_da_scp,forma_de_tributacao,quantidade_de_escrituracoes\r\n"
        '2024,11111111000111,0,"LUCRO, ""REAL""\r\nBRASIL",1\r\n'
    )
    path.write_bytes(valid.encode())
    frame, _, _ = next(process_file(path))
    assert frame["forma_de_tributacao"].to_list() == ['LUCRO, "REAL"\r\nBRASIL']
    path.write_bytes((valid + '2024,22222222000122,0,LUCRO"REAL,1\r\n').encode())
    with pytest.raises(LayoutDriftError, match="record 3.*quote in unquoted field"):
        next(process_file(path))
