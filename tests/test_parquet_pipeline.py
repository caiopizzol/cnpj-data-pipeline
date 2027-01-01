"""Exercise the Parquet pipeline against a local WebDAV source."""

from dataclasses import replace
from pathlib import Path
from threading import Event

import msgspec
import polars as pl
import pyarrow.parquet as pq
import pytest
from polars.testing import assert_frame_equal

from config import Config
from main import main
from parquet_writer import Manifest
from tests.expect import Expect, frame_text, pretty


@pytest.mark.parametrize("workers", [1, 2])
def test_parquet_download_and_retry_match_clean_export(
    expect: Expect,
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
) -> None:
    base_url, fail_second_shard, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    clean = tmp_path / "clean"
    retried = tmp_path / "retried"
    cfg = Config(
        database_url="",
        base_url=base_url,
        share_token="test",
        temp_dir=str(tmp_path / "clean-downloads"),
        output_format="parquet",
        parquet_output_dir=str(clean),
        parquet_typed_output=True,
        process_workers=workers,
        retry_attempts=1,
        retry_delay=0,
        connect_timeout=2,
        read_timeout=2,
        stall_timeout=2,
    )

    main(cfg)
    assert sorted(downloads) == [
        "/2024-01/Cnaes.zip",
        "/2024-01/Empresas0.zip",
        "/2024-01/Empresas1.zip",
    ]
    cnaes = pl.read_parquet(clean / "cnaes.parquet")
    empresas = pl.read_parquet(clean / "empresas.parquet").sort("cnpj_basico")
    expect("exports/typed", pretty(source_files) + "cnaes\n" + frame_text(cnaes) + "empresas\n" + frame_text(empresas))

    cfg = replace(cfg, temp_dir=str(tmp_path / "retry-downloads"), parquet_output_dir=str(retried))
    fail_second_shard.set()
    with pytest.raises(SystemExit) as error:
        main(cfg)
    assert error.value.code == 1
    assert not (retried / "empresas.parquet").exists()
    assert not (retried / "manifest.json").exists()
    assert_frame_equal(pl.read_parquet(retried / "empresas.parquet.partial"), empresas.head(1))
    reference_bytes = (retried / "cnaes.parquet").read_bytes()

    downloads.clear()
    fail_second_shard.clear()
    main(cfg)
    assert sorted(downloads) == ["/2024-01/Empresas0.zip", "/2024-01/Empresas1.zip"]
    assert (retried / "cnaes.parquet").read_bytes() == reference_bytes

    for output in (clean, retried):
        assert sorted(path.name for path in output.iterdir()) == [
            "cnaes.parquet",
            "empresas.parquet",
            "manifest.json",
        ]
        manifest = msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest)
        assert manifest["sourceMonth"] == "2024-01"
        assert manifest["schemaVersion"] == "2"
        for table, expected in (("cnaes", cnaes), ("empresas", empresas)):
            path = output / f"{table}.parquet"
            assert_frame_equal(pl.read_parquet(path).sort(expected.columns[0]), expected)
            with pq.ParquetFile(path) as parquet:
                metadata = parquet.metadata
            assert metadata.num_rows == expected.height
            assert metadata.metadata is not None
            assert metadata.metadata[b"cnpj.sourceMonth"] == b"2024-01"
            assert metadata.metadata[b"cnpj.schemaVersion"] == b"2"
            assert metadata.metadata[b"cnpj.typed"] == b"true"
            assert manifest["tables"][table] == {
                "rows": expected.height,
                "sizeBytes": path.stat().st_size,
                "file": path.name,
            }
        assert set(manifest["tables"]) == {"cnaes", "empresas"}
        assert manifest["totals"] == {
            "rows": 3,
            "files": 2,
            "sizeBytes": sum(path.stat().st_size for path in output.glob("*.parquet")),
        }


@pytest.mark.parametrize("workers", [1, 2])
def test_retry_runs_failed_post_file_command_without_reloading_table(
    source_server: tuple[str, Event, list[str]], tmp_path: Path, monkeypatch: pytest.MonkeyPatch, workers: int
) -> None:
    import subprocess
    from unittest.mock import patch

    base_url, _failure, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    output = tmp_path / "output"
    cfg = Config(
        database_url="",
        base_url=base_url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        output_format="parquet",
        parquet_output_dir=str(output),
        process_workers=workers,
        post_file_command='publish --label "CNPJ sample"',
        retry_delay=0,
    )
    cnaes = output / "cnaes.parquet"
    with patch("main.subprocess.run", side_effect=subprocess.CalledProcessError(1, "publish")):
        with pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
    original = cnaes.read_bytes()
    assert not (output / "manifest.json").exists()
    downloads.clear()
    with patch("main.subprocess.run") as publish:
        main(cfg)
    calls = [call.args[0] for call in publish.call_args_list]
    assert calls.count(["publish", "--label", "CNPJ sample", str(cnaes)]) == 1
    assert ["publish", "--label", "CNPJ sample", str(output / "empresas.parquet")] in calls
    assert cnaes.read_bytes() == original
    assert "/2024-01/Cnaes.zip" not in downloads
    assert (output / "manifest.json").exists()

    previous_output = {path.name: path.read_bytes() for path in output.iterdir()}
    downloads.clear()
    with patch("main.subprocess.run") as publish:
        main(cfg)
    calls = [call.args[0] for call in publish.call_args_list]
    assert sorted(calls) == sorted(
        ["publish", "--label", "CNPJ sample", str(output / f"{table}.parquet")] for table in ("cnaes", "empresas")
    )
    assert downloads == []
    assert {path.name: path.read_bytes() for path in output.iterdir() if path.suffix == ".parquet"} == {
        name: content for name, content in previous_output.items() if name.endswith(".parquet")
    }
    assert (
        msgspec.json.decode((output / "manifest.json").read_bytes(), type=Manifest)["tables"]
        == msgspec.json.decode(previous_output["manifest.json"], type=Manifest)["tables"]
    )


@pytest.mark.parametrize("workers", [1, 2])
def test_new_shard_refreshes_only_its_table(
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    workers: int,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from unittest.mock import patch

    from downloader import RemoteFile

    url, failure, downloads = source_server
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    output = tmp_path / "output"
    cfg = Config(
        database_url="",
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        output_format="parquet",
        parquet_output_dir=str(output),
        process_workers=workers,
        retry_attempts=1,
    )
    with patch("main.Downloader.get_directory_files", return_value=["Cnaes.zip", "Empresas0.zip"]):
        main(cfg)
    path = output / "empresas.parquet"
    manifest = output / "manifest.json"
    previous = path.read_bytes(), manifest.read_bytes()
    assert pl.read_parquet(path).height == 1

    failure.set()
    with pytest.raises(SystemExit) as error:
        main(cfg)
    assert error.value.code == 1
    assert (path.read_bytes(), manifest.read_bytes()) == previous
    failure.clear()
    downloads.clear()
    main(cfg)
    shards = ["/2024-01/Empresas0.zip", "/2024-01/Empresas1.zip"]
    assert sorted(downloads) == shards
    assert sorted(pl.read_parquet(path)["cnpj_basico"].to_list()) == ["00000001", "00000002"]
    assert msgspec.json.decode(manifest.read_bytes(), type=Manifest)["tables"]["empresas"]["rows"] == 2
    downloads.clear()
    main(cfg)
    assert downloads == []

    def revised(file: RemoteFile) -> str:
        return "v2" if file.name == "Empresas1.zip" else ""

    with patch.object(RemoteFile, "version_token", new=property(revised)):
        main(cfg)
        assert sorted(downloads) == shards
        downloads.clear()
        main(cfg)
        assert downloads == []

    previous = path.read_bytes(), manifest.read_bytes()
    for listing in (
        ["Cnaes.zip", "Empresas0.zip"],
        ["Cnaes.zip"],
        ["Cnaes.zip", "Empresas0.zip", "Empresas1.zip", "Empresas0.zip"],
        [],
        ["unknown.zip"],
    ):
        caplog.clear()
        with patch("main.Downloader.get_directory_files", return_value=listing), pytest.raises(SystemExit) as error:
            main(cfg)
        assert error.value.code == 1
        if listing in (["Cnaes.zip", "Empresas0.zip"], ["Cnaes.zip"]):
            assert "empresas.parquet" in caplog.text
            assert "fresh output directory" in caplog.text
            if "Empresas0.zip" in listing:
                assert "missing archives: Empresas1.zip" in caplog.text
        assert downloads == []
        assert (path.read_bytes(), manifest.read_bytes()) == previous


def test_short_second_record_never_publishes_a_table(
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    url, _, _ = source_server
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    monkeypatch.setenv("no_proxy", "127.0.0.1")
    source_files["Empresas0.zip"]["0.EMPRECSV.csv"] += "00000006;Incomplete\n"
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline", "--month", "2024-01"])
    output = tmp_path / "output"
    cfg = Config(
        database_url="",
        base_url=url,
        share_token="test",
        temp_dir=str(tmp_path / "downloads"),
        output_format="parquet",
        parquet_output_dir=str(output),
    )
    with pytest.raises(SystemExit) as error:
        main(cfg)
    assert error.value.code == 1
    assert "0.EMPRECSV.csv" in caplog.text
    assert "record 2" in caplog.text
    assert not (output / "empresas.parquet").exists()
    assert not (output / "manifest.json").exists()


def test_failed_refresh_withdraws_manifest_until_hook_retry(
    source_files: dict[str, dict[str, str]],
    source_server: tuple[str, Event, list[str]],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import patch

    from downloader import RemoteFile

    url, _, downloads = source_server
    monkeypatch.setattr("sys.argv", ["cnpj-pipeline"])
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")
    output = tmp_path / "out"
    cfg = Config(
        database_url="",
        base_url=url,
        temp_dir=str(tmp_path / "temp"),
        output_format="parquet",
        parquet_output_dir=str(output),
    )
    main(cfg)
    manifest = output / "manifest.json"
    assert manifest.is_file()
    ecf = output / "manifest-ecf.json"
    ecf.write_text("unrelated")
    source_files["Cnaes.zip"]["CNAECSV.csv"] += '"0000001";"New"\n'
    cfg = replace(cfg, post_file_command="publish")

    def revised(file: RemoteFile) -> str:
        return "v2" if file.name == "Cnaes.zip" else ""

    def publish(command: list[str], *, check: bool) -> None:
        if command[-1].endswith("cnaes.parquet"):
            raise OSError("hook failed")

    with patch.object(RemoteFile, "version_token", new=property(revised)):
        with patch("main.subprocess.run", side_effect=publish), pytest.raises(SystemExit):
            main(cfg)
        assert pl.read_parquet(output / "cnaes.parquet").height == 2
        assert not manifest.exists()
        assert ecf.read_text() == "unrelated"
        downloads.clear()
        with patch("main.subprocess.run"):
            main(cfg)
        assert downloads == []
        assert msgspec.json.decode(manifest.read_bytes(), type=Manifest)["tables"]["cnaes"]["rows"] == 2
