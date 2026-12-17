"""Only the entry point composes pipeline stages."""

from pathlib import Path

import grimp


def test_pipeline_dependencies_are_one_way() -> None:
    root = Path(__file__).resolve().parents[1]
    modules = {path.stem for path in root.glob("*.py")}
    allowed: dict[str, set[str]] = {
        "main": modules - {"main"},
        "processor": {"file_types"},
        "downloader": {"config", "file_types"},
        "database": set(),
        "monthly_keys": set(),
        "source_store": set(),
        "parquet_writer": set(),
        "file_types": set(),
        "config": set(),
    }
    assert modules == set(allowed)
    graph = grimp.build_graph(*sorted(modules))
    assert graph.modules == modules
    for module, dependencies in allowed.items():
        actual = graph.find_modules_directly_imported_by(module)
        assert actual <= dependencies, f"{module} imports forbidden dependencies {actual - dependencies}"
