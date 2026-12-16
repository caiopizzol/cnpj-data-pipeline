import subprocess
from pathlib import Path

import pytest


@pytest.mark.parametrize(
    ("statuses", "exit_code"),
    [
        (["killed"], 0),
        (["killed", "survived"], 1),
        (["no tests", "not checked", "check was interrupted by user"], 1),
        ([], 1),
    ],
)
def test_mutation_gate_reports_complete_cnpj_results(tmp_path: Path, statuses: list[str], exit_code: int) -> None:
    script = Path(__file__).resolve().parents[1] / "scripts/check-mutations.sh"
    target = "scripts.data_quality_report.x_cnpj_expected_dv__mutmut_"
    mutations = [(f"{target}{i}", status) for i, status in enumerate(statuses, 1)]
    results = "    scripts.data_quality_report.x_sample_pct__mutmut_1: not checked\n"
    results += "".join(f"    {name}: {status}\n" for name, status in mutations)
    stub = 'uv() { case "$*" in *"mutmut results"*) cat;; esac; }'
    result = subprocess.run(
        ["sh", "-c", f'{stub}\n. "$1"', "sh", str(script)],
        cwd=tmp_path,
        input=results,
        capture_output=True,
        text=True,
    )
    assert result.returncode == exit_code, result.stderr
    report = tmp_path / ".verification/mutations.tsv"
    assert report.read_text() == "".join(f"{name}\t{status}\n" for name, status in mutations)
