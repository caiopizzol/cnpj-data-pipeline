#!/bin/sh
set -eu

mkdir -p .verification
report=.verification/mutations.tsv
: > "$report"
target=scripts.data_quality_report.x_cnpj_expected_dv__mutmut_
uv run --frozen mutmut run --max-children 2 "$target*"
uv run --frozen mutmut results --all true > .verification/results.txt
awk -F ':[[:space:]]*' -v target="$target" '
    { sub(/^[[:space:]]+/, "", $1) }
    index($1, target) == 1 {
        print $1 "\t" $2
        total++
        if ($2 != "killed") failed++
    }
    END {
        printf "%d CNPJ mutations, %d undetected or incomplete\n", total, failed > "/dev/stderr"
        if (!total || failed) exit 1
    }
' .verification/results.txt > "$report"
