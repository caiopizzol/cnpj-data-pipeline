#!/bin/sh
set -eu
sh scripts/check-markdown.sh
uv run --frozen python scripts/check_python.py
