#!/bin/sh
set -eu
uv run --frozen python scripts/check_python.py
uv run --frozen ruff check .
