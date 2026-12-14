#!/usr/bin/env bash
set -e

cd "$(dirname "$0")"

if [[ ! -x .venv/bin/python ]]; then
  echo "ERROR: Environment not set up. Create .venv and install requirements.txt first." >&2
  exit 1
fi

exec .venv/bin/python download.py
