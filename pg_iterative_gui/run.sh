#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$SCRIPT_DIR"

if ! python3 -c 'import tkinter' 2>/dev/null; then
    echo "Не найден Tkinter. Установите пакет python3-tk." >&2
    exit 1
fi

if ! python3 -c 'import psycopg' 2>/dev/null; then
    echo "Не найден psycopg. Выполните:" >&2
    echo "python3 -m pip install -r \"$SCRIPT_DIR/requirements.txt\"" >&2
    exit 1
fi

exec python3 "$SCRIPT_DIR/pg_iterative_gui.py"
