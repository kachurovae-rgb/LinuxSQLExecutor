#!/usr/bin/env bash
# Build on Linux with the same architecture and an equal/older glibc than target.
set -euo pipefail

SCRIPT_DIR="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
BUILD_DIR="${BUILD_DIR:-$SCRIPT_DIR/.portable-build}"
VENV_DIR="$BUILD_DIR/venv"
OUTPUT_DIR="$SCRIPT_DIR/portable"

if [[ "$(uname -s)" != "Linux" ]]; then
    echo "Linux-исполняемый файл нужно собирать на Linux." >&2
    exit 1
fi

if ! python3 -c 'import tkinter' 2>/dev/null; then
    echo "На сборочной Linux-машине нужен Python с Tkinter (python3-tk)." >&2
    exit 1
fi

if [[ ! -d "$VENV_DIR" ]]; then
    python3 -m venv "$VENV_DIR"
fi

"$VENV_DIR/bin/python" -m pip install --upgrade pip
"$VENV_DIR/bin/python" -m pip install -r "$SCRIPT_DIR/requirements.txt"
"$VENV_DIR/bin/python" -m pip install 'pyinstaller>=6.0,<7'

mkdir -p "$OUTPUT_DIR"

"$VENV_DIR/bin/python" -m py_compile \
    "$SCRIPT_DIR/pg_iterative_gui.py" \
    "$SCRIPT_DIR/query_engine.py" \
    "$SCRIPT_DIR/aggregate_query.py" \
    "$SCRIPT_DIR/sql_editor.py" \
    "$SCRIPT_DIR/test_execution.py"

"$VENV_DIR/bin/python" -m PyInstaller \
    --noconfirm \
    --clean \
    --onefile \
    --windowed \
    --name PgIterativeGui \
    --distpath "$OUTPUT_DIR" \
    --workpath "$BUILD_DIR/work" \
    --specpath "$BUILD_DIR/spec" \
    "$SCRIPT_DIR/pg_iterative_gui.py"

chmod +x "$OUTPUT_DIR/PgIterativeGui"

echo
echo "Portable-файл готов: $OUTPUT_DIR/PgIterativeGui"
echo "Скопируйте этот один файл на рабочую Linux-машину."
