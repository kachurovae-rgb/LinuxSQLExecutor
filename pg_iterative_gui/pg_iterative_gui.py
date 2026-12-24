#!/usr/bin/env python3
"""Linux GUI utility for resumable, chunked PostgreSQL queries."""

from __future__ import annotations

import csv
import json
import os
import queue
import re
import sys
import threading
import tkinter as tk
import traceback
from datetime import datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from tkinter import messagebox, scrolledtext, ttk
from typing import Any

from query_engine import (
    QueryBuildError,
    build_chunk_query,
    build_snapshot_query,
    choose_strategy,
    cursor_parameter,
)
from sql_editor import PostgreSqlEditor, sanitize_sql_text

try:
    import psycopg
except ImportError:
    psycopg = None


APP_NAME = "PostgreSQL — итерационные запросы"
# In a PyInstaller onefile build __file__ points to a temporary extraction
# directory. Keep profiles, progress and results beside the executable instead.
if getattr(sys, "frozen", False):
    APP_DIR = Path(sys.executable).resolve().parent
else:
    APP_DIR = Path(__file__).resolve().parent
PROFILES_PATH = APP_DIR / "connections.json"
PROGRESS_PATH = APP_DIR / "query_progress.json"
STATE_VERSION = 3

STRATEGY_HELP = """АВТО
Утилита анализирует SQL и выбирает стратегию. Простая выборка с указанным SQL-курсором переводится в KEYSET. COUNT(*) с указанным SQL-курсором обрабатывается как подсчёт уникальных значений базового курсора через BASE_KEY. SQL с параметрами :last_key и :chunk_size считается CUSTOM_CHUNK. Если безопасно разбить запрос нельзя, выбирается SNAPSHOT и до запуска показывается предупреждение.

KEYSET — построчная выборка по уникальному курсору
В исходный запрос добавляется условие «курсор больше последнего сохранённого значения», сортировка по курсору и ограничение блока. Подходит для SELECT с JOIN и WHERE. Курсор, например t.id, должен быть NOT NULL, сортируемым и уникальным на границе блока. Дополнительная строка считывается для проверки границы: при обнаружении неуникальности прогресс не меняется.

BASE_KEY — уникальные базовые ключи
Предназначен для соединений один-ко-многим и подсчёта уникальных t.id. Значения курсора группируются, поэтому несколько подходящих записей doer дают один базовый id. Для исходного COUNT(*) результатом является количество уникальных ключей. Для исходной выборки сохраняется одна строка на ключ; остальные столбцы не выгружаются. Для всех строк и столбцов соединения используйте KEYSET с уникальным курсором результата или CUSTOM_CHUNK.

CUSTOM_CHUNK — пользовательский шаблон блока
Позволяет использовать WITH, GROUP BY, оконные функции и другой сложный SQL. Запрос обязан содержать :last_key и :chunk_size. Необязательный параметр: :chunk_offset. Каждый непустой результат обязан содержать не NULL поле __chunk_key; следующий вызов получит его как :last_key. Пустой результат завершает выполнение. Необязательное логическое поле __chunk_finished завершает выполнение после текущего блока. Если присутствует __chunk_count, значения суммируются и сохраняется только итог; иначе строки записываются в файл. Служебные поля в выгрузку не попадают. Корректность семантики разбиения обеспечивает автор шаблона.

SNAPSHOT — произвольный SQL одним проходом
Запрос выполняется одним SQL-оператором с одним снапшотом данных. Подходит для глобальных агрегатов, оконных функций, DISTINCT и UNION. Если заданы границы курсора, они добавляются в основной SELECT перед GROUP BY или ORDER BY; для UNION/INTERSECT/EXCEPT их нужно внести вручную. Разбиения на блоки нет, поэтому работа PostgreSQL не сокращается. При SQLSTATE 40001 весь запрос начинается заново. Перед запуском всегда показывается предупреждение."""


STRATEGY_SHORT = {
    "KEYSET": "Выгружает строки небольшими частями и запоминает, на какой записи остановился. Подходит для обычных списков и отчётов, где каждую следующую часть можно начать после предыдущей.",
    "BASE_KEY": "Считает или выгружает объекты, а не их связи. Если одной операции соответствует несколько записей в другой таблице, операция всё равно учитывается только один раз.",
    "CUSTOM_CHUNK": "Позволяет опытному пользователю самому описать, как разделить сложный запрос на части. Подходит, когда запрос имеет особую логику и автоматический вариант не подходит.",
    "SNAPSHOT": "Выполняет весь запрос целиком и получает единую картину данных. Подходит для сложных расчётов, но тяжёлый запрос не ускоряется и при обрыве начинается заново.",
}

STRATEGY_DETAILS = {
    "KEYSET": """Как работает стратегия
Утилита берёт небольшое количество записей, запоминает последнее значение курсора и следующую часть начинает строго после него. При ошибке повторяется только незавершённая часть.

Пример для курсора t.id
Первая часть:
SELECT t.id
FROM tran AS t
WHERE t.kind = 'Cash'
ORDER BY t.id
LIMIT 1000;

Следующая часть:
SELECT t.id
FROM tran AS t
WHERE t.kind = 'Cash'
  AND t.id > 123456789
ORDER BY t.id
LIMIT 1000;

Важно
Курсор должен быть заполнен и однозначно определять порядок. Если на границе части обнаружены одинаковые значения, утилита остановится, чтобы не пропустить строки.""",
    "BASE_KEY": """Как работает стратегия
Сначала формируется часть уникальных базовых ключей. Затем учитываются только сами ключи, а не количество совпадений в связанной таблице.

Пример
Если операция 100 имеет три подходящие записи doer, результат увеличится на 1. Это соответствует подсчёту уникальных t.id.

Упрощённый SQL одной части:
SELECT t.id
FROM tran AS t
JOIN doer AS d ON d.tranid = t.id
WHERE d.partyid = '55'
  AND t.id > 123456789
GROUP BY t.id
ORDER BY t.id
LIMIT 1000;

Для исходного COUNT(*) сохраняется количество уникальных ключей. Для исходной выборки сохраняется одна строка на ключ.""",
    "CUSTOM_CHUNK": """Как работает стратегия
Пользователь сам описывает SQL одной части. Утилита подставляет параметры, выполняет шаблон, запоминает последний __chunk_key и передаёт его следующему вызову как :last_key.

Полный пример: подсчёт уникальных t.id
SELECT
    t.id AS __chunk_key,
    1 AS __chunk_count
FROM tran AS t
JOIN doer AS d ON d.tranid = t.id
WHERE d."role" = 'Phase1Interface'
  AND d.partyid = '55'
  AND (:last_key IS NULL OR t.id > CAST(:last_key AS bigint))
  AND (:start_key IS NULL OR t.id >= CAST(:start_key AS bigint))
  AND (:end_key IS NULL OR t.id <= CAST(:end_key AS bigint))
GROUP BY t.id
ORDER BY t.id
LIMIT :chunk_size;

Как читать этот шаблон
1. При первом вызове :last_key равен NULL, поэтому условие продолжения не отсекает записи. После каждой непустой части утилита берёт __chunk_key из её последней строки и передаёт в следующий вызов.
2. :start_key и :end_key — начальная и конечная границы из интерфейса. Они необязательны: NULL означает отсутствие границы. CAST приведён для числового t.id; для другого типа курсора укажите подходящий тип PostgreSQL.
3. GROUP BY t.id убирает дубли JOIN. Поле __chunk_count = 1 означает, что каждый уникальный t.id увеличивает итог на единицу. Утилита суммирует эти значения и записывает только итоговое число.
4. ORDER BY t.id обязателен для стабильного порядка. LIMIT :chunk_size ограничивает часть значением «Записей на блок».
5. Пустой результат завершает выполнение. Без __chunk_finished после последней непустой части может потребоваться ещё один вызов, который вернёт ноль строк.

Служебные поля результата
__chunk_key — позиция продолжения; обязательна для каждой непустой строки, не должна быть NULL и должна монотонно возрастать;
__chunk_count — необязательное число для суммирования; если его нет, обычные столбцы результата записываются в файл;
__chunk_finished — необязательное логическое поле; TRUE в последней строке завершает выполнение после текущей части.

Дополнительный параметр
:chunk_offset — число строк, возвращённых предыдущими частями. Он нужен только шаблонам, которые сознательно используют OFFSET; в примере выше он не требуется.

Важно
Утилита подставляет значения и сохраняет позицию, но не может проверить смысл пользовательского разбиения. Убедитесь, что каждая запись обрабатывается ровно один раз. Служебные поля __chunk_key, __chunk_count и __chunk_finished в выгрузку не попадают.""", 
    "SNAPSHOT": """Как работает стратегия
PostgreSQL выполняет запрос одним оператором и возвращает результат на одном снапшоте данных. Записей на блок здесь не ограничивает работу сервера: разбиения нет.

Диапазон курсора
Если задана начальная или конечная граница, утилита добавляет условие в основной SELECT. При существующем WHERE используется AND. Условие вставляется перед GROUP BY, HAVING, ORDER BY, LIMIT и другими завершающими конструкциями. Для UNION, INTERSECT и EXCEPT автоматическая вставка отклоняется: границы необходимо указать в каждой части вручную.

Типы значений
String передаётся как текст, Number — как число, Date — как значение даты и времени PostgreSQL. Формат ввода даты: ДД.ММ.ГГГГ ЧЧ:ММ:СС. Время не отбрасывается.

Что учесть
Вся работа выполняется за один проход. При конфликте recovery запрос повторяется с начала с новым снапшотом.""", 
}


def parse_cursor_value(value: str, kind: str, field_name: str) -> tuple[str, Any]:
    value = value.strip()
    if not value:
        return "", None
    if kind == "Number":
        try:
            parsed = Decimal(value)
            if not parsed.is_finite():
                raise InvalidOperation
        except (InvalidOperation, ValueError):
            raise ValueError(
                f"Поле «{field_name}» должно содержать число, например 12345 или 123.45."
            ) from None
        return value, parsed
    if kind == "Date":
        try:
            parsed = datetime.strptime(value, "%d.%m.%Y %H:%M:%S")
            if parsed.strftime("%d.%m.%Y %H:%M:%S") != value:
                raise ValueError
        except ValueError:
            raise ValueError(
                f"Поле «{field_name}» должно содержать дату в формате "
                "ДД.ММ.ГГГГ ЧЧ:ММ:СС, например 24.12.2026 15:30:00."
            ) from None
        return parsed.strftime("%Y-%m-%d %H:%M:%S"), parsed
    return value, value


def normalize_sql(text: str) -> str:
    """Remove whitespace and one optional trailing semicolon."""
    query = text.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    return query


def atomic_write_json(path: Path, value: dict[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temporary, 0o600)
    os.replace(temporary, path)


def write_count_result(path: Path, total_count: int) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        stream.write("count(*)\n")
        stream.write(f"{total_count}\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def completion_report(blocks_completed: int, selected_records: int) -> str:
    return (
        f"Выполнение завершено. Выполнено блоков: {blocks_completed}. "
        f"Отобрано записей: {selected_records}"
    )


def is_recovery_conflict(error: BaseException) -> bool:
    if getattr(error, "sqlstate", None) == "40001":
        return True
    message = str(error).lower()
    return "conflict with recovery" in message or "recovery conflict" in message


def build_snapshot_warning(
    query: str, strategy_reason: str, has_range: bool
) -> str:
    is_count_star = bool(re.search(r"(?is)\bcount\s*\(\s*\*\s*\)", query))
    if is_count_star:
        warning = (
            "Автоматическое разбитие запроса COUNT(*) без использования "
            "SQL-индекса небезопасно и не поддерживается. В этом случае параметр "
            "количества записей на блок не используется.\n"
            "Для разбивки запроса COUNT(*) на блоки используйте SQL-индекс для "
            "текущей таблицы. Например, tran.id для таблицы tran."
        )
    else:
        warning = (
            "Внимание! Запрос будет выполнен одним проходом.\n\n"
            + strategy_reason
        )
    if has_range:
        warning += (
            "\n\nЗаданный диапазон курсора будет добавлен в основной SELECT "
            "и применён при выполнении."
        )
    if not is_count_star:
        warning += (
            "\n\nКоличество записей на блок не сократит работу PostgreSQL. "
            "При ошибке 40001 весь запрос начнётся заново."
        )
    return warning + "\n\nПродолжить?"


def load_profiles() -> dict[str, dict[str, Any]]:
    if not PROFILES_PATH.exists():
        return {}
    with PROFILES_PATH.open("r", encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict):
        raise ValueError("connections.json имеет неверный формат")
    return value


def format_cell(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bytes):
        return "\\x" + value.hex()
    if isinstance(value, (datetime,)):
        return value.isoformat(sep=" ")
    return str(value)


def exception_details(error: BaseException) -> str:
    """Build a DBeaver-like diagnostic message with PostgreSQL details."""
    lines = [str(error) or error.__class__.__name__]
    diag = getattr(error, "diag", None)

    if diag is not None:
        fields = (
            ("Серьёзность", "severity"),
            ("SQLSTATE", "sqlstate"),
            ("Подробности", "message_detail"),
            ("Подсказка", "message_hint"),
            ("Контекст", "context"),
            ("Позиция", "statement_position"),
        )
        for label, attribute in fields:
            value = getattr(diag, attribute, None)
            if value:
                lines.append(f"{label}: {value}")

    sqlstate = getattr(error, "sqlstate", None)
    if sqlstate and (diag is None or not getattr(diag, "sqlstate", None)):
        lines.append(f"SQLSTATE: {sqlstate}")

    return "\n".join(lines)


class SqlErrorDialog(tk.Toplevel):
    def __init__(self, parent: tk.Tk, details: str, output_file: str = "") -> None:
        super().__init__(parent)
        self.title("Ошибка выполнения SQL")
        self.geometry("850x430")
        self.minsize(600, 300)
        self.transient(parent)

        ttk.Label(
            self,
            text="Запрос не выполнен. Диагностика PostgreSQL:",
            font=("TkDefaultFont", 10, "bold"),
        ).pack(anchor="w", padx=12, pady=(12, 6))

        text = scrolledtext.ScrolledText(self, wrap="word", font=("TkFixedFont", 10))
        text.pack(fill="both", expand=True, padx=12)
        text.insert("1.0", details)
        if output_file:
            text.insert("end", f"\n\nЧастичный результат сохранён:\n{output_file}")
        text.configure(state="disabled")

        buttons = ttk.Frame(self)
        buttons.pack(fill="x", padx=12, pady=12)
        ttk.Button(
            buttons,
            text="Копировать ошибку",
            command=lambda: self._copy(details),
        ).pack(side="left")
        ttk.Button(buttons, text="Закрыть", command=self.destroy).pack(side="right")

        self.grab_set()
        self.focus_set()

    def _copy(self, details: str) -> None:
        self.clipboard_clear()
        self.clipboard_append(details)


class PlaceholderEntry(ttk.Entry):
    """Masked dd.mm.yyyy hh24:mi:ss entry; only digit positions are editable."""

    TEMPLATE = "__.__.____ __:__:__"
    DIGIT_POSITIONS = (0, 1, 3, 4, 6, 7, 8, 9, 11, 12, 14, 15, 17, 18)

    def __init__(self, *args: Any, placeholder: str = "", **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.placeholder = placeholder
        self.placeholder_enabled = False
        self.placeholder_visible = False
        self.normal_foreground = str(self.cget("foreground")) or "#000000"
        self._chars = list(self.TEMPLATE)
        self.bind("<FocusIn>", self._on_focus_in)
        self.bind("<FocusOut>", self._on_focus_out)
        self.bind("<KeyPress>", self._on_key)
        self.bind("<<Paste>>", self._paste_clipboard)
        self.bind("<<PasteSelection>>", self._paste_primary)
        self.bind("<<Cut>>", self._cut_selection)

    def _write(self, value: str, grey: bool = False) -> None:
        self.delete(0, "end")
        self.insert(0, value)
        self.configure(foreground="#888888" if grey else self.normal_foreground)

    def _has_digits(self) -> bool:
        return any(self._chars[position] != "_" for position in self.DIGIT_POSITIONS)

    def _load_digits(self, value: str) -> None:
        self._chars = list(self.TEMPLATE)
        digits = [char for char in value if char in "0123456789"]
        for position, digit in zip(self.DIGIT_POSITIONS, digits):
            self._chars[position] = digit

    def set_placeholder_enabled(self, enabled: bool) -> None:
        current = "" if self.placeholder_visible else self.get()
        self.placeholder_enabled = enabled
        if enabled:
            self._load_digits(current)
            if self._has_digits():
                self._render()
            else:
                self.show_placeholder()
        else:
            self.placeholder_visible = False
            self._write(current)

    def show_placeholder(self) -> None:
        if not self.placeholder_enabled:
            return
        self._chars = list(self.TEMPLATE)
        self.placeholder_visible = True
        self._write(self.placeholder, grey=True)

    def hide_placeholder(self) -> None:
        if self.placeholder_visible:
            self._write("")
        self.placeholder_visible = False
        self.configure(foreground=self.normal_foreground)

    def _activate_template(self) -> None:
        if self.placeholder_visible:
            self.placeholder_visible = False
            self._render()
            self.icursor(self.DIGIT_POSITIONS[0])

    def _render(self) -> None:
        self.placeholder_visible = False
        self._write("".join(self._chars))

    def get_value(self) -> str:
        if not self.placeholder_enabled:
            return self.get()
        if self.placeholder_visible or not self._has_digits():
            return ""
        return "".join(self._chars)

    def _selection(self) -> tuple[int, int] | None:
        try:
            return int(self.index("sel.first")), int(self.index("sel.last"))
        except tk.TclError:
            return None

    def _clear_selection(self) -> bool:
        selection = self._selection()
        if selection is None:
            return False
        start, end = selection
        for position in self.DIGIT_POSITIONS:
            if start <= position < end:
                self._chars[position] = "_"
        self.icursor(start)
        return True

    def _insert_digit(self, digit: str) -> None:
        self._clear_selection()
        cursor = int(self.index("insert"))
        position = next(
            (position for position in self.DIGIT_POSITIONS if position >= cursor),
            None,
        )
        if position is None:
            return
        self._chars[position] = digit
        self._render()
        next_position = next(
            (item for item in self.DIGIT_POSITIONS if item > position),
            len(self.TEMPLATE),
        )
        self.icursor(next_position)

    def _insert_text(self, value: str) -> None:
        if not self.placeholder_enabled:
            return
        self._activate_template()
        self.icursor(self.DIGIT_POSITIONS[0])
        for digit in (char for char in value if char in "0123456789"):
            self._insert_digit(digit)

    def _backspace(self) -> None:
        if self._clear_selection():
            self._render()
            return
        cursor = int(self.index("insert"))
        position = next(
            (position for position in reversed(self.DIGIT_POSITIONS) if position < cursor),
            None,
        )
        if position is not None:
            self._chars[position] = "_"
            self._render()
            self.icursor(position)

    def _delete(self) -> None:
        if self._clear_selection():
            self._render()
            return
        cursor = int(self.index("insert"))
        position = next(
            (position for position in self.DIGIT_POSITIONS if position >= cursor),
            None,
        )
        if position is not None:
            self._chars[position] = "_"
            self._render()
            self.icursor(cursor)

    def _on_key(self, event: Any) -> str | None:
        if not self.placeholder_enabled:
            return None
        if self.placeholder_visible:
            self._activate_template()
        if event.keysym == "BackSpace":
            self._backspace()
            return "break"
        if event.keysym == "Delete":
            self._delete()
            return "break"
        if event.state & 0x0004:
            return None
        if event.char in "0123456789" and len(event.char) == 1:
            self._insert_digit(event.char)
            return "break"
        if event.char and event.char.isprintable():
            return "break"
        return None

    def _paste_clipboard(self, _event: Any = None) -> str | None:
        if self.placeholder_enabled:
            try:
                self._insert_text(self.clipboard_get())
            except tk.TclError:
                pass
            return "break"
        return None

    def _paste_primary(self, _event: Any = None) -> str | None:
        if self.placeholder_enabled:
            try:
                self._insert_text(self.selection_get(selection="PRIMARY"))
            except tk.TclError:
                pass
            return "break"
        return None

    def _cut_selection(self, _event: Any = None) -> str | None:
        if self.placeholder_enabled:
            self._activate_template()
            selection = self._selection()
            if selection is not None:
                start, end = selection
                self.clipboard_clear()
                self.clipboard_append(self.get()[start:end])
                self._clear_selection()
                self._render()
            return "break"
        return None

    def _on_focus_in(self, _event: Any = None) -> None:
        if self.placeholder_enabled:
            self._activate_template()

    def _on_focus_out(self, _event: Any = None) -> None:
        if self.placeholder_enabled and not self._has_digits():
            self.show_placeholder()


class Application:
    DEFAULT_SQL = ""

    def __init__(self, root: tk.Tk) -> None:
        self.root = root
        self.root.title(APP_NAME)
        self.root.geometry("1050x850")
        self.root.minsize(850, 700)
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)

        self.events: queue.Queue[tuple[str, Any]] = queue.Queue()
        self.worker: threading.Thread | None = None
        self.stop_event = threading.Event()
        self.connection_lock = threading.Lock()
        self.connection: Any = None
        self.running = False
        self.connecting = False
        self.connection_collapsed = False
        self.parameter_controls: list[Any] = []
        self.connection_controls: list[Any] = []
        self.parameter_states: dict[str, str] = {}
        self.connection_states: dict[str, str] = {}

        try:
            self.profiles = load_profiles()
            self.profile_load_error = ""
        except Exception as error:
            self.profiles = {}
            self.profile_load_error = str(error)

        self.profile_var = tk.StringVar()
        self.profile_name_var = tk.StringVar()
        self.host_var = tk.StringVar(value="localhost")
        self.port_var = tk.StringVar(value="5432")
        self.database_var = tk.StringVar()
        self.sslmode_var = tk.StringVar(value="prefer")
        self.user_var = tk.StringVar()
        self.password_var = tk.StringVar()
        self.chunk_var = tk.StringVar(value="5000")
        self.delay_var = tk.StringVar(value="30")
        self.retries_var = tk.StringVar(value="20")
        self.mode_var = tk.StringVar(value="Авто")
        self.cursor_var = tk.StringVar()
        self.start_after_var = tk.StringVar()
        self.end_value_var = tk.StringVar()
        self.cursor_type_var = tk.StringVar(value="Number")
        self.strategy_description_var = tk.StringVar(
            value="Автоматический анализ SQL и выбор безопасной стратегии."
        )
        self.status_var = tk.StringVar(value="Готово")
        self.result_var = tk.StringVar()
        self.connection_status_var = tk.StringVar(value="Не подключено")

        self._build_interface()
        self.refresh_profile_list()
        self.refresh_action_states()
        self.poll_job = self.root.after(100, self.poll_events)

        if self.profile_load_error:
            self.root.after(
                200,
                lambda: messagebox.showerror(
                    "Ошибка профилей", self.profile_load_error, parent=self.root
                ),
            )

    def _build_interface(self) -> None:
        container = ttk.Frame(self.root, padding=10)
        container.pack(fill="both", expand=True)

        connection = ttk.LabelFrame(container, padding=6)
        connection.pack(fill="x")
        connection_header = ttk.Frame(connection)
        connection_header.pack(fill="x")
        self.connection_toggle = ttk.Button(
            connection_header,
            text="▾ Подключение",
            width=18,
            command=self.toggle_connection_section,
        )
        self.connection_toggle.pack(side="left")
        self.connection_indicator = ttk.Label(
            connection_header, text="●", foreground="#888888", font=("TkDefaultFont", 13)
        )
        self.connection_indicator.pack(side="right", padx=(6, 2))
        ttk.Label(
            connection_header, textvariable=self.connection_status_var
        ).pack(side="right")

        self.connection_body = ttk.Frame(connection, padding=(4, 8, 4, 4))
        self.connection_body.pack(fill="x")
        body = self.connection_body
        body.columnconfigure(1, weight=1)
        body.columnconfigure(3, weight=1)

        ttk.Label(body, text="Сохранённое подключение:").grid(
            row=0, column=0, sticky="w", padx=(0, 6), pady=4
        )
        self.profile_combo = ttk.Combobox(
            body, textvariable=self.profile_var, state="readonly"
        )
        self.profile_combo.grid(row=0, column=1, columnspan=2, sticky="ew", pady=4)
        self.profile_combo.bind("<<ComboboxSelected>>", self.select_profile)
        self.delete_profile_button = ttk.Button(
            body, text="Удалить", command=self.delete_profile
        )
        self.delete_profile_button.grid(row=0, column=4, sticky="e", pady=4)

        ttk.Label(body, text="Имя профиля:").grid(
            row=1, column=0, sticky="w", padx=(0, 6), pady=4
        )
        profile_name_entry = ttk.Entry(body, textvariable=self.profile_name_var)
        profile_name_entry.grid(row=1, column=1, columnspan=2, sticky="ew", pady=4)
        save_profile_button = ttk.Button(
            body, text="Сохранить профиль", command=self.save_profile
        )
        save_profile_button.grid(row=1, column=4, sticky="e", pady=4)

        ttk.Label(body, text="Хост:").grid(
            row=2, column=0, sticky="w", padx=(0, 6), pady=4
        )
        host_entry = ttk.Entry(body, textvariable=self.host_var)
        host_entry.grid(row=2, column=1, sticky="ew", pady=4)
        ttk.Label(body, text="Порт:").grid(
            row=2, column=2, sticky="w", padx=(12, 6), pady=4
        )
        port_entry = ttk.Entry(body, textvariable=self.port_var, width=12)
        port_entry.grid(row=2, column=3, columnspan=2, sticky="ew", pady=4)

        ttk.Label(body, text="База данных:").grid(
            row=3, column=0, sticky="w", padx=(0, 6), pady=4
        )
        database_entry = ttk.Entry(body, textvariable=self.database_var)
        database_entry.grid(row=3, column=1, sticky="ew", pady=4)
        ttk.Label(body, text="SSL mode:").grid(
            row=3, column=2, sticky="w", padx=(12, 6), pady=4
        )
        sslmode_combo = ttk.Combobox(
            body,
            textvariable=self.sslmode_var,
            values=("disable", "allow", "prefer", "require", "verify-ca", "verify-full"),
            width=12,
            state="readonly",
        )
        sslmode_combo.grid(row=3, column=3, columnspan=2, sticky="ew", pady=4)

        ttk.Label(body, text="Пользователь:").grid(
            row=4, column=0, sticky="w", padx=(0, 6), pady=4
        )
        user_entry = ttk.Entry(body, textvariable=self.user_var)
        user_entry.grid(row=4, column=1, sticky="ew", pady=4)
        ttk.Label(body, text="Пароль:").grid(
            row=4, column=2, sticky="w", padx=(12, 6), pady=4
        )
        password_entry = ttk.Entry(body, textvariable=self.password_var, show="●")
        password_entry.grid(row=4, column=3, sticky="ew", pady=4)
        self.connect_button = ttk.Button(
            body, text="Подключение", command=self.toggle_database_connection
        )
        self.connect_button.grid(row=4, column=4, sticky="e", padx=(8, 0), pady=4)
        self.connection_controls = [
            self.profile_combo,
            self.delete_profile_button,
            profile_name_entry,
            save_profile_button,
            host_entry,
            port_entry,
            database_entry,
            sslmode_combo,
            user_entry,
            password_entry,
        ]

        panes = ttk.Panedwindow(container, orient="vertical")
        panes.pack(fill="both", expand=True, pady=(10, 0))
        sql_frame = ttk.LabelFrame(panes, text="SQL-запрос", padding=8)
        panes.add(sql_frame, weight=4)
        ttk.Label(
            sql_frame,
            text=(
                "Вставьте SQL-запрос. В режиме «Авто» утилита выберет стратегию "
                "и объяснит выбор перед выполнением."
            ),
            foreground="#444444",
        ).pack(anchor="w", pady=(0, 5))
        self.sql_text = PostgreSqlEditor(
            sql_frame, height=14, wrap="none", undo=True, font=("TkFixedFont", 10)
        )
        self.sql_text.pack(fill="both", expand=True)
        self.sql_text.insert("1.0", self.DEFAULT_SQL)

        lower_frame = ttk.Frame(panes)
        panes.add(lower_frame, weight=3)
        parameters = ttk.LabelFrame(lower_frame, text="Параметры выполнения", padding=10)
        parameters.pack(fill="x")
        ttk.Label(parameters, text="Записей на блок:").grid(
            row=0, column=0, sticky="w", padx=(0, 6)
        )
        chunk_entry = ttk.Entry(parameters, textvariable=self.chunk_var, width=12)
        chunk_entry.grid(row=0, column=1, sticky="w")
        ttk.Label(parameters, text="Пауза после ошибки, сек.:").grid(
            row=0, column=2, sticky="w", padx=(20, 6)
        )
        delay_entry = ttk.Entry(parameters, textvariable=self.delay_var, width=12)
        delay_entry.grid(row=0, column=3, sticky="w")
        ttk.Label(parameters, text="Повторов блока:").grid(
            row=0, column=4, sticky="w", padx=(20, 6)
        )
        retries_entry = ttk.Entry(parameters, textvariable=self.retries_var, width=12)
        retries_entry.grid(row=0, column=5, sticky="w")

        ttk.Label(parameters, text="Режим:").grid(
            row=1, column=0, sticky="w", padx=(0, 6), pady=(10, 0)
        )
        mode_controls = ttk.Frame(parameters)
        mode_controls.grid(row=1, column=1, sticky="w", pady=(10, 0))
        mode_combo = ttk.Combobox(
            mode_controls,
            textvariable=self.mode_var,
            values=("Авто", "KEYSET", "BASE_KEY", "CUSTOM_CHUNK", "SNAPSHOT"),
            state="readonly",
            width=12,
        )
        mode_combo.pack(side="left")
        help_button = ttk.Button(
            mode_controls, text="?", width=3, command=self.show_strategy_help
        )
        help_button.pack(side="left", padx=(5, 0))
        ttk.Label(parameters, text="SQL-курсор (например, t.id):").grid(
            row=1, column=2, sticky="w", padx=(20, 6), pady=(10, 0)
        )
        cursor_entry = ttk.Entry(parameters, textvariable=self.cursor_var, width=20)
        cursor_entry.grid(row=1, column=3, sticky="w", pady=(10, 0))
        ttk.Label(parameters, text="Тип курсора:").grid(
            row=1, column=4, sticky="w", padx=(20, 6), pady=(10, 0)
        )
        cursor_type_combo = ttk.Combobox(
            parameters,
            textvariable=self.cursor_type_var,
            values=("String", "Number", "Date"),
            state="readonly",
            width=12,
        )
        cursor_type_combo.grid(row=1, column=5, sticky="w", pady=(10, 0))

        ttk.Label(parameters, text="Начальное значение курсора:").grid(
            row=2, column=0, sticky="w", padx=(0, 6), pady=(10, 0)
        )
        self.start_entry = PlaceholderEntry(
            parameters,
            textvariable=self.start_after_var,
            width=24,
            font=("TkFixedFont", 10),
            placeholder="dd.mm.yyyy hh24:mi:ss",
        )
        self.start_entry.grid(row=2, column=1, sticky="w", pady=(10, 0))
        ttk.Label(parameters, text="Конечное значение курсора:").grid(
            row=2, column=2, sticky="w", padx=(20, 6), pady=(10, 0)
        )
        self.end_entry = PlaceholderEntry(
            parameters,
            textvariable=self.end_value_var,
            width=24,
            font=("TkFixedFont", 10),
            placeholder="dd.mm.yyyy hh24:mi:ss",
        )
        self.end_entry.grid(row=2, column=3, sticky="w", pady=(10, 0))
        ttk.Label(
            parameters,
            textvariable=self.strategy_description_var,
            wraplength=900,
            foreground="#444444",
        ).grid(row=3, column=0, columnspan=6, sticky="w", pady=(10, 0))
        self.parameter_controls = [
            chunk_entry,
            delay_entry,
            retries_entry,
            mode_combo,
            help_button,
            cursor_entry,
            cursor_type_combo,
            self.start_entry,
            self.end_entry,
        ]
        self.mode_var.trace_add(
            "write", lambda *_args: self.update_strategy_description()
        )
        self.cursor_type_var.trace_add(
            "write", lambda *_args: self.update_cursor_placeholders()
        )

        controls = ttk.Frame(lower_frame)
        controls.pack(fill="x", pady=10)
        self.run_button = ttk.Button(controls, text="Выполнить", command=self.start)
        self.run_button.pack(side="left")
        self.stop_button = ttk.Button(
            controls, text="Остановить", command=self.stop, state="disabled"
        )
        self.stop_button.pack(side="left", padx=8)
        self.progress = ttk.Progressbar(controls, mode="indeterminate", length=180)
        self.progress.pack(side="left", padx=12)

        ttk.Label(
            lower_frame, textvariable=self.status_var, font=("TkDefaultFont", 10, "bold")
        ).pack(anchor="w")
        ttk.Label(
            lower_frame, textvariable=self.result_var, wraplength=1000, foreground="#165a91"
        ).pack(anchor="w", pady=(3, 6))

        log_frame = ttk.LabelFrame(lower_frame, text="Ход выполнения", padding=5)
        log_frame.pack(fill="both", expand=True)
        self.log_text = scrolledtext.ScrolledText(
            log_frame, height=7, state="disabled", wrap="word", font=("TkFixedFont", 9)
        )
        self.log_text.pack(fill="both", expand=True)
        self.update_cursor_placeholders()

    @staticmethod
    def hold_widgets(
        widgets: list[Any], hold: bool, saved_states: dict[str, str]
    ) -> None:
        for widget in widgets:
            key = str(widget)
            if hold:
                if key not in saved_states:
                    saved_states[key] = str(widget.cget("state"))
                widget.configure(state="disabled")
            elif key in saved_states:
                widget.configure(state=saved_states.pop(key))

    def refresh_action_states(self) -> None:
        connected = self.connection_is_usable(self.get_connection())
        self.connection_indicator.configure(
            foreground="#20a44a" if connected else "#888888"
        )
        self.connection_status_var.set("Подключено" if connected else "Не подключено")
        self.hold_widgets(
            self.connection_controls,
            self.running or self.connecting or connected,
            self.connection_states,
        )
        self.hold_widgets(self.parameter_controls, self.running, self.parameter_states)
        self.connect_button.configure(
            text="Отключить" if connected else "Подключение",
            state="disabled" if self.running or self.connecting else "normal",
        )
        self.run_button.configure(
            state="disabled" if self.running or self.connecting else "normal"
        )
        self.stop_button.configure(state="normal" if self.running else "disabled")

    def toggle_connection_section(self) -> None:
        self.set_connection_section_collapsed(not self.connection_collapsed)

    def set_connection_section_collapsed(self, collapsed: bool) -> None:
        self.connection_collapsed = collapsed
        if collapsed:
            self.connection_body.pack_forget()
            self.connection_toggle.configure(text="▸ Подключение")
        else:
            self.connection_body.pack(fill="x")
            self.connection_toggle.configure(text="▾ Подключение")

    def update_cursor_placeholders(self) -> None:
        enabled = self.cursor_type_var.get() == "Date"
        self.start_entry.set_placeholder_enabled(enabled)
        self.end_entry.set_placeholder_enabled(enabled)

    def update_strategy_description(self) -> None:
        descriptions = {
            "Авто": "Автоматический анализ SQL и выбор безопасной стратегии.",
            "KEYSET": "Построчная выгрузка по уникальному сортируемому курсору без OFFSET.",
            "BASE_KEY": "Одна запись на базовый ключ; COUNT(*) считает уникальные ключи без дублей JOIN.",
            "CUSTOM_CHUNK": "Пользовательский SQL-шаблон с параметрами блока и служебным курсором.",
            "SNAPSHOT": "Любой SQL одним проходом; перед запуском выводится предупреждение.",
        }
        self.strategy_description_var.set(descriptions[self.mode_var.get()])

    def show_strategy_help(self) -> None:
        dialog = tk.Toplevel(self.root)
        dialog.title("Как выбрать стратегию")
        dialog.geometry("850x620")
        dialog.minsize(600, 450)
        dialog.transient(self.root)
        dialog.rowconfigure(0, weight=1)
        dialog.columnconfigure(0, weight=1)
        text = scrolledtext.ScrolledText(
            dialog, wrap="word", font=("TkDefaultFont", 11), padx=16, pady=14
        )
        text.grid(row=0, column=0, sticky="nsew")
        text.insert(
            "end",
            "Обычно достаточно режима «Авто». Ниже — простое описание каждой "
            "стратегии. Нажмите на её название, чтобы увидеть подробности и пример.\n\n",
        )
        for name, description in STRATEGY_SHORT.items():
            tag = f"strategy_{name}"
            text.insert("end", name, tag)
            text.insert("end", "\n" + description + "\n\n")
            text.tag_configure(
                tag,
                foreground="#0057b7",
                underline=True,
                font=("TkDefaultFont", 11, "bold"),
            )
            text.tag_bind(tag, "<Enter>", lambda _event: text.configure(cursor="hand2"))
            text.tag_bind(tag, "<Leave>", lambda _event: text.configure(cursor=""))
            text.tag_bind(
                tag,
                "<Button-1>",
                lambda _event, strategy=name: self.show_strategy_detail(strategy),
            )
        text.configure(state="disabled")
        ttk.Button(dialog, text="Закрыть", command=dialog.destroy).grid(
            row=1, column=0, pady=10
        )

    def show_strategy_detail(self, strategy: str) -> None:
        dialog = tk.Toplevel(self.root)
        dialog.title(f"Стратегия {strategy}")
        dialog.geometry("850x650")
        dialog.minsize(600, 450)
        dialog.transient(self.root)
        dialog.rowconfigure(0, weight=1)
        dialog.columnconfigure(0, weight=1)
        text = scrolledtext.ScrolledText(
            dialog, wrap="word", font=("TkDefaultFont", 10), padx=14, pady=14
        )
        text.grid(row=0, column=0, sticky="nsew")
        text.insert("1.0", STRATEGY_DETAILS[strategy])
        text.configure(state="disabled")
        ttk.Button(dialog, text="Закрыть", command=dialog.destroy).grid(
            row=1, column=0, pady=10
        )

    def refresh_profile_list(self) -> None:
        names = sorted(self.profiles)
        self.profile_combo.configure(values=names)
        self.delete_profile_button.configure(state="normal" if names else "disabled")

    def select_profile(self, _event: Any = None) -> None:
        name = self.profile_var.get()
        profile = self.profiles.get(name)
        if not profile:
            return
        self.profile_name_var.set(name)
        self.host_var.set(str(profile.get("host", "localhost")))
        self.port_var.set(str(profile.get("port", 5432)))
        self.database_var.set(str(profile.get("database", "")))
        self.sslmode_var.set(str(profile.get("sslmode", "prefer")))
        self.user_var.set("")
        self.password_var.set("")
        self.status_var.set("Профиль загружен. Введите пользователя и пароль.")

    def save_profile(self) -> None:
        name = self.profile_name_var.get().strip()
        host = self.host_var.get().strip()
        database = self.database_var.get().strip()
        if not name or not host or not database:
            messagebox.showwarning(
                "Сохранение профиля",
                "Заполните имя профиля, хост и базу данных.",
                parent=self.root,
            )
            return
        try:
            port = int(self.port_var.get())
            if not 1 <= port <= 65535:
                raise ValueError
        except ValueError:
            messagebox.showwarning("Сохранение профиля", "Некорректный порт.", parent=self.root)
            return

        if name in self.profiles and not messagebox.askyesno(
            "Сохранение профиля",
            f"Перезаписать профиль «{name}»?",
            parent=self.root,
        ):
            return

        self.profiles[name] = {
            "host": host,
            "port": port,
            "database": database,
            "sslmode": self.sslmode_var.get(),
        }
        try:
            atomic_write_json(PROFILES_PATH, self.profiles)
        except Exception as error:
            messagebox.showerror("Сохранение профиля", str(error), parent=self.root)
            return
        self.refresh_profile_list()
        self.profile_var.set(name)
        self.status_var.set("Профиль сохранён без логина и пароля.")

    def delete_profile(self) -> None:
        name = self.profile_var.get()
        if name not in self.profiles:
            return
        if not messagebox.askyesno(
            "Удаление профиля",
            f"Удалить сохранённое подключение «{name}»?",
            parent=self.root,
        ):
            return
        del self.profiles[name]
        try:
            atomic_write_json(PROFILES_PATH, self.profiles)
        except Exception as error:
            messagebox.showerror("Удаление профиля", str(error), parent=self.root)
            return
        self.profile_var.set("")
        self.profile_name_var.set("")
        self.password_var.set("")
        self.refresh_profile_list()
        self.status_var.set("Профиль удалён.")

    def parse_connection_settings(self) -> dict[str, Any] | None:
        host = self.host_var.get().strip()
        database = self.database_var.get().strip()
        user = self.user_var.get().strip()
        if not host or not database or not user:
            messagebox.showwarning(
                "Подключение",
                "Заполните хост, базу данных и пользователя.",
                parent=self.root,
            )
            return None
        try:
            port = int(self.port_var.get())
            if not 1 <= port <= 65535:
                raise ValueError
        except ValueError:
            messagebox.showwarning(
                "Подключение", "Некорректный порт.", parent=self.root
            )
            return None
        return {
            "host": host,
            "port": port,
            "database": database,
            "sslmode": self.sslmode_var.get(),
            "user": user,
            "password": self.password_var.get(),
        }

    def parse_settings(self) -> tuple[int, int, int] | None:
        try:
            chunk_size = int(self.chunk_var.get())
            delay = int(self.delay_var.get())
            retries = int(self.retries_var.get())
            if chunk_size <= 0 or delay < 0 or retries < 0:
                raise ValueError
            return chunk_size, delay, retries
        except ValueError:
            messagebox.showwarning(
                "Параметры",
                "Число записей на блок должно быть больше нуля; "
                "пауза и число повторов — неотрицательными числами.",
                parent=self.root,
            )
            return None

    def connection_identity(self, query: str) -> dict[str, Any]:
        return {
            "sql": query,
            "host": self.host_var.get().strip(),
            "port": int(self.port_var.get()),
            "database": self.database_var.get().strip(),
            "mode": self.mode_var.get(),
            "cursor": self.cursor_var.get().strip(),
            "start_after": self.start_entry.get_value().strip(),
            "end_key": self.end_entry.get_value().strip(),
            "cursor_type": self.cursor_type_var.get(),
        }

    def prepare_progress(
        self, identity: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, bool] | None:
        """Return saved state and resume flag; None means cancel startup."""
        if not PROGRESS_PATH.exists():
            return None, False
        try:
            with PROGRESS_PATH.open("r", encoding="utf-8") as stream:
                state = json.load(stream)
        except Exception as error:
            if not messagebox.askyesno(
                "Файл прогресса",
                f"Не удалось прочитать файл прогресса:\n{error}\n\nНачать новый запрос?",
                parent=self.root,
            ):
                return None
            return None, False

        same_query = (
            state.get("version") == STATE_VERSION
            and state.get("identity") == identity
        )
        output_file = Path(str(state.get("output_file", "")))
        output_exists = output_file.is_file()

        if same_query and output_exists:
            resume = messagebox.askyesno(
                "Незавершённый запрос",
                "Найден сохранённый прогресс этого запроса.\n"
                f"Обработано строк: {state.get('rows_written', 0)}.\n\n"
                "Продолжить с сохранённого места?\n"
                "«Нет» — начать запрос заново.",
                parent=self.root,
            )
            return (state if resume else None), resume

        if not messagebox.askyesno(
            "Другой незавершённый запрос",
            "Существует файл прогресса другого запроса.\n"
            "При запуске он будет заменён. Продолжить?",
            parent=self.root,
        ):
            return None
        return None, False

    def start(self) -> None:
        if self.running:
            return
        if psycopg is None:
            messagebox.showerror(
                "Отсутствует psycopg",
                "Установите зависимость: python3 -m pip install -r requirements.txt",
                parent=self.root,
            )
            return

        query = normalize_sql(sanitize_sql_text(self.sql_text.get("1.0", "end")))
        if not query:
            messagebox.showwarning(
                "Запуск", "Введите SQL-запрос.", parent=self.root
            )
            return
        if not self.connection_is_usable(self.get_connection()):
            messagebox.showwarning(
                "Запуск",
                "Сначала установите подключение к БД",
                parent=self.root,
            )
            return
        connection_settings = self.parse_connection_settings()
        if connection_settings is None:
            return

        settings = self.parse_settings()
        if settings is None:
            return
        chunk_size, delay, max_retries = settings
        cursor_expression = self.cursor_var.get().strip()
        cursor_type = self.cursor_type_var.get()
        try:
            start_after, start_comparable = parse_cursor_value(
                self.start_entry.get_value(), cursor_type, "Начальное значение курсора"
            )
            end_key, end_comparable = parse_cursor_value(
                self.end_entry.get_value(), cursor_type, "Конечное значение курсора"
            )
            if (
                start_comparable is not None
                and end_comparable is not None
                and start_comparable > end_comparable
            ):
                raise ValueError(
                    "Начальное значение курсора не может быть больше конечного."
                )
        except ValueError as error:
            messagebox.showwarning("Проверка диапазона курсора", str(error), parent=self.root)
            return
        selected_mode = self.mode_var.get()

        if selected_mode == "Авто":
            choice = choose_strategy(query, cursor_expression, chunk_size)
            strategy = choice.strategy
            strategy_reason = choice.reason
        else:
            strategy = {
                "KEYSET": "keyset",
                "BASE_KEY": "base_key",
                "CUSTOM_CHUNK": "custom",
                "SNAPSHOT": "snapshot",
            }[selected_mode]
            strategy_reason = f"Пользователь вручную выбрал стратегию {selected_mode}."

        requested_mode = strategy
        if strategy == "custom":
            if ":last_key" not in query or ":chunk_size" not in query:
                messagebox.showwarning(
                    "CUSTOM_CHUNK",
                    "Шаблон должен содержать параметры :last_key и :chunk_size. "
                    "Откройте подробное описание стратегии.",
                    parent=self.root,
                )
                return
        elif strategy != "snapshot":
            try:
                build_chunk_query(
                    query,
                    requested_mode,
                    cursor_expression,
                    start_after,
                    chunk_size,
                    end_value=end_key,
                    start_inclusive=True,
                    cursor_type=cursor_type,
                )
            except QueryBuildError as error:
                messagebox.showwarning("Настройка итераций", str(error), parent=self.root)
                return
        else:
            try:
                build_snapshot_query(
                    query,
                    cursor_expression,
                    start_after,
                    end_key,
                    cursor_type=cursor_type,
                )
            except QueryBuildError as error:
                messagebox.showwarning(
                    "Диапазон курсора в SNAPSHOT", str(error), parent=self.root
                )
                return
            warning = build_snapshot_warning(
                query, strategy_reason, bool(start_after or end_key)
            )
            if not messagebox.askokcancel(
                "Внимание! Запрос будет выполнен одним проходом.",
                warning,
                parent=self.root,
            ):
                return

        identity = self.connection_identity(query)
        prepared = self.prepare_progress(identity)
        if prepared is None:
            return
        saved_state, resume = prepared

        config = {
            "identity": identity,
            **connection_settings,
            "chunk_size": chunk_size,
            "delay": delay,
            "max_retries": max_retries,
            "requested_mode": requested_mode,
            "strategy": strategy,
            "strategy_reason": strategy_reason,
            "cursor_expression": cursor_expression,
            "cursor_type": cursor_type,
            "start_after": start_after,
            "end_key": end_key,
        }

        self.log(f"Стратегия {strategy.upper()}: {strategy_reason}")
        self.result_var.set("")
        self.stop_event.clear()
        self.set_running(True)
        self.worker = threading.Thread(
            target=self.execute_query,
            args=(config, saved_state, resume),
            daemon=True,
        )
        self.worker.start()

    def set_running(self, running: bool) -> None:
        self.running = running
        self.refresh_action_states()
        if running:
            self.progress.start(12)
        else:
            self.progress.stop()

    def log(self, message: str) -> None:
        timestamp = datetime.now().strftime("%H:%M:%S")
        self.log_text.configure(state="normal")
        self.log_text.insert("end", f"[{timestamp}] {message}\n")
        self.log_text.see("end")
        self.log_text.configure(state="disabled")

    def poll_events(self) -> None:
        try:
            while True:
                event, payload = self.events.get_nowait()
                if event == "log":
                    self.log(payload)
                elif event == "status":
                    self.status_var.set(payload)
                elif event == "connection_state":
                    self.refresh_action_states()
                elif event == "connection_ready":
                    self.connecting = False
                    self.refresh_action_states()
                    self.status_var.set(f"Подключение установлено: {payload}")
                    self.log(f"Подключение установлено: {payload}")
                    self.set_connection_section_collapsed(True)
                elif event == "connection_error":
                    self.connecting = False
                    self.refresh_action_states()
                    self.status_var.set("Ошибка подключения")
                    messagebox.showerror(
                        "Ошибка подключения", str(payload), parent=self.root
                    )
                elif event == "done":
                    self.set_running(False)
                    self.status_var.set("Запрос выполнен")
                    self.result_var.set(f"Файл с результатами: {payload}")
                    messagebox.showinfo(
                        "Запрос выполнен",
                        f"Запрос выполнен\n\nФайл с результатами:\n{payload}",
                        parent=self.root,
                    )
                elif event == "stopped":
                    self.set_running(False)
                    self.status_var.set("Выполнение остановлено")
                    self.result_var.set(f"Частичный результат: {payload}")
                elif event == "error":
                    self.set_running(False)
                    self.status_var.set("Ошибка выполнения")
                    details, output_file = payload
                    if output_file:
                        self.result_var.set(f"Частичный результат: {output_file}")
                    SqlErrorDialog(self.root, details, output_file)
        except queue.Empty:
            pass
        self.poll_job = self.root.after(100, self.poll_events)

    def emit(self, event: str, payload: Any) -> None:
        self.events.put((event, payload))

    def get_connection(self) -> Any:
        with self.connection_lock:
            return self.connection

    def set_connection(self, connection: Any) -> None:
        with self.connection_lock:
            self.connection = connection
        self.emit("connection_state", self.connection_is_usable(connection))

    @staticmethod
    def connection_is_usable(connection: Any) -> bool:
        return bool(
            connection is not None
            and not getattr(connection, "closed", False)
            and not getattr(connection, "broken", False)
        )

    def close_connection(self, connection: Any) -> None:
        if connection is None:
            return
        try:
            connection.close()
        except Exception:
            pass
        with self.connection_lock:
            if self.connection is connection:
                self.connection = None
        self.emit(
            "connection_state", self.connection_is_usable(self.get_connection())
        )

    def retain_connection(self, connection: Any) -> None:
        if self.connection_is_usable(connection):
            self.set_connection(connection)
        else:
            self.close_connection(connection)

    def connect(self, config: dict[str, Any]) -> Any:
        connection = None
        try:
            connection = psycopg.connect(
                host=config["host"],
                port=config["port"],
                dbname=config["database"],
                user=config["user"],
                password=config["password"],
                sslmode=config["sslmode"],
                connect_timeout=10,
                application_name="pg_iterative_gui",
                autocommit=True,
            )
            connection.execute("SET default_transaction_read_only = ON")
        except Exception:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            raise
        self.set_connection(connection)
        return connection

    def toggle_database_connection(self) -> None:
        if self.running or self.connecting:
            return
        existing = self.get_connection()
        if self.connection_is_usable(existing):
            self.close_connection(existing)
            self.status_var.set("Подключение закрыто.")
            self.refresh_action_states()
            return
        if existing is not None:
            self.close_connection(existing)

        config = self.parse_connection_settings()
        if config is None:
            return
        self.connecting = True
        self.status_var.set("Подключение к PostgreSQL…")
        self.refresh_action_states()
        threading.Thread(
            target=self.connect_in_background,
            args=(config,),
            daemon=True,
        ).start()

    def connect_in_background(self, config: dict[str, Any]) -> None:
        try:
            self.connect(config)
        except Exception as error:
            self.emit("connection_error", exception_details(error))
            return
        description = (
            f"{config['user']}@{config['host']}:{config['port']}/"
            f"{config['database']}"
        )
        self.emit("connection_ready", description)

    def stop(self) -> None:
        if not self.running:
            return
        self.stop_event.set()
        self.status_var.set("Остановка выполнения…")
        with self.connection_lock:
            connection = self.connection
        if connection is not None:
            try:
                connection.cancel()
            except Exception:
                pass

    def execute_query(
        self,
        config: dict[str, Any],
        saved_state: dict[str, Any] | None,
        resume: bool,
    ) -> None:
        strategy = config.get("strategy", "keyset")
        if strategy == "custom":
            self.execute_custom(config, saved_state, resume)
            return
        if strategy == "snapshot":
            self.execute_snapshot(config)
            return

        connection = self.get_connection()
        if not self.connection_is_usable(connection):
            connection = None
        output = None
        output_file: Path | None = None
        stopped = False

        try:
            identity = config["identity"]
            query = identity["sql"]
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]
            requested_mode = config["requested_mode"]
            cursor_expression = config["cursor_expression"]
            initial_start = config["start_after"] or None

            if resume and saved_state is not None:
                if saved_state.get("version") != STATE_VERSION:
                    raise QueryBuildError(
                        "Сохранённый прогресс относится к старой OFFSET-версии. "
                        "Запустите запрос заново без восстановления."
                    )
                output_file = Path(saved_state["output_file"])
                last_cursor = saved_state.get("last_cursor")
                rows_written = int(saved_state.get("rows_written", 0))
                total_count = int(saved_state.get("total_count", 0))
                keys_processed = int(saved_state.get("keys_processed", 0))
                header_written = bool(saved_state.get("header_written", False))
                blocks_completed = int(saved_state.get("blocks_completed", 0))
                self.emit(
                    "log",
                    f"Продолжение после курсора {last_cursor}; "
                    f"строк={rows_written}, count={total_count}.",
                )
            else:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                output_file = APP_DIR / f"query_result_{stamp}.txt"
                last_cursor = None
                rows_written = 0
                total_count = 0
                keys_processed = 0
                header_written = False
                blocks_completed = 0

            assert output_file is not None
            retries = 0
            actual_mode = saved_state.get("mode") if resume and saved_state else None
            source_is_count = (
                bool(saved_state.get("source_is_count", False))
                if resume and saved_state
                else False
            )
            resources_initialized = False
            writer = None

            while not self.stop_event.is_set():
                is_initial_block = last_cursor is None
                boundary = (
                    (initial_start or "") if is_initial_block else str(last_cursor)
                )
                chunk = build_chunk_query(
                    query,
                    requested_mode,
                    cursor_expression,
                    boundary,
                    chunk_size,
                    end_value=config.get("end_key", ""),
                    start_inclusive=is_initial_block and bool(boundary),
                    cursor_type=config.get("cursor_type", "String"),
                )
                if actual_mode is None:
                    actual_mode = chunk.mode
                    source_is_count = chunk.source_is_count
                elif actual_mode != chunk.mode:
                    raise QueryBuildError("Тип запроса не совпадает с сохранённым прогрессом.")

                if not resources_initialized:
                    writes_rows = actual_mode == "select" or (
                        actual_mode == "base_key" and not source_is_count
                    )
                    if writes_rows:
                        output = output_file.open(
                            "a" if resume else "w", encoding="utf-8", newline=""
                        )
                        writer = csv.writer(output, delimiter="\t", lineterminator="\n")
                    elif not resume:
                        write_count_result(output_file, total_count)
                    resources_initialized = True

                cursor_label = (
                    (initial_start or "начало")
                    if last_cursor is None
                    else str(last_cursor)
                )
                self.emit(
                    "status",
                    f"{actual_mode.upper()}: блок после курсора {cursor_label}…",
                )

                try:
                    if connection is None:
                        self.emit("status", "Повторное подключение к PostgreSQL…")
                        connection = self.connect(config)
                        self.emit("log", "Подключение установлено.")
                    with connection.cursor() as cursor:
                        cursor.execute(chunk.sql, chunk.parameters)
                        rows = cursor.fetchall()
                        description = cursor.description
                except Exception as error:
                    if self.stop_event.is_set():
                        stopped = True
                        break

                    if is_recovery_conflict(error) and retries < max_retries:
                        retries += 1
                        self.emit(
                            "log",
                            f"SQLSTATE 40001: повтор того же курсора {cursor_label}; "
                            f"попытка {retries}/{max_retries} через {delay} сек.",
                        )
                        self.close_connection(connection)
                        connection = None
                        if self.stop_event.wait(delay):
                            stopped = True
                            break
                        continue
                    raise

                retries = 0
                finished = False

                if actual_mode == "base_key":
                    received_keys = len(rows)
                    if received_keys:
                        if rows[-1][0] is None:
                            raise QueryBuildError("Базовый курсор вернул NULL.")
                        last_cursor = str(rows[-1][0])
                    finished = received_keys < chunk_size

                    if source_is_count:
                        total_count += received_keys
                        write_count_result(output_file, total_count)
                    else:
                        if not header_written:
                            columns = [column.name for column in (description or [])]
                            assert writer is not None
                            writer.writerow(columns)
                            header_written = True
                        assert writer is not None
                        for row in rows:
                            writer.writerow([format_cell(value) for value in row])
                        assert output is not None
                        output.flush()
                        os.fsync(output.fileno())
                        rows_written += received_keys
                    keys_processed += received_keys
                    self.emit(
                        "log",
                        f"BASE_KEY: уникальных ключей={received_keys}; "
                        f"всего={total_count if source_is_count else rows_written}; "
                        f"последний курсор={last_cursor}.",
                    )
                elif actual_mode == "count":
                    received_keys = len(rows)
                    if received_keys:
                        block_count = sum(int(row[1]) for row in rows)
                        total_count += block_count
                        keys_processed += received_keys
                        last_cursor = str(rows[-1][0])
                        self.emit(
                            "log",
                            f"COUNT: ключей={received_keys}, строк в блоке={block_count}; "
                            f"всего={total_count}; последний курсор={last_cursor}.",
                        )
                    finished = received_keys < chunk_size
                    write_count_result(output_file, total_count)
                else:
                    # A lookahead row proves that the next cursor differs from the
                    # last cursor being checkpointed. Otherwise duplicates may remain.
                    has_more = len(rows) > chunk_size
                    chunk_rows = rows[:chunk_size]
                    finished = not has_more

                    if chunk_rows:
                        new_cursor = chunk_rows[-1][-1]
                        if new_cursor is None:
                            raise QueryBuildError("Курсор вернул NULL; выберите NOT NULL курсор.")
                        if has_more and rows[chunk_size][-1] == new_cursor:
                            raise QueryBuildError(
                                f"Курсор {cursor_expression} не уникален на границе блока "
                                f"(значение {new_cursor}). Увеличьте CHUNK_SIZE или "
                                "выберите уникальный курсор. Прогресс не изменён."
                            )
                        last_cursor = str(new_cursor)

                    if not header_written:
                        columns = [column.name for column in (description or [])[:-1]]
                        assert writer is not None
                        writer.writerow(columns)
                        header_written = True

                    assert writer is not None
                    for row in chunk_rows:
                        writer.writerow([format_cell(value) for value in row[:-1]])

                    assert output is not None
                    output.flush()
                    os.fsync(output.fileno())
                    received_rows = len(chunk_rows)
                    rows_written += received_rows
                    self.emit(
                        "log",
                        f"Выборка: строк={received_rows}; всего={rows_written}; "
                        f"последний курсор={last_cursor}.",
                    )

                blocks_completed += 1
                state = {
                    "version": STATE_VERSION,
                    "identity": identity,
                    "mode": actual_mode,
                    "source_is_count": source_is_count,
                    "output_file": str(output_file),
                    "last_cursor": last_cursor,
                    "rows_written": rows_written,
                    "total_count": total_count,
                    "keys_processed": keys_processed,
                    "header_written": header_written,
                    "blocks_completed": blocks_completed,
                }
                atomic_write_json(PROGRESS_PATH, state)

                if finished:
                    break

            if output is not None:
                output.close()
                output = None

            if stopped or self.stop_event.is_set():
                self.emit("log", "Выполнение остановлено; прогресс сохранён.")
                self.emit("stopped", str(output_file))
                return

            selected_records = (
                total_count
                if source_is_count or actual_mode == "count"
                else rows_written
            )
            PROGRESS_PATH.unlink(missing_ok=True)
            self.emit("log", completion_report(blocks_completed, selected_records))
            self.emit("done", str(output_file))

        except Exception as error:
            details = exception_details(error)
            if not isinstance(error, (KeyboardInterrupt, SystemExit)):
                details += "\n\nТехническая информация:\n" + "".join(
                    traceback.format_exception_only(type(error), error)
                ).strip()
            self.emit("error", (details, str(output_file) if output_file else ""))
        finally:
            if output is not None:
                output.close()
            self.retain_connection(connection)

    def execute_custom(
        self,
        config: dict[str, Any],
        saved_state: dict[str, Any] | None,
        resume: bool,
    ) -> None:
        connection = self.get_connection()
        if not self.connection_is_usable(connection):
            connection = None
        output = None
        output_file: Path | None = None
        stopped = False
        try:
            identity = config["identity"]
            query = identity["sql"]
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]
            cursor_type = config.get("cursor_type", "String")

            if resume and saved_state is not None:
                if saved_state.get("version") != STATE_VERSION:
                    raise QueryBuildError("Прогресс относится к другой версии утилиты.")
                output_file = Path(saved_state["output_file"])
                last_cursor = saved_state.get("last_cursor")
                total_count = int(saved_state.get("total_count", 0))
                rows_written = int(saved_state.get("rows_written", 0))
                chunk_offset = int(saved_state.get("chunk_offset", 0))
                header_written = bool(saved_state.get("header_written", False))
                aggregated = bool(saved_state.get("custom_aggregated", False))
                blocks_completed = int(saved_state.get("blocks_completed", 0))
            else:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                output_file = APP_DIR / f"query_result_{stamp}.txt"
                last_cursor = None
                total_count = 0
                rows_written = 0
                chunk_offset = 0
                header_written = False
                aggregated = False
                blocks_completed = 0

            sql = query
            for name in ("last_key", "start_key", "chunk_size", "end_key", "chunk_offset"):
                sql = sql.replace(f":{name}", f"%({name})s")

            retries = 0
            writer = None
            while not self.stop_event.is_set():
                parameters = {
                    "last_key": cursor_parameter(last_cursor, cursor_type),
                    "start_key": cursor_parameter(config.get("start_after"), cursor_type),
                    "chunk_size": chunk_size,
                    "end_key": cursor_parameter(config.get("end_key"), cursor_type),
                    "chunk_offset": chunk_offset,
                }
                self.emit(
                    "status",
                    f"CUSTOM_CHUNK: блок после курсора {last_cursor or 'начало'}…",
                )
                try:
                    if connection is None:
                        self.emit("status", "Повторное подключение к PostgreSQL…")
                        connection = self.connect(config)
                        self.emit("log", "Подключение установлено.")
                    with connection.cursor() as cursor:
                        cursor.execute(sql, parameters)
                        rows = cursor.fetchall()
                        description = cursor.description
                except Exception as error:
                    if self.stop_event.is_set():
                        stopped = True
                        break
                    if is_recovery_conflict(error) and retries < max_retries:
                        retries += 1
                        self.emit(
                            "log",
                            f"SQLSTATE 40001: повтор пользовательского блока "
                            f"{retries}/{max_retries} через {delay} сек.",
                        )
                        self.close_connection(connection)
                        connection = None
                        if self.stop_event.wait(delay):
                            stopped = True
                            break
                        continue
                    raise

                retries = 0
                if not rows:
                    blocks_completed += 1
                    break
                names = [column.name for column in (description or [])]
                if "__chunk_key" not in names:
                    raise QueryBuildError(
                        "CUSTOM_CHUNK: результат обязан содержать поле __chunk_key."
                    )
                key_index = names.index("__chunk_key")
                count_index = names.index("__chunk_count") if "__chunk_count" in names else None
                finished_index = (
                    names.index("__chunk_finished") if "__chunk_finished" in names else None
                )
                new_cursor = rows[-1][key_index]
                if new_cursor is None:
                    raise QueryBuildError("CUSTOM_CHUNK: __chunk_key не должен быть NULL.")
                if last_cursor is not None and str(new_cursor) == str(last_cursor):
                    raise QueryBuildError(
                        "CUSTOM_CHUNK: новый __chunk_key совпадает с предыдущим; "
                        "это привело бы к бесконечному циклу."
                    )

                aggregated = count_index is not None
                if aggregated:
                    total_count += sum(int(row[count_index] or 0) for row in rows)
                    write_count_result(output_file, total_count)
                else:
                    if output is None:
                        output = output_file.open(
                            "a" if resume else "w", encoding="utf-8", newline=""
                        )
                        writer = csv.writer(output, delimiter="\t", lineterminator="\n")
                    service = {"__chunk_key", "__chunk_count", "__chunk_finished"}
                    data_indexes = [
                        index for index, name in enumerate(names) if name not in service
                    ]
                    if not header_written:
                        writer.writerow([names[index] for index in data_indexes])
                        header_written = True
                    for row in rows:
                        writer.writerow(
                            [format_cell(row[index]) for index in data_indexes]
                        )
                    output.flush()
                    os.fsync(output.fileno())
                    rows_written += len(rows)

                last_cursor = str(new_cursor)
                chunk_offset += len(rows)
                finished = bool(finished_index is not None and rows[-1][finished_index])
                blocks_completed += 1
                state = {
                    "version": STATE_VERSION,
                    "identity": identity,
                    "mode": "custom",
                    "output_file": str(output_file),
                    "last_cursor": last_cursor,
                    "rows_written": rows_written,
                    "total_count": total_count,
                    "chunk_offset": chunk_offset,
                    "header_written": header_written,
                    "custom_aggregated": aggregated,
                    "blocks_completed": blocks_completed,
                }
                atomic_write_json(PROGRESS_PATH, state)
                self.emit(
                    "log",
                    f"CUSTOM_CHUNK: строк={len(rows)}, последний курсор={last_cursor}.",
                )
                if finished:
                    break

            if output is not None:
                output.close()
                output = None
            output_file.touch(exist_ok=True)
            if stopped or self.stop_event.is_set():
                self.emit("stopped", str(output_file))
                return
            selected_records = total_count if aggregated else rows_written
            PROGRESS_PATH.unlink(missing_ok=True)
            self.emit("log", completion_report(blocks_completed, selected_records))
            self.emit("done", str(output_file))
        except Exception as error:
            self.emit(
                "error",
                (exception_details(error), str(output_file) if output_file else ""),
            )
        finally:
            if output is not None:
                output.close()
            self.retain_connection(connection)

    def execute_snapshot(self, config: dict[str, Any]) -> None:
        connection = self.get_connection()
        if not self.connection_is_usable(connection):
            connection = None
        output = None
        output_file: Path | None = None
        stopped = False
        try:
            query = config["identity"]["sql"]
            bounded_query = build_snapshot_query(
                query,
                config.get("cursor_expression", ""),
                config.get("start_after", ""),
                config.get("end_key", ""),
                cursor_type=config.get("cursor_type", "String"),
            )
            query = bounded_query.sql
            query_parameters = bounded_query.parameters
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]
            stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
            output_file = APP_DIR / f"query_result_{stamp}.txt"
            retries = 0
            rows_written = 0
            blocks_completed = 0

            while not self.stop_event.is_set():
                try:
                    if connection is None:
                        self.emit("status", "Подключение к PostgreSQL…")
                        connection = self.connect(config)
                    self.emit("status", "SNAPSHOT: выполнение всего запроса одним проходом…")
                    with connection.cursor() as cursor:
                        cursor.execute(query, query_parameters)
                        description = cursor.description
                        rows_written = 0
                        with output_file.open("w", encoding="utf-8", newline="") as output:
                            writer = csv.writer(output, delimiter="\t", lineterminator="\n")
                            if description:
                                writer.writerow([column.name for column in description])
                            while True:
                                rows = cursor.fetchmany(chunk_size)
                                if not rows:
                                    break
                                for row in rows:
                                    writer.writerow([format_cell(value) for value in row])
                                rows_written += len(rows)
                                output.flush()
                            output.flush()
                            os.fsync(output.fileno())
                    blocks_completed = 1
                    break
                except Exception as error:
                    if self.stop_event.is_set():
                        stopped = True
                        break
                    if is_recovery_conflict(error) and retries < max_retries:
                        retries += 1
                        self.emit(
                            "log",
                            f"SQLSTATE 40001: весь SNAPSHOT-запрос будет повторён "
                            f"{retries}/{max_retries} через {delay} сек.",
                        )
                        self.close_connection(connection)
                        connection = None
                        if self.stop_event.wait(delay):
                            stopped = True
                            break
                        continue
                    raise

            if stopped or self.stop_event.is_set():
                self.emit("stopped", str(output_file))
                return
            self.emit("log", completion_report(blocks_completed, rows_written))
            self.emit("done", str(output_file))
        except Exception as error:
            self.emit(
                "error",
                (exception_details(error), str(output_file) if output_file else ""),
            )
        finally:
            if output is not None:
                output.close()
            self.retain_connection(connection)

    def on_close(self) -> None:
        if self.running:
            if not messagebox.askyesno(
                "Выход",
                "Остановить выполнение и закрыть утилиту?\n"
                "Сохранённый прогресс можно будет продолжить.",
                parent=self.root,
            ):
                return
            self.stop_event.set()
            with self.connection_lock:
                connection = self.connection
            if connection is not None:
                try:
                    connection.cancel()
                except Exception:
                    pass
        if self.poll_job:
            self.root.after_cancel(self.poll_job)
        self.close_connection(self.get_connection())
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    Application(root)
    root.mainloop()


if __name__ == "__main__":
    main()
