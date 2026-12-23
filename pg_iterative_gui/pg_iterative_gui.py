#!/usr/bin/env python3
"""Linux GUI utility for resumable, chunked PostgreSQL queries."""

from __future__ import annotations

import csv
import json
import os
import queue
import sys
import threading
import tkinter as tk
import traceback
from datetime import datetime
from pathlib import Path
from tkinter import messagebox, scrolledtext, ttk
from typing import Any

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
STATE_VERSION = 1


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


class Application:
    DEFAULT_SQL = """SELECT t.id, d.partyid, d.\"role\"
FROM tran_2026_12_07 AS t
JOIN doer AS d ON t.id = d.tranid
WHERE t.kind = 'Cash'
  AND d.\"role\" = 'Phase1Interface'
  AND d.partyid = '55'
ORDER BY t.id"""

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
        self.status_var = tk.StringVar(value="Готово")
        self.result_var = tk.StringVar()

        self._build_interface()
        self.refresh_profile_list()
        self.root.after(100, self.poll_events)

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

        connection = ttk.LabelFrame(container, text="Подключение", padding=10)
        connection.pack(fill="x")
        connection.columnconfigure(1, weight=1)
        connection.columnconfigure(3, weight=1)

        ttk.Label(connection, text="Сохранённое подключение:").grid(
            row=0, column=0, sticky="w", padx=(0, 6), pady=4
        )
        self.profile_combo = ttk.Combobox(
            connection, textvariable=self.profile_var, state="readonly"
        )
        self.profile_combo.grid(row=0, column=1, columnspan=2, sticky="ew", pady=4)
        self.profile_combo.bind("<<ComboboxSelected>>", self.select_profile)
        self.delete_profile_button = ttk.Button(
            connection, text="Удалить", command=self.delete_profile
        )
        self.delete_profile_button.grid(row=0, column=3, sticky="e", pady=4)

        ttk.Label(connection, text="Имя профиля:").grid(
            row=1, column=0, sticky="w", padx=(0, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.profile_name_var).grid(
            row=1, column=1, columnspan=2, sticky="ew", pady=4
        )
        ttk.Button(connection, text="Сохранить профиль", command=self.save_profile).grid(
            row=1, column=3, sticky="e", pady=4
        )

        ttk.Label(connection, text="Хост:").grid(
            row=2, column=0, sticky="w", padx=(0, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.host_var).grid(
            row=2, column=1, sticky="ew", pady=4
        )
        ttk.Label(connection, text="Порт:").grid(
            row=2, column=2, sticky="w", padx=(12, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.port_var, width=12).grid(
            row=2, column=3, sticky="w", pady=4
        )

        ttk.Label(connection, text="База данных:").grid(
            row=3, column=0, sticky="w", padx=(0, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.database_var).grid(
            row=3, column=1, sticky="ew", pady=4
        )
        ttk.Label(connection, text="SSL mode:").grid(
            row=3, column=2, sticky="w", padx=(12, 6), pady=4
        )
        ttk.Combobox(
            connection,
            textvariable=self.sslmode_var,
            values=("disable", "allow", "prefer", "require", "verify-ca", "verify-full"),
            width=12,
            state="readonly",
        ).grid(row=3, column=3, sticky="w", pady=4)

        ttk.Label(connection, text="Пользователь:").grid(
            row=4, column=0, sticky="w", padx=(0, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.user_var).grid(
            row=4, column=1, sticky="ew", pady=4
        )
        ttk.Label(connection, text="Пароль:").grid(
            row=4, column=2, sticky="w", padx=(12, 6), pady=4
        )
        ttk.Entry(connection, textvariable=self.password_var, show="●").grid(
            row=4, column=3, sticky="ew", pady=4
        )

        sql_frame = ttk.LabelFrame(container, text="SQL-запрос", padding=8)
        sql_frame.pack(fill="both", expand=True, pady=(10, 8))
        ttk.Label(
            sql_frame,
            text=(
                "SELECT, WITH или count(). Для постраничной выборки добавьте "
                "детерминированный ORDER BY по уникальным полям."
            ),
            foreground="#444444",
        ).pack(anchor="w", pady=(0, 5))
        self.sql_text = scrolledtext.ScrolledText(
            sql_frame, height=15, wrap="none", undo=True, font=("TkFixedFont", 10)
        )
        self.sql_text.pack(fill="both", expand=True)
        self.sql_text.insert("1.0", self.DEFAULT_SQL)

        parameters = ttk.LabelFrame(container, text="Параметры выполнения", padding=10)
        parameters.pack(fill="x")
        ttk.Label(parameters, text="Записей в проходе (CHUNK_SIZE):").grid(
            row=0, column=0, sticky="w", padx=(0, 6)
        )
        ttk.Entry(parameters, textvariable=self.chunk_var, width=12).grid(
            row=0, column=1, sticky="w"
        )
        ttk.Label(parameters, text="Пауза, сек. (DELAY_SECONDS):").grid(
            row=0, column=2, sticky="w", padx=(20, 6)
        )
        ttk.Entry(parameters, textvariable=self.delay_var, width=12).grid(
            row=0, column=3, sticky="w"
        )
        ttk.Label(parameters, text="Повторов блока (MAX_RETRIES):").grid(
            row=0, column=4, sticky="w", padx=(20, 6)
        )
        ttk.Entry(parameters, textvariable=self.retries_var, width=12).grid(
            row=0, column=5, sticky="w"
        )

        controls = ttk.Frame(container)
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
            container, textvariable=self.status_var, font=("TkDefaultFont", 10, "bold")
        ).pack(anchor="w")
        ttk.Label(
            container, textvariable=self.result_var, wraplength=1000, foreground="#165a91"
        ).pack(anchor="w", pady=(3, 6))

        log_frame = ttk.LabelFrame(container, text="Ход выполнения", padding=5)
        log_frame.pack(fill="both", expand=False)
        self.log_text = scrolledtext.ScrolledText(
            log_frame, height=9, state="disabled", wrap="word", font=("TkFixedFont", 9)
        )
        self.log_text.pack(fill="both", expand=True)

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
                "CHUNK_SIZE должен быть > 0; DELAY_SECONDS и MAX_RETRIES — ≥ 0.",
                parent=self.root,
            )
            return None

    def connection_identity(self, query: str) -> dict[str, Any]:
        return {
            "sql": query,
            "host": self.host_var.get().strip(),
            "port": int(self.port_var.get()),
            "database": self.database_var.get().strip(),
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

        same_query = state.get("identity") == identity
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

        query = normalize_sql(self.sql_text.get("1.0", "end"))
        host = self.host_var.get().strip()
        database = self.database_var.get().strip()
        user = self.user_var.get().strip()
        if not query or not host or not database or not user:
            messagebox.showwarning(
                "Запуск",
                "Заполните хост, базу данных, пользователя и SQL-запрос.",
                parent=self.root,
            )
            return
        try:
            port = int(self.port_var.get())
            if not 1 <= port <= 65535:
                raise ValueError
        except ValueError:
            messagebox.showwarning("Запуск", "Некорректный порт.", parent=self.root)
            return

        settings = self.parse_settings()
        if settings is None:
            return
        chunk_size, delay, max_retries = settings
        identity = self.connection_identity(query)
        prepared = self.prepare_progress(identity)
        if prepared is None:
            return
        saved_state, resume = prepared

        config = {
            "identity": identity,
            "host": host,
            "port": port,
            "database": database,
            "sslmode": self.sslmode_var.get(),
            "user": user,
            "password": self.password_var.get(),
            "chunk_size": chunk_size,
            "delay": delay,
            "max_retries": max_retries,
        }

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
        self.run_button.configure(state="disabled" if running else "normal")
        self.stop_button.configure(state="normal" if running else "disabled")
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
        self.root.after(100, self.poll_events)

    def emit(self, event: str, payload: Any) -> None:
        self.events.put((event, payload))

    def set_connection(self, connection: Any) -> None:
        with self.connection_lock:
            self.connection = connection

    def close_connection(self, connection: Any) -> None:
        if connection is None:
            return
        try:
            connection.close()
        except Exception:
            pass
        self.set_connection(None)

    def connect(self, config: dict[str, Any]) -> Any:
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
        self.set_connection(connection)
        return connection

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
        connection = None
        output_file: Path | None = None
        stopped = False

        try:
            identity = config["identity"]
            query = identity["sql"]
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]

            if resume and saved_state is not None:
                output_file = Path(saved_state["output_file"])
                offset = int(saved_state["offset"])
                rows_written = int(saved_state["rows_written"])
                header_written = bool(saved_state["header_written"])
                self.emit(
                    "log",
                    f"Продолжение: OFFSET {offset}, ранее сохранено строк {rows_written}.",
                )
            else:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                output_file = APP_DIR / f"query_result_{stamp}.txt"
                offset = 0
                rows_written = 0
                header_written = False

            assert output_file is not None
            mode = "a" if resume else "w"
            retries = 0

            with output_file.open(mode, encoding="utf-8", newline="") as output:
                writer = csv.writer(output, delimiter="\t", lineterminator="\n")

                while not self.stop_event.is_set():
                    if connection is None:
                        self.emit("status", "Подключение к PostgreSQL…")
                        connection = self.connect(config)
                        self.emit("log", "Подключение установлено.")

                    wrapped_query = (
                        "SELECT * FROM (\n"
                        + query
                        + "\n) AS __pg_iterative_query LIMIT %s OFFSET %s"
                    )

                    try:
                        self.emit("status", f"Выполнение блока: OFFSET {offset}…")
                        with connection.cursor() as cursor:
                            cursor.execute(wrapped_query, (chunk_size, offset))
                            rows = cursor.fetchall()
                            description = cursor.description
                    except Exception as error:
                        if self.stop_event.is_set():
                            stopped = True
                            break

                        sqlstate = getattr(error, "sqlstate", None)
                        if sqlstate == "40001" and retries < max_retries:
                            retries += 1
                            self.emit(
                                "log",
                                "SQLSTATE 40001: блок будет повторён "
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

                    if not header_written:
                        columns = [column.name for column in (description or [])]
                        writer.writerow(columns)
                        header_written = True

                    for row in rows:
                        writer.writerow([format_cell(value) for value in row])

                    output.flush()
                    os.fsync(output.fileno())

                    received = len(rows)
                    offset += received
                    rows_written += received
                    self.emit(
                        "log",
                        f"Блок: {received} строк; всего сохранено: {rows_written}.",
                    )

                    state = {
                        "version": STATE_VERSION,
                        "identity": identity,
                        "output_file": str(output_file),
                        "offset": offset,
                        "rows_written": rows_written,
                        "header_written": header_written,
                    }
                    atomic_write_json(PROGRESS_PATH, state)

                    if received < chunk_size:
                        break

                    if delay and self.stop_event.wait(delay):
                        stopped = True
                        break

            if stopped or self.stop_event.is_set():
                self.emit("log", "Выполнение остановлено; прогресс сохранён.")
                self.emit("stopped", str(output_file))
                return

            PROGRESS_PATH.unlink(missing_ok=True)
            self.emit("done", str(output_file))

        except Exception as error:
            details = exception_details(error)
            if not isinstance(error, (KeyboardInterrupt, SystemExit)):
                details += "\n\nТехническая информация:\n" + "".join(
                    traceback.format_exception_only(type(error), error)
                ).strip()
            self.emit("error", (details, str(output_file) if output_file else ""))
        finally:
            self.close_connection(connection)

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
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    Application(root)
    root.mainloop()


if __name__ == "__main__":
    main()
