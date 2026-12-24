#!/usr/bin/env python3
"""Offline tests for keyset retry, COUNT(*) and checkpoint resume."""

from __future__ import annotations

import json
import queue
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pg_iterative_gui as gui
from query_engine import QueryBuildError, build_chunk_query, choose_strategy
from sql_editor import sanitize_sql_text


class FakeDatabaseError(Exception):
    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.diag = None


class FakeCursor:
    def __init__(self, connection: "FakeConnection") -> None:
        self.connection = connection
        self.rows: list[tuple] = []
        self.description = None

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, _query: str, parameters: tuple = ()) -> None:
        if self.connection.mode == "custom":
            start = int(parameters["last_key"] or -1)
            limit = parameters["chunk_size"]
            values = [value for value in self.connection.source if value > start][:limit]
            self.rows = [(value, value, False) for value in values]
            self.description = [
                SimpleNamespace(name="id"),
                SimpleNamespace(name="__chunk_key"),
                SimpleNamespace(name="__chunk_finished"),
            ]
            return
        if self.connection.mode == "snapshot":
            self.rows = [(value,) for value in self.connection.source]
            self.description = [SimpleNamespace(name="id")]
            self.stream_finished = False
            return

        limit = parameters[-1]
        start = int(parameters[0]) if len(parameters) > 1 else -1
        failure = self.connection.failure
        if failure and start == failure[0] and not self.connection.failed:
            self.connection.failed = True
            raise FakeDatabaseError("Simulated database error", failure[1])

        if self.connection.mode == "base_count":
            values = [value for value in self.connection.source if value > start][:limit]
            self.rows = [(value,) for value in values]
            self.description = [SimpleNamespace(name="__pg_cursor")]
        elif self.connection.mode == "count":
            self.rows = [
                (key, count)
                for key, count in self.connection.source
                if key > start
            ][:limit]
            self.description = [
                SimpleNamespace(name="__pg_cursor"),
                SimpleNamespace(name="__pg_count"),
            ]
        else:
            values = [value for value in self.connection.source if value > start][:limit]
            self.rows = [(value, value) for value in values]
            self.description = [
                SimpleNamespace(name="id"),
                SimpleNamespace(name="__pg_cursor"),
            ]

    def fetchall(self) -> list[tuple]:
        return self.rows

    def fetchmany(self, _size: int) -> list[tuple]:
        if getattr(self, "stream_finished", False):
            return []
        self.stream_finished = True
        return self.rows


class FakeConnection:
    def __init__(
        self,
        failure: tuple[int, str] | None = None,
        source=None,
        mode: str = "select",
    ) -> None:
        self.failure = failure
        self.failed = False
        self.source = source if source is not None else list(range(5))
        self.mode = mode

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def close(self) -> None:
        return None


class QueryBuilderTests(unittest.TestCase):
    def test_select_injects_cursor_before_order_and_uses_lookahead(self) -> None:
        chunk = build_chunk_query(
            "SELECT t.id FROM tran t JOIN doer d ON t.id=d.tranid "
            "WHERE t.kind='Cash' ORDER BY t.id",
            "auto",
            "t.id",
            "100",
            5,
        )
        self.assertEqual(chunk.mode, "select")
        self.assertIn("t.id > %s", chunk.sql)
        self.assertIn("ORDER BY t.id LIMIT %s", chunk.sql)
        self.assertNotIn("LIMIT 5 OFFSET", chunk.sql)
        self.assertEqual(chunk.parameters, ("100", 6))

    def test_base_key_count_groups_unique_ids_instead_of_join_rows(self) -> None:
        chunk = build_chunk_query(
            "SELECT count(*) FROM tran t JOIN doer d ON t.id=d.tranid "
            "WHERE d.partyid='55'",
            "base_key",
            "t.id",
            "",
            5,
        )
        self.assertEqual(chunk.mode, "base_key")
        self.assertTrue(chunk.source_is_count)
        self.assertIn("SELECT t.id AS __pg_cursor", chunk.sql)
        self.assertNotIn("count(*) AS __pg_count", chunk.sql)
        self.assertIn("GROUP BY t.id ORDER BY t.id LIMIT %s", chunk.sql)
        self.assertEqual(chunk.parameters, (5,))

    def test_cursor_range_is_inclusive_and_typed_parameters_are_ordered(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test WHERE id > 0",
            "keyset",
            "id",
            "100",
            5,
            end_value="200",
            start_inclusive=True,
        )
        self.assertIn("WHERE id > 0 AND id BETWEEN %s AND %s", chunk.sql)
        self.assertEqual(chunk.parameters, ("100", "200", 6))

    def test_cursor_range_adds_where_when_original_query_has_none(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test ORDER BY id",
            "keyset",
            "id",
            "100",
            5,
            end_value="200",
            start_inclusive=True,
        )
        self.assertIn("WHERE id BETWEEN %s AND %s ORDER BY id", chunk.sql)
        self.assertEqual(chunk.parameters, ("100", "200", 6))

    def test_cursor_end_without_start_adds_where(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test",
            "keyset",
            "id",
            "",
            5,
            end_value="200",
            start_inclusive=True,
        )
        self.assertIn("WHERE id <= %s", chunk.sql)
        self.assertNotIn(" AND id <= %s", chunk.sql)
        self.assertEqual(chunk.parameters, ("200", 6))

    def test_next_chunk_excludes_previous_cursor_but_keeps_range_end(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test",
            "keyset",
            "id",
            "100",
            5,
            end_value="200",
            start_inclusive=False,
        )
        self.assertIn("WHERE id > %s AND id <= %s", chunk.sql)
        self.assertNotIn("BETWEEN", chunk.sql)
        self.assertEqual(chunk.parameters, ("100", "200", 6))

    def test_auto_chooses_base_key_for_count(self) -> None:
        choice = choose_strategy("SELECT count(*) FROM tran t", "t.id", 100)
        self.assertEqual(choice.strategy, "base_key")

    def test_auto_falls_back_to_snapshot_for_with(self) -> None:
        choice = choose_strategy("WITH q AS (SELECT 1) SELECT * FROM q", "id", 100)
        self.assertEqual(choice.strategy, "snapshot")

    def test_unsafe_grouped_query_is_rejected(self) -> None:
        with self.assertRaises(QueryBuildError):
            build_chunk_query(
                "SELECT kind, count(*) FROM tran GROUP BY kind",
                "auto",
                "id",
                "",
                5,
            )


class EditorAndCursorTests(unittest.TestCase):
    def test_invisible_characters_and_special_spaces_are_cleaned(self) -> None:
        self.assertEqual(
            sanitize_sql_text("SEL\u00adECT\u00a0id\u200b\r\nFROM test"),
            "SELECT id\nFROM test",
        )

    def test_number_cursor_validation(self) -> None:
        normalized, value = gui.parse_cursor_value("123.45", "Number", "Тест")
        self.assertEqual(normalized, "123.45")
        self.assertEqual(str(value), "123.45")
        with self.assertRaises(ValueError):
            gui.parse_cursor_value("12abc", "Number", "Тест")

    def test_date_cursor_validation_and_normalization(self) -> None:
        normalized, _value = gui.parse_cursor_value(
            "24.12.2026 15:30:00", "Date", "Тест"
        )
        self.assertEqual(normalized, "2026-12-24 15:30:00")
        with self.assertRaises(ValueError):
            gui.parse_cursor_value("24.12.2026", "Date", "Тест")


class ExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.directory = Path(self.temporary.name)
        self.progress = self.directory / "query_progress.json"

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def make_app(self, connection: FakeConnection) -> gui.Application:
        app = gui.Application.__new__(gui.Application)
        app.events = queue.Queue()
        app.stop_event = threading.Event()
        app.connection_lock = threading.Lock()
        app.connection = None
        app.connect = lambda _config: connection  # type: ignore[method-assign]
        return app

    @staticmethod
    def config(mode: str = "select") -> dict:
        query = (
            "SELECT count(*) FROM test"
            if mode == "count"
            else "WITH q AS (SELECT 1) SELECT * FROM q"
            if mode == "snapshot"
            else "SELECT :last_key, :chunk_size"
            if mode == "custom"
            else "SELECT id FROM test ORDER BY id"
        )
        identity = {
            "sql": query,
            "host": "localhost",
            "port": 5432,
            "database": "test",
            "mode": "Авто",
            "cursor": "id",
            "start_after": "",
        }
        return {
            "identity": identity,
            "host": "localhost",
            "port": 5432,
            "database": "test",
            "sslmode": "prefer",
            "user": "test",
            "password": "not_saved",
            "chunk_size": 2,
            "delay": 0,
            "max_retries": 1,
            "requested_mode": (
                "base_key" if mode == "count"
                else "snapshot" if mode == "snapshot"
                else "custom" if mode == "custom"
                else "keyset"
            ),
            "strategy": (
                "base_key" if mode == "count"
                else "snapshot" if mode == "snapshot"
                else "custom" if mode == "custom"
                else "keyset"
            ),
            "cursor_expression": "id",
            "start_after": "",
        }

    def run_query(
        self,
        connection: FakeConnection,
        saved_state=None,
        resume: bool = False,
    ) -> tuple[list[tuple[str, object]], list[Path]]:
        app = self.make_app(connection)
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            query_mode = "count" if connection.mode == "base_count" else connection.mode
            app.execute_query(self.config(query_mode), saved_state, resume)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        return events, list(self.directory.glob("query_result_*.txt"))

    def test_recovery_conflict_retries_same_cursor(self) -> None:
        events, files = self.run_query(FakeConnection(failure=(1, "40001")))
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        self.assertFalse(self.progress.exists())

    def test_saved_checkpoint_resumes_without_duplicates(self) -> None:
        events, files = self.run_query(FakeConnection(failure=(1, "42703")))
        self.assertIn("error", [name for name, _payload in events])
        self.assertTrue(self.progress.exists())
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["id", "0", "1"]
        )

        state = json.loads(self.progress.read_text(encoding="utf-8"))
        events, _files = self.run_query(FakeConnection(), state, resume=True)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        self.assertFalse(self.progress.exists())

    def test_base_key_count_counts_each_id_once(self) -> None:
        connection = FakeConnection(source=[1, 2, 3], mode="base_count")
        events, files = self.run_query(connection)
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["count(*)", "3"]
        )

    def test_count_checkpoint_resume_keeps_accumulated_total(self) -> None:
        connection = FakeConnection(
            failure=(2, "42703"),
            source=[1, 2, 3],
            mode="base_count",
        )
        events, files = self.run_query(connection)
        self.assertIn("error", [name for name, _payload in events])
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["count(*)", "2"]
        )
        state = json.loads(self.progress.read_text(encoding="utf-8"))

        resumed = FakeConnection(source=connection.source, mode="base_count")
        events, _files = self.run_query(resumed, state, resume=True)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["count(*)", "3"]
        )

    def test_custom_chunk_uses_template_and_hides_service_columns(self) -> None:
        connection = FakeConnection(source=[0, 1, 2, 3, 4], mode="custom")
        events, files = self.run_query(connection)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )

    def test_snapshot_executes_arbitrary_query_once(self) -> None:
        connection = FakeConnection(source=[1, 2, 3], mode="snapshot")
        events, files = self.run_query(connection)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["id", "1", "2", "3"]
        )

    def test_nonunique_cursor_boundary_is_rejected_without_progress(self) -> None:
        connection = FakeConnection(source=[1, 1, 2])
        app = self.make_app(connection)
        config = self.config()
        config["chunk_size"] = 1
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        error = next(payload for name, payload in events if name == "error")
        self.assertIn("не уникален на границе блока", error[0])
        self.assertFalse(self.progress.exists())


if __name__ == "__main__":
    unittest.main()
