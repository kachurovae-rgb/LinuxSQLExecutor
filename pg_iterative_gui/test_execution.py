#!/usr/bin/env python3
"""Offline tests for chunk retry and checkpoint resume (no PostgreSQL needed)."""

from __future__ import annotations

import queue
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pg_iterative_gui as gui


class FakeDatabaseError(Exception):
    def __init__(self, message: str, sqlstate: str) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.diag = None


class FakeCursor:
    def __init__(self, connection: "FakeConnection") -> None:
        self.connection = connection
        self.rows: list[tuple[int]] = []
        self.description = None

    def __enter__(self) -> "FakeCursor":
        return self

    def __exit__(self, *_args: object) -> None:
        return None

    def execute(self, _query: str, parameters: tuple[int, int]) -> None:
        limit, offset = parameters
        failure = self.connection.failure
        if failure and offset == failure[0] and not self.connection.failed:
            self.connection.failed = True
            raise FakeDatabaseError("Simulated database error", failure[1])
        self.rows = [(value,) for value in range(5)[offset : offset + limit]]
        self.description = [SimpleNamespace(name="id")]

    def fetchall(self) -> list[tuple[int]]:
        return self.rows


class FakeConnection:
    def __init__(self, failure: tuple[int, str] | None = None) -> None:
        self.failure = failure
        self.failed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def close(self) -> None:
        return None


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
    def config(delay: int = 0, retries: int = 1) -> dict:
        identity = {
            "sql": "SELECT id FROM test ORDER BY id",
            "host": "localhost",
            "port": 5432,
            "database": "test",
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
            "delay": delay,
            "max_retries": retries,
        }

    def run_query(
        self, connection: FakeConnection, saved_state=None, resume: bool = False
    ) -> tuple[list[tuple[str, object]], list[Path]]:
        app = self.make_app(connection)
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(self.config(), saved_state, resume)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        return events, list(self.directory.glob("query_result_*.txt"))

    def test_recovery_conflict_retries_same_chunk(self) -> None:
        events, files = self.run_query(FakeConnection(failure=(2, "40001")))
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(len(files), 1)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        self.assertFalse(self.progress.exists())

    def test_saved_checkpoint_resumes_without_duplicates(self) -> None:
        events, files = self.run_query(FakeConnection(failure=(2, "42703")))
        self.assertIn("error", [name for name, _payload in events])
        self.assertTrue(self.progress.exists())
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["id", "0", "1"]
        )

        import json

        state = json.loads(self.progress.read_text(encoding="utf-8"))
        events, _files = self.run_query(FakeConnection(), state, resume=True)
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        self.assertFalse(self.progress.exists())


if __name__ == "__main__":
    unittest.main()
