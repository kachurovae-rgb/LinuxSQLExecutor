#!/usr/bin/env python3
"""Offline tests for keyset retry, COUNT(*) and checkpoint resume."""

from __future__ import annotations

import json
import queue
import tempfile
import threading
import unittest
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import pg_iterative_gui as gui
from query_engine import (
    QueryBuildError,
    RangeSpec,
    build_chunk_query,
    build_grouped_chunk_query,
    build_keyset_query,
    build_snapshot_query,
    build_snapshot_query_with_range,
    choose_strategy,
)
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
        self.connection.last_query = _query
        self.connection.last_parameters = parameters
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
        if self.connection.mode == "grouped":
            limit = parameters[-1]
            start = int(parameters[0]) if len(parameters) > 1 else -1
            failure = self.connection.failure
            if failure and start == failure[0] and not self.connection.failed:
                self.connection.failed = True
                raise FakeDatabaseError("Simulated database error", failure[1])
            keys = list(dict.fromkeys(
                value[0] for value in self.connection.source
                if value[0] is None or value[0] > start
            ))[:limit]
            null_count = sum(key is None for key in keys)
            chunk_key = max(keys) if keys and not null_count else None
            if not keys:
                self.rows = [(None, None, None, None, 0, 0)]
            else:
                groups: dict[object, int] = {}
                for key in keys:
                    matching = [
                        value for value in self.connection.source if value[0] == key
                    ]
                    if matching:
                        day = matching[0][1]
                        groups[day] = groups.get(day, 0) + 1
                self.rows = [
                    (day, count, True, chunk_key, len(keys), null_count)
                    for day, count in groups.items()
                ]
            self.description = [
                SimpleNamespace(name="day"),
                SimpleNamespace(name="count(*)"),
                SimpleNamespace(name="__pg_result_present"),
                SimpleNamespace(name="__pg_chunk_key"),
                SimpleNamespace(name="__pg_chunk_key_count"),
                SimpleNamespace(name="__pg_chunk_null_count"),
            ]
            return
        if self.connection.mode == "composite":
            limit = parameters[-1]
            last = tuple(parameters[:-1]) if len(parameters) > 1 else None
            values = [
                value
                for value in self.connection.source
                if last is None or value > last
            ][:limit]
            self.rows = [(f"{value[0]}:{value[1]}", *value) for value in values]
            self.description = [
                SimpleNamespace(name="value"),
                SimpleNamespace(name="__pg_cursor_1"),
                SimpleNamespace(name="__pg_cursor_2"),
            ]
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
        self.closed = False
        self.cancel_calls = 0
        self.close_calls = 0

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)

    def execute(self, *_args: object) -> None:
        return None

    def cancel(self) -> None:
        self.cancel_calls += 1

    def close(self) -> None:
        self.close_calls += 1
        self.closed = True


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
        normalized_sql = " ".join(chunk.sql.split())
        self.assertIn("WHERE id > 0 AND id BETWEEN %s AND %s", normalized_sql)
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

    def test_composite_keyset_uses_row_comparison_native_values_and_range(self) -> None:
        last_tranid = Decimal("10")
        last_regtime = datetime(2026, 12, 24, 15, 30, 0)
        chunk = build_keyset_query(
            "SELECT d.value FROM doer d WHERE d.active",
            "keyset",
            ("d.tranid", "d.regtime"),
            (last_tranid, last_regtime),
            5,
            RangeSpec(
                expression="d.partyid",
                start_value="55",
                value_type="String",
            ),
        )
        normalized_sql = " ".join(chunk.sql.split())
        self.assertIn(
            "d.tranid AS __pg_cursor_1, d.regtime AS __pg_cursor_2",
            chunk.sql,
        )
        self.assertIn(
            "AND (d.tranid, d.regtime) > (%s, %s) AND d.partyid >= %s",
            normalized_sql,
        )
        self.assertIn("ORDER BY d.tranid, d.regtime LIMIT %s", normalized_sql)
        self.assertEqual(chunk.parameters, (last_tranid, last_regtime, "55", 6))
        self.assertEqual(chunk.cursor_count, 2)

    def test_triple_base_key_groups_and_orders_all_cursor_columns(self) -> None:
        chunk = build_keyset_query(
            "SELECT count(*) FROM a x JOIN b y ON y.a_id=x.id",
            "base_key",
            ("x.key1", "y.key2", "x.id"),
            None,
            100,
        )
        self.assertEqual(chunk.mode, "base_key")
        self.assertEqual(chunk.cursor_count, 3)
        self.assertIn("__pg_cursor_3", chunk.sql)
        self.assertIn("GROUP BY x.key1, y.key2, x.id", chunk.sql)
        self.assertIn("ORDER BY x.key1, y.key2, x.id", chunk.sql)

    def test_independent_range_supports_inclusive_dates_without_cursor_bound(self) -> None:
        bounded = build_snapshot_query_with_range(
            "SELECT * FROM doer d WHERE d.active ORDER BY d.id",
            RangeSpec(
                expression="d.regtime",
                start_value="2026-12-24 10:00:00",
                end_value="2026-12-24 11:00:00",
                value_type="Date",
            ),
        )
        self.assertIn("WHERE d.active\nAND d.regtime BETWEEN %s AND %s", bounded.sql)
        self.assertEqual(
            bounded.parameters,
            (datetime(2026, 12, 24, 10), datetime(2026, 12, 24, 11)),
        )

    def test_auto_chooses_base_key_for_composite_count(self) -> None:
        choice = choose_strategy(
            "SELECT count(*) FROM doer d",
            ("d.tranid", "d.regtime"),
            100,
        )
        self.assertEqual(choice.strategy, "base_key")

    def test_auto_chooses_base_key_for_count(self) -> None:
        choice = choose_strategy("SELECT count(*) FROM tran t", "t.id", 100)
        self.assertEqual(choice.strategy, "base_key")

    def test_auto_chooses_grouped_count_for_date_groups(self) -> None:
        query = (
            "SELECT trunc(t.regtime), count(*) FROM tran t "
            "JOIN doer d ON d.tranid = t.id "
            "WHERE d.partyid IN ('27', '48') "
            "GROUP BY trunc(t.regtime)"
        )
        choice = choose_strategy(query, "t.id", 5000)
        self.assertEqual(choice.strategy, "grouped")
        self.assertIn("уникальные ключи базовой таблицы", choice.reason)

    def test_grouped_chunk_counts_distinct_cursor_and_applies_range(self) -> None:
        query = (
            "SELECT trunc(t.regtime) AS day, count(*) AS total "
            "FROM tran t JOIN doer d ON d.tranid = t.id "
            "WHERE t.result = 'InvalidRequest' "
            "GROUP BY trunc(t.regtime)"
        )
        chunk = build_grouped_chunk_query(
            query,
            ("t.id",),
            100,
            5000,
            RangeSpec("t.id", "200", "300", "Number", True),
        )
        self.assertIn("WITH __pg_chunk_keys AS MATERIALIZED", chunk.sql)
        self.assertIn(
            "SELECT trunc(t.regtime) AS day, count(DISTINCT t.id) AS total",
            chunk.sql,
        )
        self.assertIn("t.id IN (SELECT __pg_cursor FROM __pg_chunk_keys)", chunk.sql)
        self.assertIn("GROUP BY trunc(t.regtime)", chunk.sql)
        self.assertEqual(chunk.parameters, (100, 200, 300, 5000))
        self.assertTrue(all(type(value) is int for value in chunk.parameters))
        self.assertEqual(chunk.group_indexes, (0,))
        self.assertEqual(chunk.count_index, 1)
        self.assertEqual(chunk.result_column_count, 2)

    def test_grouped_chunk_maps_group_alias_and_multiple_select_fields(self) -> None:
        chunk = build_grouped_chunk_query(
            "SELECT t.kind AS kind, trunc(t.regtime) AS day, count(*) "
            "FROM tran t GROUP BY day, kind",
            ("t.id",),
            None,
            100,
        )
        self.assertEqual(chunk.group_indexes, (0, 1))
        self.assertEqual(chunk.count_index, 2)
        self.assertIn("GROUP BY day, kind", chunk.sql)

    def test_grouped_hidden_group_falls_back_to_snapshot(self) -> None:
        choice = choose_strategy(
            "SELECT t.kind, count(*) FROM tran t GROUP BY t.id, t.kind",
            "t.id",
            100,
        )
        self.assertEqual(choice.strategy, "snapshot")
        self.assertIn("Все групповые поля", choice.reason)

    def test_grouped_order_and_composite_cursor_fall_back_to_snapshot(self) -> None:
        ordered = choose_strategy(
            "SELECT t.kind, count(*) FROM tran t GROUP BY t.kind ORDER BY t.kind",
            "t.id",
            100,
        )
        composite = choose_strategy(
            "SELECT t.kind, count(*) FROM tran t GROUP BY t.kind",
            ("t.id", "t.regtime"),
            100,
        )
        self.assertEqual(ordered.strategy, "snapshot")
        self.assertIn("ORDER BY", ordered.reason)
        self.assertEqual(composite.strategy, "snapshot")
        self.assertIn("один SQL-курсор", composite.reason)

    def test_grouped_count_is_not_bound_to_tran_and_doer(self) -> None:
        query = (
            "SELECT o.status, count(*) AS orders_count "
            "FROM orders o JOIN payments p ON p.order_id = o.id "
            "WHERE p.state = 'Paid' "
            "GROUP BY o.status"
        )
        choice = choose_strategy(query, "o.id", 5000)
        chunk = build_grouped_chunk_query(query, ("o.id",), None, 5000)
        self.assertEqual(choice.strategy, "grouped")
        self.assertIn("count(DISTINCT o.id) AS orders_count", chunk.sql)
        self.assertIn("FROM orders o JOIN payments p ON p.order_id = o.id", chunk.sql)
        self.assertIn("WHERE p.state = 'Paid'", chunk.sql)
        self.assertIn("GROUP BY o.status", chunk.sql)
        self.assertNotIn("tran", chunk.sql.lower())
        self.assertNotIn("doer", chunk.sql.lower())
        self.assertEqual(chunk.parameters, (5000,))
        self.assertEqual(chunk.group_indexes, (0,))
        self.assertEqual(chunk.count_index, 1)

    def test_auto_falls_back_to_snapshot_for_with(self) -> None:
        choice = choose_strategy("WITH q AS (SELECT 1) SELECT * FROM q", "id", 100)
        self.assertEqual(choice.strategy, "snapshot")

    def test_count_column_warning_does_not_blame_group_by(self) -> None:
        choice = choose_strategy(
            "SELECT count(t.regtime) FROM tran_2026_12_24 t",
            "t.regtime",
            100,
        )
        self.assertEqual(choice.strategy, "snapshot")
        self.assertIn("COUNT(column)", choice.reason)
        self.assertNotIn("GROUP BY", choice.reason)

    def test_snapshot_applies_date_range_after_trailing_comment(self) -> None:
        query = (
            "select count(t.regtime) from tran_2026_12_24 t\n"
            "--where t.regtime > 'old'\n"
            "--and t.regtime < 'old'"
        )
        bounded = build_snapshot_query(
            query,
            "t.regtime",
            "2026-12-24 10:00:00",
            "2026-12-24 10:00:05",
            cursor_type="Date",
        )
        self.assertIn("--and t.regtime < 'old'\nWHERE", bounded.sql)
        self.assertIn("t.regtime BETWEEN %s AND %s", bounded.sql)
        self.assertEqual(
            bounded.parameters,
            (datetime(2026, 12, 24, 10, 0, 0), datetime(2026, 12, 24, 10, 0, 5)),
        )

    def test_snapshot_range_uses_and_and_precedes_group_by(self) -> None:
        bounded = build_snapshot_query(
            "SELECT kind, count(*) FROM test WHERE id > 0 GROUP BY kind ORDER BY kind",
            "id",
            "10",
            "20",
            cursor_type="Number",
        )
        self.assertIn("WHERE id > 0\nAND id BETWEEN %s AND %s\nGROUP BY kind", bounded.sql)
        self.assertEqual(bounded.parameters, (10, 20))

    def test_snapshot_rejects_ambiguous_union_range(self) -> None:
        with self.assertRaises(QueryBuildError):
            build_snapshot_query(
                "SELECT id FROM a UNION ALL SELECT id FROM b",
                "id",
                "10",
                "20",
                cursor_type="Number",
            )

    def test_keyset_number_range_uses_bigint_compatible_parameters(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test",
            "keyset",
            "id",
            "4000000000000000000",
            5,
            end_value="4000000000000001000",
            start_inclusive=True,
            cursor_type="Number",
        )
        self.assertEqual(
            chunk.parameters,
            (4000000000000000000, 4000000000000001000, 6),
        )
        self.assertIs(type(chunk.parameters[0]), int)
        self.assertIs(type(chunk.parameters[1]), int)

    def test_keyset_number_range_preserves_fractional_decimal_parameters(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test",
            "keyset",
            "id",
            "10.25",
            5,
            end_value="20.75",
            start_inclusive=True,
            cursor_type="Number",
        )
        self.assertEqual(chunk.parameters, (Decimal("10.25"), Decimal("20.75"), 6))

    def test_keyset_range_after_comment_is_not_commented_out(self) -> None:
        chunk = build_chunk_query(
            "SELECT id FROM test\n-- trailing comment",
            "keyset",
            "id",
            "10",
            5,
            start_inclusive=True,
            cursor_type="Number",
        )
        self.assertIn("-- trailing comment\nWHERE id >= %s", chunk.sql)
        self.assertEqual(chunk.parameters[0], 10)
        self.assertIs(type(chunk.parameters[0]), int)

    def test_count_star_snapshot_warning_explains_index_requirement(self) -> None:
        query = "select count(*) from tran"
        choice = choose_strategy(query, (), 5000)
        warning = gui.build_snapshot_warning(query, choice.reason, False)
        self.assertEqual(
            warning,
            "Автоматическое разбитие запроса COUNT(*) без использования "
            "SQL-индекса небезопасно и не поддерживается. В этом случае параметр "
            "количества записей на блок не используется.\n"
            "Для разбивки запроса COUNT(*) на блоки используйте SQL-индекс для "
            "текущей таблицы. Например, tran.id для таблицы tran.\n\n"
            "Продолжить?",
        )

    def test_grouped_count_with_cursor_does_not_show_snapshot_warning(self) -> None:
        query = "SELECT trunc(t.regtime), count(*) FROM tran t GROUP BY trunc(t.regtime)"
        choice = choose_strategy(query, "t.id", 5000)
        self.assertEqual(choice.strategy, "grouped")
        self.assertNotIn("SQL-индекс", choice.reason)

    def test_snapshot_warning_order_and_wording(self) -> None:
        warning = gui.build_snapshot_warning(
            "SELECT count(t.regtime) FROM tran t",
            "Причина выбора SNAPSHOT.",
            True,
        )
        self.assertNotIn("CHUNK_SIZE", warning)
        range_position = warning.index("Заданный диапазон значений")
        block_position = warning.index("Количество записей на блок")
        continue_position = warning.index("Продолжить?")
        self.assertLess(range_position, block_position)
        self.assertLess(block_position, continue_position)
        self.assertTrue(warning.endswith("\n\nПродолжить?"))

    def test_custom_chunk_help_contains_complete_template(self) -> None:
        details = gui.STRATEGY_DETAILS["CUSTOM_CHUNK"]
        self.assertIn("t.id AS __chunk_key", details)
        self.assertIn("1 AS __chunk_count", details)
        self.assertIn(":last_key IS NULL", details)
        self.assertIn("LIMIT :chunk_size", details)
        self.assertIn("GROUP BY t.id", details)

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

    def test_group_key_canonicalizes_equal_numeric_representations(self) -> None:
        self.assertEqual(
            gui.encode_group_key_value(Decimal("1.0")),
            gui.encode_group_key_value(Decimal("1.00")),
        )
        self.assertEqual(
            gui.encode_group_key_value(Decimal("-0.00")),
            gui.encode_group_key_value(Decimal("0")),
        )
        self.assertEqual(
            gui.encode_group_key_value(-0.0),
            gui.encode_group_key_value(0.0),
        )
        self.assertNotEqual(
            gui.encode_group_value(Decimal("1.0")),
            gui.encode_group_value(Decimal("1.00")),
        )

    def test_null_group_value_survives_serialization(self) -> None:
        payload = gui.encode_group_value(None)
        self.assertIsNone(gui.decode_group_value(payload))

    def test_native_cursor_values_survive_checkpoint_serialization(self) -> None:
        values = (
            True,
            123,
            Decimal("12345678901234567890.123"),
            1.25,
            datetime(2026, 12, 24, 15, 30, 0),
            date(2026, 12, 24),
            UUID("12345678-1234-5678-1234-567812345678"),
            b"\x00\xff",
            "text",
        )
        encoded = gui.encode_cursor_values(values)
        self.assertIsNotNone(encoded)
        json.dumps(encoded, ensure_ascii=False)
        restored = gui.decode_cursor_values(encoded)
        self.assertEqual(restored, values)
        for original, actual in zip(values, restored):
            self.assertIs(type(actual), type(original))


class ConnectionTests(unittest.TestCase):
    def test_version_3_identity_matches_equivalent_single_cursor_range(self) -> None:
        identity = {
            "sql": "SELECT id FROM test",
            "host": "localhost",
            "port": 5432,
            "database": "test",
            "mode": "Авто",
            "cursor_expressions": ["id"],
            "composite_cursor": False,
            "range_enabled": True,
            "range_expression": "id",
            "range_type": "Number",
            "start_after": "10",
            "end_key": "20",
        }
        state = {
            "version": 3,
            "identity": {
                "sql": "SELECT id FROM test",
                "host": "localhost",
                "port": 5432,
                "database": "test",
                "mode": "Авто",
                "cursor": "id",
                "start_after": "10",
                "end_key": "20",
                "cursor_type": "Number",
            },
        }
        self.assertTrue(gui.Application.identity_matches_saved(identity, state))
        identity["range_expression"] = "other_id"
        self.assertFalse(gui.Application.identity_matches_saved(identity, state))

    def test_background_connection_emits_ready_without_password(self) -> None:
        app = gui.Application.__new__(gui.Application)
        app.events = queue.Queue()
        app.connection_lock = threading.Lock()
        app.connection = None
        connection = FakeConnection()
        app.connect = lambda _config: app.set_connection(connection)  # type: ignore[method-assign]
        config = {
            "host": "db.example.com",
            "port": 5432,
            "database": "reports",
            "user": "reader",
            "password": "secret",
        }
        app.connect_in_background(config)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        self.assertEqual([name for name, _payload in events], ["connection_state", "connection_ready"])
        ready = next(payload for name, payload in events if name == "connection_ready")
        self.assertEqual(ready, "reader@db.example.com:5432/reports")
        self.assertNotIn("secret", str(events))

    def test_close_running_query_cancels_and_closes_database_session(self) -> None:
        class FakeRoot:
            def __init__(self) -> None:
                self.cancelled_job = None
                self.destroyed = False

            def after_cancel(self, job: str) -> None:
                self.cancelled_job = job

            def destroy(self) -> None:
                self.destroyed = True

        app = gui.Application.__new__(gui.Application)
        app.root = FakeRoot()
        app.running = True
        app.connecting = False
        app.closing = False
        app.stop_event = threading.Event()
        app.connection_lock = threading.Lock()
        connection = FakeConnection()
        app.connection = connection
        app.events = queue.Queue()
        app.worker = None
        app.connection_thread = None
        app.poll_job = "poll"
        with patch.object(gui.messagebox, "askyesno", return_value=True):
            app.on_close()
        self.assertTrue(app.closing)
        self.assertTrue(app.stop_event.is_set())
        self.assertEqual(connection.cancel_calls, 1)
        self.assertEqual(connection.close_calls, 1)
        self.assertIsNone(app.get_connection())
        self.assertEqual(app.root.cancelled_job, "poll")
        self.assertTrue(app.root.destroyed)

    def test_connection_completed_during_shutdown_is_closed_immediately(self) -> None:
        app = gui.Application.__new__(gui.Application)
        app.events = queue.Queue()
        app.connection_lock = threading.Lock()
        app.connection = None
        app.closing = False
        connection = FakeConnection()

        def late_connect(**_kwargs: object) -> FakeConnection:
            app.closing = True
            return connection

        config = {
            "host": "localhost",
            "port": 5432,
            "database": "test",
            "sslmode": "prefer",
            "user": "test",
            "password": "secret",
        }
        with patch.object(
            gui,
            "psycopg",
            SimpleNamespace(connect=late_connect),
        ):
            with self.assertRaises(RuntimeError):
                app.connect(config)
        self.assertEqual(connection.close_calls, 1)
        self.assertIsNone(app.get_connection())

    def test_widget_hold_restores_original_readonly_state(self) -> None:
        class FakeWidget:
            def __init__(self, state: str) -> None:
                self.state = state

            def cget(self, _name: str) -> str:
                return self.state

            def configure(self, state: str) -> None:
                self.state = state

        normal = FakeWidget("normal")
        readonly = FakeWidget("readonly")
        states: dict[str, str] = {}
        gui.Application.hold_widgets([normal, readonly], True, states)
        self.assertEqual((normal.state, readonly.state), ("disabled", "disabled"))
        gui.Application.hold_widgets([normal, readonly], False, states)
        self.assertEqual((normal.state, readonly.state), ("normal", "readonly"))


class GuiTests(unittest.TestCase):
    def setUp(self) -> None:
        try:
            self.root = gui.tk.Tk()
        except gui.tk.TclError as error:
            self.skipTest(f"Графический дисплей недоступен: {error}")
        self.root.withdraw()
        self.app = gui.Application(self.root)

    def tearDown(self) -> None:
        if hasattr(self, "root"):
            if self.app.poll_job:
                self.root.after_cancel(self.app.poll_job)
            self.app.close_connection(self.app.get_connection())
            self.root.destroy()

    def test_sql_and_cursor_fields_are_empty_on_startup(self) -> None:
        self.assertEqual(self.app.sql_text.get("1.0", "end-1c"), "")
        self.assertEqual(self.app.cursor_var.get(), "")
        self.assertFalse(self.app.composite_cursor_var.get())
        self.assertFalse(self.app.range_enabled_var.get())
        self.assertEqual(self.app.range_column_var.get(), "")
        self.assertEqual(self.app.start_after_var.get(), "")
        self.assertEqual(self.app.end_value_var.get(), "")

    def test_composite_cursor_adds_and_removes_blank_columns(self) -> None:
        app = self.app
        self.assertEqual(len(app.additional_cursor_rows), 0)
        app.composite_cursor_var.set(True)
        self.assertEqual(len(app.additional_cursor_rows), 1)
        first_entry = app.additional_cursor_rows[0]["entry"]
        self.assertEqual(app.additional_cursor_rows[0]["var"].get(), "")
        self.assertEqual(first_entry.winfo_manager(), "grid")
        app.root.update_idletasks()
        self.assertEqual(first_entry.winfo_x(), app.cursor_entry.winfo_x())
        self.assertEqual(first_entry.winfo_width(), app.cursor_entry.winfo_width())
        app.add_cursor_component()
        self.assertEqual(len(app.additional_cursor_rows), 2)
        second_entry = app.additional_cursor_rows[1]["entry"]
        self.assertEqual(app.additional_cursor_rows[1]["var"].get(), "")
        app.root.update_idletasks()
        self.assertEqual(second_entry.winfo_x(), app.cursor_entry.winfo_x())
        self.assertEqual(second_entry.winfo_width(), app.cursor_entry.winfo_width())
        self.assertGreater(second_entry.winfo_y(), first_entry.winfo_y())
        app.remove_cursor_component(1)
        self.assertEqual(len(app.additional_cursor_rows), 1)
        app.composite_cursor_var.set(False)
        self.assertEqual(first_entry.winfo_manager(), "")
        self.assertEqual(app.get_cursor_expressions(), ())

    def test_range_fields_are_hidden_until_enabled(self) -> None:
        app = self.app
        self.assertEqual(app.range_body.winfo_manager(), "")
        app.range_enabled_var.set(True)
        self.assertNotEqual(app.range_body.winfo_manager(), "")
        app.range_enabled_var.set(False)
        self.assertEqual(app.range_body.winfo_manager(), "")

    def test_connection_indicator_collapse_and_parameter_hold(self) -> None:
        app = self.app
        self.assertEqual(app.connection_status_var.get(), "Не подключено")
        app.set_connection(FakeConnection())
        app.refresh_action_states()
        self.assertEqual(app.connection_status_var.get(), "Подключено")
        self.assertEqual(str(app.connect_button.cget("text")), "Отключить")
        self.assertTrue(
            all(str(widget.cget("state")) == "disabled" for widget in app.connection_controls)
        )

        app.set_running(True)
        self.assertTrue(
            all(str(widget.cget("state")) == "disabled" for widget in app.parameter_controls)
        )
        app.set_running(False)
        self.assertEqual(str(app.parameter_controls[0].cget("state")), "normal")
        self.assertEqual(str(app.parameter_controls[3].cget("state")), "readonly")

        app.set_connection_section_collapsed(True)
        self.assertEqual(app.connection_body.winfo_manager(), "")
        app.set_connection_section_collapsed(False)
        self.assertEqual(app.connection_body.winfo_manager(), "pack")

    def test_date_placeholder_is_not_a_range_value(self) -> None:
        app = self.app
        app.range_enabled_var.set(True)
        app.range_type_var.set("Date")
        for entry in (app.start_entry, app.end_entry):
            self.assertTrue(entry.placeholder_visible)
            self.assertEqual(entry.get(), "dd.mm.yyyy hh24:mi:ss")
            self.assertEqual(entry.get_value(), "")
            self.assertEqual(str(entry.cget("foreground")), "#888888")
            self.assertEqual(int(entry.cget("width")), 24)

        app.start_entry._on_focus_in()
        self.assertEqual(app.start_entry.get(), "__.__.____ __:__:__")
        app.start_entry._insert_text("24122026153000")
        self.assertEqual(app.start_entry.get_value(), "24.12.2026 15:30:00")

        app.end_entry._on_focus_in()
        self.assertEqual(app.end_entry.get(), "__.__.____ __:__:__")
        app.end_entry._insert_text("01012026")
        self.assertEqual(app.end_entry.get_value(), "01.01.2026 __:__:__")
        letter = SimpleNamespace(keysym="a", char="a", state=0)
        self.assertEqual(app.end_entry._on_key(letter), "break")
        self.assertEqual(app.end_entry.get_value(), "01.01.2026 __:__:__")
        backspace = SimpleNamespace(keysym="BackSpace", char="", state=0)
        self.assertEqual(app.end_entry._on_key(backspace), "break")
        self.assertEqual(app.end_entry.get_value(), "01.01.202_ __:__:__")

        app.range_type_var.set("Number")
        for entry in (app.start_entry, app.end_entry):
            self.assertFalse(entry.placeholder_visible)
            self.assertIsNone(entry._paste_clipboard())
            self.assertIsNone(entry._paste_primary())
            self.assertIsNone(entry._cut_selection())

    def test_help_close_button_has_reserved_visible_space(self) -> None:
        self.app.show_strategy_help()
        dialog = next(
            widget
            for widget in reversed(self.root.winfo_children())
            if isinstance(widget, gui.tk.Toplevel)
        )
        close_button = next(
            widget
            for widget in dialog.winfo_children()
            if isinstance(widget, gui.ttk.Button)
            and str(widget.cget("text")) == "Закрыть"
        )
        self.root.deiconify()
        dialog.deiconify()
        self.root.update()
        self.assertEqual(close_button.winfo_manager(), "grid")
        self.assertGreater(close_button.winfo_height(), 20)
        self.assertLessEqual(
            close_button.winfo_y() + close_button.winfo_height(),
            dialog.winfo_height(),
        )
        dialog.destroy()


class ExecutionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(dir=Path.cwd())
        self.directory = Path(self.temporary.name)
        self.progress = self.directory / "query_progress.json"
        self.grouped_state = self.directory / "query_grouped_progress.sqlite3"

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
            else "SELECT day, count(*) FROM test GROUP BY day"
            if mode == "grouped"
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
                else "grouped" if mode == "grouped"
                else "snapshot" if mode == "snapshot"
                else "custom" if mode == "custom"
                else "keyset"
            ),
            "strategy": (
                "base_key" if mode == "count"
                else "grouped" if mode == "grouped"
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
        ), patch.object(gui, "GROUPED_STATE_PATH", self.grouped_state):
            query_mode = "count" if connection.mode == "base_count" else connection.mode
            app.execute_query(self.config(query_mode), saved_state, resume)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        return events, list(self.directory.glob("query_result_*.txt"))

    def test_existing_manual_connection_is_reused_and_retained(self) -> None:
        connection = FakeConnection()
        app = self.make_app(connection)
        app.set_connection(connection)

        def unexpected_connect(_config: dict) -> FakeConnection:
            raise AssertionError("Запрос не должен создавать новое подключение")

        app.connect = unexpected_connect  # type: ignore[method-assign]
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(self.config(), None, False)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        self.assertIn("done", [name for name, _payload in events])
        self.assertIs(app.get_connection(), connection)

    def test_completion_report_counts_keyset_blocks_and_rows(self) -> None:
        events, _files = self.run_query(FakeConnection(source=[0, 1, 2, 3, 4]))
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 3. Отобрано записей: 5",
            logs,
        )

    def composite_config(self) -> dict:
        config = self.config()
        config.pop("cursor_expression", None)
        config["cursor_expressions"] = ("key1", "key2")
        config["range_enabled"] = False
        config["range_expression"] = ""
        config["range_type"] = "String"
        return config

    def test_composite_cursor_processes_all_rows_and_hides_service_columns(self) -> None:
        first = datetime(2026, 12, 24, 10)
        second = datetime(2026, 12, 24, 11)
        connection = FakeConnection(
            source=[(1, first), (1, second), (2, first), (2, second), (3, first)],
            mode="composite",
        )
        app = self.make_app(connection)
        config = self.composite_config()
        config["chunk_size"] = 2
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        self.assertIn("done", [name for name, _payload in events])
        files = list(self.directory.glob("query_result_*.txt"))
        lines = files[0].read_text(encoding="utf-8").splitlines()
        self.assertEqual(len(lines), 6)
        self.assertEqual(lines[0], "value")
        self.assertNotIn("__pg_cursor", files[0].read_text(encoding="utf-8"))
        self.assertEqual(connection.last_parameters[:2], (2, second))
        self.assertIs(type(connection.last_parameters[0]), int)
        self.assertIs(type(connection.last_parameters[1]), datetime)

    def test_composite_cursor_rejects_duplicate_pair_at_boundary(self) -> None:
        moment = datetime(2026, 12, 24, 10)
        connection = FakeConnection(
            source=[(1, moment), (1, moment), (2, moment)],
            mode="composite",
        )
        app = self.make_app(connection)
        config = self.composite_config()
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

    def test_version_3_checkpoint_resumes_with_native_cursor(self) -> None:
        output = self.directory / "query_result_legacy.txt"
        output.write_text("id\n0\n1\n", encoding="utf-8")
        state = {
            "version": 3,
            "identity": self.config()["identity"] | {"cursor_type": "Number"},
            "mode": "select",
            "source_is_count": False,
            "output_file": str(output),
            "last_cursor": "1",
            "rows_written": 2,
            "total_count": 0,
            "keys_processed": 0,
            "header_written": True,
            "blocks_completed": 1,
        }
        events, files = self.run_query(FakeConnection(), state, resume=True)
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(
            output.read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )

    def test_recovery_conflict_retries_same_cursor(self) -> None:
        events, files = self.run_query(FakeConnection(failure=(1, "40001")))
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        self.assertFalse(self.progress.exists())

    def test_reconnect_conflict_is_retried_without_changing_cursor(self) -> None:
        initial = FakeConnection(failure=(1, "40001"), source=[0, 1, 2, 3, 4])
        healthy = FakeConnection(source=[0, 1, 2, 3, 4])
        app = self.make_app(initial)
        app.set_connection(initial)
        connect_attempts = 0

        def flaky_connect(_config: dict) -> FakeConnection:
            nonlocal connect_attempts
            connect_attempts += 1
            if connect_attempts == 1:
                raise FakeDatabaseError(
                    "connection failed: FATAL: canceling statement due to conflict with recovery",
                    "",
                )
            app.set_connection(healthy)
            return healthy

        app.connect = flaky_connect  # type: ignore[method-assign]
        config = self.config()
        config["max_retries"] = 3
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        events = []
        while not app.events.empty():
            events.append(app.events.get())
        self.assertIn("done", [name for name, _payload in events])
        self.assertEqual(connect_attempts, 2)
        files = list(self.directory.glob("query_result_*.txt"))
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        logs = [str(payload) for name, payload in events if name == "log"]
        self.assertTrue(any("попытка 2/3" in message for message in logs), logs)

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
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 2. Отобрано записей: 3",
            logs,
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
        self.assertEqual(state["blocks_completed"], 1)

        resumed = FakeConnection(source=connection.source, mode="base_count")
        events, _files = self.run_query(resumed, state, resume=True)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["count(*)", "3"]
        )
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 2. Отобрано записей: 3",
            logs,
        )

    def test_custom_chunk_uses_template_and_hides_service_columns(self) -> None:
        connection = FakeConnection(source=[0, 1, 2, 3, 4], mode="custom")
        events, files = self.run_query(connection)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["id", "0", "1", "2", "3", "4"],
        )
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 4. Отобрано записей: 5",
            logs,
        )

    @staticmethod
    def grouped_source() -> list[tuple[int, date, int]]:
        first = date(2026, 12, 20)
        second = date(2026, 12, 21)
        return [
            (1, first, 2),
            (2, first, 3),
            (3, second, 4),
            (4, first, 1),
        ]

    def test_grouped_count_merges_groups_and_deduplicates_join_rows(self) -> None:
        events, files = self.run_query(
            FakeConnection(source=self.grouped_source(), mode="grouped")
        )
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["day\tcount(*)", "2026-12-20\t3", "2026-12-21\t1"],
        )
        self.assertFalse(self.progress.exists())
        self.assertFalse(self.grouped_state.exists())
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 3. Отобрано записей: 4",
            logs,
        )

    def test_grouped_recovery_conflict_does_not_double_partial_counts(self) -> None:
        events, files = self.run_query(
            FakeConnection(
                failure=(2, "40001"),
                source=self.grouped_source(),
                mode="grouped",
            )
        )
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["day\tcount(*)", "2026-12-20\t3", "2026-12-21\t1"],
        )
        logs = [str(payload) for name, payload in events if name == "log"]
        self.assertTrue(any("повтор GROUPED с тем же курсором" in item for item in logs))

    def test_grouped_checkpoint_resume_uses_committed_sqlite_cursor(self) -> None:
        initial = FakeConnection(
            failure=(2, "42703"),
            source=self.grouped_source(),
            mode="grouped",
        )
        events, files = self.run_query(initial)
        self.assertIn("error", [name for name, _payload in events], events)
        self.assertTrue(self.progress.exists())
        self.assertTrue(self.grouped_state.exists())
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["day\tcount(*)", "2026-12-20\t2"],
        )
        state = json.loads(self.progress.read_text(encoding="utf-8"))

        resumed = FakeConnection(source=self.grouped_source(), mode="grouped")
        events, files = self.run_query(resumed, state, resume=True)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["day\tcount(*)", "2026-12-20\t3", "2026-12-21\t1"],
        )
        self.assertFalse(self.progress.exists())
        self.assertFalse(self.grouped_state.exists())

    def test_grouped_empty_result_contains_only_original_header(self) -> None:
        events, files = self.run_query(FakeConnection(source=[], mode="grouped"))
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(),
            ["day\tcount(*)"],
        )

    def test_grouped_null_cursor_is_rejected_without_advancing(self) -> None:
        events, _files = self.run_query(
            FakeConnection(source=[(None, date(2026, 12, 20), 2)], mode="grouped")
        )
        self.assertIn("error", [name for name, _payload in events], events)
        error = next(payload for name, payload in events if name == "error")
        self.assertIn("SQL-курсор вернул NULL", error[0])
        state = json.loads(self.progress.read_text(encoding="utf-8"))
        self.assertIsNone(state["last_cursor"])
        self.assertEqual(state["total_count"], 0)

    def test_snapshot_executes_arbitrary_query_once(self) -> None:
        connection = FakeConnection(source=[1, 2, 3], mode="snapshot")
        events, files = self.run_query(connection)
        self.assertIn("done", [name for name, _payload in events], events)
        self.assertEqual(
            files[0].read_text(encoding="utf-8").splitlines(), ["id", "1", "2", "3"]
        )
        logs = [payload for name, payload in events if name == "log"]
        self.assertIn(
            "Выполнение завершено. Выполнено блоков: 1. Отобрано записей: 3",
            logs,
        )

    def test_snapshot_execution_passes_typed_date_range(self) -> None:
        connection = FakeConnection(source=[1, 2, 3], mode="snapshot")
        app = self.make_app(connection)
        config = self.config("snapshot")
        config["cursor_expression"] = "regtime"
        config["cursor_type"] = "Date"
        config["start_after"] = "2026-12-24 10:00:00"
        config["end_key"] = "2026-12-24 10:00:05"
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        self.assertIn("regtime BETWEEN %s AND %s", connection.last_query)
        self.assertEqual(
            connection.last_parameters,
            (datetime(2026, 12, 24, 10, 0, 0), datetime(2026, 12, 24, 10, 0, 5)),
        )

    def test_snapshot_uses_independent_range_without_any_cursor(self) -> None:
        connection = FakeConnection(source=[1, 2, 3], mode="snapshot")
        app = self.make_app(connection)
        config = self.config("snapshot")
        config.pop("cursor_expression", None)
        config["cursor_expressions"] = ()
        config["range_enabled"] = True
        config["range_expression"] = "d.regtime"
        config["range_type"] = "Date"
        config["start_after"] = "2026-12-24 10:00:00"
        config["end_key"] = ""
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        self.assertIn("d.regtime >= %s", connection.last_query)
        self.assertEqual(
            connection.last_parameters,
            (datetime(2026, 12, 24, 10, 0, 0),),
        )

    def test_custom_receives_independently_typed_range_values(self) -> None:
        connection = FakeConnection(source=[0, 1], mode="custom")
        app = self.make_app(connection)
        config = self.config("custom")
        config["range_enabled"] = True
        config["range_expression"] = "d.regtime"
        config["range_type"] = "Date"
        config["start_after"] = "2026-12-24 10:00:00"
        config["end_key"] = "2026-12-24 11:00:00"
        with patch.object(gui, "APP_DIR", self.directory), patch.object(
            gui, "PROGRESS_PATH", self.progress
        ):
            app.execute_query(config, None, False)
        self.assertEqual(
            connection.last_parameters["start_key"],
            datetime(2026, 12, 24, 10),
        )
        self.assertEqual(
            connection.last_parameters["end_key"],
            datetime(2026, 12, 24, 11),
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
