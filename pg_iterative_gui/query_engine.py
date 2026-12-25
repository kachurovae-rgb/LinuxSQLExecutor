"""Safe keyset query rewriting for simple PostgreSQL SELECT and COUNT(*)."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from typing import Any


class QueryBuildError(ValueError):
    """The query cannot be paginated safely by the simple-query engine."""


@dataclass(frozen=True)
class Word:
    value: str
    start: int
    end: int


@dataclass(frozen=True)
class RangeSpec:
    """Inclusive bounds for an arbitrary SQL expression."""

    expression: str
    start_value: str = ""
    end_value: str = ""
    value_type: str = "String"
    enabled: bool = True


@dataclass(frozen=True)
class ChunkQuery:
    sql: str
    parameters: tuple[Any, ...]
    mode: str
    source_is_count: bool
    cursor_count: int = 1


def _skip_quoted(sql: str, start: int, quote: str) -> int:
    index = start + 1
    while index < len(sql):
        if sql[index] == quote:
            if index + 1 < len(sql) and sql[index + 1] == quote:
                index += 2
                continue
            return index + 1
        index += 1
    raise QueryBuildError("Незакрытая кавычка в SQL-запросе.")


def top_level_words(sql: str) -> list[Word]:
    """Return top-level words, ignoring strings, comments and parentheses."""
    words: list[Word] = []
    index = 0
    depth = 0

    while index < len(sql):
        char = sql[index]

        if char in ("'", '"'):
            index = _skip_quoted(sql, index, char)
            continue

        if sql.startswith("--", index):
            end = sql.find("\n", index + 2)
            index = len(sql) if end < 0 else end + 1
            continue

        if sql.startswith("/*", index):
            comment_depth = 1
            index += 2
            while index < len(sql) and comment_depth:
                if sql.startswith("/*", index):
                    comment_depth += 1
                    index += 2
                elif sql.startswith("*/", index):
                    comment_depth -= 1
                    index += 2
                else:
                    index += 1
            if comment_depth:
                raise QueryBuildError("Незакрытый блочный комментарий в SQL-запросе.")
            continue

        if char == "$":
            match = re.match(r"\$[A-Za-z_0-9]*\$", sql[index:])
            if match:
                delimiter = match.group(0)
                end = sql.find(delimiter, index + len(delimiter))
                if end < 0:
                    raise QueryBuildError("Незакрытая dollar-quoted строка в SQL-запросе.")
                index = end + len(delimiter)
                continue

        if char == "(":
            depth += 1
            index += 1
            continue

        if char == ")":
            depth -= 1
            if depth < 0:
                raise QueryBuildError("Несбалансированные скобки в SQL-запросе.")
            index += 1
            continue

        if depth == 0 and char == ";":
            raise QueryBuildError("Несколько SQL-операторов в одном запросе не поддерживаются.")

        if depth == 0 and (char.isalpha() or char == "_"):
            end = index + 1
            while end < len(sql) and (sql[end].isalnum() or sql[end] in ("_", "$")):
                end += 1
            words.append(Word(sql[index:end].upper(), index, end))
            index = end
            continue

        index += 1

    if depth:
        raise QueryBuildError("Несбалансированные скобки в SQL-запросе.")
    return words


def _validate_cursor(cursor: str) -> str:
    cursor = cursor.strip()
    if not cursor:
        raise QueryBuildError(
            "Укажите SQL-выражение курсора, например t.id. "
            "Оно должно быть не NULL и поддерживать сортировку."
        )
    if ";" in cursor or "\x00" in cursor:
        raise QueryBuildError("Некорректное SQL-выражение курсора.")
    return cursor


def cursor_parameter(value: Any, cursor_type: str) -> Any:
    """Return a native psycopg parameter for a manually entered range value."""
    if value is None:
        return None
    text = str(value).strip()
    if not text:
        return None
    try:
        if cursor_type == "Number":
            parsed = Decimal(text)
            if not parsed.is_finite():
                raise InvalidOperation
            # Decimal is sent as PostgreSQL numeric. Comparing a bigint column
            # with numeric can cast the column itself and bypass its btree index.
            # Integral values in the int64 range keep their native integer binding.
            if (
                parsed == parsed.to_integral_value()
                and -(2**63) <= parsed <= 2**63 - 1
            ):
                return int(parsed)
            return parsed
        if cursor_type == "Date":
            return datetime.fromisoformat(text)
    except (ValueError, InvalidOperation) as error:
        raise QueryBuildError(
            f"Значение курсора {text!r} не соответствует типу {cursor_type}."
        ) from error
    return text


def _validate_simple_clauses(words: list[Word], select_list: str) -> int | None:
    forbidden = {
        "GROUP": "GROUP BY",
        "HAVING": "HAVING",
        "WINDOW": "WINDOW",
        "UNION": "UNION",
        "INTERSECT": "INTERSECT",
        "EXCEPT": "EXCEPT",
        "OFFSET": "OFFSET",
        "FETCH": "FETCH",
        "FOR": "FOR UPDATE/FOR SHARE",
    }
    for word in words:
        if word.value in forbidden:
            raise QueryBuildError(
                f"Конструкция {forbidden[word.value]} не поддерживается простым "
                "keyset-алгоритмом. Упростите запрос или уберите эту конструкцию."
            )
        if word.value == "LIMIT":
            raise QueryBuildError(
                "Уберите LIMIT/OFFSET из пользовательского запроса: "
                "их добавляет сама утилита."
            )

    if re.match(r"(?is)^\s*DISTINCT\b", select_list):
        raise QueryBuildError(
            "SELECT DISTINCT пока не поддерживается. Для уникального курсора "
            "уберите DISTINCT либо подготовьте уникальную выборку."
        )
    if re.search(r"(?is)\bOVER\s*\(", select_list):
        raise QueryBuildError("Оконные функции не поддерживаются простым keyset-алгоритмом.")

    order_positions = [word.start for word in words if word.value == "ORDER"]
    if len(order_positions) > 1:
        raise QueryBuildError("Не удалось однозначно определить ORDER BY.")
    return order_positions[0] if order_positions else None


def _range_clause(range_spec: RangeSpec | None) -> tuple[str, tuple[Any, ...]]:
    if range_spec is None or not range_spec.enabled:
        return "", ()

    expression = _validate_cursor(range_spec.expression)
    start = range_spec.start_value.strip()
    end = range_spec.end_value.strip()
    if not start and not end:
        raise QueryBuildError(
            "Для диапазона укажите начальное и/или конечное значение "
            "либо снимите флажок «Диапазон значений»."
        )

    if start and end:
        return (
            f"{expression} BETWEEN %s AND %s",
            (
                cursor_parameter(start, range_spec.value_type),
                cursor_parameter(end, range_spec.value_type),
            ),
        )
    if start:
        return f"{expression} >= %s", (cursor_parameter(start, range_spec.value_type),)
    return f"{expression} <= %s", (cursor_parameter(end, range_spec.value_type),)


def _cursor_aliases(expressions: tuple[str, ...]) -> str:
    if len(expressions) == 1:
        return f"{expressions[0]} AS __pg_cursor"
    return ", ".join(
        f"{expression} AS __pg_cursor_{index}"
        for index, expression in enumerate(expressions, start=1)
    )


def build_keyset_query(
    user_query: str,
    requested_mode: str,
    cursor_expressions: tuple[str, ...] | list[str],
    last_values: tuple[Any, ...] | None,
    chunk_size: int,
    range_spec: RangeSpec | None = None,
) -> ChunkQuery:
    """Build a keyset block for one or an arbitrary number of cursor columns."""
    expressions = tuple(_validate_cursor(value) for value in cursor_expressions)
    if not expressions:
        raise QueryBuildError("Укажите хотя бы одну колонку SQL-курсора.")
    if chunk_size <= 0:
        raise QueryBuildError("CHUNK_SIZE должен быть больше нуля.")
    if last_values is not None and len(last_values) != len(expressions):
        raise QueryBuildError("Количество значений не совпадает с количеством колонок курсора.")
    if last_values is not None and any(value is None for value in last_values):
        raise QueryBuildError("Все значения SQL-курсора должны быть NOT NULL.")

    query = user_query.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    words = top_level_words(query)
    if not words or words[0].value != "SELECT":
        raise QueryBuildError(
            "Поддерживаются простые запросы, начинающиеся с SELECT. "
            "WITH, GROUP BY, UNION и оконные функции этот режим не обрабатывает."
        )

    select_word = words[0]
    try:
        from_word = next(word for word in words[1:] if word.value == "FROM")
    except StopIteration as error:
        raise QueryBuildError("В запросе не найдено FROM.") from error

    select_list = query[select_word.end : from_word.start]
    order_position = _validate_simple_clauses(words, select_list)
    core_end = order_position if order_position is not None else len(query)
    from_and_where = query[from_word.start : core_end].rstrip()

    is_count = bool(
        re.fullmatch(
            r'(?is)\s*count\s*\(\s*\*\s*\)\s*'
            r'(?:as\s+)?(?:"[^"]+"|[a-z_][a-z_0-9$]*)?\s*',
            select_list,
        )
    )
    if requested_mode == "count":
        if not is_count:
            raise QueryBuildError("В режиме COUNT(*) запрос должен иметь вид SELECT count(*) FROM ...")
        mode = "count"
    elif requested_mode in ("select", "keyset"):
        if is_count:
            raise QueryBuildError("Для COUNT(*) используйте BASE_KEY или автоматический режим.")
        mode = "select"
    elif requested_mode == "base_key":
        mode = "base_key"
    else:
        mode = "count" if is_count else "select"

    if mode == "select" and re.search(
        r"(?is)\b(count|sum|avg|min|max|string_agg|array_agg|json_agg|jsonb_agg)\s*\(",
        select_list,
    ):
        raise QueryBuildError(
            "В списке SELECT используется агрегатная функция. Автоматически "
            "разбивается только одиночный COUNT(*); COUNT(column), SUM, AVG и "
            "другие агрегаты требуют SNAPSHOT или CUSTOM_CHUNK."
        )

    parameters: list[Any] = []
    clauses: list[str] = []
    if last_values is not None:
        if len(expressions) == 1:
            clauses.append(f"{expressions[0]} > %s")
        else:
            placeholders = ", ".join(["%s"] * len(expressions))
            clauses.append(f"({', '.join(expressions)}) > ({placeholders})")
        parameters.extend(last_values)

    range_clause, range_parameters = _range_clause(range_spec)
    if range_clause:
        clauses.append(range_clause)
        parameters.extend(range_parameters)

    has_where = any(
        word.value == "WHERE" and from_word.start <= word.start < core_end
        for word in words
    )
    if clauses:
        from_and_where += "\n" + ("AND " if has_where else "WHERE ") + " AND ".join(clauses)

    prefix = query[: select_word.end]
    parameters.append(chunk_size + 1 if mode == "select" else chunk_size)
    cursor_sql = ", ".join(expressions)
    aliases = _cursor_aliases(expressions)

    if mode == "base_key":
        sql = (
            f"{prefix} {aliases} {from_and_where} "
            f"GROUP BY {cursor_sql} ORDER BY {cursor_sql} LIMIT %s"
        )
    elif mode == "count":
        sql = (
            f"{prefix} {aliases}, count(*) AS __pg_count "
            f"{from_and_where} "
            f"GROUP BY {cursor_sql} ORDER BY {cursor_sql} LIMIT %s"
        )
    else:
        sql = (
            f"{prefix} {select_list}, {aliases} "
            f"{from_and_where} ORDER BY {cursor_sql} LIMIT %s"
        )

    return ChunkQuery(
        sql=sql,
        parameters=tuple(parameters),
        mode=mode,
        source_is_count=is_count,
        cursor_count=len(expressions),
    )


def build_chunk_query(
    user_query: str,
    requested_mode: str,
    cursor: str,
    start_after: str,
    chunk_size: int,
    end_value: str = "",
    start_inclusive: bool = False,
    cursor_type: str = "String",
) -> ChunkQuery:
    """Compatibility wrapper for the former single-cursor/range API."""
    start = start_after.strip()
    end = end_value.strip()
    last_values = None
    range_start = start if start_inclusive else ""
    if start and not start_inclusive:
        last_values = (cursor_parameter(start, cursor_type),)
    range_spec = RangeSpec(
        expression=cursor,
        start_value=range_start,
        end_value=end,
        value_type=cursor_type,
        enabled=bool(range_start or end),
    )
    return build_keyset_query(
        user_query,
        requested_mode,
        (cursor,),
        last_values,
        chunk_size,
        range_spec,
    )


@dataclass(frozen=True)
class SnapshotQuery:
    sql: str
    parameters: tuple[Any, ...]


def build_snapshot_query_with_range(
    user_query: str,
    range_spec: RangeSpec | None = None,
) -> SnapshotQuery:
    """Add independent inclusive bounds without splitting the snapshot."""
    query = user_query.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    range_clause, parameters = _range_clause(range_spec)
    if not range_clause:
        return SnapshotQuery(query, ())

    words = top_level_words(query)
    if not words:
        raise QueryBuildError("Пустой SQL-запрос.")
    if words[0].value == "SELECT":
        select_word = words[0]
    elif words[0].value == "WITH":
        try:
            select_word = next(word for word in words[1:] if word.value == "SELECT")
        except StopIteration as error:
            raise QueryBuildError("После WITH не найден основной SELECT.") from error
    else:
        raise QueryBuildError(
            "Диапазон можно добавить только к SELECT или WITH...SELECT."
        )

    main_words = [word for word in words if word.start >= select_word.end]
    try:
        from_word = next(word for word in main_words if word.value == "FROM")
    except StopIteration as error:
        raise QueryBuildError(
            "Для автоматического диапазона в основном SELECT должен быть FROM."
        ) from error

    if any(word.value in ("UNION", "INTERSECT", "EXCEPT") for word in main_words):
        raise QueryBuildError(
            "Диапазон нельзя однозначно добавить к UNION/INTERSECT/EXCEPT. "
            "Внесите границы в каждую часть запроса вручную или используйте CUSTOM_CHUNK."
        )

    clause_positions = [
        word.start
        for word in main_words
        if word.value in ("GROUP", "HAVING", "WINDOW", "ORDER", "LIMIT", "OFFSET", "FETCH", "FOR")
    ]
    insert_at = min(clause_positions) if clause_positions else len(query)
    has_where = any(
        word.value == "WHERE" and word.start > from_word.start
        for word in main_words
    )

    before = query[:insert_at].rstrip()
    after = query[insert_at:].lstrip()
    sql = before + "\n" + ("AND " if has_where else "WHERE ") + range_clause
    if after:
        sql += "\n" + after
    return SnapshotQuery(sql, tuple(parameters))


def build_snapshot_query(
    user_query: str,
    cursor: str,
    start_value: str,
    end_value: str,
    cursor_type: str = "String",
) -> SnapshotQuery:
    """Compatibility wrapper for the former cursor-bound snapshot API."""
    start = start_value.strip()
    end = end_value.strip()
    return build_snapshot_query_with_range(
        user_query,
        RangeSpec(
            expression=cursor,
            start_value=start,
            end_value=end,
            value_type=cursor_type,
            enabled=bool(start or end),
        ),
    )


@dataclass(frozen=True)
class StrategyChoice:
    strategy: str
    reason: str


def choose_strategy(
    user_query: str,
    cursor: str | tuple[str, ...] | list[str],
    chunk_size: int,
) -> StrategyChoice:
    """Choose a safe default; complex SQL falls back to explicit one-pass mode."""
    if ":last_key" in user_query and ":chunk_size" in user_query:
        return StrategyChoice(
            "custom",
            "В SQL обнаружены параметры :last_key и :chunk_size; "
            "используется пользовательский шаблон блока.",
        )

    expressions = (cursor,) if isinstance(cursor, str) else tuple(cursor)
    try:
        chunk = build_keyset_query(user_query, "auto", expressions, None, chunk_size)
    except QueryBuildError as error:
        return StrategyChoice(
            "snapshot",
            "Автоматическое разбиение небезопасно или не поддерживается: " + str(error),
        )

    if chunk.mode == "count":
        return StrategyChoice(
            "base_key",
            "Для COUNT(*) выбран подсчёт уникальных значений базового курсора; "
            "дубли JOIN не увеличивают результат.",
        )
    return StrategyChoice(
        "keyset",
        "Запрос является простой выборкой; используется движение по последнему "
        "значению курсора без OFFSET.",
    )
