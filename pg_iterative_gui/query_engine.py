"""Safe keyset and partial-COUNT query rewriting for PostgreSQL SELECT."""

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


@dataclass(frozen=True)
class GroupedChunkQuery:
    """One partial COUNT(*) block and the layout of its original result."""

    sql: str
    parameters: tuple[Any, ...]
    group_indexes: tuple[int, ...]
    count_index: int
    result_column_count: int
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


def _split_top_level(text: str, delimiter: str = ",") -> list[str]:
    """Split a SQL fragment without splitting expressions or quoted text."""
    parts: list[str] = []
    start = 0
    index = 0
    depth = 0
    while index < len(text):
        char = text[index]
        if char in ("'", '"'):
            index = _skip_quoted(text, index, char)
            continue
        if text.startswith("--", index):
            end = text.find("\n", index + 2)
            index = len(text) if end < 0 else end + 1
            continue
        if text.startswith("/*", index):
            comment_depth = 1
            index += 2
            while index < len(text) and comment_depth:
                if text.startswith("/*", index):
                    comment_depth += 1
                    index += 2
                elif text.startswith("*/", index):
                    comment_depth -= 1
                    index += 2
                else:
                    index += 1
            if comment_depth:
                raise QueryBuildError("Незакрытый блочный комментарий в SQL-запросе.")
            continue
        if char == "$":
            match = re.match(r"\$[A-Za-z_0-9]*\$", text[index:])
            if match:
                dollar = match.group(0)
                end = text.find(dollar, index + len(dollar))
                if end < 0:
                    raise QueryBuildError("Незакрытая dollar-quoted строка в SQL-запросе.")
                index = end + len(dollar)
                continue
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                raise QueryBuildError("Несбалансированные скобки в SQL-запросе.")
        elif char == delimiter and depth == 0:
            parts.append(text[start:index].strip())
            start = index + 1
        index += 1
    if depth:
        raise QueryBuildError("Несбалансированные скобки в SQL-запросе.")
    parts.append(text[start:].strip())
    return parts


def _canonical_expression(text: str) -> str:
    """Ignore formatting and unquoted identifier case, preserving literals."""
    result: list[str] = []
    index = 0
    while index < len(text):
        char = text[index]
        if char in ("'", '"'):
            end = _skip_quoted(text, index, char)
            result.append(text[index:end])
            index = end
            continue
        if text.startswith("--", index):
            end = text.find("\n", index + 2)
            index = len(text) if end < 0 else end + 1
            continue
        if text.startswith("/*", index):
            comment_depth = 1
            index += 2
            while index < len(text) and comment_depth:
                if text.startswith("/*", index):
                    comment_depth += 1
                    index += 2
                elif text.startswith("*/", index):
                    comment_depth -= 1
                    index += 2
                else:
                    index += 1
            if comment_depth:
                raise QueryBuildError("Незакрытый блочный комментарий в SQL-запросе.")
            continue
        if char == "$":
            match = re.match(r"\$[A-Za-z_0-9]*\$", text[index:])
            if match:
                dollar = match.group(0)
                end = text.find(dollar, index + len(dollar))
                if end < 0:
                    raise QueryBuildError("Незакрытая dollar-quoted строка в SQL-запросе.")
                result.append(text[index : end + len(dollar)])
                index = end + len(dollar)
                continue
        if not char.isspace():
            result.append(char.upper())
        index += 1
    return "".join(result)


def _select_expression_and_alias(text: str) -> tuple[str, str | None]:
    match = re.fullmatch(
        r'(?is)(.*)\s+AS\s+("(?:[^"]|"")*"|[a-z_][a-z_0-9$]*)\s*',
        text.strip(),
    )
    if not match:
        return text.strip(), None
    return match.group(1).strip(), match.group(2)


def build_grouped_chunk_query(
    user_query: str,
    cursor_expressions: tuple[str, ...] | list[str],
    last_value: Any | None,
    chunk_size: int,
    range_spec: RangeSpec | None = None,
) -> GroupedChunkQuery:
    """Build a partial COUNT block for a structurally verified GROUP BY query."""
    expressions = tuple(_validate_cursor(value) for value in cursor_expressions)
    if not expressions:
        raise QueryBuildError("Укажите хотя бы одну колонку SQL-курсора.")
    cursor_sql = ", ".join(expressions)
    distinct_cursor = (
        expressions[0] if len(expressions) == 1 else f"({cursor_sql})"
    )
    if chunk_size <= 0:
        raise QueryBuildError("CHUNK_SIZE должен быть больше нуля.")

    query = user_query.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    words = top_level_words(query)
    if not words or words[0].value != "SELECT":
        raise QueryBuildError("Блочное GROUP BY поддерживает запросы, начинающиеся с SELECT.")

    forbidden = {
        "HAVING": "HAVING",
        "WINDOW": "WINDOW",
        "UNION": "UNION",
        "INTERSECT": "INTERSECT",
        "EXCEPT": "EXCEPT",
        "LIMIT": "LIMIT",
        "OFFSET": "OFFSET",
        "FETCH": "FETCH",
        "FOR": "FOR UPDATE/FOR SHARE",
    }
    for word in words:
        if word.value in forbidden:
            raise QueryBuildError(
                f"Блочное GROUP BY не поддерживает конструкцию {forbidden[word.value]}."
            )
        if word.value == "ORDER":
            raise QueryBuildError(
                "Блочное GROUP BY пока не поддерживает ORDER BY; "
                "используйте SNAPSHOT для сохранения заданного порядка."
            )

    select_word = words[0]
    try:
        from_word = next(word for word in words[1:] if word.value == "FROM")
    except StopIteration as error:
        raise QueryBuildError("В запросе не найдено FROM.") from error
    group_pairs = [
        (word, words[index + 1])
        for index, word in enumerate(words[:-1])
        if word.value == "GROUP" and words[index + 1].value == "BY"
    ]
    if len(group_pairs) != 1:
        raise QueryBuildError("В запросе должен быть один GROUP BY.")
    group_word, by_word = group_pairs[0]
    if group_word.start < from_word.start:
        raise QueryBuildError("Не удалось определить положение GROUP BY.")

    select_list = query[select_word.end : from_word.start].strip()
    if re.match(r"(?is)^DISTINCT\b", select_list):
        raise QueryBuildError("Блочное GROUP BY не поддерживает SELECT DISTINCT.")
    select_items = _split_top_level(select_list)
    group_list = query[by_word.end :].strip()
    group_items = _split_top_level(group_list)
    if not select_items or any(not item for item in select_items + group_items):
        raise QueryBuildError("Не удалось разобрать список SELECT или GROUP BY.")

    count_pattern = re.compile(
        r'(?is)^count\s*\(\s*\*\s*\)\s*'
        r'(?:as\s+)?(?:"[^"]+"|[a-z_][a-z_0-9$]*)?\s*$'
    )
    count_indexes = [
        index for index, item in enumerate(select_items) if count_pattern.fullmatch(item)
    ]
    if len(count_indexes) != 1:
        raise QueryBuildError(
            "Блочное GROUP BY поддерживает ровно один COUNT(*) и групповые поля."
        )
    count_index = count_indexes[0]
    partial_select_items = list(select_items)
    partial_select_items[count_index] = re.sub(
        r"(?is)^count\s*\(\s*\*\s*\)",
        lambda _match: f"count(DISTINCT {distinct_cursor})",
        select_items[count_index],
        count=1,
    )
    partial_select_list = ", ".join(partial_select_items)
    source_group_indexes = tuple(
        index for index in range(len(select_items)) if index != count_index
    )
    if not source_group_indexes:
        raise QueryBuildError("В запросе с COUNT(*) нет групповых полей.")
    if len(group_items) != len(source_group_indexes):
        raise QueryBuildError(
            "Все групповые поля должны быть перечислены в SELECT, а каждый элемент "
            "GROUP BY должен соответствовать одному групповому полю."
        )

    expression_indexes: dict[str, int] = {}
    alias_indexes: dict[str, int] = {}
    for index in source_group_indexes:
        expression, alias = _select_expression_and_alias(select_items[index])
        canonical = _canonical_expression(expression)
        if not canonical or canonical in expression_indexes:
            raise QueryBuildError("Не удалось однозначно сопоставить групповые поля SELECT.")
        expression_indexes[canonical] = index
        if alias:
            alias_indexes[_canonical_expression(alias)] = index

    mapped_group_indexes: list[int] = []
    for item in group_items:
        if re.fullmatch(r"[0-9]+", item):
            position = int(item) - 1
            mapped = position if position in source_group_indexes else None
        else:
            canonical = _canonical_expression(item)
            mapped = expression_indexes.get(canonical)
            if mapped is None:
                mapped = alias_indexes.get(canonical)
        if mapped is None:
            raise QueryBuildError(
                "Элемент GROUP BY не соответствует групповому полю SELECT. "
                "Скрытые группировки и HAVING требуют SNAPSHOT."
            )
        mapped_group_indexes.append(mapped)
    if set(mapped_group_indexes) != set(source_group_indexes):
        raise QueryBuildError("GROUP BY содержит повторяющиеся или лишние групповые поля.")

    from_and_where = query[from_word.start : group_word.start].rstrip()
    has_where = any(
        word.value == "WHERE" and from_word.start <= word.start < group_word.start
        for word in words
    )

    def add_conditions(source: str, conditions: list[str]) -> str:
        if not conditions:
            return source
        return source + "\n" + ("AND " if has_where else "WHERE ") + " AND ".join(conditions)

    aliases = _cursor_aliases(expressions)
    key_aliases = (
        ["__pg_cursor"]
        if len(expressions) == 1
        else [f"__pg_cursor_{index}" for index in range(1, len(expressions) + 1)]
    )
    key_conditions: list[str] = []
    parameters: list[Any] = []
    if last_value is not None:
        if len(expressions) == 1 and not isinstance(last_value, (tuple, list)):
            last_values = (last_value,)
        else:
            try:
                last_values = tuple(last_value)
            except TypeError as error:
                raise QueryBuildError(
                    "Составной SQL-курсор требует список значений для продолжения."
                ) from error
        if len(last_values) != len(expressions):
            raise QueryBuildError(
                "Количество значений не совпадает с количеством колонок курсора."
            )
        if any(value is None for value in last_values):
            raise QueryBuildError("Все значения SQL-курсора должны быть NOT NULL.")
        if len(expressions) == 1:
            key_conditions.append(f"{expressions[0]} > %s")
        else:
            placeholders = ", ".join(["%s"] * len(expressions))
            key_conditions.append(f"({cursor_sql}) > ({placeholders})")
        parameters.extend(last_values)
    range_clause, range_parameters = _range_clause(range_spec)
    if range_clause:
        key_conditions.append(range_clause)
        parameters.extend(range_parameters)
    key_source = add_conditions(from_and_where, key_conditions)
    outer_condition = (
        f"{expressions[0]} IN (SELECT __pg_cursor FROM __pg_chunk_keys)"
        if len(expressions) == 1
        else f"({cursor_sql}) IN (SELECT {', '.join(key_aliases)} FROM __pg_chunk_keys)"
    )
    outer_source = add_conditions(from_and_where, [outer_condition])
    parameters.append(chunk_size)
    if len(expressions) == 1:
        chunk_key_sql = "max(__pg_cursor) AS __pg_chunk_key"
        result_chunk_keys = "m.__pg_chunk_key"
    else:
        descending = ", ".join(f"{alias} DESC" for alias in key_aliases)
        chunk_key_sql = ",\n        ".join(
            f"(SELECT {alias} FROM __pg_chunk_keys "
            f"ORDER BY {descending} LIMIT 1) AS __pg_chunk_key_{index}"
            for index, alias in enumerate(key_aliases, start=1)
        )
        result_chunk_keys = ", ".join(
            f"m.__pg_chunk_key_{index}" for index in range(1, len(expressions) + 1)
        )
    null_condition = " OR ".join(f"{alias} IS NULL" for alias in key_aliases)

    sql = f"""WITH __pg_chunk_keys AS MATERIALIZED (
    SELECT {aliases}
    {key_source}
    GROUP BY {cursor_sql}
    ORDER BY {cursor_sql}
    LIMIT %s
),
__pg_chunk_metadata AS (
    SELECT
        {chunk_key_sql},
        count(*) AS __pg_chunk_key_count,
        count(*) FILTER (WHERE {null_condition}) AS __pg_chunk_null_count
    FROM __pg_chunk_keys
)
SELECT
    r.*,
    {result_chunk_keys},
    m.__pg_chunk_key_count,
    m.__pg_chunk_null_count
FROM __pg_chunk_metadata AS m
LEFT JOIN (
    SELECT {partial_select_list}, TRUE AS __pg_result_present
    {outer_source}
    GROUP BY {group_list}
) AS r ON TRUE"""
    return GroupedChunkQuery(
        sql=sql,
        parameters=tuple(parameters),
        group_indexes=source_group_indexes,
        count_index=count_index,
        result_column_count=len(select_items),
        cursor_count=len(expressions),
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

    is_count_star = bool(
        re.fullmatch(
            r'(?is)\s*count\s*\(\s*\*\s*\)\s*'
            r'(?:as\s+)?(?:"[^"]+"|[a-z_][a-z_0-9$]*)?\s*',
            select_list,
        )
    )
    count_column_match = re.fullmatch(
        r'(?is)\s*count\s*\(\s*([^()]+?)\s*\)\s*'
        r'(?:as\s+)?(?:"[^"]+"|[a-z_][a-z_0-9$]*)?\s*',
        select_list,
    )
    count_expression = (
        count_column_match.group(1).strip()
        if count_column_match and count_column_match.group(1).strip() != "*"
        else None
    )
    if count_expression and re.match(r"(?is)^DISTINCT\b", count_expression):
        raise QueryBuildError(
            "COUNT(DISTINCT ...) имеет другую семантику и не разбивается "
            "автоматически. Используйте SNAPSHOT или CUSTOM_CHUNK."
        )
    is_cursor_count = bool(
        count_expression
        and any(
            _canonical_expression(count_expression) == _canonical_expression(expression)
            for expression in expressions
        )
    )
    is_count = is_count_star or count_expression is not None
    if requested_mode == "count":
        if not is_count:
            raise QueryBuildError(
                "В режиме COUNT запрос должен содержать одиночный COUNT(*) "
                "или COUNT(выражение)."
            )
        mode = "count"
    elif requested_mode in ("select", "keyset"):
        if is_count:
            raise QueryBuildError("Для COUNT используйте BASE_KEY или автоматический режим.")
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
            "разбиваются одиночные COUNT(*) и COUNT(выражение) при указанном "
            "SQL-курсоре. Другие агрегаты требуют SNAPSHOT или CUSTOM_CHUNK."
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
        value_count = ""
        if count_expression and not is_cursor_count:
            value_count = (
                f", CASE WHEN COUNT({count_expression}) > 0 "
                "THEN 1 ELSE 0 END AS __pg_count"
            )
        sql = (
            f"{prefix} {aliases}{value_count} {from_and_where} "
            f"GROUP BY {cursor_sql} ORDER BY {cursor_sql} LIMIT %s"
        )
    elif mode == "count":
        partial_count = "count(*)" if is_count_star else f"count({count_expression})"
        sql = (
            f"{prefix} {aliases}, {partial_count} AS __pg_count "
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
    except QueryBuildError as keyset_error:
        try:
            build_grouped_chunk_query(
                user_query,
                expressions,
                None,
                chunk_size,
            )
        except QueryBuildError as grouped_error:
            from aggregate_query import (
                build_aggregate_chunk_query,
                build_distinct_chunk_query,
            )

            try:
                build_aggregate_chunk_query(
                    user_query,
                    expressions,
                    None,
                    chunk_size,
                )
            except QueryBuildError as aggregate_error:
                try:
                    build_distinct_chunk_query(
                        user_query,
                        expressions,
                        None,
                        chunk_size,
                    )
                except QueryBuildError as distinct_error:
                    has_group_by = False
                    try:
                        words = top_level_words(user_query)
                        has_group_by = any(
                            word.value == "GROUP"
                            and index + 1 < len(words)
                            and words[index + 1].value == "BY"
                            for index, word in enumerate(words)
                        )
                    except QueryBuildError:
                        pass
                    is_distinct = bool(
                        re.match(r"(?is)^\s*SELECT\s+DISTINCT\b", user_query)
                    )
                    has_aggregate = bool(
                        re.search(
                            r"(?is)\b(count|sum|avg|min|max|string_agg|array_agg|"
                            r"json_agg|jsonb_agg|stddev|variance)\s*\(",
                            user_query,
                        )
                    )
                    if is_distinct:
                        reason = distinct_error
                    elif has_aggregate:
                        reason = aggregate_error
                    elif has_group_by:
                        reason = grouped_error
                    else:
                        reason = keyset_error
                    return StrategyChoice(
                        "snapshot",
                        "Автоматическое разбиение небезопасно или не поддерживается: "
                        + str(reason),
                    )
                return StrategyChoice(
                    "distinct",
                    "SELECT DISTINCT разбивается по значениям курсора; одинаковые "
                    "строки из разных блоков автоматически исключаются в SQLite.",
                )
            return StrategyChoice(
                "aggregate",
                "Агрегатный запрос разбивается по уникальным значениям курсора; "
                "частичные результаты автоматически объединяются в SQLite.",
            )
        return StrategyChoice(
            "grouped",
            "GROUP BY с одним COUNT(*) разбивается по уникальным значениям курсора; "
            "в каждой группе считаются уникальные ключи базовой таблицы, а частичные "
            "результаты автоматически суммируются.",
        )

    if chunk.mode == "count":
        return StrategyChoice(
            "base_key",
            "Для COUNT выбран подсчёт уникальных значений базового курсора; "
            "дубли JOIN не увеличивают результат.",
        )
    return StrategyChoice(
        "keyset",
        "Запрос является простой выборкой; используется движение по последнему "
        "значению курсора без OFFSET.",
    )
