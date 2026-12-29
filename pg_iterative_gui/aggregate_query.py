"""Block SQL for SQLite-backed DISTINCT and mergeable PostgreSQL aggregates."""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any

from query_engine import (
    QueryBuildError,
    RangeSpec,
    _canonical_expression,
    _cursor_aliases,
    _range_clause,
    _select_expression_and_alias,
    _split_top_level,
    _validate_cursor,
    top_level_words,
)


@dataclass(frozen=True)
class AggregateSpec:
    select_index: int
    function: str
    expression: str
    distinct: bool
    partial_indexes: tuple[int, ...]


@dataclass(frozen=True)
class AggregateChunkQuery:
    sql: str
    parameters: tuple[Any, ...]
    operation: str
    group_indexes: tuple[int, ...]
    group_value_indexes: tuple[int, ...]
    aggregates: tuple[AggregateSpec, ...]
    result_column_count: int
    partial_column_count: int
    column_names: tuple[str, ...]
    cursor_count: int = 1

    def layout(self) -> dict[str, Any]:
        return {
            "operation": self.operation,
            "group_indexes": list(self.group_indexes),
            "group_value_indexes": list(self.group_value_indexes),
            "aggregates": [
                {
                    "select_index": spec.select_index,
                    "function": spec.function,
                    "expression": spec.expression,
                    "distinct": spec.distinct,
                    "partial_indexes": list(spec.partial_indexes),
                }
                for spec in self.aggregates
            ],
            "result_column_count": self.result_column_count,
            "partial_column_count": self.partial_column_count,
            "column_names": list(self.column_names),
            "cursor_count": self.cursor_count,
        }


_AGGREGATE_RE = re.compile(
    r'(?is)^(?P<function>count|sum|avg|min|max)\s*'
    r'\(\s*(?P<body>.*)\)\s*'
    r'(?:as\s+)?(?P<alias>"(?:[^"]|"")*"|[a-z_][a-z_0-9$]*)?\s*$'
)
_SIMPLE_AGGREGATE_RE = re.compile(
    r"(?is)\b(count|sum|avg|min|max|string_agg|array_agg|json_agg|jsonb_agg|"
    r"stddev|stddev_pop|stddev_samp|variance|var_pop|var_samp|bool_and|bool_or|"
    r"every|bit_and|bit_or)\s*\("
)
_FORBIDDEN = {
    "HAVING": "HAVING",
    "WINDOW": "WINDOW",
    "UNION": "UNION",
    "INTERSECT": "INTERSECT",
    "EXCEPT": "EXCEPT",
    "LIMIT": "LIMIT",
    "OFFSET": "OFFSET",
    "FETCH": "FETCH",
    "FOR": "FOR UPDATE/FOR SHARE",
    "FILTER": "FILTER",
    "OVER": "OVER",
}


def _unquote_identifier(value: str) -> str:
    value = value.strip()
    if value.startswith('"') and value.endswith('"'):
        return value[1:-1].replace('""', '"')
    return value


def _output_column_name(item: str, aggregate: re.Match[str] | None = None) -> str:
    if aggregate is not None:
        alias = aggregate.group("alias")
        if alias:
            return _unquote_identifier(alias)
        return aggregate.group("function").lower()
    expression, alias = _select_expression_and_alias(item)
    if alias:
        return _unquote_identifier(alias)
    simple = re.fullmatch(
        r'(?is)\s*(?:(?:"(?:[^"]|"")*"|[a-z_][a-z_0-9$]*)\.)*'
        r'("(?:[^"]|"")*"|[a-z_][a-z_0-9$]*)\s*',
        expression,
    )
    if simple:
        return _unquote_identifier(simple.group(1))
    function = re.match(r"(?is)\s*([a-z_][a-z_0-9$]*)\s*\(", expression)
    if function:
        return function.group(1).lower()
    return "?column?"


def _prepare_query(user_query: str) -> tuple[str, list, Any, Any, str]:
    query = user_query.strip()
    if query.endswith(";"):
        query = query[:-1].rstrip()
    words = top_level_words(query)
    if not words or words[0].value != "SELECT":
        raise QueryBuildError("Блочное агрегирование поддерживает запросы, начинающиеся с SELECT.")
    for word in words:
        if word.value in _FORBIDDEN:
            raise QueryBuildError(
                f"Блочное агрегирование не поддерживает конструкцию {_FORBIDDEN[word.value]}."
            )
        if word.value == "ORDER":
            raise QueryBuildError(
                "Блочное агрегирование пока не поддерживает ORDER BY; "
                "используйте SNAPSHOT для сохранения заданного порядка."
            )
    select_word = words[0]
    try:
        from_word = next(word for word in words[1:] if word.value == "FROM")
    except StopIteration as error:
        raise QueryBuildError("В запросе не найдено FROM.") from error
    select_list = query[select_word.end : from_word.start].strip()
    return query, words, select_word, from_word, select_list


def _group_by_parts(words: list, from_word: Any) -> tuple[Any | None, Any | None]:
    pairs = [
        (word, words[index + 1])
        for index, word in enumerate(words[:-1])
        if word.value == "GROUP" and words[index + 1].value == "BY"
    ]
    if len(pairs) > 1:
        raise QueryBuildError("В запросе должен быть не более одного GROUP BY.")
    if not pairs:
        return None, None
    group_word, by_word = pairs[0]
    if group_word.start < from_word.start:
        raise QueryBuildError("Не удалось определить положение GROUP BY.")
    return group_word, by_word


def _map_group_indexes(
    select_items: list[str],
    group_items: list[str],
    source_group_indexes: tuple[int, ...],
) -> None:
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
    mapped: list[int] = []
    for item in group_items:
        if re.fullmatch(r"[0-9]+", item):
            position = int(item) - 1
            mapped_index = position if position in source_group_indexes else None
        else:
            canonical = _canonical_expression(item)
            mapped_index = expression_indexes.get(canonical)
            if mapped_index is None:
                mapped_index = alias_indexes.get(canonical)
        if mapped_index is None:
            raise QueryBuildError(
                "Элемент GROUP BY не соответствует групповому полю SELECT. "
                "Скрытые группировки и HAVING требуют SNAPSHOT."
            )
        mapped.append(mapped_index)
    if set(mapped) != set(source_group_indexes):
        raise QueryBuildError("GROUP BY содержит повторяющиеся или лишние групповые поля.")


def _key_parts(
    cursor_expressions: tuple[str, ...],
    from_and_where: str,
    has_where: bool,
    last_value: Any | None,
    chunk_size: int,
    range_spec: RangeSpec | None,
) -> tuple[str, str, tuple[Any, ...]]:
    def add_conditions(source: str, conditions: list[str]) -> str:
        if not conditions:
            return source
        return source + "\n" + ("AND " if has_where else "WHERE ") + " AND ".join(conditions)

    expressions = tuple(cursor_expressions)
    cursor_sql = ", ".join(expressions)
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
    else:
        descending = ", ".join(f"{alias} DESC" for alias in key_aliases)
        chunk_key_sql = ",\n        ".join(
            f"(SELECT {alias} FROM __pg_chunk_keys "
            f"ORDER BY {descending} LIMIT 1) AS __pg_chunk_key_{index}"
            for index, alias in enumerate(key_aliases, start=1)
        )
    null_condition = " OR ".join(f"{alias} IS NULL" for alias in key_aliases)
    keys_sql = f"""WITH __pg_chunk_keys AS MATERIALIZED (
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
)"""
    return keys_sql, outer_source, tuple(parameters)


def _final_sql(
    keys_sql: str,
    partial_sql: str,
    extra_cte: str = "",
    cursor_count: int = 1,
) -> str:
    if extra_cte:
        keys_sql += ",\n" + extra_cte
    chunk_keys = (
        "m.__pg_chunk_key"
        if cursor_count == 1
        else ", ".join(
            f"m.__pg_chunk_key_{index}" for index in range(1, cursor_count + 1)
        )
    )
    return f"""{keys_sql}
SELECT
    r.*,
    {chunk_keys},
    m.__pg_chunk_key_count,
    m.__pg_chunk_null_count
FROM __pg_chunk_metadata AS m
LEFT JOIN (
{partial_sql}
) AS r ON TRUE"""


def build_aggregate_chunk_query(
    user_query: str,
    cursor_expressions: tuple[str, ...] | list[str],
    last_value: Any | None,
    chunk_size: int,
    range_spec: RangeSpec | None = None,
) -> AggregateChunkQuery:
    """Build one partial block for SUM/AVG/MIN/MAX/COUNT and DISTINCT arguments."""
    expressions = tuple(_validate_cursor(value) for value in cursor_expressions)
    if not expressions:
        raise QueryBuildError("Укажите хотя бы одну колонку SQL-курсора.")
    if chunk_size <= 0:
        raise QueryBuildError("CHUNK_SIZE должен быть больше нуля.")

    query, words, _select_word, from_word, select_list = _prepare_query(user_query)
    if re.match(r"(?is)^DISTINCT\b", select_list):
        raise QueryBuildError("SELECT DISTINCT обрабатывается отдельной блочной стратегией.")
    group_word, by_word = _group_by_parts(words, from_word)
    core_end = group_word.start if group_word is not None else len(query)
    from_and_where = query[from_word.start : core_end].rstrip()
    select_items = _split_top_level(select_list)
    group_list = query[by_word.end :].strip() if by_word is not None else ""
    group_items = _split_top_level(group_list) if group_list else []
    if not select_items or any(not item for item in select_items + group_items):
        raise QueryBuildError("Не удалось разобрать список SELECT или GROUP BY.")

    aggregate_matches: dict[int, re.Match[str]] = {}
    for index, item in enumerate(select_items):
        match = _AGGREGATE_RE.fullmatch(item)
        if match:
            aggregate_matches[index] = match
        elif _SIMPLE_AGGREGATE_RE.search(item):
            raise QueryBuildError(
                "Поддерживаются только простые агрегатные функции COUNT, SUM, AVG, MIN и MAX "
                "без FILTER и оконных конструкций."
            )
    if not aggregate_matches:
        raise QueryBuildError("В SELECT не найден поддерживаемый агрегат.")

    source_group_indexes = tuple(
        index for index in range(len(select_items)) if index not in aggregate_matches
    )
    if group_word is None:
        if source_group_indexes:
            raise QueryBuildError("Без GROUP BY неагрегатные поля в SELECT недопустимы.")
    else:
        _map_group_indexes(select_items, group_items, source_group_indexes)

    parsed_aggregates: list[dict[str, Any]] = []
    for index, match in aggregate_matches.items():
        function = match.group("function").lower()
        body = match.group("body").strip()
        distinct = bool(re.match(r"(?is)^DISTINCT\b", body))
        expression = re.sub(r"(?is)^DISTINCT\b", "", body, count=1).strip()
        if not expression:
            raise QueryBuildError("В агрегатной функции не указано выражение.")
        if expression == "*":
            if function != "count" or distinct:
                raise QueryBuildError("Звёздочка допускается только в COUNT(*).")
        if function in ("min", "max"):
            distinct = False
        parsed_aggregates.append(
            {
                "select_index": index,
                "function": function,
                "expression": expression,
                "distinct": distinct,
            }
        )
    if any(item["distinct"] for item in parsed_aggregates) and len(parsed_aggregates) != 1:
        raise QueryBuildError(
            "Агрегат с DISTINCT пока должен быть единственным агрегатом в SELECT."
        )

    base_items = [_cursor_aliases(expressions)]
    for index in source_group_indexes:
        expression, _alias = _select_expression_and_alias(select_items[index])
        base_items.append(f"{expression} AS __pg_group_{index}")
    for position, aggregate in enumerate(parsed_aggregates):
        if aggregate["expression"] != "*":
            base_items.append(
                f"{aggregate['expression']} AS __pg_value_{position}"
            )

    has_where = any(
        word.value == "WHERE" and from_word.start <= word.start < core_end
        for word in words
    )
    keys_sql, outer_source, parameters = _key_parts(
        expressions,
        from_and_where,
        has_where,
        last_value,
        chunk_size,
        range_spec,
    )
    cursor_sql = ", ".join(expressions)
    base_cte = f"""__pg_base_rows AS MATERIALIZED (
    SELECT DISTINCT ON ({cursor_sql})
        {', '.join(base_items)}
    {outer_source}
    ORDER BY {cursor_sql}
)"""

    partial_items: list[str] = []
    group_value_indexes: list[int] = []
    specs: list[AggregateSpec] = []
    group_aliases = [f"__pg_group_{index}" for index in source_group_indexes]
    for index in source_group_indexes:
        group_value_indexes.append(len(partial_items))
        partial_items.append(f"__pg_group_{index}")

    aggregate_position = 0
    for index in range(len(select_items)):
        if index not in aggregate_matches:
            continue
        aggregate = parsed_aggregates[aggregate_position]
        value_alias = f"__pg_value_{aggregate_position}"
        function = aggregate["function"]
        expression = aggregate["expression"]
        start_index = len(partial_items)
        if aggregate["distinct"]:
            partial_items.append(value_alias)
            partial_indexes = (start_index,)
        elif function == "count":
            argument = "*" if expression == "*" else value_alias
            partial_items.append(f"count({argument}) AS __pg_partial_{start_index}")
            partial_indexes = (start_index,)
        elif function == "avg":
            partial_items.extend(
                [
                    f"sum({value_alias}) AS __pg_partial_{start_index}",
                    f"count({value_alias}) AS __pg_partial_{start_index + 1}",
                ]
            )
            partial_indexes = (start_index, start_index + 1)
        else:
            partial_items.append(
                f"{function}({value_alias}) AS __pg_partial_{start_index}"
            )
            partial_indexes = (start_index,)
        specs.append(
            AggregateSpec(
                select_index=index,
                function=function,
                expression=expression,
                distinct=aggregate["distinct"],
                partial_indexes=partial_indexes,
            )
        )
        aggregate_position += 1

    group_by_sql = ""
    if any(spec.distinct for spec in specs):
        group_by_items = group_aliases + [
            f"__pg_value_{position}"
            for position, spec in enumerate(specs)
            if spec.distinct
        ]
        group_by_sql = "\n    GROUP BY " + ", ".join(group_by_items)
    elif group_aliases:
        group_by_sql = "\n    GROUP BY " + ", ".join(group_aliases)
    partial_sql = (
        "    SELECT "
        + ", ".join(partial_items)
        + ", TRUE AS __pg_result_present\n"
        + "    FROM __pg_base_rows"
        + group_by_sql
    )
    column_names = tuple(
        _output_column_name(item, aggregate_matches.get(index))
        for index, item in enumerate(select_items)
    )
    return AggregateChunkQuery(
        sql=_final_sql(keys_sql, partial_sql, base_cte, len(expressions)),
        parameters=parameters,
        operation="aggregate",
        group_indexes=source_group_indexes,
        group_value_indexes=tuple(group_value_indexes),
        aggregates=tuple(specs),
        result_column_count=len(select_items),
        partial_column_count=len(partial_items),
        column_names=column_names,
        cursor_count=len(expressions),
    )


def build_distinct_chunk_query(
    user_query: str,
    cursor_expressions: tuple[str, ...] | list[str],
    last_value: Any | None,
    chunk_size: int,
    range_spec: RangeSpec | None = None,
) -> AggregateChunkQuery:
    """Build one PostgreSQL DISTINCT block for global SQLite deduplication."""
    expressions = tuple(_validate_cursor(value) for value in cursor_expressions)
    if not expressions:
        raise QueryBuildError("Укажите хотя бы одну колонку SQL-курсора.")
    if chunk_size <= 0:
        raise QueryBuildError("CHUNK_SIZE должен быть больше нуля.")

    query, words, _select_word, from_word, select_list = _prepare_query(user_query)
    distinct_match = re.match(r"(?is)^DISTINCT\b", select_list)
    if not distinct_match:
        raise QueryBuildError("В запросе не найден SELECT DISTINCT.")
    group_word, _by_word = _group_by_parts(words, from_word)
    if group_word is not None:
        raise QueryBuildError("SELECT DISTINCT с GROUP BY пока не поддерживается.")
    from_and_where = query[from_word.start :].rstrip()
    plain_select_list = select_list[distinct_match.end() :].strip()
    select_items = _split_top_level(plain_select_list)
    if not select_items or any(not item for item in select_items):
        raise QueryBuildError("Не удалось разобрать список SELECT DISTINCT.")
    if any(_SIMPLE_AGGREGATE_RE.search(item) for item in select_items):
        raise QueryBuildError("SELECT DISTINCT с агрегатами не поддерживается.")
    has_where = any(
        word.value == "WHERE" and from_word.start <= word.start
        for word in words
    )
    keys_sql, outer_source, parameters = _key_parts(
        expressions,
        from_and_where,
        has_where,
        last_value,
        chunk_size,
        range_spec,
    )
    partial_sql = (
        "    SELECT DISTINCT "
        + ", ".join(select_items)
        + ", TRUE AS __pg_result_present\n    "
        + outer_source
    )
    return AggregateChunkQuery(
        sql=_final_sql(keys_sql, partial_sql, cursor_count=len(expressions)),
        parameters=parameters,
        operation="distinct_rows",
        group_indexes=(),
        group_value_indexes=tuple(range(len(select_items))),
        aggregates=(),
        result_column_count=len(select_items),
        partial_column_count=len(select_items),
        column_names=tuple(_output_column_name(item) for item in select_items),
        cursor_count=len(expressions),
    )
