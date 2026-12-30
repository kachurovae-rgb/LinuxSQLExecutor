#!/usr/bin/env python3
"""Linux GUI utility for resumable, chunked PostgreSQL queries."""

from __future__ import annotations

import base64
import csv
import json
import math
import os
import queue
import re
import sqlite3
import sys
import threading
import time
import tkinter as tk
import traceback
from datetime import date, datetime
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path
from uuid import UUID
from tkinter import messagebox, scrolledtext, ttk
from typing import Any

from aggregate_query import (
    AggregateChunkQuery,
    build_aggregate_chunk_query,
    build_distinct_chunk_query,
)
from query_engine import (
    QueryBuildError,
    RangeSpec,
    build_grouped_chunk_query,
    build_keyset_query,
    build_snapshot_query_with_range,
    choose_strategy,
    cursor_parameter,
)
from sql_editor import PostgreSqlEditor, sanitize_sql_text

try:
    import psycopg
except ImportError:
    psycopg = None


APP_NAME = "PostgreSQL — итерационные запросы"
APP_VERSION = "1.0"
# In a PyInstaller onefile build __file__ points to a temporary extraction
# directory. Keep profiles, progress and results beside the executable instead.
if getattr(sys, "frozen", False):
    APP_DIR = Path(sys.executable).resolve().parent
else:
    APP_DIR = Path(__file__).resolve().parent
PROFILES_PATH = APP_DIR / "connections.json"
PROGRESS_PATH = APP_DIR / "query_progress.json"
GROUPED_STATE_PATH = APP_DIR / "query_grouped_progress.sqlite3"
LAST_SESSION_PATH = APP_DIR / "last_session.json"
STATE_VERSION = 4
LAST_SESSION_VERSION = 1

STRATEGY_HELP = """АВТО
Утилита анализирует SQL и выбирает стратегию. Простая выборка с указанным SQL-курсором переводится в KEYSET. Одиночный COUNT(*) и поддерживаемый COUNT(выражение) обрабатываются через BASE_KEY при наличии SQL-курсора, в том числе составного; выражение не обязано совпадать с курсором. GROUP BY с одним COUNT(*), одиночным или составным курсором и явно сопоставимыми групповыми полями автоматически разбивается через GROUPED. При одиночном или составном курсоре также автоматически разбиваются SUM, AVG, MIN и MAX (в том числе несколько агрегатов одновременно), COUNT/SUM/AVG(DISTINCT ...) и SELECT DISTINCT: частичные результаты объединяются в локальной SQLite-базе. SQL с параметрами :last_key и :chunk_size считается CUSTOM_CHUNK. Если безопасно разбить запрос нельзя, выбирается SNAPSHOT и до запуска показывается предупреждение с фактической причиной.

KEYSET — построчная выборка по уникальному курсору
В исходный запрос добавляется продолжение после последнего сохранённого значения или комбинации значений, сортировка по всем колонкам курсора и ограничение блока. Флажок «Составной SQL-курсор» открывает вторую колонку и кнопку «+» для добавления любого числа дополнительных колонок. Все поля изначально пустые, типы значений определяются автоматически из результата PostgreSQL. Колонки должны быть NOT NULL и сортируемыми, а их комбинация — уникальной на границе блока. Дополнительная строка проверяет границу: при неуникальности прогресс не меняется.

BASE_KEY — уникальные базовые ключи
Все колонки курсора группируются и сортируются в указанном порядке. Для исходного COUNT(*) результатом является количество уникальных значений или комбинаций. COUNT(выражение) поддерживается с одиночным и составным курсором, выражение может не совпадать с курсором: на каждый ключ добавляется 1 при не NULL значении и 0 при NULL. Дубли JOIN не увеличивают результат. COUNT/SUM/AVG(DISTINCT ...) в AUTO обрабатываются через AGGREGATE с одиночным или составным курсором. Для исходной выборки сохраняется одна строка на комбинацию; остальные столбцы не выгружаются. Для всех строк и столбцов соединения используйте KEYSET с уникальным курсором результата или CUSTOM_CHUNK.

GROUPED — автоматическое блочное агрегирование COUNT(*)
Применяется только в AUTO для GROUP BY с одним COUNT(*), одиночным или составным SQL-курсором и групповыми полями, которые однозначно соответствуют GROUP BY. Сначала выбирается блок уникальных значений или комбинаций курсора, затем в каждой группе рассчитывается COUNT(DISTINCT <курсор>) только для них; для составного курсора используется выражение-кортеж из всех колонок. Утилита сама суммирует одинаковые группы в локальной SQLite-базе и выдаёт обычный TSV. Как и в BASE_KEY, учитываются уникальные ключи базовой таблицы FROM: дубли JOIN не увеличивают результат. HAVING, ORDER BY, другие агрегаты и скрытые группировки остаются в SNAPSHOT либо переходят в AGGREGATE, если соответствуют его правилам.

AGGREGATE и DISTINCT — автоматическое объединение частичных результатов
В AUTO с одиночным или составным SQL-курсором поддерживаются COUNT, SUM, AVG, MIN и MAX с GROUP BY и без него. В одном SELECT может быть несколько обычных агрегатов. Для AVG сохраняются частичные сумма и количество, поэтому итог не является средним от средних. SUM и COUNT складываются, MIN/MAX сравниваются между блоками. NULL обрабатывается по правилам SQL; пустой глобальный запрос возвращает COUNT=0 и NULL для SUM/AVG/MIN/MAX.
COUNT/SUM/AVG(DISTINCT выражение) поддерживаются как единственный агрегат в SELECT: одинаковые не NULL значения из разных блоков учитываются один раз. SELECT DISTINCT собирает полные строки и удаляет повторы между блоками. Промежуточные значения и курсор сохраняются в SQLite одной транзакцией, поэтому повтор или продолжение после сбоя не дублирует результат. После успеха служебная база удаляется, а пользователь получает обычный TSV без ручной постобработки.
Для этих стратегий нужен один или несколько сортируемых NOT NULL курсоров; их комбинация должна быть уникальной. Составной курсор продолжается лексикографически по всем колонкам, а независимый диапазон применяется к каждому блоку. ORDER BY, HAVING, FILTER, OVER, UNION, LIMIT/OFFSET и неподдерживаемые агрегаты остаются в SNAPSHOT. Размер блока ограничивает число уникальных значений или комбинаций курсора, но не число строк JOIN на один ключ.

CUSTOM_CHUNK — пользовательский шаблон блока
Позволяет использовать WITH, GROUP BY, оконные функции и другой сложный SQL. Запрос обязан содержать :last_key и :chunk_size. Необязательный параметр: :chunk_offset. Каждый непустой результат обязан содержать не NULL поле __chunk_key; следующий вызов получит его как :last_key. Пустой результат завершает выполнение. Необязательное логическое поле __chunk_finished завершает выполнение после текущего блока. Если присутствует __chunk_count, значения суммируются и сохраняется только итог; иначе строки записываются в файл. Динамический составной курсор в этой стратегии не применяется: логику курсора задаёт автор шаблона.

SNAPSHOT — произвольный SQL одним проходом
Запрос выполняется одним SQL-оператором с одним снапшотом данных. Подходит для неподдерживаемых агрегатов, оконных функций, UNION и других конструкций, которые нельзя безопасно переписать автоматически. Если включён диапазон значений, его условие добавляется к указанной колонке в основном SELECT; для UNION/INTERSECT/EXCEPT границы нужно внести вручную. Разбиения на блоки нет. При SQLSTATE 40001 весь запрос начинается заново. Перед запуском всегда показывается предупреждение с причиной выбора этой стратегии.

ДИАПАЗОН ЗНАЧЕНИЙ
Диапазон не зависит от колонок курсора. Пользователь указывает произвольную колонку, её тип и включённые начальную и/или конечную границы. При существующем WHERE добавляется AND, иначе — WHERE. В CUSTOM_CHUNK условие пишет автор шаблона, а :start_key и :end_key получают значения границ с выбранным типом. При смене типа диапазона оба поля границ очищаются, чтобы старое значение не было использовано с другим типом."""


SQL_SPLITTING_HELP = """В режиме «Авто» утилита сама определяет, можно ли безопасно разбить запрос. Для большинства вариантов нужен SQL-курсор — сортируемая NOT NULL колонка или комбинация колонок, однозначно определяющая порядок записей.

ОБЫЧНАЯ ВЫБОРКА
Запросы вида SELECT … FROM … WHERE … разбиваются на части по одиночному или составному курсору. Каждая следующая часть продолжается после последней сохранённой записи, поэтому после ошибки повторяется только незавершённый блок.

COUNT(*) И COUNT(выражение)
Одиночный COUNT разбивается по одиночному или составному курсору. Результат — число уникальных значений курсора базовой таблицы FROM: повторы, возникшие из-за JOIN, не увеличивают счётчик. Для COUNT(выражение) учитываются только не NULL значения; выражение может не совпадать с курсором.

GROUP BY С COUNT(*)
Запрос с одним COUNT(*) разбивается при одиночном или составном курсоре, если все поля GROUP BY явно перечислены в SELECT. Частичные результаты одинаковых групп автоматически складываются.

SUM, AVG, MIN И MAX
Поддерживаются запросы с GROUP BY и без него, в том числе несколько обычных агрегатов одновременно. Нужен одиночный или составной курсор. Частичные суммы, количества, минимумы и максимумы объединяются автоматически; AVG вычисляется по общей сумме и общему количеству значений.

DISTINCT
SELECT DISTINCT разбивается по одиночному или составному курсору, а повторяющиеся строки удаляются из итогового результата. Также поддерживается один COUNT, SUM или AVG с DISTINCT в SELECT: значение, встретившееся в разных блоках, учитывается один раз. Такой DISTINCT-агрегат должен быть единственным агрегатом запроса.

ПОЛЬЗОВАТЕЛЬСКИЙ ШАБЛОН
В режиме CUSTOM_CHUNK опытный пользователь может описать собственное разбиение сложного SQL с параметрами :last_key и :chunk_size. Подробный шаблон доступен через кнопку «?» возле выбора режима.

ЕСЛИ АВТОМАТИЧЕСКАЯ РАЗБИВКА НЕ ПОДДЕРЖИВАЕТСЯ
Запрос выполняется одним проходом после предупреждения. Это относится, например, к WITH, оконным функциям, UNION и неподдерживаемым агрегатам. Для автоматических агрегатов и DISTINCT также не поддерживаются ORDER BY, HAVING, FILTER, OVER и LIMIT/OFFSET. В однопроходном режиме после ошибки запрос начинается заново.

Для автоматически разбиваемых запросов можно дополнительно задать диапазон значений: его условие будет добавлено в каждый блок. При смене типа диапазона начальное и конечное значения очищаются. Пользователь всегда получает обычный итоговый файл; ручная обработка промежуточных данных не требуется."""


STRATEGY_SHORT = {
    "KEYSET": "Выгружает строки небольшими частями и запоминает, на какой записи остановился. Подходит для обычных списков и отчётов, где каждую следующую часть можно начать после предыдущей.",
    "BASE_KEY": "Считает или выгружает объекты, а не их связи. Если одной операции соответствует несколько записей в другой таблице, операция всё равно учитывается только один раз.",
    "CUSTOM_CHUNK": "Позволяет опытному пользователю самому описать, как разделить сложный запрос на части. Подходит, когда запрос имеет особую логику и автоматический вариант не подходит.",
    "SNAPSHOT": "Выполняет весь запрос целиком и получает единую картину данных. Подходит для сложных расчётов, но тяжёлый запрос не ускоряется и при обрыве начинается заново.",
}

STRATEGY_DETAILS = {
    "KEYSET": """Как работает стратегия
Утилита берёт небольшое количество записей, запоминает последнее значение или комбинацию значений курсора и следующую часть начинает строго после них. При ошибке повторяется только незавершённая часть. Флажок «Составной SQL-курсор» и кнопка «+» позволяют использовать любое число колонок; их типы определяются автоматически.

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
Все колонки курсора должны быть NOT NULL и сортируемыми, а их комбинация должна однозначно определять порядок. Если на границе части обнаружена повторяющаяся комбинация, утилита остановится, чтобы не пропустить строки.""",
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

Для исходного COUNT(*) сохраняется количество уникальных ключей. Для COUNT(выражение) суммируются только ключи с не NULL значением; выражение может не совпадать с одиночным или составным курсором. Для исходной выборки сохраняется одна строка на ключ.""",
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
2. :start_key и :end_key — начальная и конечная границы из блока «Диапазон значений». Они необязательны: NULL означает отсутствие границы. Автор шаблона сам указывает колонку и условие; автоматической перезаписи CUSTOM_CHUNK нет. Выбранный тип диапазона определяет преобразование значений. CAST приведён для числового t.id; для другой колонки укажите подходящий тип PostgreSQL.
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

Диапазон значений
Если включён диапазон и задана начальная или конечная граница, утилита добавляет условие для указанной произвольной колонки в основной SELECT. При существующем WHERE используется AND. Условие вставляется перед GROUP BY, HAVING, ORDER BY, LIMIT и другими завершающими конструкциями. Для UNION, INTERSECT и EXCEPT автоматическая вставка отклоняется: границы необходимо указать в каждой части вручную.

Типы значений
Тип относится только к колонке диапазона: String передаётся как текст, Number — как число, Date — как значение даты и времени PostgreSQL. Формат ввода даты: ДД.ММ.ГГГГ ЧЧ:ММ:СС. Время не отбрасывается. Типы значений самого курсора определяются автоматически.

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


def encode_cursor_value(value: Any) -> dict[str, Any]:
    """Serialize a native DB cursor value without asking the user for its type."""
    if value is None:
        raise QueryBuildError("Все значения SQL-курсора должны быть NOT NULL.")
    if isinstance(value, bool):
        return {"kind": "bool", "value": value}
    if isinstance(value, int):
        return {"kind": "int", "value": str(value)}
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise QueryBuildError("Числовой курсор должен быть конечным числом.")
        return {"kind": "decimal", "value": str(value)}
    if isinstance(value, float):
        if not math.isfinite(value):
            raise QueryBuildError("Числовой курсор должен быть конечным числом.")
        return {"kind": "float", "value": repr(value)}
    if isinstance(value, datetime):
        return {"kind": "datetime", "value": value.isoformat()}
    if isinstance(value, date):
        return {"kind": "date", "value": value.isoformat()}
    if isinstance(value, UUID):
        return {"kind": "uuid", "value": str(value)}
    if isinstance(value, bytes):
        return {"kind": "bytes", "value": base64.b64encode(value).decode("ascii")}
    if isinstance(value, str):
        return {"kind": "string", "value": value}
    raise QueryBuildError(
        f"Тип значения курсора {type(value).__name__} не поддерживается для checkpoint. "
        "Выберите сортируемую колонку с текстовым, числовым, датой, UUID или bytea-значением."
    )


def decode_cursor_value(payload: dict[str, Any]) -> Any:
    kind = payload.get("kind")
    value = payload.get("value")
    try:
        if kind == "bool":
            return bool(value)
        if kind == "int":
            return int(value)
        if kind == "decimal":
            return Decimal(str(value))
        if kind == "float":
            return float(value)
        if kind == "datetime":
            return datetime.fromisoformat(str(value))
        if kind == "date":
            return date.fromisoformat(str(value))
        if kind == "uuid":
            return UUID(str(value))
        if kind == "bytes":
            return base64.b64decode(str(value), validate=True)
        if kind == "string":
            return str(value)
    except (ValueError, TypeError, InvalidOperation) as error:
        raise QueryBuildError("Не удалось восстановить значение курсора из checkpoint.") from error
    raise QueryBuildError(f"Неизвестный тип значения курсора в checkpoint: {kind!r}.")


def encode_cursor_values(values: tuple[Any, ...] | None) -> list[dict[str, Any]] | None:
    if values is None:
        return None
    return [encode_cursor_value(value) for value in values]


def decode_cursor_values(payload: Any) -> tuple[Any, ...] | None:
    if payload is None:
        return None
    if not isinstance(payload, list):
        raise QueryBuildError("Значения курсора в checkpoint имеют неверный формат.")
    return tuple(decode_cursor_value(item) for item in payload)


def encode_group_value(value: Any) -> dict[str, Any]:
    if value is None:
        return {"kind": "null", "value": None}
    try:
        return encode_cursor_value(value)
    except QueryBuildError as error:
        raise QueryBuildError(
            f"Тип группового значения {type(value).__name__} не поддерживается "
            "блочным агрегированием. Используйте SNAPSHOT."
        ) from error


def encode_group_key_value(value: Any) -> dict[str, Any]:
    """Canonicalize numeric equality while retaining raw values for display."""
    encoded = encode_group_value(value)
    if isinstance(value, Decimal):
        encoded["value"] = "0" if value == 0 else str(value.normalize())
    elif isinstance(value, float) and value == 0:
        encoded["value"] = repr(0.0)
    return encoded


def decode_group_value(payload: dict[str, Any]) -> Any:
    if payload.get("kind") == "null":
        return None
    return decode_cursor_value(payload)


def restore_saved_cursor(saved_state: dict[str, Any]) -> tuple[Any, ...] | None:
    version = saved_state.get("version")
    if version == STATE_VERSION:
        return decode_cursor_values(saved_state.get("last_cursor"))
    if version == 3:
        value = saved_state.get("last_cursor")
        if value is None:
            return None
        legacy_type = saved_state.get("identity", {}).get("cursor_type", "String")
        return (cursor_parameter(value, legacy_type),)
    raise QueryBuildError("Сохранённый прогресс относится к неподдерживаемой версии утилиты.")


def config_cursor_expressions(config: dict[str, Any]) -> tuple[str, ...]:
    if "cursor_expressions" in config:
        return tuple(config["cursor_expressions"])
    legacy = config.get("cursor_expression", "").strip()
    return (legacy,) if legacy else ()


def config_range_spec(config: dict[str, Any]) -> RangeSpec:
    expressions = config_cursor_expressions(config)
    legacy_expression = config.get("cursor_expression", "")
    expression = config.get("range_expression") or (
        expressions[0] if expressions else legacy_expression
    )
    start = config.get("start_after", "")
    end = config.get("end_key", "")
    enabled = bool(config.get("range_enabled", bool(start or end)))
    return RangeSpec(
        expression=expression,
        start_value=start,
        end_value=end,
        value_type=config.get("range_type", config.get("cursor_type", "String")),
        enabled=enabled,
    )


def write_count_result(path: Path, total_count: int) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8") as stream:
        stream.write("count(*)\n")
        stream.write(f"{total_count}\n")
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)


def grouped_metadata(database: sqlite3.Connection, key: str) -> str | None:
    row = database.execute(
        "SELECT value FROM grouped_metadata WHERE key = ?", (key,)
    ).fetchone()
    return None if row is None else str(row[0])


def write_grouped_result(database: sqlite3.Connection, path: Path) -> int:
    """Atomically export the committed partial aggregates as the final TSV."""
    columns_payload = grouped_metadata(database, "columns")
    layout_payload = grouped_metadata(database, "layout")
    if columns_payload is None or layout_payload is None:
        path.touch(exist_ok=True)
        return 0
    columns = json.loads(columns_payload)
    layout = json.loads(layout_payload)
    group_indexes = tuple(int(index) for index in layout["group_indexes"])
    count_index = int(layout["count_index"])
    result_column_count = int(layout["result_column_count"])
    rows = database.execute(
        "SELECT group_values, total_count FROM group_aggregates ORDER BY first_seen"
    ).fetchall()

    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(columns)
        for group_values_payload, total_count in rows:
            group_values = [
                decode_group_value(item) for item in json.loads(group_values_payload)
            ]
            output_row: list[Any] = [None] * result_column_count
            for index, value in zip(group_indexes, group_values):
                output_row[index] = value
            output_row[count_index] = int(total_count)
            writer.writerow([format_cell(value) for value in output_row])
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    return len(rows)


def add_aggregate_numbers(left: Any, right: Any) -> Any:
    """Add numeric partials without routing exact values through SQLite REAL."""
    if isinstance(left, float) or isinstance(right, float):
        return float(left) + float(right)
    if isinstance(left, int) and isinstance(right, int):
        return left + right
    first = left if isinstance(left, Decimal) else Decimal(left)
    second = right if isinstance(right, Decimal) else Decimal(right)
    if not first.is_finite() or not second.is_finite():
        raise QueryBuildError("Не поддерживаются бесконечные или NaN значения агрегата.")
    integer_digits = max(first.adjusted(), second.adjusted(), 0) + 3
    fractional_digits = max(
        0,
        -min(first.as_tuple().exponent, second.as_tuple().exponent),
    )
    with localcontext() as context:
        context.prec = max(38, integer_digits + fractional_digits + 2)
        return first + second


def divide_aggregate_number(total: Any, count: int) -> Any:
    if isinstance(total, float):
        return total / count
    decimal_total = total if isinstance(total, Decimal) else Decimal(total)
    with localcontext() as context:
        context.prec = max(38, len(decimal_total.as_tuple().digits) + 18)
        return decimal_total / Decimal(count)


def initial_aggregate_state(spec: dict[str, Any]) -> dict[str, Any]:
    return {
        "function": spec["function"],
        "distinct": bool(spec["distinct"]),
        "count": "0",
        "sum": None,
        "value": None,
    }


def merge_stored_sum(state: dict[str, Any], value: Any) -> None:
    if value is None:
        return
    if state["sum"] is None:
        state["sum"] = encode_group_value(value)
        return
    current = decode_group_value(state["sum"])
    state["sum"] = encode_group_value(add_aggregate_numbers(current, value))


def merge_stored_extreme(state: dict[str, Any], value: Any) -> None:
    if value is None:
        return
    if state["value"] is None:
        state["value"] = encode_group_value(value)
        return
    current = decode_group_value(state["value"])
    try:
        replace = value < current if state["function"] == "min" else value > current
    except TypeError as error:
        raise QueryBuildError(
            f"Тип значения {type(value).__name__} не поддерживает объединение "
            f"{state['function'].upper()} между блоками."
        ) from error
    if replace:
        state["value"] = encode_group_value(value)


def apply_distinct_value(state: dict[str, Any], value: Any) -> None:
    function = state["function"]
    if function in ("count", "avg"):
        state["count"] = str(int(state["count"]) + 1)
    if function in ("sum", "avg"):
        merge_stored_sum(state, value)
    if function in ("min", "max"):
        merge_stored_extreme(state, value)


def merge_aggregate_row(
    state: dict[str, Any],
    spec: dict[str, Any],
    row: tuple[Any, ...],
) -> None:
    function = spec["function"]
    indexes = spec["partial_indexes"]
    if function == "count":
        state["count"] = str(int(state["count"]) + int(row[indexes[0]] or 0))
    elif function == "sum":
        merge_stored_sum(state, row[indexes[0]])
    elif function == "avg":
        merge_stored_sum(state, row[indexes[0]])
        state["count"] = str(int(state["count"]) + int(row[indexes[1]] or 0))
    elif function in ("min", "max"):
        merge_stored_extreme(state, row[indexes[0]])
    else:
        raise QueryBuildError(f"Неизвестный агрегат {function!r}.")


def merge_storage_rows(
    database: sqlite3.Connection,
    layout: dict[str, Any],
    rows: list[tuple[Any, ...]],
    next_position: int,
) -> int:
    """Merge one committed block and return the next display position."""
    if layout["operation"] == "distinct_rows":
        for row in rows:
            values = [row[index] for index in layout["group_value_indexes"]]
            values_payload = json.dumps(
                [encode_group_value(value) for value in values],
                ensure_ascii=False,
                separators=(",", ":"),
            )
            key_payload = json.dumps(
                [encode_group_key_value(value) for value in values],
                ensure_ascii=False,
                separators=(",", ":"),
            )
            inserted = database.execute(
                "INSERT OR IGNORE INTO storage_rows"
                "(row_key, row_values, first_seen) VALUES (?, ?, ?)",
                (key_payload, values_payload, next_position + 1),
            )
            if inserted.rowcount:
                next_position += 1
        return next_position

    group_value_indexes = layout["group_value_indexes"]
    specs = layout["aggregates"]
    for row in rows:
        group_values = [row[index] for index in group_value_indexes]
        values_payload = json.dumps(
            [encode_group_value(value) for value in group_values],
            ensure_ascii=False,
            separators=(",", ":"),
        )
        key_payload = json.dumps(
            [encode_group_key_value(value) for value in group_values],
            ensure_ascii=False,
            separators=(",", ":"),
        )
        existing = database.execute(
            "SELECT aggregate_state FROM storage_groups WHERE group_key = ?",
            (key_payload,),
        ).fetchone()
        states = (
            [initial_aggregate_state(spec) for spec in specs]
            if existing is None
            else json.loads(existing[0])
        )
        for spec, state in zip(specs, states):
            value_index = spec["partial_indexes"][0]
            if spec["distinct"]:
                value = row[value_index]
                if value is None:
                    continue
                value_payload = json.dumps(
                    encode_group_value(value), ensure_ascii=False, separators=(",", ":")
                )
                value_key = json.dumps(
                    encode_group_key_value(value),
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                inserted = database.execute(
                    "INSERT OR IGNORE INTO storage_values"
                    "(group_key, select_index, value_key, value_payload) "
                    "VALUES (?, ?, ?, ?)",
                    (key_payload, spec["select_index"], value_key, value_payload),
                )
                if inserted.rowcount:
                    apply_distinct_value(state, value)
            else:
                merge_aggregate_row(state, spec, row)
        state_payload = json.dumps(states, ensure_ascii=False, separators=(",", ":"))
        if existing is None:
            next_position += 1
            database.execute(
                "INSERT INTO storage_groups"
                "(group_key, group_values, aggregate_state, first_seen) "
                "VALUES (?, ?, ?, ?)",
                (key_payload, values_payload, state_payload, next_position),
            )
        else:
            database.execute(
                "UPDATE storage_groups SET aggregate_state = ? WHERE group_key = ?",
                (state_payload, key_payload),
            )
    return next_position


def aggregate_output_value(spec: dict[str, Any], state: dict[str, Any]) -> Any:
    function = spec["function"]
    if function == "count":
        return int(state["count"])
    if function == "sum":
        return None if state["sum"] is None else decode_group_value(state["sum"])
    if function == "avg":
        count = int(state["count"])
        if not count or state["sum"] is None:
            return None
        return divide_aggregate_number(decode_group_value(state["sum"]), count)
    if function in ("min", "max"):
        return None if state["value"] is None else decode_group_value(state["value"])
    raise QueryBuildError(f"Неизвестный агрегат {function!r}.")


def storage_output_count(database: sqlite3.Connection, operation: str) -> int:
    table = "storage_rows" if operation == "distinct_rows" else "storage_groups"
    return int(database.execute(f"SELECT count(*) FROM {table}").fetchone()[0])


def write_storage_result(database: sqlite3.Connection, path: Path) -> int:
    """Atomically export generic aggregate or DISTINCT state as TSV."""
    layout = json.loads(grouped_metadata(database, "layout") or "null")
    if not layout:
        path.touch(exist_ok=True)
        return 0
    operation = layout["operation"]
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with temporary.open("w", encoding="utf-8", newline="") as stream:
        writer = csv.writer(stream, delimiter="\t", lineterminator="\n")
        writer.writerow(layout["column_names"])
        if operation == "distinct_rows":
            rows = database.execute(
                "SELECT row_values FROM storage_rows ORDER BY first_seen"
            ).fetchall()
            for (values_payload,) in rows:
                values = [decode_group_value(item) for item in json.loads(values_payload)]
                writer.writerow([format_cell(value) for value in values])
        else:
            rows = database.execute(
                "SELECT group_values, aggregate_state FROM storage_groups ORDER BY first_seen"
            ).fetchall()
            for group_values_payload, states_payload in rows:
                group_values = [
                    decode_group_value(item) for item in json.loads(group_values_payload)
                ]
                states = json.loads(states_payload)
                output_row: list[Any] = [None] * layout["result_column_count"]
                for index, value in zip(layout["group_indexes"], group_values):
                    output_row[index] = value
                for spec, state in zip(layout["aggregates"], states):
                    output_row[spec["select_index"]] = aggregate_output_value(spec, state)
                writer.writerow(
                    [
                        format(value, "f") if isinstance(value, Decimal) else format_cell(value)
                        for value in output_row
                    ]
                )
        stream.flush()
        os.fsync(stream.fileno())
    os.replace(temporary, path)
    return len(rows)


def ensure_global_storage_group(database: sqlite3.Connection, layout: dict[str, Any]) -> None:
    if layout["operation"] != "aggregate" or layout["group_indexes"]:
        return
    states = [initial_aggregate_state(spec) for spec in layout["aggregates"]]
    database.execute(
        "INSERT OR IGNORE INTO storage_groups"
        "(group_key, group_values, aggregate_state, first_seen) VALUES ('[]', '[]', ?, 0)",
        (json.dumps(states, ensure_ascii=False, separators=(",", ":")),),
    )


def format_cursor_for_log(cursor: Any) -> str:
    if isinstance(cursor, tuple) and len(cursor) == 1:
        return str(cursor[0])
    return str(cursor)


def format_elapsed_time(elapsed_seconds: float) -> str:
    total_seconds = max(0, int(elapsed_seconds))
    hours, remainder = divmod(total_seconds, 3600)
    minutes, seconds = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}"


def completion_report(
    blocks_completed: int, selected_records: int, elapsed_seconds: float
) -> str:
    return (
        f"Выполнение завершено. Выполнено блоков: {blocks_completed}. "
        f"Отобрано записей: {selected_records}. "
        f"Запрос выполнен за: {format_elapsed_time(elapsed_seconds)}"
    )


def timed_completion_report(
    config: dict[str, Any], blocks_completed: int, selected_records: int
) -> str:
    elapsed_seconds = time.monotonic() - config["_started_monotonic"]
    return completion_report(blocks_completed, selected_records, elapsed_seconds)


def is_recovery_conflict(error: BaseException) -> bool:
    if getattr(error, "sqlstate", None) == "40001":
        return True
    message = str(error).lower()
    return "conflict with recovery" in message or "recovery conflict" in message


def build_snapshot_warning(
    query: str, strategy_reason: str, has_range: bool
) -> str:
    is_count_star = bool(re.search(r"(?is)\bcount\s*\(\s*\*\s*\)", query))
    count_cursor_missing = (
        is_count_star
        and "Укажите хотя бы одну колонку SQL-курсора." in strategy_reason
    )
    if count_cursor_missing:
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
            "\n\nЗаданный диапазон значений будет добавлен в основной SELECT "
            "и применён при выполнении."
        )
    if not count_cursor_missing:
        warning += (
            "\n\nКоличество записей на блок не сократит работу PostgreSQL. "
            "При ошибке 40001 весь запрос начнётся заново."
        )
    return warning + "\n\nПродолжить?"


def load_last_session() -> dict[str, Any]:
    if not LAST_SESSION_PATH.exists():
        return {}
    with LAST_SESSION_PATH.open("r", encoding="utf-8") as stream:
        value = json.load(stream)
    if not isinstance(value, dict) or value.get("version") != LAST_SESSION_VERSION:
        return {}
    return value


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
        self.connection_thread: threading.Thread | None = None
        self.stop_event = threading.Event()
        self.connection_lock = threading.Lock()
        self.connection: Any = None
        self.running = False
        self.connecting = False
        self.closing = False
        self.connection_collapsed = False
        self.additional_cursor_rows: list[dict[str, Any]] = []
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

        try:
            self.last_session = load_last_session()
            self.session_load_error = ""
        except Exception as error:
            self.last_session = {}
            self.session_load_error = str(error)

        def session_text(key: str, default: str = "") -> str:
            value = self.last_session.get(key, default)
            return value if isinstance(value, str) else default

        restored_cursors = self.last_session.get("cursor_expressions", [])
        if not isinstance(restored_cursors, list) or not all(
            isinstance(value, str) for value in restored_cursors
        ):
            restored_cursors = []
        self.restored_cursor_expressions = restored_cursors
        self.initial_sql = session_text("sql", self.DEFAULT_SQL)

        self.profile_var = tk.StringVar()
        self.profile_name_var = tk.StringVar()
        self.host_var = tk.StringVar(value="localhost")
        self.port_var = tk.StringVar(value="5432")
        self.database_var = tk.StringVar()
        self.sslmode_var = tk.StringVar(value="prefer")
        self.user_var = tk.StringVar()
        self.password_var = tk.StringVar()
        self.chunk_var = tk.StringVar(value=session_text("chunk_size", "5000"))
        self.delay_var = tk.StringVar(value=session_text("delay", "30"))
        self.retries_var = tk.StringVar(value=session_text("max_retries", "20"))
        restored_mode = session_text("mode", "Авто")
        if restored_mode not in ("Авто", "KEYSET", "BASE_KEY", "CUSTOM_CHUNK", "SNAPSHOT"):
            restored_mode = "Авто"
        self.mode_var = tk.StringVar(value=restored_mode)
        first_cursor = self.restored_cursor_expressions[0] if self.restored_cursor_expressions else ""
        self.cursor_var = tk.StringVar(value=first_cursor)
        self.composite_cursor_var = tk.BooleanVar(
            value=self.last_session.get("composite_cursor") is True
        )
        self.range_enabled_var = tk.BooleanVar(
            value=self.last_session.get("range_enabled") is True
        )
        self.range_column_var = tk.StringVar(value=session_text("range_expression"))
        restored_range_type = session_text("range_type", "String")
        if restored_range_type not in ("", "String", "Number", "Date"):
            restored_range_type = "String"
        self.range_type_var = tk.StringVar(value=restored_range_type)
        self.start_after_var = tk.StringVar(value=session_text("start_after"))
        self.end_value_var = tk.StringVar(value=session_text("end_key"))
        self.strategy_description_var = tk.StringVar(
            value="Автоматический анализ SQL и выбор безопасной стратегии."
        )
        self.status_var = tk.StringVar(value="Готово")
        self.result_var = tk.StringVar()
        self.connection_status_var = tk.StringVar(value="Не подключено")

        self._build_interface()
        for value in self.restored_cursor_expressions[1:]:
            self.add_cursor_component()
            self.additional_cursor_rows[-1]["var"].set(value)
        self.update_composite_cursor()
        self.update_range_visibility()
        self.update_strategy_description()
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
        if self.session_load_error:
            self.root.after(
                200,
                lambda: messagebox.showwarning(
                    "Восстановление последнего запроса",
                    "Не удалось прочитать сохранённые параметры. "
                    f"Будут использованы значения по умолчанию.\n{self.session_load_error}",
                    parent=self.root,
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
        connection_state = ttk.Frame(connection_header)
        connection_state.pack(side="right")
        self.connection_status_label = ttk.Label(
            connection_state, textvariable=self.connection_status_var
        )
        self.connection_status_label.pack(anchor="e")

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
        database_entry.grid(row=3, column=1, columnspan=4, sticky="ew", pady=4)
        self.sslmode_label = ttk.Label(body, text="SSL mode:")
        self.sslmode_combo = ttk.Combobox(
            body,
            textvariable=self.sslmode_var,
            values=("prefer",),
            width=12,
            state="readonly",
        )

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
        sql_actions = ttk.Frame(sql_frame)
        sql_actions.pack(fill="x", pady=(0, 7))
        self.sql_help_button = ttk.Button(
            sql_actions,
            text="Справка по разбивке SQL",
            command=self.show_sql_splitting_help,
        )
        self.sql_help_button.pack(side="left")
        self.clear_query_button = ttk.Button(
            sql_actions,
            text="Очистить параметры запроса",
            command=self.clear_query_parameters,
        )
        self.clear_query_button.pack(side="left", padx=(8, 0))
        self.sql_text = PostgreSqlEditor(
            sql_frame, height=14, wrap="none", undo=True, font=("TkFixedFont", 10)
        )
        self.sql_text.pack(fill="both", expand=True)
        self.sql_text.insert("1.0", self.initial_sql)

        lower_frame = ttk.Frame(panes)
        panes.add(lower_frame, weight=3)
        parameters = ttk.LabelFrame(lower_frame, text="Параметры выполнения", padding=10)
        parameters.pack(fill="x")
        self.parameters_frame = parameters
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
        ttk.Label(parameters, text="SQL-курсор:").grid(
            row=1, column=2, sticky="w", padx=(20, 6), pady=(10, 0)
        )
        self.cursor_entry = ttk.Entry(parameters, textvariable=self.cursor_var, width=24)
        self.cursor_entry.grid(row=1, column=3, sticky="ew", pady=(10, 0))
        self.composite_check = ttk.Checkbutton(
            parameters,
            text="Составной SQL-курсор",
            variable=self.composite_cursor_var,
        )
        self.composite_check.grid(
            row=1, column=4, columnspan=2, sticky="w", padx=(20, 0), pady=(10, 0)
        )

        self.add_cursor_button = ttk.Button(
            parameters, text="+", width=3, command=self.add_cursor_component
        )
        self.add_cursor_button.grid(row=2, column=5, sticky="e", pady=(6, 0))

        self.range_check = ttk.Checkbutton(
            parameters,
            text="Диапазон значений",
            variable=self.range_enabled_var,
        )
        self.range_check.grid(row=3, column=0, columnspan=2, sticky="w", pady=(8, 0))
        self.range_body = ttk.Frame(parameters)
        self.range_body.grid(row=4, column=0, columnspan=6, sticky="ew", pady=(4, 0))
        self.range_body.columnconfigure(1, weight=1)
        self.range_body.columnconfigure(3, weight=1)

        ttk.Label(self.range_body, text="Колонка таблицы:").grid(
            row=0, column=0, sticky="w", padx=(0, 6), pady=2
        )
        range_column_entry = ttk.Entry(
            self.range_body, textvariable=self.range_column_var, width=24
        )
        range_column_entry.grid(row=0, column=1, sticky="ew", pady=2)
        ttk.Label(self.range_body, text="Тип колонки:").grid(
            row=0, column=2, sticky="w", padx=(20, 6), pady=2
        )
        range_type_combo = ttk.Combobox(
            self.range_body,
            textvariable=self.range_type_var,
            values=("String", "Number", "Date"),
            state="readonly",
            width=12,
        )
        range_type_combo.grid(row=0, column=3, sticky="w", pady=2)

        ttk.Label(self.range_body, text="Начальное значение:").grid(
            row=1, column=0, sticky="w", padx=(0, 6), pady=2
        )
        self.start_entry = PlaceholderEntry(
            self.range_body,
            textvariable=self.start_after_var,
            width=24,
            font=("TkFixedFont", 10),
            placeholder="dd.mm.yyyy hh24:mi:ss",
        )
        self.start_entry.grid(row=1, column=1, sticky="w", pady=2)
        ttk.Label(self.range_body, text="Конечное значение:").grid(
            row=1, column=2, sticky="w", padx=(20, 6), pady=2
        )
        self.end_entry = PlaceholderEntry(
            self.range_body,
            textvariable=self.end_value_var,
            width=24,
            font=("TkFixedFont", 10),
            placeholder="dd.mm.yyyy hh24:mi:ss",
        )
        self.end_entry.grid(row=1, column=3, sticky="w", pady=2)

        self.strategy_description_label = ttk.Label(
            parameters,
            textvariable=self.strategy_description_var,
            wraplength=900,
            foreground="#444444",
        )
        self.strategy_description_label.grid(
            row=5, column=0, columnspan=6, sticky="w", pady=(10, 0)
        )
        self.parameter_controls = [
            chunk_entry,
            delay_entry,
            retries_entry,
            mode_combo,
            help_button,
            self.cursor_entry,
            self.composite_check,
            self.add_cursor_button,
            self.range_check,
            range_column_entry,
            range_type_combo,
            self.start_entry,
            self.end_entry,
            self.clear_query_button,
        ]
        self.mode_var.trace_add(
            "write", lambda *_args: self.update_strategy_description()
        )
        self.composite_cursor_var.trace_add(
            "write", lambda *_args: self.update_composite_cursor()
        )
        self.range_enabled_var.trace_add(
            "write", lambda *_args: self.update_range_visibility()
        )
        self.range_type_var.trace_add(
            "write", lambda *_args: self.on_range_type_change()
        )
        self.add_cursor_button.grid_remove()
        self.range_body.grid_remove()
        self._layout_cursor_rows()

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
        self.clear_log_button = ttk.Button(
            log_frame, text="Очистить", command=self.clear_log, width=12
        )
        self.clear_log_button.pack(anchor="e", pady=(0, 4))
        self.log_text = scrolledtext.ScrolledText(
            log_frame, height=7, state="disabled", wrap="word", font=("TkFixedFont", 9)
        )
        self.log_text.pack(fill="both", expand=True)
        self.update_range_placeholders()

    def update_composite_cursor(self) -> None:
        enabled = self.composite_cursor_var.get()
        if enabled:
            if not self.additional_cursor_rows:
                self.add_cursor_component()
            else:
                self._layout_cursor_rows()
            self.add_cursor_button.grid()
        else:
            self.add_cursor_button.grid_remove()
            self._layout_cursor_rows()

    def add_cursor_component(self) -> None:
        if self.running:
            return
        variable = tk.StringVar()
        label = ttk.Label(self.parameters_frame)
        entry = ttk.Entry(self.parameters_frame, textvariable=variable, width=24)
        row: dict[str, Any] = {
            "label": label,
            "var": variable,
            "entry": entry,
        }
        remove_button = ttk.Button(
            self.parameters_frame,
            text="−",
            width=3,
            command=lambda: self.remove_cursor_component(
                self.additional_cursor_rows.index(row)
            ),
        )
        row["remove"] = remove_button
        self.additional_cursor_rows.append(row)
        self.parameter_controls.extend((entry, remove_button))
        self._layout_cursor_rows()

    def _layout_cursor_rows(self) -> None:
        visible = self.composite_cursor_var.get()
        visible_count = len(self.additional_cursor_rows) if visible else 0

        for index, item in enumerate(self.additional_cursor_rows, start=2):
            item["label"].configure(text=f"Колонка {index}:")
            if visible:
                item["label"].grid(
                    row=index,
                    column=2,
                    sticky="w",
                    padx=(20, 6),
                    pady=(6, 0),
                )
                item["entry"].grid(
                    row=index, column=3, sticky="ew", pady=(6, 0)
                )
                item["remove"].grid(
                    row=index,
                    column=4,
                    sticky="e",
                    padx=(20, 0),
                    pady=(6, 0),
                )
            else:
                for key in ("label", "entry", "remove"):
                    item[key].grid_remove()

        range_row = 2 + visible_count
        self.range_check.grid(
            row=range_row, column=0, columnspan=2, sticky="w", pady=(8, 0)
        )
        self.range_body.grid(
            row=range_row + 1,
            column=0,
            columnspan=6,
            sticky="ew",
            pady=(4, 0),
        )
        if not self.range_enabled_var.get():
            self.range_body.grid_remove()
        self.strategy_description_label.grid(
            row=range_row + 2,
            column=0,
            columnspan=6,
            sticky="w",
            pady=(10, 0),
        )

    def remove_cursor_component(self, index: int) -> None:
        if self.running or not 0 <= index < len(self.additional_cursor_rows):
            return
        row = self.additional_cursor_rows.pop(index)
        for key in ("entry", "remove"):
            widget = row[key]
            if widget in self.parameter_controls:
                self.parameter_controls.remove(widget)
        for key in ("label", "entry", "remove"):
            row[key].destroy()
        self._layout_cursor_rows()

    def clear_query_parameters(self) -> None:
        if self.running:
            return
        self.sql_text.delete("1.0", "end")
        self.chunk_var.set("5000")
        self.delay_var.set("30")
        self.retries_var.set("20")
        self.mode_var.set("Авто")

        self.cursor_var.set("")
        self.composite_cursor_var.set(False)
        while self.additional_cursor_rows:
            self.remove_cursor_component(len(self.additional_cursor_rows) - 1)

        self.range_enabled_var.set(False)
        self.range_column_var.set("")
        self.range_type_var.set("")
        self.start_after_var.set("")
        self.end_value_var.set("")
        self.update_range_placeholders()

    def save_last_session(self) -> None:
        cursor_expressions = [self.cursor_var.get()]
        cursor_expressions.extend(
            row["var"].get() for row in self.additional_cursor_rows
        )
        atomic_write_json(
            LAST_SESSION_PATH,
            {
                "version": LAST_SESSION_VERSION,
                "sql": self.sql_text.get("1.0", "end-1c"),
                "chunk_size": self.chunk_var.get(),
                "delay": self.delay_var.get(),
                "max_retries": self.retries_var.get(),
                "mode": self.mode_var.get(),
                "cursor_expressions": cursor_expressions,
                "composite_cursor": self.composite_cursor_var.get(),
                "range_enabled": self.range_enabled_var.get(),
                "range_expression": self.range_column_var.get(),
                "range_type": self.range_type_var.get(),
                "start_after": self.start_entry.get_value(),
                "end_key": self.end_entry.get_value(),
            },
        )

    def get_cursor_expressions(self) -> tuple[str, ...]:
        first = self.cursor_var.get().strip()
        if not self.composite_cursor_var.get():
            return (first,) if first else ()
        return (first,) + tuple(
            row["var"].get().strip() for row in self.additional_cursor_rows
        )

    def update_range_visibility(self) -> None:
        if self.range_enabled_var.get():
            self.range_body.grid()
        else:
            self.range_body.grid_remove()

    def on_range_type_change(self) -> None:
        self.start_after_var.set("")
        self.end_value_var.set("")
        self.update_range_placeholders()

    def update_range_placeholders(self) -> None:
        enabled = self.range_type_var.get() == "Date"
        self.start_entry.set_placeholder_enabled(enabled)
        self.end_entry.set_placeholder_enabled(enabled)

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
        self.clear_log_button.configure(
            state="disabled" if self.running else "normal"
        )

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

    def update_strategy_description(self) -> None:
        descriptions = {
            "Авто": "Автоматический анализ SQL и выбор безопасной стратегии.",
            "KEYSET": "Построчная выгрузка по одной или нескольким сортируемым колонкам без OFFSET.",
            "BASE_KEY": "Одна запись на уникальную комбинацию колонок; COUNT(*) и COUNT(выражение) не завышаются дублями JOIN.",
            "CUSTOM_CHUNK": "Пользовательский SQL-шаблон с параметрами блока и служебным курсором.",
            "SNAPSHOT": "Любой SQL одним проходом; перед запуском выводится предупреждение.",
        }
        self.strategy_description_var.set(descriptions[self.mode_var.get()])

    def show_sql_splitting_help(self) -> None:
        dialog = tk.Toplevel(self.root)
        dialog.title("Какие запросы разбиваются на блоки")
        dialog.geometry("780x570")
        dialog.minsize(560, 400)
        dialog.transient(self.root)
        dialog.rowconfigure(0, weight=1)
        dialog.columnconfigure(0, weight=1)
        text = scrolledtext.ScrolledText(
            dialog, wrap="word", font=("TkDefaultFont", 11), padx=16, pady=14
        )
        text.grid(row=0, column=0, sticky="nsew")
        text.insert("1.0", SQL_SPLITTING_HELP)
        text.configure(state="disabled")
        close_button = ttk.Button(dialog, text="Закрыть", command=dialog.destroy)
        close_button.grid(row=1, column=0, pady=10)
        self.sql_help_version_label = ttk.Label(
            dialog,
            text=f"Версия: {APP_VERSION}",
            foreground="#555555",
            anchor="e",
        )
        self.sql_help_version_label.grid(
            row=2, column=0, sticky="e", padx=16, pady=(0, 10)
        )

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
        self.sslmode_var.set("prefer")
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
            "sslmode": "prefer",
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
            "sslmode": "prefer",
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
        range_enabled = self.range_enabled_var.get()
        return {
            "sql": query,
            "host": self.host_var.get().strip(),
            "port": int(self.port_var.get()),
            "database": self.database_var.get().strip(),
            "mode": self.mode_var.get(),
            "cursor_expressions": list(self.get_cursor_expressions()),
            "composite_cursor": self.composite_cursor_var.get(),
            "range_enabled": range_enabled,
            "range_expression": self.range_column_var.get().strip() if range_enabled else "",
            "range_type": self.range_type_var.get() if range_enabled else "",
            "start_after": self.start_entry.get_value().strip() if range_enabled else "",
            "end_key": self.end_entry.get_value().strip() if range_enabled else "",
        }

    @staticmethod
    def identity_matches_saved(identity: dict[str, Any], state: dict[str, Any]) -> bool:
        version = state.get("version")
        saved_identity = state.get("identity", {})
        if version == STATE_VERSION:
            return saved_identity == identity
        if version != 3:
            return False

        expressions = identity.get("cursor_expressions", [])
        custom = ":last_key" in identity["sql"] and ":chunk_size" in identity["sql"]
        if not custom and len(expressions) != 1:
            return False
        range_enabled = identity.get("range_enabled", False)
        if (
            range_enabled
            and not custom
            and identity.get("range_expression") != expressions[0]
        ):
            return False
        if range_enabled and identity.get("range_type") != saved_identity.get("cursor_type"):
            return False

        legacy_identity = {
            "sql": identity["sql"],
            "host": identity["host"],
            "port": identity["port"],
            "database": identity["database"],
            "mode": identity["mode"],
            "cursor": (
                saved_identity.get("cursor", "")
                if custom
                else expressions[0]
            ),
            "start_after": identity.get("start_after", "") if range_enabled else "",
            "end_key": identity.get("end_key", "") if range_enabled else "",
            "cursor_type": (
                identity.get("range_type")
                if range_enabled
                else saved_identity.get("cursor_type", "String")
            ),
        }
        return legacy_identity == saved_identity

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

        same_query = self.identity_matches_saved(identity, state)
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
        if self.running or self.closing:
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
        cursor_expressions = self.get_cursor_expressions()
        selected_mode = self.mode_var.get()
        query_is_custom = ":last_key" in query and ":chunk_size" in query
        range_enabled = self.range_enabled_var.get()
        range_expression = self.range_column_var.get().strip()
        range_type = self.range_type_var.get()
        start_after = ""
        end_key = ""

        if (
            self.composite_cursor_var.get()
            and not query_is_custom
            and selected_mode != "SNAPSHOT"
            and (
                len(cursor_expressions) < 2
                or any(not value for value in cursor_expressions)
            )
        ):
            messagebox.showwarning(
                "Составной SQL-курсор",
                "Заполните все отображаемые колонки курсора. "
                "Кнопка «+» добавляет колонку, кнопка «−» удаляет её.",
                parent=self.root,
            )
            return

        if range_enabled:
            if not range_expression and selected_mode != "CUSTOM_CHUNK" and not query_is_custom:
                messagebox.showwarning(
                    "Диапазон значений",
                    "Укажите колонку таблицы для диапазона.",
                    parent=self.root,
                )
                return
            if not self.start_entry.get_value().strip() and not self.end_entry.get_value().strip():
                messagebox.showwarning(
                    "Диапазон значений",
                    "Укажите начальное и/или конечное значение либо снимите флажок диапазона.",
                    parent=self.root,
                )
                return
            try:
                start_after, start_comparable = parse_cursor_value(
                    self.start_entry.get_value(), range_type, "Начальное значение"
                )
                end_key, end_comparable = parse_cursor_value(
                    self.end_entry.get_value(), range_type, "Конечное значение"
                )
                if (
                    start_comparable is not None
                    and end_comparable is not None
                    and start_comparable > end_comparable
                ):
                    raise ValueError("Начальное значение не может быть больше конечного.")
            except ValueError as error:
                messagebox.showwarning("Проверка диапазона значений", str(error), parent=self.root)
                return

        if selected_mode == "Авто":
            choice = choose_strategy(query, cursor_expressions, chunk_size)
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
        range_spec = RangeSpec(
            expression=range_expression,
            start_value=start_after,
            end_value=end_key,
            value_type=range_type,
            enabled=range_enabled,
        )
        if strategy == "custom":
            if ":last_key" not in query or ":chunk_size" not in query:
                messagebox.showwarning(
                    "CUSTOM_CHUNK",
                    "Шаблон должен содержать параметры :last_key и :chunk_size. "
                    "Откройте подробное описание стратегии.",
                    parent=self.root,
                )
                return
            if self.composite_cursor_var.get():
                messagebox.showwarning(
                    "CUSTOM_CHUNK",
                    "Динамический составной курсор применяется в AUTO, KEYSET и BASE_KEY. "
                    "В CUSTOM_CHUNK логику курсора задаёт автор SQL-шаблона; "
                    "снимите флажок составного курсора.",
                    parent=self.root,
                )
                return
        elif strategy == "grouped":
            try:
                build_grouped_chunk_query(
                    query,
                    cursor_expressions,
                    None,
                    chunk_size,
                    range_spec,
                )
            except QueryBuildError as error:
                messagebox.showwarning("Настройка итераций", str(error), parent=self.root)
                return
        elif strategy in ("aggregate", "distinct"):
            try:
                builder = (
                    build_distinct_chunk_query
                    if strategy == "distinct"
                    else build_aggregate_chunk_query
                )
                builder(
                    query,
                    cursor_expressions,
                    None,
                    chunk_size,
                    range_spec,
                )
            except QueryBuildError as error:
                messagebox.showwarning("Настройка итераций", str(error), parent=self.root)
                return
        elif strategy != "snapshot":
            try:
                build_keyset_query(
                    query,
                    requested_mode,
                    cursor_expressions,
                    None,
                    chunk_size,
                    range_spec,
                )
            except QueryBuildError as error:
                messagebox.showwarning("Настройка итераций", str(error), parent=self.root)
                return
        else:
            try:
                build_snapshot_query_with_range(query, range_spec)
            except QueryBuildError as error:
                messagebox.showwarning(
                    "Диапазон значений в SNAPSHOT", str(error), parent=self.root
                )
                return
            warning = build_snapshot_warning(query, strategy_reason, range_enabled)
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
            "cursor_expressions": cursor_expressions,
            "range_enabled": range_enabled,
            "range_expression": range_expression,
            "range_type": range_type,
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

    def clear_log(self) -> None:
        if self.running:
            return
        self.log_text.configure(state="normal")
        self.log_text.delete("1.0", "end")
        self.log_text.configure(state="disabled")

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
        if getattr(self, "closing", False):
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            return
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
        if getattr(self, "closing", False):
            self.close_connection(connection)
        elif self.connection_is_usable(connection):
            self.set_connection(connection)
        else:
            self.close_connection(connection)

    def connect(self, config: dict[str, Any]) -> Any:
        if getattr(self, "closing", False):
            raise RuntimeError("Подключение отменено: приложение закрывается.")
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
            if getattr(self, "closing", False):
                raise RuntimeError("Подключение отменено: приложение закрывается.")
        except Exception:
            if connection is not None:
                try:
                    connection.close()
                except Exception:
                    pass
            raise
        self.set_connection(connection)
        if getattr(self, "closing", False):
            raise RuntimeError("Подключение отменено: приложение закрывается.")
        return connection

    def toggle_database_connection(self) -> None:
        if self.running or self.connecting or self.closing:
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
        self.connection_thread = threading.Thread(
            target=self.connect_in_background,
            args=(config,),
            daemon=True,
        )
        self.connection_thread.start()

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
        config = dict(config)
        config["_started_monotonic"] = time.monotonic()
        strategy = config.get("strategy", "keyset")
        if strategy == "custom":
            self.execute_custom(config, saved_state, resume)
            return
        if strategy == "grouped":
            self.execute_grouped(config, saved_state, resume)
            return
        if strategy in ("aggregate", "distinct"):
            self.execute_storage_aggregate(config, saved_state, resume)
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
            expressions = config_cursor_expressions(config)
            range_spec = config_range_spec(config)
            cursor_count = len(expressions)

            if resume and saved_state is not None:
                output_file = Path(saved_state["output_file"])
                last_cursor = restore_saved_cursor(saved_state)
                rows_written = int(saved_state.get("rows_written", 0))
                total_count = int(saved_state.get("total_count", 0))
                keys_processed = int(saved_state.get("keys_processed", 0))
                header_written = bool(saved_state.get("header_written", False))
                blocks_completed = int(saved_state.get("blocks_completed", 0))
                self.emit(
                    "log",
                    f"Продолжение после курсора {format_cursor_for_log(last_cursor)}; "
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
                chunk = build_keyset_query(
                    query,
                    requested_mode,
                    expressions,
                    last_cursor,
                    chunk_size,
                    range_spec,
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
                    "начало"
                    if last_cursor is None
                    else ", ".join(format_cell(value) for value in last_cursor)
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
                        if any(
                            value is None
                            for row in rows
                            for value in row[:cursor_count]
                        ):
                            raise QueryBuildError("Базовый курсор вернул NULL.")
                        last_cursor = tuple(rows[-1][:cursor_count])
                    finished = received_keys < chunk_size

                    if source_is_count:
                        if rows and len(rows[0]) > cursor_count:
                            block_count = sum(int(row[cursor_count]) for row in rows)
                        else:
                            block_count = received_keys
                        total_count += block_count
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
                        f"последний курсор={format_cursor_for_log(last_cursor)}.",
                    )
                elif actual_mode == "count":
                    received_keys = len(rows)
                    if received_keys:
                        if any(
                            value is None
                            for row in rows
                            for value in row[:cursor_count]
                        ):
                            raise QueryBuildError("Базовый курсор вернул NULL.")
                        block_count = sum(int(row[cursor_count]) for row in rows)
                        total_count += block_count
                        keys_processed += received_keys
                        last_cursor = tuple(rows[-1][:cursor_count])
                        self.emit(
                            "log",
                            f"COUNT: ключей={received_keys}, строк в блоке={block_count}; "
                            f"всего={total_count}; последний курсор={format_cursor_for_log(last_cursor)}.",
                        )
                    finished = received_keys < chunk_size
                    write_count_result(output_file, total_count)
                else:
                    has_more = len(rows) > chunk_size
                    chunk_rows = rows[:chunk_size]
                    finished = not has_more

                    if chunk_rows:
                        if any(
                            value is None
                            for row in chunk_rows
                            for value in row[-cursor_count:]
                        ):
                            raise QueryBuildError(
                                "Курсор вернул NULL; выберите NOT NULL колонки курсора."
                            )
                        new_cursor = tuple(chunk_rows[-1][-cursor_count:])
                        if has_more and tuple(rows[chunk_size][-cursor_count:]) == new_cursor:
                            raise QueryBuildError(
                                f"Курсор {', '.join(expressions)} не уникален на границе блока "
                                f"(значения {new_cursor}). Увеличьте CHUNK_SIZE или "
                                "выберите уникальную комбинацию колонок. Прогресс не изменён."
                            )
                        last_cursor = new_cursor

                    if not header_written:
                        columns = [column.name for column in (description or [])[:-cursor_count]]
                        assert writer is not None
                        writer.writerow(columns)
                        header_written = True

                    assert writer is not None
                    for row in chunk_rows:
                        writer.writerow([format_cell(value) for value in row[:-cursor_count]])

                    assert output is not None
                    output.flush()
                    os.fsync(output.fileno())
                    received_rows = len(chunk_rows)
                    rows_written += received_rows
                    self.emit(
                        "log",
                        f"Выборка: строк={received_rows}; всего={rows_written}; "
                        f"последний курсор={format_cursor_for_log(last_cursor)}.",
                    )

                blocks_completed += 1
                state = {
                    "version": STATE_VERSION,
                    "identity": identity,
                    "mode": actual_mode,
                    "source_is_count": source_is_count,
                    "output_file": str(output_file),
                    "last_cursor": encode_cursor_values(last_cursor),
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
            self.emit("log", timed_completion_report(config, blocks_completed, selected_records))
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

    def execute_grouped(
        self,
        config: dict[str, Any],
        saved_state: dict[str, Any] | None,
        resume: bool,
    ) -> None:
        connection = self.get_connection()
        if not self.connection_is_usable(connection):
            connection = None
        database: sqlite3.Connection | None = None
        output_file: Path | None = None
        stopped = False
        try:
            identity = config["identity"]
            query = identity["sql"]
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]
            expressions = config_cursor_expressions(config)
            range_spec = config_range_spec(config)
            initial_chunk = build_grouped_chunk_query(
                query, expressions, None, chunk_size, range_spec
            )
            layout = {
                "group_indexes": list(initial_chunk.group_indexes),
                "count_index": initial_chunk.count_index,
                "result_column_count": initial_chunk.result_column_count,
                "cursor_count": initial_chunk.cursor_count,
            }

            if resume and saved_state is not None:
                if saved_state.get("mode") != "grouped":
                    raise QueryBuildError("Сохранённый прогресс не относится к GROUPED.")
                output_file = Path(saved_state["output_file"])
                if not GROUPED_STATE_PATH.is_file():
                    raise QueryBuildError(
                        "Не найдена локальная база частичных агрегатов. "
                        "Начните группированный запрос заново."
                    )
                database = sqlite3.connect(GROUPED_STATE_PATH)
                database.execute("PRAGMA busy_timeout = 5000")
                database.execute("PRAGMA synchronous = FULL")
                stored_identity = json.loads(grouped_metadata(database, "identity") or "null")
                stored_layout = json.loads(grouped_metadata(database, "layout") or "null")
                if isinstance(stored_layout, dict):
                    stored_layout.setdefault("cursor_count", 1)
                if stored_identity != identity or stored_layout != layout:
                    raise QueryBuildError(
                        "Локальная база агрегатов не соответствует текущему запросу."
                    )
                last_cursor = decode_cursor_values(
                    json.loads(grouped_metadata(database, "last_cursor") or "null")
                )
                total_count = int(grouped_metadata(database, "total_count") or 0)
                keys_processed = int(grouped_metadata(database, "keys_processed") or 0)
                blocks_completed = int(grouped_metadata(database, "blocks_completed") or 0)
                next_position = int(grouped_metadata(database, "next_position") or 0)
                columns_payload = grouped_metadata(database, "columns")
                column_names = json.loads(columns_payload) if columns_payload else None
                self.emit(
                    "log",
                    f"Продолжение GROUPED после курсора {last_cursor or 'начало'}; "
                    f"учтено уникальных ключей={total_count}.",
                )
            else:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                output_file = APP_DIR / f"query_result_{stamp}.txt"
                output_file.touch()
                GROUPED_STATE_PATH.unlink(missing_ok=True)
                database = sqlite3.connect(GROUPED_STATE_PATH)
                os.chmod(GROUPED_STATE_PATH, 0o600)
                database.execute("PRAGMA busy_timeout = 5000")
                database.execute("PRAGMA synchronous = FULL")
                database.execute("PRAGMA journal_mode = DELETE")
                database.executescript(
                    """
                    CREATE TABLE grouped_metadata (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    CREATE TABLE group_aggregates (
                        group_key TEXT PRIMARY KEY,
                        group_values TEXT NOT NULL,
                        total_count TEXT NOT NULL,
                        first_seen INTEGER NOT NULL UNIQUE
                    );
                    """
                )
                last_cursor = None
                total_count = 0
                keys_processed = 0
                blocks_completed = 0
                next_position = 0
                column_names = None
                with database:
                    metadata = {
                        "schema_version": "1",
                        "identity": json.dumps(identity, ensure_ascii=False),
                        "layout": json.dumps(layout),
                        "last_cursor": "null",
                        "total_count": "0",
                        "keys_processed": "0",
                        "blocks_completed": "0",
                        "next_position": "0",
                    }
                    database.executemany(
                        "INSERT INTO grouped_metadata(key, value) VALUES (?, ?)",
                        metadata.items(),
                    )

            assert output_file is not None
            assert database is not None

            def save_progress() -> None:
                atomic_write_json(
                    PROGRESS_PATH,
                    {
                        "version": STATE_VERSION,
                        "identity": identity,
                        "mode": "grouped",
                        "source_is_count": True,
                        "output_file": str(output_file),
                        "last_cursor": encode_cursor_values(last_cursor),
                        "rows_written": int(
                            database.execute(
                                "SELECT count(*) FROM group_aggregates"
                            ).fetchone()[0]
                        ),
                        "total_count": total_count,
                        "keys_processed": keys_processed,
                        "header_written": column_names is not None,
                        "blocks_completed": blocks_completed,
                    },
                )

            if not resume:
                save_progress()

            retries = 0
            while not self.stop_event.is_set():
                chunk = build_grouped_chunk_query(
                    query,
                    expressions,
                    last_cursor,
                    chunk_size,
                    range_spec,
                )
                cursor_label = (
                    "начало"
                    if last_cursor is None
                    else ", ".join(format_cell(value) for value in last_cursor)
                )
                self.emit(
                    "status",
                    f"GROUPED: блок после курсора {cursor_label}…",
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
                            f"SQLSTATE 40001: повтор GROUPED с тем же курсором "
                            f"{cursor_label}; попытка {retries}/{max_retries} "
                            f"через {delay} сек.",
                        )
                        self.close_connection(connection)
                        connection = None
                        if self.stop_event.wait(delay):
                            stopped = True
                            break
                        continue
                    raise

                retries = 0
                expected_columns = chunk.result_column_count + 3 + chunk.cursor_count
                if description is None or len(description) != expected_columns:
                    raise QueryBuildError(
                        "GROUPED: PostgreSQL вернул неожиданную структуру результата."
                    )
                current_names = [
                    column.name
                    for column in description[: chunk.result_column_count]
                ]
                if column_names is None:
                    column_names = current_names
                    with database:
                        database.execute(
                            "INSERT INTO grouped_metadata(key, value) VALUES ('columns', ?)",
                            (json.dumps(column_names, ensure_ascii=False),),
                        )
                elif column_names != current_names:
                    raise QueryBuildError("GROUPED: состав колонок изменился между блоками.")

                present_index = chunk.result_column_count
                key_indexes = tuple(
                    range(present_index + 1, present_index + 1 + chunk.cursor_count)
                )
                key_count_index = present_index + 1 + chunk.cursor_count
                null_count_index = key_count_index + 1
                if not rows:
                    raise QueryBuildError("GROUPED: блок не вернул служебные метаданные.")
                key_count = int(rows[0][key_count_index] or 0)
                null_count = int(rows[0][null_count_index] or 0)
                if any(
                    int(row[key_count_index] or 0) != key_count
                    or int(row[null_count_index] or 0) != null_count
                    for row in rows
                ):
                    raise QueryBuildError("GROUPED: метаданные блока не совпадают между строками.")
                if null_count:
                    raise QueryBuildError(
                        "GROUPED: SQL-курсор вернул NULL. Выберите NOT NULL колонку; "
                        "прогресс текущего блока не сохранён."
                    )

                finished = key_count == 0
                if finished:
                    if len(rows) != 1 or rows[0][present_index] is not None:
                        raise QueryBuildError("GROUPED: некорректный признак пустого блока.")
                    new_cursor = None
                    block_rows: list[tuple[Any, ...]] = []
                else:
                    if any(row[present_index] is None for row in rows):
                        raise QueryBuildError(
                            "GROUPED: выбранные ключи не вернули частичные агрегаты."
                        )
                    block_rows = rows
                    new_cursor = tuple(rows[-1][index] for index in key_indexes)
                    if any(value is None for value in new_cursor):
                        raise QueryBuildError("GROUPED: служебный курсор равен NULL.")
                    if last_cursor is not None:
                        try:
                            cursor_not_advanced = new_cursor <= last_cursor
                        except TypeError as error:
                            raise QueryBuildError(
                                "GROUPED: тип нового курсора не поддерживает сравнение."
                            ) from error
                        if cursor_not_advanced:
                            raise QueryBuildError(
                                "GROUPED: новый курсор не продвигается вперёд."
                            )
                    if any(
                        tuple(row[index] for index in key_indexes) != new_cursor
                        for row in rows
                    ):
                        raise QueryBuildError("GROUPED: курсор различается внутри блока.")

                block_count = sum(int(row[chunk.count_index]) for row in block_rows)
                with database:
                    for row in block_rows:
                        encoded_values = [
                            encode_group_value(row[index]) for index in chunk.group_indexes
                        ]
                        values_payload = json.dumps(
                            encoded_values, ensure_ascii=False, separators=(",", ":")
                        )
                        key_payload = json.dumps(
                            [
                                encode_group_key_value(row[index])
                                for index in chunk.group_indexes
                            ],
                            ensure_ascii=False,
                            separators=(",", ":"),
                        )
                        partial_count = int(row[chunk.count_index])
                        existing = database.execute(
                            "SELECT total_count FROM group_aggregates WHERE group_key = ?",
                            (key_payload,),
                        ).fetchone()
                        if existing is None:
                            next_position += 1
                            database.execute(
                                "INSERT INTO group_aggregates"
                                "(group_key, group_values, total_count, first_seen) "
                                "VALUES (?, ?, ?, ?)",
                                (
                                    key_payload,
                                    values_payload,
                                    str(partial_count),
                                    next_position,
                                ),
                            )
                        else:
                            database.execute(
                                "UPDATE group_aggregates SET total_count = ? "
                                "WHERE group_key = ?",
                                (str(int(existing[0]) + partial_count), key_payload),
                            )

                    if not finished:
                        last_cursor = new_cursor
                    keys_processed += key_count
                    total_count += block_count
                    blocks_completed += 1
                    rows_written = int(
                        database.execute(
                            "SELECT count(*) FROM group_aggregates"
                        ).fetchone()[0]
                    )
                    metadata = {
                        "last_cursor": json.dumps(
                            encode_cursor_values(last_cursor), ensure_ascii=False
                        ),
                        "total_count": str(total_count),
                        "keys_processed": str(keys_processed),
                        "blocks_completed": str(blocks_completed),
                        "next_position": str(next_position),
                    }
                    database.executemany(
                        "INSERT INTO grouped_metadata(key, value) VALUES (?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        metadata.items(),
                    )

                write_grouped_result(database, output_file)
                save_progress()
                self.emit(
                    "log",
                    f"GROUPED: выбрано ключей={key_count}, учтено ключей={block_count}, "
                    f"групп всего={rows_written}, последний курсор={format_cursor_for_log(last_cursor)}.",
                )
                if finished:
                    break

            if stopped or self.stop_event.is_set():
                self.emit("log", "Выполнение GROUPED остановлено; прогресс сохранён.")
                self.emit("stopped", str(output_file))
                return

            PROGRESS_PATH.unlink(missing_ok=True)
            database.close()
            database = None
            GROUPED_STATE_PATH.unlink(missing_ok=True)
            self.emit("log", timed_completion_report(config, blocks_completed, total_count))
            self.emit("done", str(output_file))
        except Exception as error:
            details = exception_details(error)
            if not isinstance(error, (KeyboardInterrupt, SystemExit)):
                details += "\n\nТехническая информация:\n" + "".join(
                    traceback.format_exception_only(type(error), error)
                ).strip()
            self.emit(
                "error",
                (details, str(output_file) if output_file else ""),
            )
        finally:
            if database is not None:
                database.close()
            self.retain_connection(connection)

    def execute_storage_aggregate(
        self,
        config: dict[str, Any],
        saved_state: dict[str, Any] | None,
        resume: bool,
    ) -> None:
        strategy = config["strategy"]
        builder = (
            build_distinct_chunk_query
            if strategy == "distinct"
            else build_aggregate_chunk_query
        )
        connection = self.get_connection()
        if not self.connection_is_usable(connection):
            connection = None
        database: sqlite3.Connection | None = None
        output_file: Path | None = None
        stopped = False
        try:
            identity = config["identity"]
            query = identity["sql"]
            chunk_size = config["chunk_size"]
            delay = config["delay"]
            max_retries = config["max_retries"]
            expressions = config_cursor_expressions(config)
            range_spec = config_range_spec(config)
            initial_chunk = builder(query, expressions, None, chunk_size, range_spec)
            layout = initial_chunk.layout()
            operation = layout["operation"]

            if resume and saved_state is not None:
                if saved_state.get("mode") != strategy:
                    raise QueryBuildError(
                        f"Сохранённый прогресс не относится к {strategy.upper()}."
                    )
                output_file = Path(saved_state["output_file"])
                if not GROUPED_STATE_PATH.is_file():
                    raise QueryBuildError(
                        "Не найдена локальная база промежуточных результатов. "
                        "Начните запрос заново."
                    )
                database = sqlite3.connect(GROUPED_STATE_PATH)
                database.execute("PRAGMA busy_timeout = 5000")
                database.execute("PRAGMA synchronous = FULL")
                stored_identity = json.loads(grouped_metadata(database, "identity") or "null")
                stored_layout = json.loads(grouped_metadata(database, "layout") or "null")
                if isinstance(stored_layout, dict):
                    stored_layout.setdefault("cursor_count", 1)
                if stored_identity != identity or stored_layout != layout:
                    raise QueryBuildError(
                        "Локальная база результатов не соответствует текущему запросу."
                    )
                last_cursor = decode_cursor_values(
                    json.loads(grouped_metadata(database, "last_cursor") or "null")
                )
                total_count = int(grouped_metadata(database, "total_count") or 0)
                keys_processed = int(grouped_metadata(database, "keys_processed") or 0)
                blocks_completed = int(grouped_metadata(database, "blocks_completed") or 0)
                next_position = int(grouped_metadata(database, "next_position") or 0)
                self.emit(
                    "log",
                    f"Продолжение {strategy.upper()} после курсора "
                    f"{last_cursor or 'начало'}; записей в результате={total_count}.",
                )
            else:
                stamp = datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                output_file = APP_DIR / f"query_result_{stamp}.txt"
                output_file.touch()
                GROUPED_STATE_PATH.unlink(missing_ok=True)
                database = sqlite3.connect(GROUPED_STATE_PATH)
                os.chmod(GROUPED_STATE_PATH, 0o600)
                database.execute("PRAGMA busy_timeout = 5000")
                database.execute("PRAGMA synchronous = FULL")
                database.execute("PRAGMA journal_mode = DELETE")
                database.executescript(
                    """
                    CREATE TABLE grouped_metadata (
                        key TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    CREATE TABLE storage_groups (
                        group_key TEXT PRIMARY KEY,
                        group_values TEXT NOT NULL,
                        aggregate_state TEXT NOT NULL,
                        first_seen INTEGER NOT NULL UNIQUE
                    );
                    CREATE TABLE storage_values (
                        group_key TEXT NOT NULL,
                        select_index INTEGER NOT NULL,
                        value_key TEXT NOT NULL,
                        value_payload TEXT NOT NULL,
                        PRIMARY KEY (group_key, select_index, value_key)
                    );
                    CREATE TABLE storage_rows (
                        row_key TEXT PRIMARY KEY,
                        row_values TEXT NOT NULL,
                        first_seen INTEGER NOT NULL UNIQUE
                    );
                    """
                )
                last_cursor = None
                total_count = 0
                keys_processed = 0
                blocks_completed = 0
                next_position = 0
                with database:
                    metadata = {
                        "schema_version": "storage1",
                        "identity": json.dumps(identity, ensure_ascii=False),
                        "layout": json.dumps(layout, ensure_ascii=False),
                        "last_cursor": "null",
                        "total_count": "0",
                        "keys_processed": "0",
                        "blocks_completed": "0",
                        "next_position": "0",
                    }
                    database.executemany(
                        "INSERT INTO grouped_metadata(key, value) VALUES (?, ?)",
                        metadata.items(),
                    )
                    ensure_global_storage_group(database, layout)

            assert output_file is not None
            assert database is not None

            def save_progress() -> None:
                atomic_write_json(
                    PROGRESS_PATH,
                    {
                        "version": STATE_VERSION,
                        "identity": identity,
                        "mode": strategy,
                        "source_is_count": False,
                        "output_file": str(output_file),
                        "last_cursor": encode_cursor_values(last_cursor),
                        "rows_written": total_count,
                        "total_count": total_count,
                        "keys_processed": keys_processed,
                        "header_written": True,
                        "blocks_completed": blocks_completed,
                    },
                )

            if not resume:
                save_progress()

            retries = 0
            while not self.stop_event.is_set():
                chunk: AggregateChunkQuery = builder(
                    query,
                    expressions,
                    last_cursor,
                    chunk_size,
                    range_spec,
                )
                cursor_label = (
                    "начало"
                    if last_cursor is None
                    else ", ".join(format_cell(value) for value in last_cursor)
                )
                self.emit(
                    "status",
                    f"{strategy.upper()}: блок после курсора {cursor_label}…",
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
                            f"SQLSTATE 40001: повтор {strategy.upper()} с тем же курсором "
                            f"{cursor_label}; попытка {retries}/{max_retries} "
                            f"через {delay} сек.",
                        )
                        self.close_connection(connection)
                        connection = None
                        if self.stop_event.wait(delay):
                            stopped = True
                            break
                        continue
                    raise

                retries = 0
                expected_columns = chunk.partial_column_count + 3 + chunk.cursor_count
                if description is None or len(description) != expected_columns:
                    raise QueryBuildError(
                        f"{strategy.upper()}: PostgreSQL вернул неожиданную структуру результата."
                    )
                present_index = chunk.partial_column_count
                key_indexes = tuple(
                    range(present_index + 1, present_index + 1 + chunk.cursor_count)
                )
                key_count_index = present_index + 1 + chunk.cursor_count
                null_count_index = key_count_index + 1
                if not rows:
                    raise QueryBuildError(
                        f"{strategy.upper()}: блок не вернул служебные метаданные."
                    )
                key_count = int(rows[0][key_count_index] or 0)
                null_count = int(rows[0][null_count_index] or 0)
                if any(
                    int(row[key_count_index] or 0) != key_count
                    or int(row[null_count_index] or 0) != null_count
                    for row in rows
                ):
                    raise QueryBuildError(
                        f"{strategy.upper()}: метаданные блока не совпадают между строками."
                    )
                if null_count:
                    raise QueryBuildError(
                        f"{strategy.upper()}: SQL-курсор вернул NULL. "
                        "Выберите NOT NULL колонку; прогресс текущего блока не сохранён."
                    )

                finished = key_count == 0
                if finished:
                    if len(rows) != 1:
                        raise QueryBuildError(
                            f"{strategy.upper()}: некорректный признак пустого блока."
                        )
                    global_plain_aggregate = (
                        strategy == "aggregate"
                        and not chunk.group_indexes
                        and not any(spec.distinct for spec in chunk.aggregates)
                    )
                    if rows[0][present_index] is not None and not global_plain_aggregate:
                        raise QueryBuildError(
                            f"{strategy.upper()}: некорректный признак пустого блока."
                        )
                    new_cursor = None
                    block_rows: list[tuple[Any, ...]] = []
                else:
                    if any(row[present_index] is None for row in rows):
                        raise QueryBuildError(
                            f"{strategy.upper()}: выбранные ключи не вернули результат."
                        )
                    block_rows = rows
                    new_cursor = tuple(rows[-1][index] for index in key_indexes)
                    if any(value is None for value in new_cursor):
                        raise QueryBuildError(
                            f"{strategy.upper()}: служебный курсор равен NULL."
                        )
                    if last_cursor is not None:
                        try:
                            cursor_not_advanced = new_cursor <= last_cursor
                        except TypeError as error:
                            raise QueryBuildError(
                                f"{strategy.upper()}: тип нового курсора не поддерживает сравнение."
                            ) from error
                        if cursor_not_advanced:
                            raise QueryBuildError(
                                f"{strategy.upper()}: новый курсор не продвигается вперёд."
                            )
                    if any(
                        tuple(row[index] for index in key_indexes) != new_cursor
                        for row in rows
                    ):
                        raise QueryBuildError(
                            f"{strategy.upper()}: курсор различается внутри блока."
                        )

                with database:
                    next_position = merge_storage_rows(
                        database, layout, block_rows, next_position
                    )
                    if not finished:
                        last_cursor = new_cursor
                    keys_processed += key_count
                    blocks_completed += 1
                    total_count = storage_output_count(database, operation)
                    metadata = {
                        "last_cursor": json.dumps(
                            encode_cursor_values(last_cursor), ensure_ascii=False
                        ),
                        "total_count": str(total_count),
                        "keys_processed": str(keys_processed),
                        "blocks_completed": str(blocks_completed),
                        "next_position": str(next_position),
                    }
                    database.executemany(
                        "INSERT INTO grouped_metadata(key, value) VALUES (?, ?) "
                        "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
                        metadata.items(),
                    )

                write_storage_result(database, output_file)
                save_progress()
                self.emit(
                    "log",
                    f"{strategy.upper()}: выбрано ключей={key_count}, "
                    f"строк частичного результата={len(block_rows)}, "
                    f"записей всего={total_count}, последний курсор={format_cursor_for_log(last_cursor)}.",
                )
                if finished:
                    break

            if stopped or self.stop_event.is_set():
                self.emit(
                    "log",
                    f"Выполнение {strategy.upper()} остановлено; прогресс сохранён.",
                )
                self.emit("stopped", str(output_file))
                return

            PROGRESS_PATH.unlink(missing_ok=True)
            database.close()
            database = None
            GROUPED_STATE_PATH.unlink(missing_ok=True)
            self.emit("log", timed_completion_report(config, blocks_completed, total_count))
            self.emit("done", str(output_file))
        except Exception as error:
            details = exception_details(error)
            if not isinstance(error, (KeyboardInterrupt, SystemExit)):
                details += "\n\nТехническая информация:\n" + "".join(
                    traceback.format_exception_only(type(error), error)
                ).strip()
            self.emit(
                "error",
                (details, str(output_file) if output_file else ""),
            )
        finally:
            if database is not None:
                database.close()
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
            range_spec = config_range_spec(config)

            if resume and saved_state is not None:
                output_file = Path(saved_state["output_file"])
                last_cursor = restore_saved_cursor(saved_state)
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
                    "last_key": last_cursor[0] if last_cursor is not None else None,
                    "start_key": (
                        cursor_parameter(range_spec.start_value, range_spec.value_type)
                        if range_spec.enabled
                        else None
                    ),
                    "chunk_size": chunk_size,
                    "end_key": (
                        cursor_parameter(range_spec.end_value, range_spec.value_type)
                        if range_spec.enabled
                        else None
                    ),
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
                if last_cursor is not None and new_cursor == last_cursor[0]:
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

                last_cursor = (new_cursor,)
                chunk_offset += len(rows)
                finished = bool(finished_index is not None and rows[-1][finished_index])
                blocks_completed += 1
                state = {
                    "version": STATE_VERSION,
                    "identity": identity,
                    "mode": "custom",
                    "output_file": str(output_file),
                    "last_cursor": encode_cursor_values(last_cursor),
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
                    f"CUSTOM_CHUNK: строк={len(rows)}, последний курсор={format_cursor_for_log(last_cursor)}.",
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
            self.emit("log", timed_completion_report(config, blocks_completed, selected_records))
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
            bounded_query = build_snapshot_query_with_range(
                query,
                config_range_spec(config),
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
            self.emit("log", timed_completion_report(config, blocks_completed, rows_written))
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
        if self.running and not messagebox.askyesno(
            "Выход",
            "Остановить выполнение и закрыть утилиту?\n"
            "Сохранённый прогресс можно будет продолжить.",
            parent=self.root,
        ):
            return

        try:
            self.save_last_session()
        except Exception as error:
            if not messagebox.askyesno(
                "Ошибка сохранения",
                "Не удалось сохранить последний SQL и параметры выполнения.\n"
                f"{error}\n\nЗакрыть утилиту без сохранения?",
                parent=self.root,
            ):
                return

        self.closing = True
        self.stop_event.set()
        connection = self.get_connection()
        if self.running and connection is not None:
            try:
                connection.cancel()
            except Exception:
                pass
        self.close_connection(connection)

        current_thread = threading.current_thread()
        for thread in (self.worker, self.connection_thread):
            if (
                thread is not None
                and thread is not current_thread
                and thread.is_alive()
            ):
                thread.join(timeout=3)

        # A worker may have returned a connection while the window was closing.
        self.close_connection(self.get_connection())
        if self.poll_job:
            self.root.after_cancel(self.poll_job)
        self.root.destroy()


def main() -> None:
    root = tk.Tk()
    Application(root)
    root.mainloop()


if __name__ == "__main__":
    main()
