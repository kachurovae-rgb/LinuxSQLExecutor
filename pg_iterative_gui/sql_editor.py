"""Friendly Tkinter SQL editor: clean paste and lightweight SQL highlighting."""

from __future__ import annotations

import re
import unicodedata
import tkinter as tk
from tkinter import scrolledtext


KEYWORDS = {
    "SELECT", "FROM", "WHERE", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "CROSS",
    "ON", "AS", "AND", "OR", "NOT", "NULL", "IS", "IN", "EXISTS", "BETWEEN",
    "LIKE", "ILIKE", "ORDER", "BY", "GROUP", "HAVING", "LIMIT", "OFFSET", "WITH",
    "MATERIALIZED", "UNION", "ALL", "DISTINCT", "CASE", "WHEN", "THEN", "ELSE",
    "END", "ASC", "DESC", "NULLS", "FIRST", "LAST", "OVER", "PARTITION", "ROWS",
    "RANGE", "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "INSERT", "UPDATE",
    "DELETE", "RETURNING", "VALUES", "CAST", "TRUE", "FALSE", "LATERAL",
}

TOKEN_RE = re.compile(
    r"(?P<line_comment>--[^\n]*)"
    r"|(?P<block_comment>/\*.*?(?:\*/|$))"
    r"|(?P<string>'(?:''|[^'])*(?:'|$))"
    r'|(?P<quoted>"(?:""|[^"])*(?:"|$))'
    r"|(?P<number>\b\d+(?:\.\d+)?\b)"
    r"|(?P<word>[A-Za-z_][A-Za-z_0-9$]*)"
    r"|(?P<operator><=|>=|<>|!=|::|\|\||[=<>+\-*/%])"
    r"|(?P<bracket>[()\[\]])",
    re.DOTALL,
)


def sanitize_sql_text(value: str) -> str:
    """Remove invisible formatting characters while preserving SQL text."""
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    result: list[str] = []
    for char in value:
        codepoint = ord(char)
        category = unicodedata.category(char)
        if char in ("\n", "\t"):
            result.append(char)
        elif char in ("\u2028", "\u2029"):
            result.append("\n")
        elif char == "\u00a0" or category == "Zs":
            result.append(" ")
        elif category in ("Cf", "Cc", "Cs") or codepoint in (0xFEFF, 0x00AD):
            continue
        else:
            result.append(char)
    return "".join(result)


class PostgreSqlEditor(scrolledtext.ScrolledText):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._highlight_job: str | None = None
        self._configure_tags()
        self.bind("<<Paste>>", self._paste_clipboard)
        self.bind("<<PasteSelection>>", self._paste_primary)
        self.bind("<<Modified>>", self._schedule_highlight)
        self.edit_modified(False)

    def _configure_tags(self) -> None:
        self.tag_configure("keyword", foreground="#0057b7", font=("TkFixedFont", 10, "bold"))
        self.tag_configure("function", foreground="#7b2cbf")
        self.tag_configure("string", foreground="#187a2f")
        self.tag_configure("number", foreground="#9a5500")
        self.tag_configure("comment", foreground="#6b7280", font=("TkFixedFont", 10, "italic"))
        self.tag_configure("operator", foreground="#a13232")
        self.tag_configure("quoted", foreground="#176b87")
        self.tag_configure("error", background="#ffd6d6", foreground="#a40000")

    def _paste_clipboard(self, _event=None) -> str:
        try:
            value = self.clipboard_get()
        except tk.TclError:
            return "break"
        self._replace_selection(value)
        return "break"

    def _paste_primary(self, _event=None) -> str:
        try:
            value = self.selection_get(selection="PRIMARY")
        except tk.TclError:
            return "break"
        self._replace_selection(value)
        return "break"

    def _replace_selection(self, value: str) -> None:
        clean = sanitize_sql_text(value)
        try:
            self.delete("sel.first", "sel.last")
        except tk.TclError:
            pass
        self.insert("insert", clean)
        self.see("insert")
        self.edit_modified(True)

    def _schedule_highlight(self, _event=None) -> None:
        if self.edit_modified():
            self.edit_modified(False)
            if self._highlight_job:
                self.after_cancel(self._highlight_job)
            self._highlight_job = self.after(120, self.highlight_sql)

    def highlight_sql(self) -> None:
        self._highlight_job = None
        content = self.get("1.0", "end-1c")
        for tag in self.tag_names():
            if tag != "sel":
                self.tag_remove(tag, "1.0", "end")

        brackets: list[tuple[str, str]] = []
        for match in TOKEN_RE.finditer(content):
            kind = match.lastgroup or ""
            start, end = match.span()
            token = match.group(0)
            if kind == "word":
                upper = token.upper()
                if upper in KEYWORDS:
                    self.tag_add("keyword", f"1.0+{start}c", f"1.0+{end}c")
                elif content[end : end + 1] == "(":
                    self.tag_add("function", f"1.0+{start}c", f"1.0+{end}c")
            elif kind in ("string", "quoted", "number", "operator"):
                self.tag_add(kind, f"1.0+{start}c", f"1.0+{end}c")
                if kind in ("string", "quoted") and (
                    len(token) < 2 or not token.endswith(token[0])
                ):
                    self.tag_add("error", f"1.0+{start}c", f"1.0+{end}c")
            elif kind in ("line_comment", "block_comment"):
                self.tag_add("comment", f"1.0+{start}c", f"1.0+{end}c")
                if kind == "block_comment" and not token.endswith("*/"):
                    self.tag_add("error", f"1.0+{start}c", f"1.0+{end}c")
            elif kind == "bracket":
                index = f"1.0+{start}c"
                if token in ("(", "["):
                    brackets.append((token, index))
                else:
                    expected = ")" if token == ")" else "]"
                    if not brackets:
                        self.tag_add("error", index, f"1.0+{end}c")
                    else:
                        opening, opening_index = brackets.pop()
                        if (opening == "(" and expected != ")") or (
                            opening == "[" and expected != "]"
                        ):
                            self.tag_add("error", opening_index, f"{opening_index}+1c")
                            self.tag_add("error", index, f"1.0+{end}c")

        for _opening, index in brackets:
            self.tag_add("error", index, f"{index}+1c")
