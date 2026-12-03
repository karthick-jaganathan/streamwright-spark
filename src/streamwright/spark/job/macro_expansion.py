#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2026 Karthick Jaganathan
# *
# * Licensed under the Apache License, Version 2.0 (the "License");
# * you may not use this file except in compliance with the License.
# * You may obtain a copy of the License at
# *
# * https://www.apache.org/licenses/LICENSE-2.0
# *
# * Unless required by applicable law or agreed to in writing, software
# * distributed under the License is distributed on an "AS IS" BASIS,
# * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# * See the License for the specific language governing permissions and
# * limitations under the License.
# **************************************************************************/


"""
A Spark macro call in SQL text becomes the macro's body in parentheses, its parameters replaced by the call's arguments
(each in parentheses, from its first token to its last: a comment around it is left out). Calls are found with the
tokens of sqlglot's Spark dialect: a name, then `(`; not in a string or a comment, not a field (`t.name(`), a
:parameter or a name being declared (`AS m(a, b)`, `WITH m(a) AS`, `INTO m(a)`). An expansion adds at most MAX_SIZE
characters: macros calling macros can grow fast.
"""

import dataclasses
import re

from sqlglot.dialects.spark import Spark
from sqlglot.errors import SqlglotError
from sqlglot.tokens import TokenType

from streamwright.core.sql.macros import MacroError, MacroProblem

__all__ = ["MAX_SIZE", "SparkMacro", "called", "cut", "expand", "first_line"]

MAX_SIZE = 1024 * 1024
_MAX_DEPTH = 20
_BEFORE = (TokenType.DOT, TokenType.COLON, TokenType.DCOLON, TokenType.ALIAS, TokenType.WITH, TokenType.INTO)
_OPEN = (TokenType.L_PAREN, TokenType.L_BRACKET, TokenType.L_BRACE)
_CLOSE = (TokenType.R_PAREN, TokenType.R_BRACKET, TokenType.R_BRACE)
_TYPES = (TokenType.ARRAY, TokenType.MAP, TokenType.STRUCT)       # MAP<STRING, INT>: its comma is the type's


@dataclasses.dataclass(frozen=True)
class SparkMacro:
    """One macro: its parameters and its body's text cut at each use of one (`pieces`: text and parameter indexes)."""

    name: str
    params: tuple
    pieces: tuple
    file: str
    line: int

    def apply(self, arguments):
        """The body with these argument texts (each in parentheses) in place of its parameters."""
        return "".join(piece if isinstance(piece, str) else "(%s)" % arguments[piece] for piece in self.pieces)

    def size(self, arguments):
        """The length of apply(arguments), without making it."""
        return sum(len(piece) if isinstance(piece, str) else len(arguments[piece]) + 2 for piece in self.pieces)


def expand(sql, macros, depth=0):
    """
    `sql` with each call of `macros` (lowercase name -> SparkMacro) replaced, its arguments first. MacroError for a call
    with the wrong number of arguments or an empty one, calls nested too deep, or more than MAX_SIZE characters added.
    """
    tokens = _tokens(sql)
    pieces, last, index, added = [], 0, 0, 0
    while index < len(tokens):
        macro = macros.get(tokens[index].text.lower()) if _is_call(tokens, index) else None
        if macro is None:
            index += 1
            continue
        close, spans = _arguments(tokens, index + 1, sql, macro)
        call = sql[tokens[index].start:tokens[close].end + 1]
        if depth >= _MAX_DEPTH:
            raise _error(macro, "calls nested more than %d deep: %s" % (_MAX_DEPTH, call[:80]))
        arguments = [expand(sql[start:end], macros, depth + 1) for start, end in spans]
        if len(arguments) != len(macro.params):
            raise _error(macro, "takes %d argument(s), not %d: %s" % (len(macro.params), len(arguments), call[:80]))
        added += macro.size(arguments) + 2 - len(call)
        if added > MAX_SIZE:
            raise _error(macro, "adds more than %d characters to the SQL: %s" % (MAX_SIZE, call[:80]))
        pieces += [sql[last:tokens[index].start], "(", macro.apply(arguments), ")"]
        last, index = tokens[close].end + 1, close + 1
    return "".join([*pieces, sql[last:]])


def called(sql):
    """The names (lowercase) `sql` calls, found as expand finds them."""
    tokens = _tokens(sql)
    return {tokens[index].text.lower() for index in range(len(tokens)) if _is_call(tokens, index)}


def cut(body, uses, macros):
    """
    A body's pieces (text, parameter index, text, ...): each use of a parameter in it as written (`uses`: (start, end,
    parameter index)) marked first, then the calls of `macros` (the macros made before it) expanded, so that their
    bodies' names are never taken for its parameters.
    """
    texts = [body, *(piece for macro in macros.values() for piece in macro.pieces if isinstance(piece, str))]
    mark = "swp"
    while any(mark in text for text in texts):               # a name for each use that no text here has
        mark += "_"
    marked, last, written = [], 0, {}
    for start, end, index in sorted(uses):
        marked += [body[last:start], "`%s%d`" % (mark, index)]
        last, written["`%s%d`" % (mark, index)] = end + 1, body[start:end + 1]
    try:
        text = expand("".join([*marked, body[last:]]), macros)
    except MacroError as exc:                                 # its calls as written
        raise MacroError([dataclasses.replace(problem, message=re.sub(r"`%s\d+`" % mark, lambda found: written[
            found.group(0)], problem.message)) for problem in exc.problems]) from None
    tokens, slots = _tokens(text), {"%s%d" % (mark, index): index for _, _, index in uses}
    pieces, last = [], 0
    for token in tokens:
        if token.token_type == TokenType.IDENTIFIER and token.text in slots:
            pieces += [text[last:token.start], slots[token.text]]
            last = token.end + 1
    return (*pieces, text[last:tokens[-1].end + 1])


def first_line(exc):
    return str(exc).strip().splitlines()[0] if str(exc).strip() else type(exc).__name__


def _tokens(sql):
    try:
        return Spark().tokenize(sql)
    except SqlglotError as exc:
        raise MacroError([MacroProblem("macros", "cannot read the SQL to expand its macros: %s" % first_line(
            exc))]) from None


def _is_call(tokens, index):
    return (tokens[index].token_type == TokenType.VAR and index + 1 < len(tokens)
            and tokens[index + 1].token_type == TokenType.L_PAREN
            and not (index and tokens[index - 1].token_type in _BEFORE))


def _error(macro, message):
    return MacroError([MacroProblem(macro.file, "macro %s %s" % (macro.name, message), macro.line)])


def _arguments(tokens, start, sql, macro):
    """
    (index of the closing parenthesis, [(start, end) of each argument's text: its first token to its last]) of the
    call of `macro` whose `(` is tokens[start].
    """
    depth, angles, spans, first = 0, 0, [], start + 1
    for index in range(start, len(tokens)):
        kind = tokens[index].token_type
        if kind in _OPEN:
            depth += 1
        elif kind in _CLOSE:
            depth -= 1
        elif kind == TokenType.LT and tokens[index - 1].token_type in _TYPES and (
                angles or tokens[index - 2].token_type == TokenType.DCOLON):
            angles += 1
        elif kind == TokenType.GT and angles:
            angles -= 1
        if depth == 0 or (depth == 1 and not angles and kind == TokenType.COMMA):
            if index > first:
                spans.append((tokens[first].start, tokens[index - 1].end + 1))
            elif kind == TokenType.COMMA or spans:                  # f() has no argument; f(a, ) an empty one
                raise _error(macro, "has an empty argument: %s" % sql[
                    tokens[start - 1].start:tokens[index].end + 1][:80])
            if depth == 0:
                return index, spans
            first = index + 1
    raise _error(macro, "is called and not closed: %s" % sql[tokens[start - 1].start:][:80])
