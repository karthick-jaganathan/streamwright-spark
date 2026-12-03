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
A SparkJob's macros: the `.sql` files of `CREATE MACRO name(parameters) AS expression` statements its `macros:` lists,
in Spark SQL. Spark has no SQL macros, so the job's SQL is expanded before Spark runs it (macro_expansion): each call
becomes the macro's body in parentheses, its parameters replaced by the call's arguments (each in parentheses). The
rest of the text is kept as written, and a query without calls is not touched.

    -- shared/ad_codes.sql
    CREATE MACRO from_micros(v) AS round(CAST(v AS BIGINT) * 0.000001, 2);

    macros: [../shared/ad_codes.sql]       # relative to the job's folder (local, or remote: s3://)

A body is one expression over its parameters (a lambda's own variables aside), built-in functions and the macros made
before it: no other column, :parameter, table, subquery or overload, and no parameter or macro named like a SQL
keyword. A name is defined once and is not a Spark function's: the files' checks refuse the names sqlglot's Spark
dialect knows, a run the others its session has (check_session). A cluster's driver reads the files its launcher names
(--macro-file: the copy shipped into its working folder, or the file where it is).
"""

import dataclasses
import functools
import hashlib
import os
import re

import sqlglot
from sqlglot import exp
from sqlglot.dialects.spark import Spark
from sqlglot.errors import SqlglotError
from sqlglot.tokens import TokenType

from streamwright.core.jobs.manifest import JobError, manifest_directory
from streamwright.core.sql.macros import MacroError, MacroProblem
from streamwright.spark.job.macro_expansion import SparkMacro, called, cut, expand, first_line
from streamwright.spark.launchers.common import MANIFEST_READERS, remote_join

__all__ = ["NO_MACROS", "SparkMacro", "SparkMacros", "check_macros", "load_macros"]

_HEAD = re.compile(r"CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:TEMP|TEMPORARY)\s+)?(?:MACRO|FUNCTION)\s+"
                   r"(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*\((?P<params>[^()]*)\)\s*AS\s+(?P<body>.+)\Z", re.I | re.S)
_REMOTE = re.compile(r"^[a-z][a-z0-9+.-]*://")
_SHAPE = "write each as CREATE MACRO name(parameters) AS expression"
_MAX_BYTES = 1024 * 1024
_SELECT = "SELECT "                             # a body is read as the one expression of a SELECT
# Spark SQL keywords sqlglot reads as plain names: a datetime unit (INTERVAL 1 DAY), a word of a clause or function
_KEYWORDS = frozenset((
    "year", "years", "quarter", "month", "months", "week", "weeks", "day", "days", "dayofyear", "hour", "hours",
    "minute", "minutes", "second", "seconds", "millisecond", "milliseconds", "microsecond", "microseconds",
    "nanosecond", "nanoseconds", "to", "both", "leading", "trailing", "placing", "preceding", "following", "unbounded",
    "current", "nulls", "last", "ignore", "respect", "within", "order", "group", "by", "sort", "cluster", "distribute",
    "authorization", "check", "foreign", "only", "primary", "user", "zone"))


@dataclasses.dataclass(frozen=True)
class SparkMacros:
    """The macros of a job, in the order its files make them, and each file's (location, sha256)."""

    items: tuple = ()
    files: tuple = ()

    def __bool__(self):
        return bool(self.items)

    @property
    def locations(self):
        return tuple(location for location, _ in self.files)

    def expand(self, sql):
        """`sql` with each macro call replaced by its body (macro_expansion.expand); MacroError when one cannot be."""
        if not self.items or not _named(tuple(macro.name for macro in self.items)).search(sql):
            return sql
        return expand(sql, {macro.name.lower(): macro for macro in self.items})

    def check_session(self, spark):
        """MacroError when a macro has the name of a function `spark` has: its calls would replace that function's."""
        exists = getattr(getattr(spark, "catalog", None), "functionExists", None)
        taken = [macro for macro in self.items if exists is not None and exists(macro.name)]
        if taken:
            raise MacroError([MacroProblem(macro.file, "macro %s would replace Spark's function %s: rename it" % (
                macro.name, macro.name), macro.line) for macro in taken])

    def described(self):
        """A run log's lines: each file, the macros it makes and the start of its sha256."""
        return ["macros %s from %s (sha256 %s)" % (", ".join(macro.name for macro in self.items if macro.file == path),
                                                   path, digest[:12]) for path, digest in self.files]


NO_MACROS = SparkMacros()


def check_macros(paths, base_dir):
    """
    (SparkMacros, problems) of a `macros:` list's local files, relative to `base_dir` (as validate reads them: a remote
    file is read by a run only). A list with problems makes no macro.
    """
    files, problems = [], []
    for path in paths or ():
        if _REMOTE.match(path):
            continue
        location = os.path.normpath(os.path.join(base_dir, path))
        data, problem = _read_local(location)
        if problem is None:
            files.append((location, data))
        else:
            problems.append(problem)
    return _result(files, problems)


def load_macros(paths, job_location, *, given=()):
    """
    The SparkMacros of a `macros:` list, for a run: a relative file under the manifest's folder (local, or remote, read
    through the launchers' readers), an absolute path or URI as it is. A cluster's driver reads the files its launcher
    `given` it instead (--macro-file: the copy shipped into its working folder, or the file where it is), a relative one
    from the working folder. Raises MacroError.
    """
    files, problems = [], []
    for path in given or paths or ():
        location = _location(path, str(job_location or ""), bool(given))
        data, problem = _read_remote(location) if _REMOTE.match(location) else _read_local(location)
        if problem is None:
            files.append((location, data))
        else:
            problems.append(problem)
    macros, problems = _result(files, problems)
    if problems:
        raise MacroError(problems)
    return macros


def _location(path, manifest, given):
    if _REMOTE.match(path) or os.path.isabs(path):
        return path
    if given:
        return os.path.abspath(path)
    if _REMOTE.match(manifest):
        joined = remote_join(manifest, path)
        if joined is None:
            raise MacroError([MacroProblem(path, "it is outside the bucket of the job")])
        return joined
    base = manifest_directory(manifest) if manifest else None
    if base is None:
        raise MacroError([MacroProblem(path, "a relative path needs the job's folder: run the job from a file")])
    return os.path.normpath(os.path.join(base, path))


def _read_local(location):
    try:
        if os.path.getsize(location) > _MAX_BYTES:
            return None, MacroProblem(location, "larger than %d bytes" % _MAX_BYTES)
        with open(location, "rb") as handle:
            return handle.read(), None
    except OSError as exc:
        return None, MacroProblem(location, "cannot read it: %s" % (exc.strerror or exc))


def _read_remote(location):
    reader = MANIFEST_READERS.get(location.split("://", 1)[0])
    if reader is None:
        return None, MacroProblem(location, "remote macro files are read from %s" % ", ".join(
            "%s://" % scheme for scheme in MANIFEST_READERS))
    try:
        text = reader(location, _MAX_BYTES)
    except JobError as exc:
        return None, MacroProblem(location, str(exc))
    if len(text.encode("utf-8")) > _MAX_BYTES:
        return None, MacroProblem(location, "larger than %d bytes" % _MAX_BYTES)
    return text.encode("utf-8"), None


def _result(files, problems):
    macros, found = _checked(tuple(files))
    problems = [*problems, *found]
    return (NO_MACROS, problems) if problems else (macros, problems)


@functools.lru_cache(maxsize=32)
def _checked(files):
    """(SparkMacros, problems) of the files' contents ((location, bytes), ...): each run reads them, checks once."""
    statements, problems = [], []
    for location, data in files:
        try:
            statements += [(location, line, text) for line, text in _statements(data.decode("utf-8"))]
        except UnicodeDecodeError:
            problems.append(MacroProblem(location, "not UTF-8 text"))
        except SqlglotError as exc:
            problems.append(MacroProblem(location, "cannot read it: %s" % first_line(exc)))
    if not statements and files and not problems:
        problems.append(MacroProblem(files[0][0], "makes no macro: %s" % _SHAPE))
    heads = [(location, line, _HEAD.match(text), text) for location, line, text in statements]
    order = {}                    # each macro name a statement may make -> where its first statement is
    for position, (_, _, head, _) in enumerate(heads):
        name = head.group("name") if head is not None else ""
        if _is_name(name) and name.upper() not in Spark.Parser.FUNCTIONS:
            order.setdefault(name.lower(), position)
    made = {}
    for position, (location, line, head, text) in enumerate(heads):
        uses, problem = _statement(head, text, made, (order, position))
        if problem is None:
            try:                  # the macros it calls inlined: a wrong call, or a body too large, is its problem
                pieces = cut(head.group("body"), uses, made)
            except MacroError as exc:
                problem = "macro %s: %s" % (head.group("name"), "; ".join(found.message for found in exc.problems))
        if problem is not None:
            problems.append(MacroProblem(location, problem, line))
            continue
        made[head.group("name").lower()] = SparkMacro(head.group("name"), _params(head), pieces, location, line)
    digests = tuple((location, hashlib.sha256(data).hexdigest()) for location, data in files)
    return SparkMacros(tuple(made.values()), digests), tuple(problems)


def _statements(text):
    """(line, text) of each statement of a macro file: split at its semicolons, without the comments around it."""
    groups, current = [], []
    for token in Spark().tokenize(text):
        if token.token_type == TokenType.SEMICOLON:
            groups, current = ([*groups, current] if current else groups), []
        else:
            current.append(token)
    groups = [*groups, current] if current else groups
    return [(group[0].line, text[group[0].start:group[-1].end + 1]) for group in groups]


def _statement(head, text, made, place):
    """
    (uses of its parameters, None) of one statement (`made`: the macros before it; `place`: (order, its position)), or
    (None, what is wrong with it).
    """
    if head is None:
        return None, "only CREATE MACRO statements (%s), not: %s" % (_SHAPE, text.splitlines()[0][:60])
    problem = _name_problem(head, made)
    return (None, problem) if problem else _body(head, place)


def _params(head):
    return tuple(part.strip() for part in head.group("params").split(",") if part.strip())


def _name_problem(head, made):
    """What is wrong with a statement's macro name or parameters, or None."""
    name, key, params = head.group("name"), head.group("name").lower(), _params(head)
    if key in made:
        return "macro %s is defined twice (first at %s:%d)" % (name, made[key].file, made[key].line)
    if name.upper() in Spark.Parser.FUNCTIONS or not _is_name(name):
        return "macro %s would replace Spark's %s %s: rename it" % (
            name, "function" if name.upper() in Spark.Parser.FUNCTIONS else "keyword", name)
    wrong = [param for param in params if not _is_name(param) or param.lower() in _KEYWORDS]
    if wrong or len({param.lower() for param in params}) != len(params):
        return "macro %s: parameters are distinct names that are not SQL keywords, not %s" % (
            name, ", ".join(wrong) or head.group("params"))
    return None


def _body(head, place):
    """
    (uses, None) of a statement's body: (start, end, parameter index) of each use of a parameter, as sqlglot reads it
    (a lambda's variables are its own); or (None, what is wrong): not one expression, a table or subquery, a call of a
    later macro, a :parameter, a column that is not a parameter.
    """
    name, body = head.group("name"), head.group("body")
    try:
        tree = sqlglot.parse_one(_SELECT + body, read="spark")
    except SqlglotError as exc:
        return None, "macro %s: its body cannot be read: %s" % (name, first_line(exc))
    extra = [key for key, value in tree.args.items() if value and key != "expressions"]
    if len(tree.expressions) != 1 or extra or isinstance(tree.expressions[0], exp.Alias):
        return None, "macro %s: the body is one expression (no overloads, no FROM)" % name
    if tree.expressions[0].find(exp.Table, exp.Subquery, exp.Select) is not None:
        return None, "macro %s reads a table or a subquery: a macro is one expression over its parameters" % name
    order, position = place
    later = sorted(found for found in called(body) if order.get(found, -1) >= position)
    if later:
        return None, "macro %s calls %s: a macro calls built-in functions and the macros made before it" % (
            name, ", ".join(later))
    bound = tree.find(exp.Placeholder, exp.Parameter)
    if bound is not None:
        return None, "macro %s uses %s: its values are its parameters, not the query's" % (name, bound.sql("spark"))
    index = {param.lower(): number for number, param in enumerate(_params(head))}
    uses, free = [], {}
    for column in tree.find_all(exp.Column):
        first = column.parts[0]                       # v of v.field: the column, or the parameter, it names
        start, end = (first.meta.get(key, -1) - len(_SELECT) for key in ("start", "end"))
        if first.name.lower() not in index:
            free[first.name] = None
        elif start < 0 or body[start:end + 1].strip("`").lower() != first.name.lower():
            return None, "macro %s: its body cannot be read: where is %s?" % (name, first.name)
        else:
            uses.append((start, end, index[first.name.lower()]))
    if free:
        return None, "macro %s uses %s: a body is an expression over its parameters (%s), not the query's columns" % (
            name, ", ".join(free), ", ".join(_params(head)) or "none")
    return tuple(uses), None


def _is_name(text):
    """A name the tokenizer reads as a plain identifier (not a keyword such as date or map)."""
    tokens = Spark().tokenize(text)
    return len(tokens) == 1 and tokens[0].token_type == TokenType.VAR and tokens[0].text == text


@functools.lru_cache(maxsize=32)
def _named(names):
    """Whether a text has one of `names`: only then is it tokenized for calls."""
    return re.compile(r"\b(?:%s)\b" % "|".join(re.escape(name) for name in names), re.I)
