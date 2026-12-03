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


"""A SparkJob's macros: Spark SQL CREATE MACRO files, expanded into the job's SQL before Spark runs it."""

from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from streamwright.core.sql.macros import MacroError
from streamwright.spark.cli import main
from streamwright.spark.cli import run as run_module
from streamwright.spark.cli.run_options import driver_flags
from streamwright.spark.cli.submission import shipped_files
from streamwright.spark.contracts import LaunchError
from streamwright.spark.engine.executor import SparkExecutor
from streamwright.spark.job import validate, validate_text
from streamwright.spark.job.macros import check_macros, load_macros
from streamwright.spark.launchers.common import ENTRYPOINT_PATH

CODES = """\
-- money
CREATE MACRO from_micros(v) AS round(CAST(v AS BIGINT) * 0.000001, 2);  -- to the cent

/* our status code: a status without one fails the step */
CREATE MACRO status_code(network, status) AS coalesce(
  try_element_at(try_element_at(map('google_ads', map('ENABLED', 'live', 'PAUSED', 'paused')), network), status),
  CASE WHEN status IS NOT NULL THEN raise_error(concat('status_code: no code for ', status)) END);
CREATE MACRO cost_per_click(cost, clicks) AS from_micros(cost) / nullif(clicks, 0);
"""
LAMBDAS = """\
CREATE MACRO total(arr) AS aggregate(arr, 0, (acc, x) -> acc + x);
CREATE MACRO plus(arr, x) AS aggregate(arr, 0, (acc, x) -> acc + x) + x;
CREATE MACRO pair(v) AS struct(v AS x, 1 AS y);
CREATE MACRO g(x, arr) AS total(arr) + `X` + pair(x).x;
"""
STANDALONE = "{type: standalone, master: 'spark://master:7077'}"
JOB = """\
kind: SparkJob
name: spend
macros: [../shared/codes.sql]
connections:
  out: {provider: files, roots: [/tmp/spend]}
steps:
  - name: spend
    sql: SELECT from_micros(cost_micros) AS cost FROM VALUES (1234567) AS t(cost_micros)
outputs:
  - name: spend_file
    connection: out
    operation: {service: object, method: write, arguments: {path: /tmp/spend/out, format: csv, mode: overwrite}}
    sql: SELECT * FROM spend
runtime:
  platform: {type: local}
"""


def _write(path, text):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return path


@pytest.fixture(scope="module")
def spark():
    sql = pytest.importorskip("pyspark.sql")
    session = (sql.SparkSession.builder.master("local[1]").appName("test_macros")
               .config("spark.ui.enabled", "false").getOrCreate())
    yield session
    session.stop()


def test_a_call_becomes_its_body_and_the_rest_of_the_query_stays_as_written(tmp_path):
    _write(tmp_path / "codes.sql", CODES)
    macros = load_macros(["codes.sql"], str(tmp_path / "job.yaml"))
    sql = ("SELECT from_micros(t.cost) AS cost, t.from_micros, 'from_micros(1)' AS s, :day AS d -- from_micros(2)\n"
           "FROM t")
    assert macros.expand(sql) == ("SELECT (round(CAST((t.cost) AS BIGINT) * 0.000001, 2)) AS cost, t.from_micros, "
                                  "'from_micros(1)' AS s, :day AS d -- from_micros(2)\nFROM t")
    assert macros.expand("SELECT  cost FROM t") == "SELECT  cost FROM t"
    # an argument's calls first; a macro's calls of the macros before it were expanded when it was made
    assert macros.expand("SELECT cost_per_click(from_micros(x), n) AS cpc") == (
        "SELECT ((round(CAST((((round(CAST((x) AS BIGINT) * 0.000001, 2)))) AS BIGINT) * 0.000001, 2)) / "
        "nullif((n), 0)) AS cpc")
    with pytest.raises(MacroError, match=r"macro from_micros takes 1 argument\(s\), not 2: from_micros\(a, b\)"):
        macros.expand("SELECT from_micros(a, b)")


def test_each_problem_of_the_files_is_told_with_its_line(tmp_path):
    _write(tmp_path / "bad.sql", "CREATE MACRO lower(x) AS x;\n"
                                 "CREATE MACRO t(x) AS (SELECT max(a) FROM tbl);\n"
                                 "CREATE MACRO ahead(x) AS later(x);\n"
                                 "CREATE MACRO later(x) AS x;\n"
                                 "CREATE MACRO d(date) AS date;\n"
                                 "CREATE TABLE z AS SELECT 1;\n")
    macros, problems = check_macros(["bad.sql", "missing.sql"], str(tmp_path))
    assert not macros
    assert [(problem.file.rsplit("/", 1)[-1], problem.line, problem.message) for problem in problems] == [
        ("missing.sql", None, "cannot read it: No such file or directory"),
        ("bad.sql", 1, "macro lower would replace Spark's function lower: rename it"),
        ("bad.sql", 2, "macro t reads a table or a subquery: a macro is one expression over its parameters"),
        ("bad.sql", 3, "macro ahead calls later: a macro calls built-in functions and the macros made before it"),
        ("bad.sql", 5, "macro d: parameters are distinct names that are not SQL keywords, not date"),
        ("bad.sql", 6, "only CREATE MACRO statements (write each as CREATE MACRO name(parameters) AS expression), "
                       "not: CREATE TABLE z AS SELECT 1")]


def test_validate_reads_a_local_jobs_macro_files(tmp_path):
    codes = _write(tmp_path / "shared" / "codes.sql", CODES)
    job = _write(tmp_path / "jobs" / "spend.yaml", JOB)
    assert [str(issue) for issue in validate(str(job)).issues] == []
    _write(codes, CODES + "CREATE MACRO round(x) AS x;\n")
    assert [(issue.code, issue.file, issue.line) for issue in validate(str(job)).issues] == [
        ("bad-macro", str(codes), 9)]
    assert [(issue.code, issue.path) for issue in validate_text(JOB).issues] == [("files-not-read", "macros")]


def test_a_body_names_its_parameters_where_it_is_written_and_nothing_else(tmp_path):
    _write(tmp_path / "lambdas.sql", LAMBDAS)
    macros = load_macros(["lambdas.sql"], str(tmp_path / "job.yaml"))
    # a lambda's variables, and the names in the bodies it inlines, are never the caller's parameter x
    assert macros.expand("SELECT plus(a, c) AS p, g(2, a) AS g") == (
        "SELECT (aggregate((a), 0, (acc, x) -> acc + x) + (c)) AS p, ((aggregate(((a)), 0, (acc, x) -> acc + x)) + "
        "(2) + (struct(((2)) AS x, 1 AS y)).x) AS g")
    _write(tmp_path / "bad.sql", "CREATE MACRO scaled(v) AS v * factor;\n"
                                 "CREATE MACRO keyed(v) AS v + :batch_id;\n"
                                 "CREATE MACRO joined(v) AS t.x + coalesce(v, `y`);\n"
                                 "CREATE MACRO later(d, day) AS date_add(d, day) + INTERVAL 1 DAY;\n")
    assert [(problem.line, problem.message) for problem in check_macros(["bad.sql"], str(tmp_path))[1]] == [
        (1, "macro scaled uses factor: a body is an expression over its parameters (v), not the query's columns"),
        (2, "macro keyed uses :batch_id: its values are its parameters, not the query's"),
        (3, "macro joined uses t, y: a body is an expression over its parameters (v), not the query's columns"),
        (4, "macro later: parameters are distinct names that are not SQL keywords, not day")]


def test_an_argument_is_its_tokens_and_a_name_being_declared_is_not_a_call(tmp_path):
    _write(tmp_path / "codes.sql", CODES + "CREATE MACRO cpc(cost, clicks) AS from_micros(cost -- raw\n) / clicks;\n"
                                           "CREATE MACRO pick(m, k) AS try_element_at(m, k);\n")
    macros = load_macros(["codes.sql"], str(tmp_path / "job.yaml"))
    # a comment after an argument is left out: it would swallow the rest of the body
    assert macros.expand("SELECT from_micros(\n  cost -- raw\n) AS cost, cpc(c, n) AS cpc") == (
        "SELECT (round(CAST((cost) AS BIGINT) * 0.000001, 2)) AS cost, ((round(CAST(((c)) AS BIGINT) * 0.000001, 2))"
        " / (n)) AS cpc")
    assert macros.expand("WITH pick(a) AS (SELECT 1) SELECT pick(x::MAP<STRING, ARRAY<INT>>, 'k') AS v "
                         "FROM t AS cpc(a, b)") == ("WITH pick(a) AS (SELECT 1) SELECT (try_element_at("
                                                    "(x::MAP<STRING, ARRAY<INT>>), ('k'))) AS v FROM t AS cpc(a, b)")
    with pytest.raises(MacroError, match=r"macro pick has an empty argument: pick\(m, \)"):
        macros.expand("SELECT pick(m, )")


def test_macros_calling_macros_cannot_grow_past_the_cap(tmp_path):
    squares = "CREATE MACRO sq0(x) AS x * x;\n" + "".join(
        "CREATE MACRO sq%d(x) AS sq%d(sq%d(x));\n" % (level, level - 1, level - 1) for level in range(1, 6))
    _write(tmp_path / "squares.sql", squares)          # sq<n>(x) is x to the 2^(2^n)
    assert [(problem.line, problem.message) for problem in check_macros(["squares.sql"], str(tmp_path))[1]] == [
        (5, "macro sq4: macro sq3 adds more than 1048576 characters to the SQL: sq3(sq3(x))")]
    _write(tmp_path / "squares.sql", squares.split("CREATE MACRO sq4")[0])
    macros = load_macros(["squares.sql"], str(tmp_path / "job.yaml"))
    with pytest.raises(MacroError, match="macro sq3 adds more than 1048576 characters to the SQL"):
        macros.expand("SELECT sq3(sq3(sq3(x)))")


def test_a_cluster_driver_reads_the_macro_files_its_launcher_names(tmp_path, monkeypatch):
    codes = _write(tmp_path / "shared" / "codes.sql", CODES)
    job = _write(tmp_path / "jobs" / "spend.yaml", JOB.replace("{type: local}", STANDALONE))
    _write(tmp_path / "elsewhere" / "codes.sql", "CREATE MACRO other(x) AS x;\n")
    monkeypatch.chdir(tmp_path / "elsewhere")           # where sw starts: a codes.sql that is not the job's
    monkeypatch.delenv("STREAMWRIGHT_LOG_DIR", raising=False)
    with patch("streamwright.spark.launchers.standalone.subprocess.run") as submitted:
        submitted.return_value.returncode = 0
        assert main(["run", str(job)]) == 0
    command = submitted.call_args.args[0]
    driver = command[command.index(ENTRYPOINT_PATH) + 1:]
    assert driver[driver.index("--macro-file") + 1] == str(codes)     # a standalone driver runs here: the file itself
    seen = {}
    monkeypatch.setattr(run_module, "_run_here", lambda job, adapters, args, *rest, **kwargs: seen.update(
        macros=args.macros) or 0)
    assert main(["run", "--driver", *driver]) == 0
    assert seen["macros"].locations == (str(codes),) and seen["macros"].expand("SELECT other(1)") == "SELECT other(1)"
    # EMR ships the file into its driver's working folder, by name
    args = SimpleNamespace(overlay=[], set=[], config=None, lock=None, macros=seen["macros"], follow=False, drain=False,
                           interval=None, max_messages=0, job_key=None, apply_state_migrations=False)
    assert shipped_files(args, "spend.yaml") == [str(codes)]
    assert driver_flags(args)[:2] == ["--macro-file", "codes.sql"]
    _write(tmp_path / "driver" / "codes.sql", CODES)
    monkeypatch.chdir(tmp_path / "driver")
    assert load_macros(["../shared/codes.sql"], "spend.yaml", given=["codes.sql"]).locations == (
        str(tmp_path / "driver" / "codes.sql"),)
    args.overlay = [str(tmp_path / "overlays" / "codes.sql")]
    with pytest.raises(LaunchError, match="distinct file names"):
        shipped_files(args, "spend.yaml")


def test_a_local_dry_run_takes_macro_files_of_one_name_from_two_folders(tmp_path, capsys):
    _write(tmp_path / "a" / "codes.sql", CODES)
    _write(tmp_path / "b" / "codes.sql", "CREATE MACRO plain(x) AS x;\n")
    local = _write(tmp_path / "jobs" / "spend.yaml", JOB.replace("[../shared/codes.sql]",
                                                                 "[../a/codes.sql, ../b/codes.sql]"))
    assert main(["run", str(local), "--dry-run"]) == 0
    remote = _write(tmp_path / "jobs" / "remote.yaml", local.read_text().replace("{type: local}", STANDALONE))
    assert main(["run", str(remote), "--dry-run"]) == 2   # a cluster gets them by file name
    assert "distinct file names" in capsys.readouterr().err


def test_spark_runs_the_expanded_sql_and_refuses_a_macro_named_like_its_function(spark, tmp_path):
    _write(tmp_path / "codes.sql", CODES)
    macros = load_macros(["codes.sql"], str(tmp_path / "job.yaml"))
    executor = SparkExecutor(spark, {"name": "spend", "steps": [], "outputs": []}, {}, {}, config={}, limits={},
                             macros=macros)
    executor.params = {}
    rows = executor._sql("SELECT from_micros(c) AS cost, status_code('google_ads', s) AS status "
                         "FROM VALUES ('1234567', 'PAUSED') AS t(c, s)").collect()
    assert [tuple(row) for row in rows] == [(Decimal("1.23"), "paused")]
    with pytest.raises(Exception, match="status_code: no code for IN_PROCESS"):
        executor._sql("SELECT status_code('google_ads', 'IN_PROCESS') AS status").collect()
    _write(tmp_path / "lambdas.sql", LAMBDAS)
    executor.macros = load_macros(["lambdas.sql"], str(tmp_path / "job.yaml"))
    assert [tuple(row) for row in executor._sql("SELECT plus(array(1, 2, 3), 10) AS p, g(2, array(1, 2, 3)) AS g")
            .collect()] == [(16, 10)]
    macros.check_session(spark)
    # sqlglot does not know raise_error (the files' checks let it pass); the session does
    _write(tmp_path / "shadow.sql", "CREATE MACRO raise_error(x) AS x;\n")
    with pytest.raises(MacroError, match="macro raise_error would replace Spark's function raise_error"):
        load_macros(["shadow.sql"], str(tmp_path / "job.yaml")).check_session(spark)
