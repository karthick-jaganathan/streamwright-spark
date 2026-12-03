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

"""sw spark run: submit a job to its platform, or run the core batch loop on the driver."""

import functools
import json
import logging
import os
from importlib import import_module, metadata

from streamwright.core.cli.jobs import batch_mode
from streamwright.core.cli.log_options import log_setup, run_log_settings
from streamwright.core.config.inputs import InputError, parse_duration
from streamwright.core.jobs import BrokerCall, Runner
from streamwright.core.jobs.apply.delivery import Applier, apply_calls
from streamwright.core.jobs.call_cache import call_caches
from streamwright.core.jobs.grammar import to_internal
from streamwright.core.jobs.inputs import effective_config, job_timezone
from streamwright.core.jobs.locking import (
    applies_migrations,
    check_key,
    lock_plan,
    resolve_failed_job_policy,
    resolve_job_keys,
)
from streamwright.core.jobs.log_labels import job_log_context
from streamwright.core.jobs.lookups import has_lookups, lookup_optional, translate_work
from streamwright.core.jobs.manifest import manifest_directory
from streamwright.core.jobs.run_leases import RunLeases
from streamwright.core.jobs.run_logs import RunLog, run_command
from streamwright.core.jobs.run_names import run_owner
from streamwright.core.jobs.state import StateError
from streamwright.core.net.policies import shared_limiters
from streamwright.core.runtime import components, logs
from streamwright.core.runtime.logs.context import log_context, new_request_id
from streamwright.core.runtime.logs.lines import fields, utc_now
from streamwright.core.runtime.redact import Redactor
from streamwright.core.sdk.contract import InvalidConnectionError
from streamwright.core.sql.macros import MacroError
from streamwright.spark.cli.common import InputsError, connections_of, load_plugins
from streamwright.spark.cli.inputs import config_values, secret_values
from streamwright.spark.cli.run_levels import drive_lookups
from streamwright.spark.cli.run_options import add_arguments, check_options, driver_flags
from streamwright.spark.cli.run_summary import summary, write_summary
from streamwright.spark.cli.state import open_store
from streamwright.spark.cli.submission import shipped_files
from streamwright.spark.cli.submission import spark_conf as _spark_conf
from streamwright.spark.cli.submit_format import format_spark_submit
from streamwright.spark.contracts import LaunchError, LaunchFailureError
from streamwright.spark.io.messaging import open_broker
from streamwright.spark.job import JobError, check_job, load_job, resolve
from streamwright.spark.job.macros import NO_MACROS, load_macros
from streamwright.spark.job.reader import resolve_job_location
from streamwright.spark.plan import build_plan, role_of
from streamwright.spark.runtime import lock as lockmod

__all__ = ["add_arguments", "apply_connectors", "run"]  # add_arguments: run_options

LOG = logging.getLogger("streamwright.spark")


def run(args):
    setup = log_setup(args)
    if setup is None:
        return 2
    try:   # the run takes the command's request id: its log file has all the command says of it, and its exit code
        with run_command() as command:
            args.request_id = command.request_id
            try:
                with shared_limiters(), call_caches():   # one limiter per shared_by, one session cache: for the run
                    command.exit_code = _run(args)
            except (JobError, InputError, InputsError, MacroError, lockmod.LockError) as exc:  # the run's logging
                _error(exc)
                command.exit_code = 2
            except StateError as exc:                                          # e.g. a state migration is pending
                _error(exc, event="state_error")
                command.exit_code = 1
        return command.exit_code
    finally:
        setup.close()


def _error(message, event="run_refused"):
    """A run's error: a log line (its format, handlers and redaction), not a bare print."""
    LOG.error("%s", message, extra=fields(event=event, status="failed"))


def _run(args):
    adapters, launchers, plugin_problems = load_plugins(args.allow_connector)
    written = load_job(args.job, args.overlay, written=True)
    job = translate_work(written)
    problems, warnings = check_job(job, adapters, launchers, written=written)
    problems += plugin_problems
    for text in problems:
        _error(text)
    if problems:
        return 2
    for text in warnings:
        LOG.warning("%s", text, extra=fields(event="job_warning"))
    # its files, read and checked once (a cluster's driver: those its launcher names, where it left them)
    args.macros = load_macros(job.get("macros"), args.job, given=args.macro_file if args.driver else ())
    config = config_values(lookup_optional(job), args)    # lookup-bound inputs are filled on the driver
    platform = job["runtime"]["platform"]
    problem = logs.summary_problem(args.summary)
    problems = check_options(args, platform) + ([problem] if problem else [])
    for text in problems:
        _error(text)
    if problems:
        return 2
    lock = lockmod.load(args.lock) if args.lock else None
    if args.lock_required and lock is None:
        _error("--lock-required: no dependency lock file given (--lock FILE)")
        return 2
    if args.dry_run:
        try:
            _preview_dry_run(job, adapters, args, lock=lock, platform=platform, launcher=launchers[platform["type"]])
        except LaunchError as exc:
            _error(exc)
            return 2
        return 0
    if platform["type"] != "local" and not args.driver:
        placeholders = {name: "{{ secrets.%s }}" % name for name in ((job.get("spec") or {}).get("secrets") or {})}
        later = {name: "{{ config.%s }}" % name for name, value in config.items() if value is None}
        submission, problems = resolve(job, {**config, **later}, placeholders)
        if problems:
            for text in problems:
                _error(text)
            return 2
        return _submit(submission, args, lock, submission["runtime"]["platform"], launchers[platform["type"]])
    started, outcome, code, failure = utc_now(), {}, None, None
    try:
        code = _run_here(job, adapters, args, config, lock, outcome=outcome)
        return code
    except BaseException as exc:
        failure = exc
        raise
    finally:
        if args.summary:
            write_summary(args, summary(args, outcome, started, code, failure))


def _run_here(job, adapters, args, config, lock, *, outcome):
    """The run in this process (the driver): its request id, its leases and its own log file (no run history)."""
    request_id = getattr(args, "request_id", None) or new_request_id()     # run(): its command's
    run_log = RunLog.start(run_log_settings(args), job["name"], request_id, persistent=False)
    with log_context(request_id=request_id):       # one id for every line and batch of this run
        leases = RunLeases(run_owner(request_id))   # the run holds every pass's leases
        try:
            return _drive(job, adapters, args, config, lock, outcome=outcome, leases=leases)
        finally:
            leases.close()
            if run_log is not None:
                run_log.close()


def _preview_dry_run(job, adapters, args, *, lock, platform, launcher):
    print("Execution Plan:")
    print(build_plan(to_internal(job), adapters).describe())
    print("\nLaunch Submission (platform: %s):" % platform["type"])
    conf = _spark_conf(job, args.conf)
    files = shipped_files(args, args.job) if platform["type"] != "local" else ()     # a local run reads them in place
    preview = launcher.preview(
        args.job, driver_flags(args), conf, lock or {}, platform=platform, lock_path=args.lock, files=files
    )
    if preview.get("target"):
        print("  Target Cluster: %s" % preview["target"])
    if preview.get("command"):
        print("  spark-submit command:\n  " + format_spark_submit(preview["command"], indent=4))
    if preview.get("step"):
        print("  EMR Step JSON:\n  " + json.dumps(preview["step"], indent=2).replace("\n", "\n  "))


def _submit(job, args, lock, platform, launcher):
    try:
        conf = _spark_conf(job, args.conf)
    except LaunchError as exc:
        _error(exc)
        return 2
    if getattr(args, "secrets", None):
        _error("--secrets is not delivered to cluster drivers; bind the secrets to lookups (spec.lookups, e.g. "
               "aws_secretsmanager), which the driver resolves")
        return 2
    flags = driver_flags(args)
    env = (lock or {}).get("python_env") or {}
    archive = env.get("archive") if env.get("archive") and os.path.exists(env["archive"]) else None
    job_path = os.path.join(args.job, "job.yaml") if os.path.isdir(args.job) else resolve_job_location(args.job)
    try:
        lock_problems = launcher.check_lock(lock or {}, platform)
        for text in lock_problems:
            _error(text)
        if lock_problems:
            return 2
        files = shipped_files(args, job_path)
        return launcher.submit(
            job_path,
            flags,
            conf,
            lock or {},
            detach=args.detach,
            lock_path=args.lock,
            env_archive=archive,
            platform=platform,
            files=files,
        )
    except LaunchFailureError as exc:
        _error(exc)
        return 1
    except LaunchError as exc:
        _error(exc)
        return 2


def _verify_lock(lock):
    if lock is None:
        return []
    mismatches = lockmod.check_lock(lock, metadata.version("pyspark"))
    if not mismatches:
        os.environ["STREAMWRIGHT_LOCK_SHA"] = lockmod.fingerprint(lock)
    return mismatches


def _configure_driver_conf(resolved, args, secrets):
    conf = _spark_conf(resolved, getattr(args, "conf", None) or [])
    redact = Redactor(secrets.values())  # the one secret-matching rule (the forms logs mask)
    if any(redact(str(value)) != str(value) for value in conf.values()):
        raise LaunchError("resolved secrets cannot be copied into Spark conf")
    resolved.setdefault("runtime", {}).setdefault("spark", {})["conf"] = conf


def _broker_calls(resolved, connections, adapters):
    brokers = {}

    def broker_for(name):
        if name not in brokers:
            conn = connections[name]
            adapter = adapters[conn.provider]
            brokers[name] = open_broker(adapter, conn.auth)
        return brokers[name]

    consumer = None
    publishers = {}
    for step in resolved.get("steps") or []:
        if role_of(resolved, step, adapters) == "consume":
            consumer = BrokerCall(broker_for(step["connection"]), step["arguments"])
    for output in resolved.get("outputs") or []:
        if role_of(resolved, output, adapters) == "publish":
            publishers[output["name"]] = BrokerCall(broker_for(output["connection"]), output["arguments"])
    return consumer, publishers


def _drive(job, adapters, args, config, lock, *, outcome, leases):
    """
    On the driver: the run, or with spec.lookups its inputs looked up first (once per runtime.fan_out item); with
    runtime.state.lease, the lease taken at its level (lease_levels).
    """
    if not has_lookups(job) and not ((job.get("runtime") or {}).get("state") or {}).get("lease"):
        secrets = secret_values(job, args)
        outcome["redact"] = Redactor(secrets.values())
        with job_log_context(job, config):
            return _drive_one(job, adapters, args, config, secrets, lock=lock, outcome=outcome, leases=leases)
    return drive_lookups(job, adapters, args, outcome=outcome, leases=leases, drive_one=functools.partial(
        _drive_one, job, adapters, args, lock=lock, leases=leases))


def apply_connectors(adapters):
    """
    The connectors an output may call as an apply output: the installed ones without a Spark adapter (an output on a
    connection whose provider has one is that adapter's write, e.g. `database.write`), as the job's checks decide.
    """
    return {name for name in components.available() if name not in adapters}


def _drive_one(job, adapters, args, config, secrets, *, lock, outcome, leases, resume_only=False):
    """
    On the driver (local, or inside the cluster): verify, connect, run the batch loop (`resume_only`: unfinished
    batches only). Needs Spark.
    """
    executor_type = import_module("streamwright.spark.engine.executor").SparkExecutor
    session_module = import_module("streamwright.spark.engine.session")
    job = to_internal(job)                       # the engine reads the internal shape (core jobs.grammar)
    resolved, problems = resolve(job, config, secrets)
    for text in problems:
        _error(text)
    if problems:
        return 2
    state = (resolved.get("runtime") or {}).get("state") or {}
    persistent = bool(state.get("connection") or state.get("sqlite"))     # else open_store's sqlite in memory
    try:
        state_lock = lock_plan(job, resolved, config, policy=getattr(args, "state_lock_policy", None),
                               timeout=getattr(args, "state_lock_timeout", None), persistent=persistent)
        failed_jobs = resolve_failed_job_policy(resolved, getattr(args, "failed_job_policy", None),
                                                getattr(args, "max_job_attempts", None))
        key = _job_key(args, resolved)
        if key is not None and not persistent:
            raise InputError("%s needs a persistent runtime.state (sqlite or connection): an in-memory store forgets "
                             "the key" % ("--job-key" if args.job_key is not None else "runtime.state.job_key"))
        if key is not None:
            check_key("the job key", key)
    except InputError as exc:
        _error(exc)
        return 2
    for key, value in ((resolved.get("runtime") or {}).get("env") or {}).items():
        os.environ[key] = str(value)
    try:
        connections = connections_of(resolved, adapters=adapters, declared=job, config=config, secrets=secrets)
    except InvalidConnectionError as exc:
        _error(exc)
        return 2
    if batch_mode(args) != "once" and args.max_messages and not any(role_of(resolved, step, adapters) == "consume"
                                              for step in resolved.get("steps") or ()):
        _error("--%s needs a job that consumes a broker (a step with method: consume): without one every batch "
            "is new work and the run would not end" % batch_mode(args).replace("_", "-"))
        return 2
    mismatches = _verify_lock(lock)
    for text in mismatches:
        _error("lock: " + text)
    if mismatches:
        return 2
    store = open_store(resolved, connections, adapters, manifest_directory(args.job))
    store.prepare(migrate=applies_migrations(resolved, args.apply_state_migrations))
    try:
        _configure_driver_conf(resolved, args, secrets)
    except LaunchError as exc:
        _error(exc)
        return 2
    spark = session_module.build_session(
        resolved,
        connections,
        adapters,
        local=resolved["runtime"]["platform"]["type"] == "local",
        log_level=getattr(args, "spark_log_level", None),
    )
    app_id, driver_host = session_module.resolve_spark_metadata(spark)
    macros = getattr(args, "macros", None) or NO_MACROS
    macros.check_session(spark)                  # a macro named like one of the session's functions would replace it
    for line in macros.described():
        LOG.info("%s", line, extra=fields(event="macros"))
    def prepare(inputs):
        """The executor of a batch, from its pinned config values (a lock input narrowed to its items)."""
        pinned = effective_config(job, inputs["config"]) if inputs else config
        pinned_job, problems = resolve(job, pinned, secrets) if inputs else (resolved, [])
        if problems:
            raise LaunchError("; ".join(problems))
        return executor_type(
            spark, pinned_job, connections, adapters, config=pinned, limits=pinned_job["runtime"].get("limits"),
            state=store, declared_connections=(job.get("connections") or {}), secrets=secrets,
            allowed_connectors=getattr(args, "allow_connector", None), apply_outputs=applier.calls, redact=redact,
            job_location=args.job, macros=macros,
        )

    consumer, publishers = _broker_calls(resolved, connections, adapters)
    redact = Redactor(secrets.values())          # one instance: tokens a connector obtains are masked everywhere
    applier = Applier(apply_calls(resolved, job.get("connections") or {}, apply_connectors(adapters)),
                      config=config, secrets=secrets, redact=redact)

    mode = batch_mode(args)
    runner = Runner(
        resolved["name"],
        store,
        None,
        consumer,
        publishers,
        redact=redact,
        lease_seconds=(resolved["runtime"].get("state") or {}).get("ttl_seconds", 300),
        engine_metadata={"app_id": app_id, "driver_host": driver_host},
        scope=state_lock.scope,
        lock=state_lock,
        prepare=prepare,
        failed_jobs=failed_jobs,
        applier=applier,
        timezone=job_timezone(resolved),
        leases=leases,
        job_keys=resolve_job_keys(resolved),
    )
    outcome.update(runner=runner, store=store, job=resolved["name"])
    interval = parse_duration(args.interval or "10s").total_seconds()
    try:
        return runner.run(mode, interval, 0 if resume_only else args.max_messages, _job_key(args, resolved))
    finally:
        applier.close()


def _job_key(args, job):
    """--job-key, else runtime.state.job_key."""
    if args.job_key is not None:
        return args.job_key
    return ((job.get("runtime") or {}).get("state") or {}).get("job_key")
