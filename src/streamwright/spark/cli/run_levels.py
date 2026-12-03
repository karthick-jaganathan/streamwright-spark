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
A SparkJob run whose inputs come from spec.lookups, once or once per runtime.fan_out item, its runtime.state.lease taken
at its level (core lease_levels) through the run's own state store, opened with the run's inputs.
"""

import logging

from streamwright.core.jobs.inputs import effective_config
from streamwright.core.jobs.inputs import secret_values as typed_secrets
from streamwright.core.jobs.lease_levels import LeaseLevels, store_inputs
from streamwright.core.jobs.locking import applies_migrations
from streamwright.core.jobs.log_labels import job_log_context
from streamwright.core.jobs.lookups import Lookups
from streamwright.core.jobs.lookups.passes import ItemBusyError, pass_leaves, passes_exit, run_passes
from streamwright.core.jobs.lookups.resolver import fan_out_summary
from streamwright.core.jobs.manifest import manifest_directory
from streamwright.core.jobs.refs import resolve
from streamwright.core.jobs.types import BUSY_EXIT
from streamwright.core.runtime.logs.lines import fields
from streamwright.core.runtime.redact import Redactor
from streamwright.spark.cli.common import connections_of
from streamwright.spark.cli.inputs import provided_config, provided_secrets
from streamwright.spark.cli.run_summary import log_passes
from streamwright.spark.cli.state import open_store

__all__ = ["drive_lookups"]

LOG = logging.getLogger("streamwright.spark")


def _batches(outcomes):
    """The batches the passes of `outcomes` processed (a pass's result: its part of the run's outcome)."""
    return [batch for found in pass_leaves(outcomes) if isinstance(found.result, dict)
            and found.result.get("runner") is not None for batch in found.result["runner"].processed]


def _run_store(job, lookups, adapters, args):
    """The job's state store for the run itself: None in memory."""
    runtime = job.get("runtime") or {}
    state, name = runtime.get("state") or {}, (runtime.get("state") or {}).get("connection")
    if state.get("sqlite") in (None, ":memory:") and not name:
        return None
    where = {key: state[key] for key in ("sqlite", "connection", "schema") if state.get(key) is not None}
    part = {"runtime": {"state": where, "platform": dict({"type": "local"}, **(runtime.get("platform") or {}))},
            "connections": {name: job["connections"][name]} if name else {}}
    values = store_inputs(lookups, part)
    resolved, _ = resolve(part, values["config"], values["secrets"])
    connections = connections_of(resolved, adapters=adapters, declared=part, config=values["config"],
                                 secrets=values["secrets"])
    store = open_store(resolved, connections, adapters, manifest_directory(args.job))
    store.prepare(migrate=applies_migrations(job, args.apply_state_migrations))
    return store


def _lease_levels(job, lookups, leases, adapters, *, args, resume):
    """The run's LeaseLevels (`resume(config, secrets)`: a resume-only pass)."""
    return LeaseLevels(job, lookups, leases, lambda: _run_store(job, lookups, adapters, args), resume=resume,
                       batches=_batches, policy=getattr(args, "state_lock_policy", None),
                       timeout=getattr(args, "state_lock_timeout", None),
                       failed_job_policy=getattr(args, "failed_job_policy", None))


def drive_lookups(job, adapters, args, *, outcome, leases, drive_one):
    """
    The run's exit code: its inputs looked up (spec.lookups), once or once per runtime.fan_out item, each pass run by
    `drive_one(config, secrets, outcome=, resume_only=)`; `outcome`: what the run's summary reads.
    """
    redact = outcome["redact"] = Redactor()

    def enrol(value):
        if value not in (None, "") and not isinstance(value, bool):
            redact.add(value)

    lookups = Lookups(job, provided_config(args), provided_secrets(job, args), enrol=enrol,
                      allow_exec=args.allow_lookup_exec, base_dir=manifest_directory(args.job), redact=redact)
    if max([int(args.fan_out_concurrency or 1), *(int(level["concurrency"]) for level in lookups.levels)]) > 1:
        LOG.warning("fan_out: a SparkJob runs its items one at a time (concurrency 1)",
                    extra=fields(event="fan_out_concurrency"))

    def run_one(label, pass_config, pass_secrets, resume_only=False):
        secrets = typed_secrets(job, pass_secrets)
        for value in secrets.values():
            enrol(value)
        part = outcome if lookups.fan_out is None and not resume_only else {"redact": redact}
        with job_log_context(job, pass_config):
            return drive_one(effective_config(job, pass_config), secrets, outcome=part,
                             resume_only=resume_only), part

    def resume(found, keys):                      # an unfinished job under a lease no pass touched
        code, part = run_one(None, found, keys, True)
        return code, part, part["runner"].error if part.get("runner") is not None else None

    levels = _lease_levels(job, lookups, leases, adapters, args=args, resume=resume)
    outcomes = []
    try:
        with levels.hold((), outcomes):
            outcomes.extend(run_passes(lookups, run_one, on_failure=args.fan_out_on_failure, serial=True,
                                       leases=levels))
    except ItemBusyError as exc:
        LOG.warning("the run is busy: %s", redact(str(exc)), extra=fields(event="run_busy"))
        return BUSY_EXIT
    if not lookups.levels:
        return levels.merged_exit(outcomes[0].exit_code)[0]
    outcome.update(passes=outcomes, fan_out=fan_out_summary(lookups.levels), job=job["name"])
    log_passes(outcomes, redact)
    return levels.merged_exit(passes_exit(outcomes, busy_stops=levels.policy != "prune"))[0]
