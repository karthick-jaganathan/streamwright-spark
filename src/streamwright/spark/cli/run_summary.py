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

"""The --summary of `sw spark run`, written on the driver."""

import logging

from streamwright.core.jobs.lookups.passes import item_entry, walk_passes
from streamwright.core.jobs.types import BUSY_EXIT, written_files
from streamwright.core.runtime import logs
from streamwright.core.runtime.logs.lines import fields, iso_time, utc_now
from streamwright.spark.cli.common import err

__all__ = ["log_passes", "summary", "write_summary"]

LOG = logging.getLogger("streamwright.spark")


def _outputs(runner, store):
    outputs = []
    for batch_id in runner.processed if runner else ():
        for name, receipt in sorted(store.get_receipts(runner.job_name, batch_id).items()):
            outputs.append({"name": name, "job_id": batch_id, "rows": receipt.get("rows"),
                            "files": written_files(receipt) or [receipt.get("destination")],
                            "already_committed": bool(receipt.get("already_committed"))})
    return outputs


def log_passes(outcomes, redact, path=()):
    """A line per item (an outer item after its own): an ERROR when it failed, a WARNING when it did not run."""
    levels = {"ok": logging.INFO, "failed": logging.ERROR}
    for item in outcomes:
        found = (*path, "%s %s" % (item.name, item.label))
        if item.passes is not None:
            log_passes(item.passes, redact, found)
        runner = (item.result or {}).get("runner")
        error = item.error or (runner.error if runner else None)
        LOG.log(levels.get(item.status, logging.WARNING), "%s %s%s", " ".join(found), item.status.replace("_", " "),
                ": %s" % redact(str(error)) if error else "", extra=fields(event="pass_end", status=item.status))


def _passes(outcome):
    """runtime.fan_out: one entry per item (its status, job ids, outputs and error); an outer item's hold its items'."""
    return _entries(outcome["passes"], outcome["fan_out"], outcome.get("redact", str))


def _entries(outcomes, fan_out, redact):
    entries = []
    for item in outcomes:
        if item.passes is not None:
            inner = fan_out.get("fan_out") or {}
            entries.append(item_entry(item, _entries(item.passes, inner, redact), inner.get("as"), redact))
            continue
        part = item.result or {}
        runner = part.get("runner")
        entry = {"item": item.label, "status": item.status, "job_ids": list(runner.processed) if runner else [],
                 "outputs": _outputs(runner, part.get("store"))}
        error = item.error or (runner.error if runner and item.status != "ok" else None)
        if error:
            entry["error"] = redact("%s: %s" % (type(error).__name__, error) if item.error else str(error))
        entries.append(entry)
    return entries


def summary(args, outcome, started, code, failure):
    """The --summary of a run on the driver: status, times, job, batches, each output's rows and files, the error."""
    runner, store, finished = outcome.get("runner"), outcome.get("store"), utc_now()
    outputs = _outputs(runner, store)
    status = "busy" if failure is None and code == BUSY_EXIT else "failed" if failure is not None or code else \
        "skipped" if runner and runner.skipped else "ok"
    summary = {"status": status, "started_at": iso_time(started), "finished_at": iso_time(finished),
               "duration_s": round((finished - started).total_seconds(), 3), "job": outcome.get("job"),
               "manifest": args.job, "scope": runner.scope if runner else None,
               "job_ids": list(runner.processed) if runner else [], "outputs": outputs}
    if outcome.get("passes") is not None:
        summary.update(fan_out=outcome["fan_out"], passes=_passes(outcome))
        leaves = [entry for _, entry in walk_passes(outcome["fan_out"], summary["passes"]) if "passes" not in entry]
        summary["job_ids"] = [job_id for entry in leaves for job_id in entry["job_ids"]]
        summary["outputs"] = [output for entry in leaves for output in entry["outputs"]]
    if status in ("failed", "busy"):
        text = ("interrupted" if failure is not None and not isinstance(failure, Exception)
                else "%s: %s" % (type(failure).__name__, failure) if failure is not None
                else (runner.error if runner else None) or "the run failed (exit code %s)" % code)
        summary["error"] = outcome.get("redact", str)(text)
    return summary


def write_summary(args, summary):
    if args.summary == logs.LOG_SUMMARY:
        logs.log_summary(LOG, summary)
        return
    try:
        logs.write_summary(args.summary, summary)
    except (OSError, TypeError, ValueError) as exc:
        err("error: could not write the summary %s: %s" % (args.summary, exc))
