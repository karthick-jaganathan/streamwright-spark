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

"""A SparkJob's runtime.state.lease taken at its level (core lease_levels), through the run's own state store."""

from types import SimpleNamespace

from streamwright.core.jobs.run_leases import RunLeases
from streamwright.core.jobs.state import open_sqlite
from streamwright.spark.cli.run_levels import drive_lookups


def _job(tmp_path):
    return {"kind": "SparkJob", "name": "j",
            "spec": {"config": {"items": {"type": "list", "default": ["a", "b"]},
                                "item": {"type": "string", "lookup": {"from": "item"}}}},
            "runtime": {"platform": {"type": "local"}, "fan_out": {"over": "items", "as": "item"},
                        "state": {"sqlite": str(tmp_path / "state.db"), "apply_migrations": True,
                                  "scope": "item:{{ config.item }}", "lease": "all-items"}}}


def _args(tmp_path):
    return SimpleNamespace(set=[], config=None, secrets=None, job=str(tmp_path / "job.yaml"), allow_lookup_exec=False,
                           fan_out_concurrency=None, fan_out_on_failure=None, apply_state_migrations=False,
                           state_lock_policy=None, state_lock_timeout=None)


def _drive(tmp_path, leases, passes):
    def drive_one(config, secrets, *, outcome, resume_only):
        passes.append(config["item"])
        return 0

    return drive_lookups(_job(tmp_path), {}, _args(tmp_path), outcome={}, leases=leases, drive_one=drive_one)


def test_a_run_lease_another_run_holds_makes_a_spark_run_busy_before_any_item(tmp_path):
    store = open_sqlite(str(tmp_path / "state.db"))
    store.initialize()
    other = store.acquire_lease("j", "another-run", 300, tokens=["scope:all-items"])
    passes, leases = [], RunLeases("run-1")
    assert _drive(tmp_path, leases, passes) == 75 and passes == []
    store.release_lease(other)
    assert _drive(tmp_path, leases, passes) == 0 and passes == ["a", "b"]
    leases.close()
    assert store.all_leases() == []                                    # the run's lease, released when it ended
