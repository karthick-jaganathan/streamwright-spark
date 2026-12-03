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


"""What `sw spark run` sends to a cluster with a job: its Spark conf, and the files its driver gets next to it."""

import os

from streamwright.core.jobs.refs import references
from streamwright.core.runtime.redact import Redactor
from streamwright.spark.contracts import LaunchError

__all__ = ["shipped_files", "spark_conf"]


def spark_conf(job, extra_conf):
    """The job's Spark conf with its runtime.env and `extra_conf` (KEY=VALUE); LaunchError for a secret in it."""
    conf = dict((job.get("runtime") or {}).get("spark", {}).get("conf") or {})
    env = (job.get("runtime") or {}).get("env") or {}
    secret_values_in_env = [
        str(v) for k, v in env.items() if k.startswith("STREAMWRIGHT_SECRET_") and v and not references(v)
    ]
    for k, v in env.items():
        if k.startswith("STREAMWRIGHT_SECRET_") or (
            isinstance(v, str) and any(ref.startswith("secrets.") for ref in references(v))
        ):
            continue
        conf.setdefault("spark.yarn.appMasterEnv.%s" % k, str(v))
        conf.setdefault("spark.executorEnv.%s" % k, str(v))
    conf.update(item.split("=", 1) for item in extra_conf if "=" in item)
    redact = Redactor(secret_values_in_env)  # the one secret-matching rule (the forms logs mask)
    if any(redact(str(value)) != str(value) for value in conf.values()):
        raise LaunchError("resolved secrets cannot be copied into Spark conf")
    if any(
        key.startswith(("spark.yarn.appMasterEnv.STREAMWRIGHT_SECRET_", "spark.executorEnv.STREAMWRIGHT_SECRET_"))
        for key in conf
    ):
        raise LaunchError("secret environment variables cannot be put in Spark conf; bind the secret to a lookup "
                          "(spec.lookups), which the driver resolves")
    return conf


def shipped_files(args, job_path):
    """
    The files a launcher ships into the driver's working folder with the job (`job_path`): the overlays, --config and
    the job's macro files (driver_flags names each by file name, which a launcher whose driver runs here maps back to
    the file); LaunchError when two of them share a file name.
    """
    macros = getattr(args, "macros", None)
    files = [*args.overlay, *([args.config] if args.config else []), *(macros.locations if macros else ())]
    names = [os.path.basename(str(path).rstrip("/")) for path in [job_path, args.lock, *files] if path]
    if len(names) != len(set(names)):
        raise LaunchError("job, lock, overlays, config and macro files must have distinct file names for cluster "
                          "staging")
    return files
