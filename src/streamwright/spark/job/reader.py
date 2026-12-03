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

"""Use the shared manifest loader with platform-provided remote readers."""

from streamwright.core.jobs.manifest import load_job as load_manifest
from streamwright.spark.launchers.common import MANIFEST_READERS, resolve_job_location

__all__ = ["load_job", "resolve_job_location"]


def load_job(path, overlays=(), *, written=False):
    """The manifest at `path` with `overlays` merged, its work in the engines' shape (`written`: as written)."""
    return load_manifest(path, overlays=overlays, readers=MANIFEST_READERS, written=written)
