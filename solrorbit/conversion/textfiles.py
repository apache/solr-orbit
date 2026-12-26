# SPDX-License-Identifier: Apache-2.0
#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Reading, writing and finding the text files of a workload."""

import os


def read_text(path: str) -> str:
    with open(path, encoding="utf-8") as f:
        return f.read()


def write_text(path: str, text: str):
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)


# directories of a workload that hold nothing to rewrite
NOT_REWRITTEN = ("__pycache__", "configsets")


def files_under(folder: str, suffixes=(".json",), skip=(), in_order: bool = False):
    """The paths of the files under ``folder`` whose names end in one of ``suffixes``, leaving out the directories named in
    ``skip``; the files of a directory come in the order ``os.walk`` lists them, or sorted with ``in_order``."""
    for root, dirs, files in os.walk(folder):
        dirs[:] = [d for d in dirs if d not in skip]
        for entry in sorted(files) if in_order else files:
            if entry.endswith(tuple(suffixes)):
                yield os.path.join(root, entry)


def is_inside(folder: str, path: str) -> bool:
    """True when ``path``, with its links and ``..`` resolved, is under ``folder``. No path is under an empty folder name, which
    would stand for the current directory."""
    if not folder:
        return False
    root = os.path.realpath(folder)
    return os.path.commonpath([root, os.path.realpath(path)]) == root
