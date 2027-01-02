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

"""What the tests of the converter share."""

import shutil
import tempfile

from solrorbit.conversion import renames

_PREFIX_EXPRESSION = renames._PREFIX
_made = []


def temp_dir() -> str:
    """A directory that ``tearDownModule`` removes."""
    _made.append(tempfile.mkdtemp())
    return _made[-1]


def setUpModule():
    """The tests that read collection names out of a converted workload with several collections compare plain names; the prefix
    expression the converter puts in front of each is switched off for them and on again in the class that tests it."""
    renames._PREFIX = ""


def tearDownModule():
    renames._PREFIX = _PREFIX_EXPRESSION
    while _made:
        shutil.rmtree(_made.pop(), ignore_errors=True)
