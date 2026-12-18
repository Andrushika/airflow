#!/usr/bin/env python
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
"""
Regenerate the Execution API requests that ``run_task`` answers on an assumption or refuses.

The lists between the AUTO-GENERATED markers in ``task-sdk/docs/testing-tasks.rst`` come from
``ROUTES`` and ``REFUSED_ROUTES`` of ``airflow.sdk.testing._execution_api``. If the file differs
from the tables, the hook rewrites it and exits non-zero.
"""

from __future__ import annotations

import os
import sys

from common_prek_utils import AIRFLOW_TASK_SDK_ROOT_PATH, insert_documentation

os.environ["_AIRFLOW__AS_LIBRARY"] = "1"

from airflow.sdk.testing._execution_api import REFUSED_ROUTES, ROUTES

TESTING_TASKS_RST = AIRFLOW_TASK_SDK_ROOT_PATH / "docs" / "testing-tasks.rst"


def build_assumptions() -> list[str]:
    return [f"* ``{route}``: {spec.assumption}.\n" for route, spec in ROUTES.items() if spec.assumption]


def build_refusals() -> list[str]:
    return [
        *(f"* ``{route}``: {task_action}.\n" for route, task_action in REFUSED_ROUTES.items()),
        *(
            f"* ``{route}`` with ``{name}``: {task_action}.\n"
            for route, spec in ROUTES.items()
            for name, task_action in spec.refused_query.items()
        ),
    ]


def main() -> int:
    changed = [
        insert_documentation(
            TESTING_TASKS_RST,
            ["\n", *lines, "\n"],
            f".. BEGIN AUTO-GENERATED RUN_TASK {block}",
            f".. END AUTO-GENERATED RUN_TASK {block}",
        )
        for block, lines in (("ASSUMPTIONS", build_assumptions()), ("REFUSALS", build_refusals()))
    ]
    return 1 if any(changed) else 0


if __name__ == "__main__":
    sys.exit(main())
