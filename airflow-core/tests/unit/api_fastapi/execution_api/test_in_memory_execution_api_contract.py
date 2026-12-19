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
Each scenario runs one task twice, on a worker and through ``run_task``, and compares.

The worker is a supervisor in the test process with a forked task process that parses the scenario's
Dag file, and the supervisor calls the real Execution API and database. The upstream tasks of the
scenario run on the worker first, so the task reads the values they really stored.

Each scenario also runs through ``run_task`` a second way: the task runs in such a forked task process
instead of the test process, and the supervisor calls the in-memory Execution API of ``run_task``. That
result must be the one ``run_task`` gives.
"""

from __future__ import annotations

import json
import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import UnionType
from typing import Annotated, Any, Union, get_args, get_origin

import attrs
import httpx2
import pendulum
import pytest
import time_machine
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute, iter_route_contexts
from pydantic import BaseModel
from sqlalchemy import delete, select

from airflow.api_fastapi.core_api.datamodels.dag_run import TriggerDAGRunPostBody
from airflow.api_fastapi.execution_api.routes import execution_api_router
from airflow.assets.manager import AssetManager
from airflow.configuration import conf as core_conf
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.asset import AssetEvent
from airflow.models.connection import Connection
from airflow.models.dagrun import DagRun as DagRunModel
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskMarker
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    BaseOperator,
    Connection as SDKConnection,
    Param,
    Variable as SDKVariable,
    get_current_context,
    task,
    task_group,
)
from airflow.sdk.api.datamodels._generated import DagRun, DagRunState, DagRunType
from airflow.sdk.definitions.timetables.assets import (
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    PartitionedAssetTimetable,
    PartitionedAtRuntime,
)
from airflow.sdk.definitions.timetables.events import EventsTimetable
from airflow.sdk.definitions.timetables.interval import DeltaDataIntervalTimetable
from airflow.sdk.definitions.timetables.trigger import (
    CronPartitionTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.sdk.exceptions import AirflowSkipException, DownstreamTasksSkipped, ParamValidationError
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize
from airflow.sdk.testing import DagRunInputs, TaskTestResult, _run_in_this_process, _run_task, run_task
from airflow.sdk.testing._execution_api import REFUSED_ROUTES, ROUTES, InMemoryExecutionAPI
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_connections, clear_db_variables
from tests_common.test_utils.mock_executor import MockExecutor

pytestmark = pytest.mark.db_test

LOGICAL_DATE = datetime(2026, 3, 5, tzinfo=UTC)
NOW = datetime(2026, 3, 5, 8, 30, tzinfo=UTC)
DEFAULT_DAG_RUN = DagRunInputs(logical_date=LOGICAL_DATE)


class Wait(BaseOperator):
    def execute(self, context):
        self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

    def finish(self, context, event=None):
        return event


class WaitWithTimeout(Wait):
    def execute(self, context):
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish", timeout=timedelta(hours=1)
        )


def run_details():
    @task
    def read(logical_date, ds, params, dag_run):
        SDKVariable.set("written", "yes")
        return [
            {"when": logical_date},
            ds,
            params["limit"],
            dag_run.conf,
            SDKVariable.get("table"),
            SDKVariable.get("written"),
            SDKConnection.get("warehouse").host,
        ]

    return read(), {
        "dag_run": DagRunInputs(logical_date=LOGICAL_DATE, conf={"limit": 99}),
        "variables": {"table": "orders"},
        "connections": {"warehouse": "wh"},
    }


def async_sdk_calls():
    @task
    def extract():
        return [10, 20]

    @task
    async def read(ti):
        return [
            await SDKVariable.aget("table"),
            (await SDKConnection.async_get("warehouse")).host,
            await ti.axcom_pull(task_ids="extract"),
        ]

    extract() >> (op := read())
    return op, {
        "upstream": {"extract": [10, 20]},
        "variables": {"table": "orders"},
        "connections": {"warehouse": "wh"},
    }


def upstream_argument():
    @task
    def extract():
        return [10, 20, 30]

    @task
    def total(values):
        return sum(values)

    return total(extract()), {"upstream": {"extract": [10, 20, 30]}}


def upstream_returned_none():
    @task
    def extract():
        return None

    @task
    def read(value, ti):
        return [value, ti.xcom_pull(task_ids="extract", default="no xcom")]

    return read(extract()), {"upstream": {"extract": None}}


def missing_connection():
    @task
    def read():
        return SDKConnection.get("nope").host

    return read(), {}


def skip():
    @task
    def nothing():
        raise AirflowSkipException("no data")

    return nothing(), {}


def failure():
    @task
    def boom():
        raise ValueError("bad")

    return boom(), {}


def retry():
    @task(retries=1)
    def boom():
        raise ValueError("bad")

    return boom(), {}


def fail_after_last_retry():
    @task(retries=1)
    def boom():
        raise ValueError("bad")

    return boom(), {"try_number": 2}


def retry_on_second_try():
    @task(retries=2)
    def boom():
        raise ValueError("bad")

    return boom(), {"try_number": 2}


def branch():
    @task.branch
    def choose():
        return "path_a"

    op = choose()
    op >> [EmptyOperator(task_id="path_a"), EmptyOperator(task_id="path_b")]
    return op, {}


def short_circuit():
    @task.short_circuit
    def has_data():
        return False

    op = has_data()
    op >> EmptyOperator(task_id="after")
    return op, {}


def mapped_literal():
    @task
    def double(x):
        return x * 2

    return double.expand(x=[1, 2, 3]), {"map_index": 1}


def pull_from_mapped_upstream():
    @task
    def extract(x):
        return x

    @task
    def total(ti):
        return sum(ti.xcom_pull(task_ids="extract"))

    extract.expand(x=[1, 2, 3]) >> (op := total())
    return op, {"upstream": {"extract": [1, 2, 3]}}


def read_mapped_upstream_without_map_index():
    @task
    def extract(x):
        return x

    @task
    def total(ti):
        return XCom.get_one(key=XCOM_RETURN_KEY, dag_id=ti.dag_id, run_id=ti.run_id, task_id="extract")

    extract.expand(x=[1, 2, 3]) >> (op := total())
    return op, {"upstream": {"extract": [1, 2, 3]}}


def push_none():
    @task
    def empty(ti):
        ti.xcom_push(key="empty", value=None)

    return empty(), {}


def multiple_outputs():
    @task(multiple_outputs=True)
    def stats(ti):
        ti.xcom_push(key="extra", value=7)
        return {"rows": 3}

    return stats(), {}


def task_state_store():
    @task
    def checkpoint(task_state_store):
        task_state_store.set("job_id", "abc-123")
        stored = task_state_store.get("job_id")
        task_state_store.delete("job_id")
        deleted = task_state_store.get("job_id")
        task_state_store.set("step", "2")
        task_state_store.clear()
        return [stored, deleted, task_state_store.get("step")]

    return checkpoint(), {}


def sequence_access():
    @task
    def extract(x):
        return x

    @task
    def read(values):
        return [list(values[1:]), list(values[:1]), list(values[::-1]), values[2], len(values)]

    return read(extract.expand(x=[1, 2, 3])), {"upstream": {"extract": [1, 2, 3]}}


def sequence_item_out_of_range():
    @task
    def extract(x):
        return x

    @task
    def read(values):
        return values[5]

    return read(extract.expand(x=[1, 2, 3])), {"upstream": {"extract": [1, 2, 3]}}


def xcom_key_that_looks_like_the_item_route():
    @task
    def push_then_pull(ti):
        ti.xcom_push(key="report/item/latest", value=1)
        return ti.xcom_pull(task_ids=ti.task_id, key="report/item/latest")

    return push_then_pull(), {}


def no_conf():
    @task
    def read(dag_run):
        return dag_run.conf.get("limit", 10)

    return read(), {}


def asset_outlet_untouched():
    @task(outlets=[Asset("s3://bucket/orders")])
    def publish():
        return None

    return publish(), {}


def asset_outlet():
    @task(outlets=[Asset("s3://bucket/orders")])
    def publish(*, outlet_events):
        outlet_events[Asset("s3://bucket/orders")].extra = {"rows": 3}

    return publish(), {}


def deferral():
    return Wait(task_id="wait"), {}


def defer_with_timeout():
    return WaitWithTimeout(task_id="wait"), {}


def reschedule():
    return PythonSensor(task_id="not_yet", python_callable=lambda: False, mode="reschedule"), {}


def rendered_fields():
    return BashOperator(task_id="echo", bash_command="echo {{ ds }}"), {}


def rendered_map_index():
    @task(map_index_template="{{ name }}")
    def load(name):
        get_current_context()["name"] = name

    return load.expand(name=["a.csv", "b.csv"]), {"map_index": 1}


def variable_writes():
    @task
    def rotate():
        SDKVariable.set("current", "v2")
        SDKVariable.delete("previous")
        return [list(SDKVariable.keys()), list(SDKVariable.keys(prefix="oth"))]

    return rotate(), {"variables": {"previous": "v0", "current": "v1", "other": "v3"}}


def xcom_delete():
    @task
    def push_then_delete(ti):
        ti.xcom_push(key="kept", value=1)
        ti.xcom_push(key="dropped", value=2)
        XCom.delete(key="dropped", task_id=ti.task_id, dag_id=ti.dag_id, run_id=ti.run_id)

    return push_then_delete(), {}


def read_previous_success(
    prev_start_date_success,
    prev_end_date_success,
    prev_data_interval_start_success,
    prev_data_interval_end_success,
):
    return [
        str(prev_start_date_success),
        str(prev_end_date_success),
        str(prev_data_interval_start_success),
        str(prev_data_interval_end_success),
    ]


def no_previous_success():
    return task(read_previous_success)(), {}


def previous_success():
    earlier = LOGICAL_DATE - timedelta(days=1)
    return task(read_previous_success)(), {
        "previous_success": {
            "data_interval_start": earlier,
            "data_interval_end": earlier,
            "start_date": earlier + timedelta(minutes=1),
            "end_date": earlier + timedelta(minutes=2),
        }
    }


def asset_alias_outlet():
    @task(outlets=[AssetAlias("orders")])
    def publish(*, outlet_events):
        outlet_events[AssetAlias("orders")].add(Asset("s3://bucket/orders"), extra={"rows": 3})

    return publish(), {}


def read_data_interval(dag_run):
    return [dag_run.data_interval_start.isoformat(), dag_run.data_interval_end.isoformat()]


def cron_trigger_with_interval():
    return task(read_data_interval)(), {}


def delta_trigger():
    return task(read_data_interval)(), {}


def once():
    return task(read_data_interval)(), {}


def continuous():
    return task(read_data_interval)(), {}


def asset_schedule():
    return task(read_data_interval)(), {}


def read_literal_expansion_count():
    @task(retries=2)
    def read(x, ti):
        return [
            x,
            ti.map_index,
            ti.try_number,
            ti.max_tries,
            ti.expanded_ti_count,
        ]

    return read.expand(x=[10, 20, 30]), {"map_index": 1}


def read_upstream_expansion_count():
    @task
    def extract():
        return [10, 20, 30]

    @task
    def read(x, ti):
        return [x, ti.map_index, ti.expanded_ti_count]

    return read.expand(x=extract()), {"upstream": {"extract": [10, 20, 30]}, "map_index": 1}


def build_extract_with_none():
    @task
    def extract(x):
        return x

    return extract.expand(x=[10, None, 30])


def expand_over_mapped_upstream_with_none():
    @task
    def read(x, ti):
        return [x, ti.map_index, ti.expanded_ti_count]

    return read.expand(x=build_extract_with_none()), {"upstream": {"extract": [10, None, 30]}, "map_index": 1}


def read_mapped_upstream_with_none():
    @task
    def read(values, ti):
        return [
            list(values),
            len(values),
            values[1],
            ti.xcom_pull(task_ids="extract", map_indexes=1, default="no xcom"),
            ti.xcom_pull(task_ids="extract", map_indexes=2),
            list(ti.xcom_pull(task_ids="extract")),
        ]

    return read(build_extract_with_none()), {"upstream": {"extract": [10, None, 30]}}


def render_expand_kwargs_count():
    @task(map_index_template="{{ ti.map_index }}-of-{{ ti.expanded_ti_count }}")
    def read(x, prefix, ti):
        return [prefix + x, ti.rendered_map_index]

    op = read.partial(prefix="file:").expand_kwargs([{"x": "a.csv"}, {"x": "b.csv"}])
    return op, {"map_index": 1}


def seed_return_value_collision():
    @task(multiple_outputs=True)
    def producer():
        return {"return_value": "shadow", "rows": 3}

    @task
    def read(value):
        return value

    return read(producer()), {
        "upstream": {
            "producer": {"return_value": "shadow", "rows": 3},
        },
    }


def push_reserved_loop_key():
    @task(do_xcom_push=False)
    def write(ti):
        ti.xcom_push(key="_airflow_loop_probe", value=17)
        return "done"

    return write(), {}


def delete_reserved_clear_key():
    @task
    def remove(ti):
        XCom.delete(
            key="_airflow_external_clear_target",
            task_id=ti.task_id,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
        )
        return "deleted"

    return remove(), {}


def retry_oversized_mapping_return():
    def record_retry(context):
        SDKVariable.set("mapping_retry", "yes")

    @task(
        retries=1,
        retry_delay=timedelta(seconds=17),
        on_retry_callback=record_retry,
    )
    def producer():
        limit = core_conf.getint("core", "max_map_length", fallback=1024)
        return list(range(limit + 1))

    @task
    def consume(value):
        return value

    op = producer()
    consume.expand(value=op)
    return op, {}


def write_xcom_to_unmapped_slot():
    @task
    def write(x, ti):
        XCom.set(
            key="wrong_slot",
            value=x,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            map_index=-1,
        )
        return ti.xcom_pull(
            task_ids=ti.task_id,
            key="wrong_slot",
            map_indexes=-1,
        )

    return write.expand(x=[11, 22]), {"map_index": 1}


def read_store_in_success_callback():
    def observe(context):
        value = context["task_state_store"].get("checkpoint", default="missing")
        SDKVariable.set("observed_checkpoint", value)

    @task(on_success_callback=observe)
    def save(task_state_store):
        task_state_store.set("checkpoint", "saved")
        return "done"

    return save(), {}


def emit_undeclared_alias():
    @task
    def publish(outlet_events):
        outlet_events[AssetAlias("audit-undeclared")].add(
            Asset("s3://bucket/audit-undeclared"),
            extra={"rows": 3},
        )

    return publish(), {}


def emit_duplicate_alias_event():
    alias = AssetAlias("audit-repeat")
    asset = Asset("s3://bucket/audit-repeat")

    @task(outlets=[alias])
    def publish(outlet_events):
        outlet_events[alias].add(asset, extra={"rows": 3})
        outlet_events[alias].add(asset, extra={"rows": 3})

    return publish(), {}


def emit_same_event_through_two_aliases():
    left = AssetAlias("audit-left")
    right = AssetAlias("audit-right")
    asset = Asset("s3://bucket/audit-shared")

    @task(outlets=[left, right])
    def publish(outlet_events):
        outlet_events[left].add(asset, extra={"rows": 3})
        outlet_events[right].add(asset, extra={"rows": 3})

    return publish(), {}


def emit_alias_for_declared_asset():
    alias = AssetAlias("audit-direct")
    asset = Asset("s3://bucket/audit-direct")

    @task(outlets=[asset, alias])
    def publish(outlet_events):
        outlet_events[alias].add(asset, extra={"rows": 7})

    return publish(), {}


def emit_duplicate_declared_outlets():
    asset = Asset("s3://bucket/audit-duplicate")

    @task(outlets=[asset, asset])
    def publish():
        return None

    return publish(), {}


def skip_duplicate_targets():
    @task
    def choose():
        raise DownstreamTasksSkipped(tasks=["after", "after"])

    op = choose()
    op >> EmptyOperator(task_id="after")
    return op, {}


def render_seeded_multiple_output_key():
    @task(multiple_outputs=True)
    def producer():
        return {"rows": 3}

    def echo(value):
        return value

    upstream = producer()
    op = PythonOperator(
        task_id="read",
        python_callable=echo,
        op_kwargs={
            "value": "{{ ti.xcom_pull(task_ids='producer', key='rows') }}",
        },
    )
    upstream >> op
    return op, {"upstream": {"producer": {"rows": 3}}}


def short_circuit_transitive_skip():
    @task.short_circuit(ignore_downstream_trigger_rules=True)
    def check():
        return False

    op = check()
    middle = EmptyOperator(task_id="middle")
    tail = EmptyOperator(task_id="tail", trigger_rule="all_done")
    op >> middle >> tail
    return op, {}


class AuditStructuredWait(BaseOperator):
    def execute(self, context):
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)),
            method_name="finish",
            kwargs={
                "payload": ("a", "b"),
                "when": LOGICAL_DATE,
            },
        )

    def finish(self, context, event=None, payload=None, when=None):
        return [payload, when, event]


def defer_structured_kwargs():
    return AuditStructuredWait(task_id="wait"), {}


def retry_named_slot():
    @task(retries=1, map_index_template="slot-{{ ti.map_index }}")
    def load(x):
        raise ValueError(x)

    return load.expand(x=[5]), {"map_index": 0}


def mark_external_task():
    return ExternalTaskMarker(task_id="mark", external_dag_id="child", external_task_id="child_task"), {}


TARGET_DAG_ID = "target"


def trigger_dag_run():
    op = TriggerDagRunOperator(
        task_id="trigger", trigger_dag_id=TARGET_DAG_ID, trigger_run_id="triggered", conf={"day": "{{ ds }}"}
    )
    return op, {}


def trigger_dag_run_and_wait_deferred():
    op = TriggerDagRunOperator(
        task_id="trigger",
        trigger_dag_id=TARGET_DAG_ID,
        trigger_run_id="triggered",
        logical_date="{{ logical_date }}",
        wait_for_completion=True,
        deferrable=True,
    )
    return op, {}


def trigger_own_run_and_skip():
    op = TriggerDagRunOperator(
        task_id="trigger",
        trigger_dag_id="{{ dag.dag_id }}",
        trigger_run_id="{{ run_id }}",
        skip_when_already_exists=True,
    )
    return op, {}


def trigger_own_run_and_fail():
    op = TriggerDagRunOperator(
        task_id="trigger", trigger_dag_id="{{ dag.dag_id }}", trigger_run_id="{{ run_id }}"
    )
    return op, {}


# Their server run needs the Dag they trigger.
TRIGGERS_TARGET_DAG = {trigger_dag_run, trigger_dag_run_and_wait_deferred}


def build_group(*, describe_after: bool = False):
    @task
    def double(x, ti):
        return [x * 2, ti.map_index, ti.expanded_ti_count, get_current_context().get("expanded_ti_count")]

    @task
    def describe(doubled):
        return f"got {doubled}"

    @task_group
    def group(x):
        return describe(double(x)) if describe_after else double(x)

    return group


def build_extract():
    @task
    def extract():
        return [10, 20, 30]

    return extract()


def build_collect(values):
    @task
    def collect(values):
        return list(values)

    return collect(values)


def group_over_literal():
    return build_group().expand(x=[1, 2, 3]), {"map_index": 1}


def group_over_upstream():
    return build_group().expand(x=build_extract()), {"upstream": {"extract": [10, 20, 30]}, "map_index": 2}


def group_over_kwargs():
    return build_group().expand_kwargs([{"x": 4}, {"x": 5}]), {"map_index": 1}


DOUBLED = [[2, 0, 3, None], [4, 1, 3, None], [6, 2, 3, None]]


def chain_in_literal_group():
    return build_group(describe_after=True).expand(x=[1, 2, 3]), {
        "upstream": {"group.double": DOUBLED},
        "map_index": 1,
    }


def chain_in_upstream_group():
    return build_group(describe_after=True).expand(x=build_extract()), {
        "upstream": {
            "extract": [10, 20, 30],
            "group.double": [[20, 0, 3, None], [40, 1, 3, None], [60, 2, 3, None]],
        },
        "map_index": 1,
    }


def read_all_of_group_from_outside():
    return build_collect(build_group().expand(x=[1, 2, 3])), {"upstream": {"group.double": DOUBLED}}


def read_empty_group_from_outside():
    return build_collect(build_group().expand(x=[])), {"upstream": {"group.double": []}}


def nested_groups():
    @task
    def cell(a, b, ti):
        return [a, b, ti.map_index, ti.expanded_ti_count]

    @task_group
    def inner(a, b):
        return cell(a, b)

    @task_group
    def outer(a):
        return inner.partial(a=a).expand(b=["x", "y"])

    return outer.expand(a=[1, 2, 3]), {"map_index": 3}


def chain_in_nested_groups():
    @task
    def cell(a, b):
        return f"{a}{b}"

    @task
    def describe(value):
        return f"got {value}"

    @task_group
    def inner(a, b):
        return describe(cell(a, b))

    @task_group
    def outer(a):
        return inner.partial(a=a).expand(b=["x", "y"])

    return outer.expand(a=[1, 2, 3]), {
        "upstream": {"outer.inner.cell": ["1x", "2y", "3x", "1y", "2x", "3y"]},
        "map_index": 3,
    }


def read_other_key_of_upstream():
    @task
    def push(ti):
        ti.xcom_push(key="report", value={"pages": 2})
        return "done"

    @task
    def read(ti):
        return [ti.xcom_pull(task_ids="push", key="report"), ti.xcom_pull(task_ids="push")]

    push() >> (op := read())
    return op, {"upstream": {"push": "done"}, "upstream_xcoms": {("push", "report"): {"pages": 2}}}


def read_own_xcom_with_prior_dates():
    @task
    def push():
        return "done"

    @task
    def read(ti):
        return ti.xcom_pull(task_ids="push", map_indexes=-1, include_prior_dates=True)

    push() >> (op := read())
    return op, {"upstream": {"push": "done"}}


def read_run(dag_run):
    return [
        dag_run.run_type,
        dag_run.run_id.split("__")[0],
        dag_run.logical_date.isoformat(),
        dag_run.run_after.isoformat(),
        dag_run.data_interval_start.isoformat(),
        dag_run.data_interval_end.isoformat(),
    ]


def read_scheduled_run():
    return task(read_run)(), {
        "dag_run": DagRunInputs(run_type="scheduled", logical_date=LOGICAL_DATE - timedelta(hours=6))
    }


def read_backfill_run():
    return task(read_run)(), {
        "dag_run": DagRunInputs(run_type="backfill", logical_date=LOGICAL_DATE - timedelta(hours=6))
    }


def latest_only_in_scheduled_run():
    op = LatestOnlyOperator(task_id="latest_only")
    op >> EmptyOperator(task_id="after")
    return op, {"dag_run": DagRunInputs(run_type="scheduled", logical_date=LOGICAL_DATE)}


def read_triggering_asset_events():
    @task
    def read(triggering_asset_events, dag_run):
        return [
            [event.extra for event in triggering_asset_events[Asset("s3://bucket/in")]],
            dag_run.run_type,
            dag_run.logical_date,
        ]

    return read(), {"dag_run": DagRunInputs(triggering_asset_events={Asset("s3://bucket/in"): [{"rows": 3}]})}


def read_partition_key():
    @task
    def read(dag_run, partition_key):
        return [dag_run.partition_key, partition_key]

    return read(), {"dag_run": DagRunInputs(logical_date=None, partition_key="2026-03-05T00:00:00")}


def emit_partitioned_asset_events():
    regions, totals, untouched = (
        Asset(f"s3://bucket/{name}") for name in ("partition-regions", "partition-totals", "partition-none")
    )
    alias = AssetAlias("partition-mover")

    @task(outlets=[regions, totals, untouched, alias])
    def publish(*, outlet_events):
        outlet_events[regions].add_partitions(["us", "eu"])
        outlet_events[totals].extra = {"rows": 3}
        outlet_events[alias].add(Asset("s3://bucket/partition-moved"))

    return publish(), {"dag_run": DagRunInputs(logical_date=None, partition_key="2026-03-05T00:00:00")}


def read_triggered_data_interval():
    return task(read_data_interval)(), {}


def read_triggered_run_id_with_logical_date():
    @task
    def read(run_id):
        return run_id

    return read(), {}


def trigger_cron_string():
    return task(read_data_interval)(), {}


def trigger_cron_with_interval():
    return task(read_data_interval)(), {}


def trigger_timedelta():
    return task(read_data_interval)(), {}


def trigger_delta_with_interval():
    return task(read_data_interval)(), {}


def trigger_delta_data_interval():
    return task(read_data_interval)(), {}


def trigger_once():
    return task(read_data_interval)(), {}


def trigger_continuous():
    return task(read_data_interval)(), {}


def trigger_asset_schedule():
    return task(read_data_interval)(), {}


def trigger_events():
    return task(read_data_interval)(), {}


def trigger_events_restricted():
    return task(read_data_interval)(), {}


def trigger_events_restricted_before_first_event():
    return task(read_data_interval)(), {"dag_run": DagRunInputs(logical_date=EVENTS[0] - timedelta(days=1))}


def trigger_events_restricted_at_an_event():
    return task(read_data_interval)(), {"dag_run": DagRunInputs(logical_date=EVENTS[1])}


def trigger_events_restricted_without_events():
    return task(read_data_interval)(), {}


def trigger_asset_or_time():
    return task(read_data_interval)(), {}


def trigger_asset_and_time():
    return task(read_data_interval)(), {}


def trigger_multiple_crons():
    return task(read_data_interval)(), {}


def trigger_cron_partition():
    return task(read_data_interval)(), {}


def trigger_partitioned_at_runtime():
    return task(read_data_interval)(), {}


def trigger_partitioned_asset():
    return task(read_data_interval)(), {}


# Their server run is made as the REST API trigger route makes a manual run, due later than its logical
# date, and run_task gets only that run's type and dates, so it works out the interval and run id itself.
TRIGGERED = {
    read_triggered_data_interval,
    read_triggered_run_id_with_logical_date,
    trigger_own_run_and_skip,
    trigger_own_run_and_fail,
    trigger_cron_string,
    trigger_cron_with_interval,
    trigger_timedelta,
    trigger_delta_with_interval,
    trigger_delta_data_interval,
    trigger_once,
    trigger_continuous,
    trigger_asset_schedule,
    trigger_events,
    trigger_events_restricted,
    trigger_events_restricted_before_first_event,
    trigger_events_restricted_at_an_event,
    trigger_events_restricted_without_events,
    trigger_asset_or_time,
    trigger_asset_and_time,
    trigger_multiple_crons,
    trigger_cron_partition,
    trigger_partitioned_at_runtime,
    trigger_partitioned_asset,
}

# The default logical date is between the two events, so a run restricted to events gets the first one.
EVENTS = [pendulum.datetime(2026, 3, 1, tz="UTC"), pendulum.datetime(2026, 3, 10, tz="UTC")]
CRON_WITH_INTERVAL = CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))


DAG_KWARGS: dict[Callable, dict[str, Any]] = {
    read_scheduled_run: {
        "schedule": CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))
    },
    read_backfill_run: {
        "schedule": CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))
    },
    latest_only_in_scheduled_run: {"schedule": CronTriggerTimetable("0 * * * *", timezone="UTC")},
    read_triggering_asset_events: {"schedule": [Asset("s3://bucket/in")]},
    read_partition_key: {"schedule": CronPartitionTimetable("0 0 * * *", timezone="UTC")},
    emit_partitioned_asset_events: {"schedule": CronPartitionTimetable("0 0 * * *", timezone="UTC")},
    cron_trigger_with_interval: {
        "schedule": CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))
    },
    delta_trigger: {"schedule": DeltaTriggerTimetable(timedelta(hours=1))},
    once: {"schedule": "@once"},
    continuous: {"schedule": "@continuous", "max_active_runs": 1},
    asset_schedule: {"schedule": [Asset("s3://bucket/in")]},
    trigger_cron_string: {"schedule": "0 3 * * *"},
    trigger_cron_with_interval: {"schedule": CRON_WITH_INTERVAL},
    trigger_timedelta: {"schedule": timedelta(hours=1)},
    trigger_delta_with_interval: {
        "schedule": DeltaTriggerTimetable(timedelta(hours=1), interval=timedelta(minutes=30))
    },
    trigger_delta_data_interval: {"schedule": DeltaDataIntervalTimetable(timedelta(hours=1))},
    trigger_once: {"schedule": "@once"},
    trigger_continuous: {"schedule": "@continuous", "max_active_runs": 1},
    trigger_asset_schedule: {"schedule": [Asset("s3://bucket/in")]},
    trigger_events: {"schedule": EventsTimetable(EVENTS)},
    trigger_events_restricted: {"schedule": EventsTimetable(EVENTS, restrict_to_events=True)},
    trigger_events_restricted_before_first_event: {
        "schedule": EventsTimetable(EVENTS, restrict_to_events=True)
    },
    trigger_events_restricted_at_an_event: {"schedule": EventsTimetable(EVENTS, restrict_to_events=True)},
    trigger_events_restricted_without_events: {"schedule": EventsTimetable([], restrict_to_events=True)},
    trigger_asset_or_time: {
        "schedule": AssetOrTimeSchedule(timetable=CRON_WITH_INTERVAL, assets=[Asset("s3://bucket/in")])
    },
    trigger_asset_and_time: {
        "schedule": AssetAndTimeSchedule(timetable=CRON_WITH_INTERVAL, assets=[Asset("s3://bucket/in")])
    },
    trigger_multiple_crons: {
        "schedule": MultipleCronTriggerTimetable(
            "0 0 * * *", "0 12 * * *", timezone="UTC", interval=timedelta(hours=6)
        )
    },
    trigger_cron_partition: {"schedule": CronPartitionTimetable("0 0 * * *", timezone="UTC")},
    trigger_partitioned_at_runtime: {"schedule": PartitionedAtRuntime()},
    trigger_partitioned_asset: {"schedule": PartitionedAssetTimetable(assets=Asset("s3://bucket/in"))},
}

# The default config, which the unit test config changes: a cron string or a timedelta makes a trigger
# timetable.
SCENARIO_CONF: dict[Callable, dict[tuple[str, str], str]] = {
    trigger_cron_string: {("scheduler", "create_cron_data_intervals"): "False"},
    trigger_timedelta: {("scheduler", "create_cron_data_intervals"): "False"},
    read_store_in_success_callback: {("state_store", "clear_on_success"): "True"},
}


SCENARIOS = [
    run_details,
    async_sdk_calls,
    upstream_argument,
    upstream_returned_none,
    missing_connection,
    skip,
    failure,
    retry,
    branch,
    short_circuit,
    mapped_literal,
    pull_from_mapped_upstream,
    read_mapped_upstream_without_map_index,
    push_none,
    multiple_outputs,
    task_state_store,
    asset_outlet,
    deferral,
    defer_with_timeout,
    reschedule,
    rendered_fields,
    rendered_map_index,
    variable_writes,
    xcom_delete,
    no_previous_success,
    previous_success,
    sequence_access,
    sequence_item_out_of_range,
    xcom_key_that_looks_like_the_item_route,
    no_conf,
    asset_outlet_untouched,
    asset_alias_outlet,
    cron_trigger_with_interval,
    delta_trigger,
    once,
    continuous,
    asset_schedule,
    read_literal_expansion_count,
    read_upstream_expansion_count,
    expand_over_mapped_upstream_with_none,
    read_mapped_upstream_with_none,
    render_expand_kwargs_count,
    seed_return_value_collision,
    push_reserved_loop_key,
    delete_reserved_clear_key,
    retry_oversized_mapping_return,
    write_xcom_to_unmapped_slot,
    read_store_in_success_callback,
    emit_undeclared_alias,
    emit_duplicate_alias_event,
    emit_same_event_through_two_aliases,
    emit_alias_for_declared_asset,
    emit_duplicate_declared_outlets,
    skip_duplicate_targets,
    render_seeded_multiple_output_key,
    short_circuit_transitive_skip,
    defer_structured_kwargs,
    retry_named_slot,
    mark_external_task,
    trigger_dag_run,
    trigger_dag_run_and_wait_deferred,
    trigger_own_run_and_skip,
    trigger_own_run_and_fail,
    group_over_literal,
    group_over_upstream,
    group_over_kwargs,
    chain_in_literal_group,
    chain_in_upstream_group,
    read_all_of_group_from_outside,
    read_empty_group_from_outside,
    nested_groups,
    chain_in_nested_groups,
    read_other_key_of_upstream,
    read_own_xcom_with_prior_dates,
    read_scheduled_run,
    read_backfill_run,
    latest_only_in_scheduled_run,
    read_triggering_asset_events,
    read_partition_key,
    emit_partitioned_asset_events,
    fail_after_last_retry,
    retry_on_second_try,
    read_triggered_data_interval,
    read_triggered_run_id_with_logical_date,
    trigger_cron_string,
    trigger_cron_with_interval,
    trigger_timedelta,
    trigger_delta_with_interval,
    trigger_delta_data_interval,
    trigger_once,
    trigger_continuous,
    trigger_asset_schedule,
    trigger_events,
    trigger_events_restricted,
    trigger_events_restricted_before_first_event,
    trigger_events_restricted_at_an_event,
    trigger_events_restricted_without_events,
    trigger_asset_or_time,
    trigger_asset_and_time,
    trigger_multiple_crons,
    trigger_cron_partition,
    trigger_partitioned_at_runtime,
    trigger_partitioned_asset,
]


def get_run_values(dag_run) -> dict[str, Any]:
    """Return the dates, type and partition key of a real run, as ``DagRunInputs`` takes them."""
    start, end = dag_run.data_interval_start, dag_run.data_interval_end
    return {
        "logical_date": dag_run.logical_date,
        "data_interval": None if start is None else (start, end),
        "run_after": dag_run.run_after,
        "run_type": DagRunType(dag_run.run_type).value,
        "partition_key": dag_run.partition_key,
    }


def get_scenario_run_values(build, dag_run) -> dict[str, Any] | None:
    if build in TRIGGERED:
        return {key: value for key, value in get_run_values(dag_run).items() if key != "data_interval"}
    if build in DAG_KWARGS:
        # The schedule gives the run its dates, so run_task gets those of the server run.
        return get_run_values(dag_run)
    return None


def get_stable_exception(name: str, text: str, run_id: str) -> tuple[str, str]:
    """
    Return the class name and text of an exception, with the quoted id of its own run replaced.

    The server run and the in-memory run of a scenario have different run ids, and a message can name it.
    """
    return name, text.replace(repr(run_id), "'<run_id>'")


def run_scenario(
    build, run_values: dict[str, Any] | None, launch: Callable
) -> tuple[TaskTestResult, InMemoryExecutionAPI]:
    """Run the task of the scenario through ``run_task``, started by ``launch``, and return its API too."""
    with DAG("contract", params={"limit": 10}, **DAG_KWARGS.get(build, {"schedule": None})):
        op, kwargs = build()
    connections = [
        SDKConnection(conn_id=conn_id, conn_type="postgres", host=host)
        for conn_id, host in kwargs.pop("connections", {}).items()
    ]
    dag_run = attrs.evolve(kwargs.pop("dag_run", DEFAULT_DAG_RUN), **(run_values or {}))
    apis: list[InMemoryExecutionAPI] = []

    def launch_and_keep_api(ti, operator, api):
        apis.append(api)
        return launch(ti, operator, api)

    with time_machine.travel(NOW, tick=False):
        result = _run_task(op, launch_and_keep_api, connections=connections, dag_run=dag_run, **kwargs)
    return result, apis[0]


def run_in_child_process(
    build, run_values: dict[str, Any] | None, dag_file: Path, run_in_task_process
) -> tuple[TaskTestResult, tuple[str, str], InMemoryExecutionAPI]:
    """
    Run the task of the scenario through ``run_task``, in a task process under a supervisor.

    Return the result, the exception the task log reports, and the API.
    """
    errors: list[tuple[str, str]] = []

    def launch(ti, operator, api):
        errors.append(run_in_task_process(ti, dag_file, api.build_client()))
        return None

    result, api = run_scenario(build, run_values, launch)
    return result, errors[0], api


def run_in_memory(build, run_values: dict[str, Any] | None = None) -> dict[str, Any]:
    result, api = run_scenario(build, run_values, _run_in_this_process)
    run_id = api.run_context.dag_run.run_id
    deferral = result.deferral
    return {
        "state": result.state.value,
        "xcoms": result.xcoms,
        "exception": get_stable_exception(type(result.exception).__name__, str(result.exception), run_id),
        "skipped": sorted(result.skipped_downstream),
        "rendered_fields": result.rendered_fields,
        "rendered_map_index": result.rendered_map_index,
        "variables": result.variables,
        "trigger": (deferral.classpath, deferral.trigger_kwargs) if deferral else (None, None),
        "trigger_timeout": deferral.trigger_timeout if deferral else None,
        "next": (deferral.next_method, deferral.next_kwargs) if deferral else (None, None),
        "reschedule_date": result.reschedule_date,
        "outlet_events": sorted(
            (
                event.name,
                event.uri,
                json.dumps(event.extra, sort_keys=True),
                event.source_alias_names,
                event.partition_key,
            )
            for event in result.outlet_events
        ),
        "triggered_dag_runs": [
            (run.dag_id, run.run_id, run.conf, run.logical_date) for run in result.triggered_dag_runs
        ],
    }


def build_dag(build) -> DAG:
    with DAG("contract", params={"limit": 10}, **DAG_KWARGS.get(build, {"schedule": None})) as dag:
        build()
    return dag


def write_dag_file(folder: Path, builder: Callable, *args: Any) -> Path:
    """Write a Dag file that makes its Dag with ``builder`` of this module, for a worker to parse."""
    names = ", ".join([builder.__name__, *(arg.__name__ for arg in args if callable(arg))])
    call = ", ".join(arg.__name__ if callable(arg) else repr(arg) for arg in args)
    path = folder / "contract.py"
    path.write_text(f"from {__name__} import {names}\n\ndag = {builder.__name__}({call})\n")
    return path


def run_in_worker(ti, session, dag_file: Path, run_on_worker) -> tuple[str, str]:
    with time_machine.travel(NOW, tick=False):
        error = run_on_worker(ti, dag_file)
    session.expire_all()
    return error


def create_server_run(build, dag_maker, session, dag_file: Path, run_on_worker):
    """Create the real run of the scenario, run its upstream tasks on a worker, and queue the task instance."""
    if build in TRIGGERS_TARGET_DAG:
        with dag_maker(TARGET_DAG_ID, serialized=True, schedule=None):
            EmptyOperator(task_id="noop")
    dag_kwargs = DAG_KWARGS.get(build, {"schedule": None})
    with dag_maker("contract", params={"limit": 10}, serialized=True, **dag_kwargs):
        op, kwargs = build()
    operator = getattr(op, "operator", op)
    if earlier := kwargs.get("previous_success"):
        previous = dag_maker.create_dagrun(
            run_id="previous", logical_date=earlier["data_interval_start"], state=DagRunState.SUCCESS
        )
        previous.start_date, previous.end_date = earlier["start_date"], earlier["end_date"]
        session.merge(previous)
    dag_run = create_dag_run(build, dag_maker, kwargs.get("dag_run", DEFAULT_DAG_RUN))
    tis = {(ti.task_id, ti.map_index): ti for ti in dag_run.get_task_instances(session=session)}

    def get_ti(task_id: str, map_index: int):
        if (task_id, map_index) not in tis:
            # A task mapped over an upstream value is expanded once that value is stored, as the
            # scheduler does.
            session.flush()
            expanded, _ = tis[task_id, -1].expand_mapped_task(session=session)
            tis.update({(t.task_id, t.map_index): t for t in expanded})
        return tis[task_id, map_index]

    for key, value in kwargs.get("variables", {}).items():
        session.add(Variable(key=key, val=value))
    for conn_id, host in kwargs.get("connections", {}).items():
        session.add(Connection(conn_id=conn_id, conn_type="postgres", host=host))
    session.commit()
    upstream = kwargs.get("upstream", {})
    for upstream_task in dag_maker.dag.topological_sort():
        task_id = upstream_task.task_id
        if task_id not in upstream:
            continue
        for index in range(len(upstream[task_id])) if upstream_task.get_needs_expansion() else [-1]:
            producer = get_ti(task_id, index)
            producer.state, producer.try_number = TaskInstanceState.QUEUED, 1
            session.commit()
            run_in_worker(producer, session, dag_file, run_on_worker)
    ti = get_ti(operator.task_id, kwargs.get("map_index", -1))
    ti.state = TaskInstanceState.QUEUED
    ti.try_number = kwargs.get("try_number", 1)
    session.commit()
    return operator, dag_run, ti


def create_dag_run(build, dag_maker, inputs):
    """Create the real run of the scenario's Dag, as the REST API trigger route or the scheduler makes it."""
    if inputs.triggering_asset_events:
        return create_asset_triggered_run(dag_maker, inputs.triggering_asset_events)
    logical_date = inputs.logical_date
    run_kwargs: dict[str, Any] = {"partition_key": inputs.partition_key}
    if run_type := inputs.run_type:
        run_kwargs["run_type"] = run_type
    if build in TRIGGERED:
        body = TriggerDAGRunPostBody(logical_date=logical_date, run_after=NOW)
        triggered = body.validate_context(dag_maker.serialized_dag)
        run_kwargs.update(
            run_id=triggered["run_id"],
            data_interval=triggered["data_interval"],
            run_after=triggered["run_after"],
            run_type=DagRunType.MANUAL,
        )
    if run_type in ("scheduled", "backfill"):
        # The run the timetable gives the scheduler for this logical date.
        info = next(
            info
            for info in dag_maker.serialized_dag.iter_dagrun_infos_between(
                logical_date - timedelta(days=1), logical_date + timedelta(days=1)
            )
            if info.logical_date == logical_date
        )
        run_kwargs.update(data_interval=info.data_interval, run_after=info.run_after)
    return dag_maker.create_dagrun(logical_date=logical_date, conf=inputs.conf, **run_kwargs)


def create_asset_triggered_run(dag_maker, triggering_asset_events):
    """Record the asset events, and let the scheduler create and start the run of the Dag that consumes them."""
    session = dag_maker.session
    scheduler = SchedulerJobRunner(job=Job(), executors=[MockExecutor()])
    # The scheduler starts a run only after its run_after, the time of the events, by the database clock,
    # which time_machine does not move.
    with time_machine.travel(NOW, tick=False):
        for asset, extras in triggering_asset_events.items():
            for extra in extras:
                AssetManager.register_asset_change(asset=asset, extra=extra, session=session)
        scheduler._create_dag_runs_asset_triggered(dag_models=[dag_maker.dag_model], session=session)
        scheduler._start_queued_dagruns(session)
    session.commit()
    return session.scalars(select(DagRunModel).where(DagRunModel.dag_id == dag_maker.dag.dag_id)).one()


def run_on_server(operator, dag_run, ti, session, dag_file: Path, run_on_worker) -> dict[str, Any]:
    # A retry gives the task instance a new id, and the rows of this try keep the old one.
    ti_id = ti.id
    error = run_in_worker(ti, session, dag_file, run_on_worker)
    rows = session.scalars(select(XComModelV2).where(XComModelV2.task_instance_id == ti.id)).all()
    after = {(t.task_id, t.map_index): t for t in dag_run.get_task_instances(session=session)}
    ran = after[ti.task_id, ti.map_index]
    rendered = session.scalar(
        select(RenderedTaskInstanceFields).where(RenderedTaskInstanceFields.task_instance_id == ti_id)
    )
    trigger = session.get(Trigger, ran.trigger_id) if ran.trigger_id else None
    return {
        "state": ran.state,
        "xcoms": {row.key: deserialize(row.value) for row in rows},
        "exception": get_stable_exception(*error, dag_run.run_id),
        "skipped": sorted(
            task_id
            for task_id in operator.get_flat_relative_ids(upstream=False)
            if (task_id, -1) in after and after[task_id, -1].state == TaskInstanceState.SKIPPED
        ),
        "rendered_fields": rendered.rendered_fields if rendered else {},
        # The stored value: the model falls back to the map index for display when it is not set.
        "rendered_map_index": ran._rendered_map_index,
        "variables": {row.key: row.val for row in session.scalars(select(Variable))},
        "trigger": (trigger.classpath, trigger.kwargs) if trigger else (None, None),
        "trigger_timeout": ran.trigger_timeout - NOW if ran.trigger_timeout else None,
        "next": (ran.next_method, deserialize(ran.next_kwargs) if ran.next_kwargs else ran.next_kwargs),
        "reschedule_date": session.scalar(
            select(TaskReschedule.reschedule_date).where(TaskReschedule.ti_id == ti_id)
        ),
        "outlet_events": sorted(
            (
                event.asset.name,
                event.asset.uri,
                json.dumps(event.extra, sort_keys=True),
                tuple(sorted(alias.name for alias in event.source_aliases)),
                event.partition_key,
            )
            for event in session.scalars(
                select(AssetEvent).where(
                    AssetEvent.source_task_id == ran.task_id, AssetEvent.source_run_id == ran.run_id
                )
            )
        ),
        "triggered_dag_runs": [
            (run.dag_id, run.run_id, run.conf, run.logical_date)
            for run in session.scalars(
                select(DagRunModel)
                .where(DagRunModel.run_type == DagRunType.OPERATOR_TRIGGERED)
                .order_by(DagRunModel.id)
            )
        ],
    }


@pytest.fixture(autouse=True)
def _clean_db(session):
    def clean():
        clear_db_variables()
        clear_db_connections(add_default_connections_back=False)
        session.execute(delete(TaskStateStoreModel))
        session.execute(delete(AssetEvent))
        session.commit()

    clean()
    yield
    clean()


KNOWN_DIFFERENCES: dict[tuple[Callable, str], str] = {}


class KnownDifference(AssertionError):
    """The results differ in exactly the fields that ``KNOWN_DIFFERENCES`` lists for the scenario."""


def get_known_fields(build) -> dict[str, str]:
    return {field: reason for (scenario, field), reason in KNOWN_DIFFERENCES.items() if scenario is build}


def mark_known_differences(build):
    """
    Expect a scenario with known differences to fail with ``KnownDifference`` only.

    The mark is strict: once a listed difference is gone the test fails until its entry is removed,
    and any other difference fails it as well.
    """
    if not (known := get_known_fields(build)):
        return pytest.param(build, id=build.__name__)
    reason = "; ".join(f"{field}: {reason}" for field, reason in known.items())
    marks = pytest.mark.xfail(reason=reason, raises=KnownDifference, strict=True)
    return pytest.param(build, id=build.__name__, marks=marks)


@pytest.mark.parametrize("build", [mark_known_differences(build) for build in SCENARIOS])
def test_in_memory_matches_server(build, dag_maker, session, tmp_path, run_on_worker):
    dag_file = write_dag_file(tmp_path, build_dag, build)
    with conf_vars(SCENARIO_CONF.get(build, {})):
        operator, dag_run, ti = create_server_run(build, dag_maker, session, dag_file, run_on_worker)
        in_memory = run_in_memory(build, get_scenario_run_values(build, dag_run))
        server = run_on_server(operator, dag_run, ti, session, dag_file, run_on_worker)

    differing = {field for field in server if in_memory.get(field) != server[field]}
    if differing and differing == get_known_fields(build).keys():
        raise KnownDifference({field: (in_memory[field], server[field]) for field in differing})
    assert in_memory == server


@pytest.mark.parametrize("build", [pytest.param(build, id=build.__name__) for build in SCENARIOS])
def test_child_process_matches_in_process(build, dag_maker, tmp_path, run_in_task_process):
    dag_file = write_dag_file(tmp_path, build_dag, build)
    with conf_vars(SCENARIO_CONF.get(build, {})):
        with dag_maker(
            "contract", params={"limit": 10}, serialized=True, **DAG_KWARGS.get(build, {"schedule": None})
        ):
            _, kwargs = build()
        dag_run = create_dag_run(build, dag_maker, kwargs.get("dag_run", DEFAULT_DAG_RUN))
        run_values = get_scenario_run_values(build, dag_run)
        in_process, _ = run_scenario(build, run_values, _run_in_this_process)
        in_child, child_error, _ = run_in_child_process(build, run_values, dag_file, run_in_task_process)

    # No request carries the exception, so the task log of the child gives its class name and text.
    assert child_error == (type(in_process.exception).__name__, str(in_process.exception))
    assert attrs.evolve(in_child, exception=None) == attrs.evolve(in_process, exception=None)


# When conf does not override params, the task runner does not validate conf, but airflow-core still
# refuses to create the run.
@pytest.mark.parametrize("conf_overrides_params", ["True", "False"])
def test_conf_the_params_refuse_is_refused_in_memory(conf_overrides_params, dag_maker):
    params = {"limit": Param(10, type="integer")}
    conf = {"limit": "many"}
    with dag_maker("contract", params=params, serialized=True, schedule=None):
        no_conf()
    with pytest.raises(ParamValidationError) as server:
        dag_maker.create_dagrun(logical_date=LOGICAL_DATE, conf=conf)
    with DAG("contract", params=params, schedule=None):
        op, _ = no_conf()

    with (
        conf_vars({("core", "dag_run_conf_overrides_params"): conf_overrides_params}),
        pytest.raises(ParamValidationError) as in_memory,
    ):
        run_task(op, dag_run=DagRunInputs(conf=conf, logical_date=LOGICAL_DATE))

    assert (type(in_memory.value), str(in_memory.value)) == (type(server.value), str(server.value))


def pull_from_other_run(ti):
    return ti.xcom_pull(task_ids="push", run_id="earlier")


def pull_every_prior_date(ti):
    # The server leaves the order of the values of different runs to the database.
    return sorted(ti.xcom_pull(task_ids="push", include_prior_dates=True))


def pull_prior_date_not_in_this_run(ti):
    return ti.xcom_pull(task_ids="push", map_indexes=-1, include_prior_dates=True)


def build_reader(pull, this_run):
    @task
    def push(run_id):
        return "earlier" if run_id == "earlier" else this_run

    @task
    def read(ti):
        return pull(ti)

    push() >> (op := read())
    return op


def build_reader_dag(pull, this_run) -> DAG:
    with DAG("contract", schedule=None) as dag:
        build_reader(pull, this_run)
    return dag


XCOM_ROUTE = "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"


# The server answers each read from the earlier run, which run_task does not have.
@pytest.mark.parametrize(
    ("pull", "this_run", "server", "route"),
    [
        pytest.param(pull_from_other_run, "this", "earlier", f"{XCOM_ROUTE}/slice", id="other-run"),
        pytest.param(
            pull_every_prior_date, "this", ["earlier", "this"], f"{XCOM_ROUTE}/slice", id="every-prior-date"
        ),
        pytest.param(
            pull_prior_date_not_in_this_run, None, "earlier", XCOM_ROUTE, id="prior-date-not-in-this-run"
        ),
    ],
)
def test_read_of_another_run_is_refused_in_memory(
    pull, this_run, server, route, dag_maker, session, tmp_path, run_on_worker
):
    dag_file = write_dag_file(tmp_path, build_reader_dag, pull, this_run)
    with dag_maker("contract", serialized=True, schedule=None):
        op = build_reader(pull, this_run)
    earlier = dag_maker.create_dagrun(run_id="earlier", logical_date=LOGICAL_DATE - timedelta(days=1))
    dag_run = dag_maker.create_dagrun(logical_date=LOGICAL_DATE)
    producers = [run.get_task_instance("push", session=session) for run in (earlier, dag_run)]
    ti = dag_run.get_task_instance("read", session=session)
    for queued in (*producers, ti):
        queued.state, queued.try_number = TaskInstanceState.QUEUED, 1
    session.commit()
    for producer in producers:
        run_in_worker(producer, session, dag_file, run_on_worker)
    with DAG("contract", schedule=None):
        in_memory_op = build_reader(pull, this_run)

    server_run = run_on_server(op.operator, dag_run, ti, session, dag_file, run_on_worker)
    assert server_run["xcoms"] == {XCOM_RETURN_KEY: server}
    with pytest.raises(NotImplementedError) as refused:
        run_task(in_memory_op, upstream={"push": this_run}, dag_run=DagRunInputs(logical_date=LOGICAL_DATE))
    assert str(refused.value) == (
        f"run_task does not support a task that reads an XCom of another Dag run (Execution API request: {route})"
    )


def test_every_answered_route_has_a_scenario(tmp_path, run_in_task_process):
    answered: set[str] = set()

    # A scenario with a schedule needs the dates of a real run, and reaches no route the others miss.
    for build in SCENARIOS:
        if build not in DAG_KWARGS:
            folder = tmp_path / build.__name__
            folder.mkdir()
            _, in_process = run_scenario(build, None, _run_in_this_process)
            *_, in_child = run_in_child_process(
                build, None, write_dag_file(folder, build_dag, build), run_in_task_process
            )
            answered |= in_process.answered_routes | in_child.answered_routes

    assert answered == ROUTES.keys()


def get_body_shape(annotation: Any) -> Any:
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation.__name__
    if get_origin(annotation) is Annotated:
        return get_body_shape(get_args(annotation)[0])
    if get_origin(annotation) in (Union, UnionType):
        return frozenset(map(get_body_shape, get_args(annotation)))
    return annotation


def get_task_routes() -> dict[str, tuple[set[str], Any]]:
    contexts = [
        context
        for context in iter_route_contexts(list(execution_api_router.routes))
        if isinstance(context.original_route, APIRoute)
    ]
    paths = get_openapi(title="", version="", routes=contexts)["paths"]
    routes = {}
    for context in contexts:
        token_types = getattr(context.original_route, "allowed_token_types", {"execution"})
        for method in context.methods or ():
            operation = paths[context.path_format][method.lower()]
            requirements = operation.get("security", [])
            self_scopes = {
                scope
                for requirement in requirements
                for scopes in requirement.values()
                for scope in scopes
                if scope.endswith(":self")
            }
            if requirements and "execution" in token_types and self_scopes <= {"ti:self"}:
                query = {param["name"] for param in operation.get("parameters", []) if param["in"] == "query"}
                body = None if context.body_field is None else context.body_field.field_info.annotation
                routes[f"{method} {context.path}"] = (query, get_body_shape(body))
    return routes


def test_every_declared_route_matches_the_real_server():
    task_routes = get_task_routes()

    assert ROUTES.keys().isdisjoint(REFUSED_ROUTES)
    assert (ROUTES.keys() | REFUSED_ROUTES.keys()) - task_routes.keys() == set()
    assert all(spec.refused_query.keys().isdisjoint(spec.query) for spec in ROUTES.values())
    assert {
        route: ({*spec.query, *spec.refused_query} - task_routes[route][0], get_body_shape(spec.body))
        for route, spec in ROUTES.items()
    } == {route: (set(), task_routes[route][1]) for route in ROUTES}


def test_every_undeclared_route_is_refused():
    api = build_api()
    swallowed = {}
    for route in get_task_routes().keys() - ROUTES.keys() - REFUSED_ROUTES.keys():
        method, template = route.split(" ", 1)
        request = httpx2.Request(method, f"http://in-memory.invalid.{re.sub(r'{[^}]+}', 'x', template)}")
        if (matched := api._match_route(request)[0]) in ROUTES:
            swallowed[route] = matched

    assert swallowed == {}, (
        "The in-memory Execution API of run_task answers each of these real routes as the declared route "
        "it maps to. Declare each in REFUSED_ROUTES of airflow.sdk.testing._execution_api, or in ROUTES "
        "ahead of the route that swallows it."
    )


def build_api() -> InMemoryExecutionAPI:
    dag_run = DagRun(
        dag_id="contract_refused",
        run_id="manual__refused",
        logical_date=LOGICAL_DATE,
        data_interval_start=LOGICAL_DATE,
        data_interval_end=LOGICAL_DATE,
        run_after=LOGICAL_DATE,
        start_date=LOGICAL_DATE,
        end_date=None,
        run_type=DagRunType.MANUAL,
        state=DagRunState.RUNNING,
        conf=None,
        consumed_asset_events=[],
        partition_key=None,
    )
    return InMemoryExecutionAPI(dag_run, max_tries=0, should_retry=False, task_instances={})
