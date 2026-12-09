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
"""Each scenario runs one task twice, on the real Execution API and through ``run_task``, and compares."""

from __future__ import annotations

import re
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest import mock

import httpx2
import pytest
import time_machine
from fastapi.routing import APIRoute, iter_route_contexts
from sqlalchemy import delete, select

from airflow.api_fastapi.execution_api.routes import execution_api_router
from airflow.models.asset import AssetEvent
from airflow.models.connection import Connection
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    BaseOperator,
    Connection as SDKConnection,
    Variable as SDKVariable,
    get_current_context,
    task,
)
from airflow.sdk.api.datamodels._generated import DagRun, DagRunState, DagRunType, TaskInstance as TIModel
from airflow.sdk.definitions.timetables.trigger import CronTriggerTimetable, DeltaTriggerTimetable
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.execution_time.supervisor import run_task_in_process
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize, serialize
from airflow.sdk.testing import run_task
from airflow.sdk.testing._execution_api import ROUTES, InMemoryExecutionAPI
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.db import clear_db_connections, clear_db_variables

pytestmark = pytest.mark.db_test

LOGICAL_DATE = datetime(2026, 3, 5, tzinfo=UTC)
NOW = datetime(2026, 3, 5, 8, 30, tzinfo=UTC)


class Wait(BaseOperator):
    def execute(self, context):
        self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

    def finish(self, context, event=None):
        return event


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
        "conf": {"limit": 99},
        "variables": {"table": "orders"},
        "connections": {"warehouse": "wh"},
    }


def upstream_argument():
    @task
    def extract():
        return [1]

    @task
    def total(values):
        return sum(values)

    return total(extract()), {"upstream": {"extract": [10, 20, 30]}}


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

    extract.expand(x=[0, 0, 0]) >> (op := total())
    return op, {"mapped_upstream": {"extract": [1, 2, 3]}}


def read_mapped_upstream_without_map_index():
    @task
    def extract(x):
        return x

    @task
    def total(ti):
        return XCom.get_one(key=XCOM_RETURN_KEY, dag_id=ti.dag_id, run_id=ti.run_id, task_id="extract")

    extract.expand(x=[0, 0, 0]) >> (op := total())
    return op, {"mapped_upstream": {"extract": [1, 2, 3]}}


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

    return read(extract.expand(x=[0, 0, 0])), {"mapped_upstream": {"extract": [1, 2, 3]}}


def sequence_item_out_of_range():
    @task
    def extract(x):
        return x

    @task
    def read(values):
        return values[5]

    return read(extract.expand(x=[0, 0, 0])), {"mapped_upstream": {"extract": [1, 2, 3]}}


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


DAG_KWARGS: dict[Callable, dict[str, Any]] = {
    cron_trigger_with_interval: {
        "schedule": CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))
    },
    delta_trigger: {"schedule": DeltaTriggerTimetable(timedelta(hours=1))},
    once: {"schedule": "@once"},
    continuous: {"schedule": "@continuous", "max_active_runs": 1},
    asset_schedule: {"schedule": [Asset("s3://bucket/in")]},
}


SCENARIOS = [
    run_details,
    upstream_argument,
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
]


def run_in_memory(build) -> dict[str, Any]:
    with DAG("contract", params={"limit": 10}, **DAG_KWARGS.get(build, {"schedule": None})):
        op, kwargs = build()
    connections = [
        SDKConnection(conn_id=conn_id, conn_type="postgres", host=host)
        for conn_id, host in kwargs.pop("connections", {}).items()
    ]
    with time_machine.travel(NOW, tick=False):
        result = run_task(op, logical_date=LOGICAL_DATE, connections=connections, **kwargs)
    return {
        "state": result.state.value,
        "xcoms": result.xcoms,
        "exception": type(result.exception),
        "skipped": sorted(t if isinstance(t, str) else t[0] for t in result.skipped_downstream),
        "rendered_fields": result.rendered_fields,
        "rendered_map_index": result.rendered_map_index,
        "variables": result.variables,
        "trigger": (result.trigger_classpath, result.trigger_kwargs),
        "next": (result.next_method, result.next_kwargs),
        "reschedule_date": result.reschedule_date,
        "outlet_events": [event["extra"] for event in result.outlet_events],
    }


def run_against_server(build, dag_maker, session, task_sdk_client) -> dict[str, Any]:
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
    dag_run = dag_maker.create_dagrun(logical_date=LOGICAL_DATE, conf=kwargs.get("conf"))
    tis = {(ti.task_id, ti.map_index): ti for ti in dag_run.get_task_instances(session=session)}
    for task_id, value in kwargs.get("upstream", {}).items():
        session.add(
            XComModelV2(key=XCOM_RETURN_KEY, value=serialize(value), task_instance_id=tis[task_id, -1].id)
        )
    for task_id, values in kwargs.get("mapped_upstream", {}).items():
        for index, value in enumerate(values):
            session.add(
                XComModelV2(
                    key=XCOM_RETURN_KEY, value=serialize(value), task_instance_id=tis[task_id, index].id
                )
            )
    for key, value in kwargs.get("variables", {}).items():
        session.add(Variable(key=key, val=value))
    for conn_id, host in kwargs.get("connections", {}).items():
        session.add(Connection(conn_id=conn_id, conn_type="postgres", host=host))
    ti = tis[operator.task_id, kwargs.get("map_index", -1)]
    ti.state = TaskInstanceState.QUEUED
    ti.try_number = 1
    session.commit()
    # A retry gives the task instance a new id, and the rows of this try keep the old one.
    ti_id = ti.id

    with time_machine.travel(NOW, tick=False):
        outcome = run_task_in_process(
            ti=TIModel(
                id=ti.id,
                task_id=ti.task_id,
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                try_number=ti.try_number,
                map_index=ti.map_index,
                dag_version_id=ti.dag_version_id,
            ),
            task=operator,
            client=task_sdk_client,
        )
    session.expire_all()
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
        "exception": type(outcome.error),
        "skipped": sorted(
            t for t in operator.downstream_task_ids if after[t, -1].state == TaskInstanceState.SKIPPED
        ),
        "rendered_fields": rendered.rendered_fields if rendered else {},
        # The stored value: the model falls back to the map index for display when it is not set.
        "rendered_map_index": ran._rendered_map_index,
        "variables": {row.key: row.val for row in session.scalars(select(Variable))},
        "trigger": (trigger.classpath, trigger.kwargs) if trigger else (None, None),
        "next": (ran.next_method, ran.next_kwargs),
        "reschedule_date": session.scalar(
            select(TaskReschedule.reschedule_date).where(TaskReschedule.ti_id == ti_id)
        ),
        "outlet_events": [
            event.extra
            for event in session.scalars(
                select(AssetEvent).where(
                    AssetEvent.source_task_id == ran.task_id, AssetEvent.source_run_id == ran.run_id
                )
            )
        ],
    }


@pytest.fixture(autouse=True)
def _clean_db(session):
    def clean():
        clear_db_variables()
        clear_db_connections(add_default_connections_back=False)
        session.execute(delete(TaskStateStoreModel))
        session.commit()

    clean()
    yield
    clean()


@pytest.mark.parametrize("build", SCENARIOS, ids=lambda build: build.__name__)
def test_in_memory_matches_server(build, dag_maker, session, task_sdk_client):
    in_memory = run_in_memory(build)

    server = run_against_server(build, dag_maker, session, task_sdk_client)

    assert in_memory == server


class RecordedAPI(InMemoryExecutionAPI):
    created: list[InMemoryExecutionAPI] = []

    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self.created.append(self)


@mock.patch("airflow.sdk.testing.InMemoryExecutionAPI", new=RecordedAPI)
def test_every_answered_route_has_a_scenario():
    RecordedAPI.created.clear()

    for build in SCENARIOS:
        run_in_memory(build)

    answered = set().union(*(api.answered_routes for api in RecordedAPI.created))
    assert answered == {route for route, handler in ROUTES.items() if handler is not None}


def get_real_routes() -> set[str]:
    return {
        f"{method} {context.path}"
        for context in iter_route_contexts(list(execution_api_router.routes))
        if isinstance(context.original_route, APIRoute)
        for method in context.methods or ()
    }


def test_every_real_route_is_marked_in_memory():
    assert set(ROUTES) == get_real_routes()


@pytest.mark.parametrize("route", [route for route, handler in ROUTES.items() if handler is None])
def test_refused_route_names_itself(route):
    method, template = route.split(" ", 1)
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
    api = InMemoryExecutionAPI(dag_run, max_tries=0, should_retry=False)
    path = re.sub(r"\{[^}]+\}", "x", template)

    response = api(httpx2.Request(method, f"http://in-memory.invalid.{path}"))

    assert response.status_code == 501
    assert response.json()["detail"]["route"] == route
