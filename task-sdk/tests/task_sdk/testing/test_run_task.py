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
from __future__ import annotations

import contextlib
import copy
import dataclasses
import functools
import json
import os
import re
import signal
import threading
import time
from datetime import UTC, datetime, timedelta, timezone
from typing import ClassVar
from unittest import mock

import attrs
import pydantic
import pytest
import time_machine

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskSensor
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    BaseNotifier,
    BaseOperator,
    Connection,
    Param,
    TaskInstanceState,
    Variable,
    asset,
    get_current_context,
    task,
    task_group,
)
from airflow.sdk._shared.listeners import hookimpl
from airflow.sdk._shared.observability.metrics import stats
from airflow.sdk._shared.observability.metrics.base_stats_logger import NoStatsLogger
from airflow.sdk._shared.secrets_masker import _secrets_masker, redact
from airflow.sdk.api._in_memory import REFUSED_ROUTES
from airflow.sdk.api.client import VariableOperations
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.definitions.timetables.assets import AssetAndTimeSchedule, PartitionedAtRuntime
from airflow.sdk.definitions.timetables.interval import CronDataIntervalTimetable
from airflow.sdk.definitions.timetables.trigger import CronPartitionTimetable, CronTriggerTimetable
from airflow.sdk.exceptions import (
    AirflowRuntimeError,
    AirflowSkipException,
    ErrorType,
    ParamValidationError,
)
from airflow.sdk.execution_time import task_runner
from airflow.sdk.execution_time.cache import SecretCache
from airflow.sdk.execution_time.comms import ErrorResponse, OKResponse, TriggerDagRun
from airflow.sdk.log import mask_secret
from airflow.sdk.serde import (
    _get_patterns,
    _get_regexp_patterns,
    _match_glob,
    _match_regexp,
    deserialize,
    serialize,
)
from airflow.sdk.testing import (
    AssetEventRecord,
    DagRunInputs,
    DeferralRecord,
    TriggeredDagRunRecord,
    run_task,
)
from airflow.sdk.testing._execution_api import REFUSED_ACTIONS

from tests_common.test_utils.config import conf_vars

LOGICAL_DATE = datetime(2026, 3, 5, tzinfo=UTC)
NOW = datetime(2026, 3, 5, 8, 30, tzinfo=UTC)


class WaitThenFinish(BaseOperator):
    def execute(self, context):
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)),
            method_name="finish",
            kwargs={"tag": "x"},
            timeout=timedelta(hours=1),
        )

    def finish(self, context, event=None, tag=None):
        return tag


def run_details():
    @task
    def read(ti, dag_run, ds):
        return [ds, dag_run.conf, ti.try_number, ti.map_index]

    return read(), {"dag_run": DagRunInputs(logical_date=LOGICAL_DATE, conf={"limit": 99}), "try_number": 2}


def mapped_over_upstream():
    @task
    def extract():
        return [1]

    @task
    def double(x):
        return x * 2

    return double.expand(x=extract()), {"upstream": {"extract": [10, 20]}, "map_index": 1}


def connection_fields():
    @task
    def read():
        conn = Connection.get("warehouse")
        return [conn.host, conn.login, conn.port, conn.extra_dejson]

    warehouse = Connection(
        conn_id="warehouse", conn_type="postgres", host="wh", login="me", port=5432, extra='{"ssl": true}'
    )
    return read(), {"connections": [warehouse]}


def async_task():
    @task
    async def fetch():
        return "async-ok"

    return fetch(), {}


def async_sdk_calls():
    @task
    def extract():
        return 1

    @task
    async def read(ti, task_state_store):
        await task_state_store.aset("step", 2)
        return [
            await Variable.aget("region", default="unset"),
            (await Connection.async_get("warehouse")).host,
            await ti.axcom_pull(task_ids="extract"),
            await task_state_store.aget("step"),
        ]

    extract() >> (op := read())
    return op, {
        "upstream": {"extract": 10},
        "variables": {"region": "eu"},
        "connections": [Connection(conn_id="warehouse", conn_type="postgres", host="wh")],
    }


def triggering_asset_events():
    @task
    def read(triggering_asset_events, dag_run):
        events = triggering_asset_events[Asset("s3://in")]
        return [
            dag_run.run_type,
            dag_run.logical_date,
            dag_run.run_id.split("__")[0],
            [event.extra for event in events],
        ]

    return read(), {
        "dag_run": DagRunInputs(triggering_asset_events={Asset("s3://in"): [{"rows": 1}, {"rows": 2}]})
    }


def refused_request_caught():
    @task
    def write(ti):
        try:
            ti.xcom_push(key="_airflow_loop_probe", value=17)
        except AirflowRuntimeError as e:
            return [e.error.error.value, e.error.detail["status_code"]]

    return write(), {}


def async_refused_request_caught():
    @task
    async def write(ti):
        try:
            await ti.axcom_push(key="_airflow_loop_probe", value=17)
        except AirflowRuntimeError as e:
            return [e.error.error.value, e.error.detail["status_code"]]

    return write(), {}


@pytest.mark.parametrize(
    ("build", "expected"),
    [
        pytest.param(run_details, ["2026-03-05", {"limit": 99}, 2, -1], id="run-details"),
        pytest.param(mapped_over_upstream, 40, id="mapped-over-upstream"),
        pytest.param(connection_fields, ["wh", "me", 5432, {"ssl": True}], id="connection-fields"),
        pytest.param(async_task, "async-ok", id="async-task"),
        pytest.param(async_sdk_calls, ["eu", "wh", 10, 2], id="async-sdk-calls"),
        pytest.param(
            triggering_asset_events,
            ["asset_triggered", None, "asset_triggered", [{"rows": 1}, {"rows": 2}]],
            id="triggering-asset-events",
        ),
        pytest.param(refused_request_caught, ["API_SERVER_ERROR", 400], id="refused-request-caught"),
        pytest.param(
            async_refused_request_caught, ["API_SERVER_ERROR", 400], id="async-refused-request-caught"
        ),
    ],
)
def test_return_value(build, expected):
    with DAG("return_value", schedule=None):
        op, kwargs = build()

    result = run_task(op, **kwargs)

    assert result.state == TaskInstanceState.SUCCESS
    assert result.return_value == expected


def test_sensor_reschedules():
    with DAG("sensor", schedule=None):
        op = PythonSensor(task_id="not_yet", python_callable=lambda: False, mode="reschedule")

    result = run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE))

    assert result.state == TaskInstanceState.UP_FOR_RESCHEDULE
    assert result.reschedule_date > LOGICAL_DATE
    assert result.deferral is None


@time_machine.travel(NOW, tick=False)
def test_deferral():
    with DAG("deferral", schedule=None):
        op = WaitThenFinish(task_id="wait")

    result = run_task(op)

    assert result.state == TaskInstanceState.DEFERRED
    assert result.deferral == DeferralRecord(
        classpath="airflow.providers.standard.triggers.temporal.DateTimeTrigger",
        trigger_kwargs={"moment": NOW + timedelta(minutes=5), "end_from_trigger": False},
        trigger_timeout=timedelta(hours=1),
        next_method="finish",
        next_kwargs={"tag": "x"},
    )


def test_outlet_events():
    with DAG("outlet_events", schedule=None):

        @task(outlets=[Asset("s3://out")])
        def publish(*, outlet_events):
            outlet_events[Asset("s3://out")].extra = {"rows": 3}

        op = publish()

    assert run_task(op).outlet_events == [
        AssetEventRecord(name="s3://out", uri="s3://out/", extra={"rows": 3})
    ]


def branch_to_report():
    @task.branch
    def choose():
        return "report"

    @task
    def report():
        pass

    @task
    def load():
        pass

    (op := choose()) >> [report(), load()]
    return op


def short_circuit_without_rows():
    @task.short_circuit
    def has_rows():
        return False

    @task
    def load():
        pass

    (op := has_rows()) >> load()
    return op


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(branch_to_report, id="branch"),
        pytest.param(short_circuit_without_rows, id="short-circuit"),
    ],
)
def test_skipped_downstream_holds_task_ids(build):
    with DAG("skipped_downstream", schedule=None):
        op = build()

    assert run_task(op).skipped_downstream == ["load"]


@pytest.mark.parametrize(
    ("kwargs", "state", "expected"),
    [
        pytest.param(
            {"conf": {"day": "{{ ds }}"}},
            TaskInstanceState.SUCCESS,
            TriggeredDagRunRecord(
                dag_id="load_eu",
                run_id="manual__2026-03-05T08:30:00+00:00",
                logical_date=NOW,
                conf={"day": "2026-03-05"},
            ),
            id="defaults",
        ),
        pytest.param(
            {
                "trigger_run_id": "load_{{ ds }}",
                "logical_date": "{{ logical_date }}",
                "run_after": NOW,
                "reset_dag_run": True,
                "note": "from a test",
            },
            TaskInstanceState.SUCCESS,
            TriggeredDagRunRecord(
                dag_id="load_eu",
                run_id="load_2026-03-05",
                logical_date=LOGICAL_DATE,
                run_after=NOW,
                reset_dag_run=True,
                note="from a test",
            ),
            id="every-field",
        ),
        pytest.param(
            {"trigger_run_id": "load", "wait_for_completion": True, "deferrable": True},
            TaskInstanceState.DEFERRED,
            TriggeredDagRunRecord(dag_id="load_eu", run_id="load", logical_date=NOW),
            id="deferred",
        ),
    ],
)
@time_machine.travel(NOW, tick=False)
def test_triggered_dag_run_is_recorded(kwargs, state, expected):
    with DAG("caller", schedule=None, params={"region": "eu"}):
        op = TriggerDagRunOperator(task_id="trigger", trigger_dag_id="load_{{ params.region }}", **kwargs)

    result = run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE))

    assert (result.state, result.triggered_dag_runs) == (state, [expected])
    assert result.xcoms["trigger_run_id"] == expected.run_id


@pytest.mark.parametrize(
    ("skip_when_already_exists", "state"),
    [
        pytest.param(True, TaskInstanceState.SKIPPED, id="skip"),
        pytest.param(False, TaskInstanceState.FAILED, id="fail"),
    ],
)
def test_trigger_of_the_run_the_task_is_in_finds_it_exists(skip_when_already_exists, state):
    with DAG("caller", schedule=None):
        op = TriggerDagRunOperator(
            task_id="trigger",
            trigger_dag_id="{{ dag.dag_id }}",
            trigger_run_id="{{ run_id }}",
            skip_when_already_exists=skip_when_already_exists,
        )

    result = run_task(op)

    assert (result.state, result.triggered_dag_runs) == (state, [])


@pytest.mark.parametrize(
    ("build", "message"),
    [
        pytest.param(
            lambda: TriggerDagRunOperator(
                task_id="trigger", trigger_dag_id="other", wait_for_completion=True, poke_interval=0
            ),
            "run_task does not support a task that asks for data of another Dag run "
            "(Execution API request: GET /dag-runs/{dag_id}/{run_id}/state)",
            id="trigger-dag-run-and-wait",
        ),
        pytest.param(
            lambda: TriggerDagRunOperator(
                task_id="trigger",
                trigger_dag_id="{{ dag.dag_id }}",
                trigger_run_id="{{ run_id }}",
                reset_dag_run=True,
            ),
            "run_task does not support a task that clears a Dag run "
            "(Execution API request: POST /dag-runs/{dag_id}/{run_id}/clear)",
            id="trigger-dag-run-and-reset",
        ),
        pytest.param(
            lambda: ExternalTaskSensor(task_id="wait", external_dag_id="other", poke_interval=1, timeout=2),
            "run_task does not support a task that counts runs of a Dag "
            "(Execution API request: GET /dag-runs/count)",
            id="external-task-sensor",
        ),
    ],
)
def test_unsupported_request_says_what_the_task_did(build, message):
    with DAG("unsupported", schedule=None):
        op = build()

    with pytest.raises(NotImplementedError) as refused:
        run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE))

    assert str(refused.value) == message


@mock.patch.object(
    VariableOperations,
    "get",
    autospec=True,
    side_effect=lambda operations, key: operations.client.get(f"variable-history/{key}"),
)
def test_request_to_a_route_run_task_does_not_declare_is_refused(get):
    with DAG("undeclared", schedule=None):

        @task
        def read():
            return Variable.get("a")

        op = read()

    with pytest.raises(NotImplementedError) as refused:
        run_task(op, variables={"a": "1"})

    assert str(refused.value) == (
        "run_task does not support the Execution API request GET /variable-history/a (reason: route)"
    )


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        pytest.param({}, ["None", "None"], id="no-earlier-run"),
        pytest.param(
            {"previous_success": {"start_date": LOGICAL_DATE, "data_interval_end": LOGICAL_DATE}},
            ["2026-03-05 00:00:00+00:00", "2026-03-05 00:00:00+00:00"],
            id="given",
        ),
    ],
)
def test_previous_success(kwargs, expected):
    with DAG("previous", schedule=None):

        @task
        def read(prev_start_date_success, prev_data_interval_end_success):
            return [str(prev_start_date_success), str(prev_data_interval_end_success)]

        op = read()

    assert run_task(op, **kwargs).return_value == expected


def materialize():
    return None


def build_derived_xcom_arg():
    @task
    def extract():
        return [1]

    return extract().map(str)


@pytest.mark.parametrize(
    ("build", "kind"),
    [
        pytest.param(build_derived_xcom_arg, "MapXComArg", id="derived-xcom-arg"),
        pytest.param(lambda: asset(schedule=None)(materialize), "AssetDefinition", id="asset-definition"),
    ],
)
def test_object_that_is_not_a_task_is_rejected(build, kind):
    with DAG("not_a_task", schedule=None):
        not_a_task = build()

    with pytest.raises(TypeError) as rejected:
        run_task(not_a_task)

    assert str(rejected.value) == (
        f"run_task takes an operator, a mapped operator or the result of calling a @task function, got {kind}"
    )


def test_result_names_the_task_instance():
    with DAG("names", schedule=None):

        @task
        def double(x):
            return x * 2

        op = double.expand(x=[1, 2])

    result = run_task(op, map_index=1, try_number=3)

    assert (result.task_id, result.map_index, result.try_number) == ("double", 1, 3)


def test_rendered_fields():
    with DAG("rendered", schedule=None):
        op = BashOperator(task_id="echo", bash_command="echo {{ ds }}")

    assert (
        run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE)).rendered_fields["bash_command"]
        == "echo 2026-03-05"
    )


def test_rendered_map_index():
    with DAG("rendered_map_index", schedule=None):

        @task(map_index_template="{{ name }}")
        def load(name):
            get_current_context()["name"] = name

        op = load.expand(name=["a.csv", "b.csv"])

    assert run_task(op, map_index=1).rendered_map_index == "b.csv"


def test_variables_after_the_run():
    with DAG("variables", schedule=None):

        @task
        def rotate():
            Variable.set("current", "v2")
            Variable.delete("previous")
            return list(Variable.keys())

        op = rotate()

    result = run_task(op, variables={"previous": "v0", "current": "v1"})

    assert result.variables == {"current": "v2"}
    assert result.return_value == ["current"]


@mock.patch.dict(
    os.environ,
    {"AIRFLOW_VAR_REGION": "from-env", "AIRFLOW_CONN_WAREHOUSE": "postgres://env-host:5432/db"},
)
def test_variables_and_connections_come_from_the_arguments_only():
    with DAG("secrets", schedule=None):

        @task
        def read():
            return [Variable.get("region"), Connection.get("warehouse").host]

        op = read()

    given = run_task(
        op,
        variables={"region": "from-test"},
        connections=[Connection(conn_id="warehouse", conn_type="postgres", host="test-host")],
    )

    assert given.return_value == ["from-test", "test-host"]


@pytest.mark.parametrize(
    ("section", "backend_key", "kwargs_key"),
    [
        pytest.param("secrets", "backend", "backend_kwargs", id="secrets-backend"),
        pytest.param("workers", "secrets_backend", "secrets_backend_kwargs", id="workers-secrets-backend"),
    ],
)
def test_configured_secrets_backend_is_not_read(section, backend_key, kwargs_key, tmp_path):
    variables_file = tmp_path / "variables.json"
    variables_file.write_text(json.dumps({"region": "from-backend"}))
    with DAG("secrets_backend", schedule=None):

        @task
        def read():
            return Variable.get("region")

        op = read()

    with conf_vars(
        {
            (section, backend_key): "airflow.secrets.local_filesystem.LocalFilesystemBackend",
            (section, kwargs_key): json.dumps({"variables_file_path": str(variables_file)}),
        }
    ):
        given = run_task(op, variables={"region": "from-test"})
        not_given = run_task(op)

    assert given.return_value == "from-test"
    assert not_given.state == TaskInstanceState.FAILED


class RegionCheckingXCom(BaseXCom):
    checked: ClassVar[str] = ""
    seen: ClassVar[list] = []

    @classmethod
    def read_region(cls):
        try:
            cls.seen.append(Variable.get("backend_region"))
        except AirflowRuntimeError as e:
            cls.seen.append(e.error.error)

    @classmethod
    def store_value(cls, coordinate, key, value):
        if cls.checked == "store_value":
            cls.read_region()
        return super().store_value(coordinate, key, value)

    @classmethod
    def load_value(cls, stored):
        if cls.checked == "load_value":
            cls.read_region()
        return super().load_value(stored)


@pytest.mark.parametrize(
    ("checked", "seen"),
    [
        pytest.param("store_value", [ErrorType.VARIABLE_NOT_FOUND, "from-test"], id="upstream-store"),
        pytest.param("load_value", ["from-test", ErrorType.VARIABLE_NOT_FOUND], id="result-load"),
    ],
)
@mock.patch.dict(os.environ, {"AIRFLOW_VAR_BACKEND_REGION": "from-host"})
def test_xcom_backend_reads_the_variables_of_the_test_only_in_the_task(checked, seen, monkeypatch):
    monkeypatch.setattr(RegionCheckingXCom, "checked", checked)
    monkeypatch.setattr(RegionCheckingXCom, "seen", [])
    for target in (
        "airflow.sdk.testing.XCom",
        "airflow.sdk.execution_time.task_runner.XCom",
        "airflow.sdk.execution_time.xcom.XCom",
    ):
        monkeypatch.setattr(target, RegionCheckingXCom)
    with DAG("xcom_backend_variables", schedule=None):

        @task
        def extract():
            return 1

        @task
        def double(x):
            return x * 2

        op = double(extract())

    result = run_task(op, upstream={"extract": 10}, variables={"backend_region": "from-test"})

    assert result.return_value == 20
    assert RegionCheckingXCom.seen == seen


@pytest.mark.enable_redact
def test_secret_read_in_one_call_is_not_redacted_after_it(monkeypatch):
    masker = _secrets_masker()
    monkeypatch.setattr(masker, "patterns", set(masker.patterns))
    monkeypatch.setattr(masker, "replacer", masker.replacer)
    mask_secret("masked-before-the-call")
    with DAG("masked_secret", schedule=None):

        @task
        def read():
            return Variable.get("credential")

        op = read()

    result = run_task(op, variables={"credential": "masked-only-during-the-call"})

    assert result.return_value == "masked-only-during-the-call"
    assert redact("masked-only-during-the-call") == "masked-only-during-the-call"
    assert redact("masked-before-the-call") == "***"


def read_region():
    @task
    def read():
        return Variable.get("region")

    return read()


def read_region_or_default():
    @task
    def read():
        return Variable.get("region", default="unset")

    return read()


def read_warehouse():
    @task
    def read():
        return Connection.get("warehouse").host

    return read()


@pytest.mark.parametrize(
    ("build", "environment"),
    [
        pytest.param(read_region_or_default, {"AIRFLOW_VAR_REGION": "from-env"}, id="variable-with-default"),
        pytest.param(read_region, {"AIRFLOW_VAR_REGION": "from-env"}, id="variable"),
        pytest.param(
            read_warehouse, {"AIRFLOW_CONN_WAREHOUSE": "postgres://env-host:5432/db"}, id="connection"
        ),
    ],
)
def test_environment_variable_does_not_change_the_result(build, environment):
    with DAG("ignored_environment_variable", schedule=None):
        op = build()

    without = run_task(op)
    with mock.patch.dict(os.environ, environment):
        with_environment = run_task(op)

    assert attrs.evolve(with_environment, exception=None) == attrs.evolve(without, exception=None)
    assert repr(with_environment.exception) == repr(without.exception)


@pytest.mark.parametrize(
    ("build", "environment", "named"),
    [
        pytest.param(
            read_region_or_default,
            {"AIRFLOW_VAR_REGION": "from-env", "AIRFLOW_VAR_OTHER": "from-env"},
            ["AIRFLOW_VAR_REGION"],
            id="variable",
        ),
        pytest.param(
            read_warehouse,
            {
                "AIRFLOW_CONN_WAREHOUSE": "postgres://env-host:5432/db",
                "AIRFLOW_CONN_OTHER": "postgres://env-host:5432/db",
            },
            ["AIRFLOW_CONN_WAREHOUSE"],
            id="connection",
        ),
    ],
)
def test_environment_variable_the_task_asked_for_is_named_in_a_warning(build, environment, named, caplog):
    with DAG("ignored_environment_variable", schedule=None):
        op = build()

    with mock.patch.dict(os.environ, environment):
        run_task(op)

    assert {
        "event": "run_task ignores the AIRFLOW_VAR_* and AIRFLOW_CONN_* environment variables. "
        "Pass the Variable or Connection the task asked for as variables= or connections=.",
        "log_level": "warning",
        "task_id": "read",
        "environment_variables": named,
    } in caplog


class Report(pydantic.BaseModel):
    rows: int


@dataclasses.dataclass
class Metrics:
    score: float


class ReportOperator(BaseOperator):
    deserialization_allowed_class_fields = ("output_type",)

    def __init__(self, *, output_type, **kwargs):
        super().__init__(**kwargs)
        self.output_type = output_type

    def execute(self, context):
        return self.output_type(rows=3)


@pytest.fixture
def airflow_classes_only():
    """Allow only the classes of Airflow, as the unit test config also allows those of this module."""
    caches = (_get_patterns, _get_regexp_patterns, _match_glob, _match_regexp)
    with conf_vars({("core", "allowed_deserialization_classes"): "airflow.*"}):
        for cache in caches:
            cache.cache_clear()
        try:
            yield
        finally:
            for cache in caches:
                cache.cache_clear()


def build_report_producer():
    return ReportOperator(task_id="report", output_type=Report), {}


def build_report_consumer():
    @task
    def count(report):
        return report.rows

    return count(ReportOperator(task_id="report", output_type=Report).output), {
        "upstream": {"report": Report(rows=3)}
    }


@pytest.mark.parametrize(
    ("build", "expected"),
    [
        pytest.param(build_report_producer, Report(rows=3), id="result"),
        pytest.param(build_report_consumer, 3, id="pulled-in-the-task"),
    ],
)
@pytest.mark.usefixtures("airflow_classes_only")
def test_class_an_operator_declares_for_its_output_is_loaded(build, expected):
    with DAG("declared_output", schedule=None):
        op, kwargs = build()

    result = run_task(op, **kwargs)

    assert result.return_value == expected
    with pytest.raises(ImportError, match="allow list"):
        deserialize(serialize(Report(rows=3)))


@pytest.mark.usefixtures("airflow_classes_only")
def test_result_of_a_class_that_is_not_allowed_says_the_task_ran():
    with DAG("not_allowed", schedule=None):

        @task
        def metric():
            return Metrics(score=0.9)

        op = metric()

    with pytest.raises(ImportError) as raised:
        run_task(op)

    assert str(raised.value) == (
        "Task 'metric' ended in state 'success'. run_task cannot read a value the task stored, and a real "
        "run cannot load it either, unless [core] allowed_deserialization_classes names its class: "
        f"{raised.value.__cause__}"
    )
    assert type(raised.value.__cause__) is ImportError
    assert f"{__name__}.Metrics" in str(raised.value.__cause__)


@mock.patch.dict(os.environ, {"AIRFLOW_CTX_DAG_ID": "set-before-the-call"})
def test_call_leaves_no_process_state():
    with DAG("process_state", schedule=None):

        @task
        def noop():
            return None

        op = noop()
    context_variables = {key: value for key, value in os.environ.items() if key.startswith("AIRFLOW_CTX_")}
    handler = signal.getsignal(signal.SIGTERM)
    threads = threading.active_count()

    run_task(op)

    assert {
        key: value for key, value in os.environ.items() if key.startswith("AIRFLOW_CTX_")
    } == context_variables
    assert signal.getsignal(signal.SIGTERM) is handler
    assert threading.active_count() == threads


TASK_SECONDS = 0.2


def build_timed_sleeper():
    @task(execution_timeout=timedelta(seconds=30))
    def sleep():
        time.sleep(TASK_SECONDS)

    return sleep()


@contextlib.contextmanager
def caller_alarm(seconds):
    """Set an alarm of the caller, as pytest-timeout does, and record when its handler runs."""
    fired = []
    timer = signal.getitimer(signal.ITIMER_REAL)
    handler = signal.signal(signal.SIGALRM, lambda signum, frame: fired.append(signum))
    signal.setitimer(signal.ITIMER_REAL, seconds)
    try:
        yield fired
    finally:
        signal.signal(signal.SIGALRM, handler)
        signal.setitimer(signal.ITIMER_REAL, *timer)


def test_caller_alarm_keeps_its_handler_and_deadline():
    with DAG("caller_alarm", schedule=None):
        op = build_timed_sleeper()

    with caller_alarm(60) as fired:
        handler = signal.getsignal(signal.SIGALRM)
        run_task(op)
        remaining, _ = signal.getitimer(signal.ITIMER_REAL)
        handler_after = signal.getsignal(signal.SIGALRM)

    assert handler_after is handler
    assert 0 < remaining <= 60 - TASK_SECONDS
    assert fired == []


def test_caller_alarm_due_during_the_task_fires_after_it():
    with DAG("caller_alarm", schedule=None):
        op = build_timed_sleeper()

    with caller_alarm(TASK_SECONDS / 4) as fired:
        result = run_task(op)
        time.sleep(TASK_SECONDS / 20)

    assert result.state == TaskInstanceState.SUCCESS
    assert fired == [signal.SIGALRM]


def test_call_outside_the_main_thread_is_rejected():
    with DAG("thread", schedule=None):

        @task
        def noop():
            return None

        op = noop()
    raised = []

    def call():
        try:
            run_task(op)
        except RuntimeError as error:
            raised.append(error)

    thread = threading.Thread(target=call)
    thread.start()
    thread.join()

    assert [str(error) for error in raised] == ["run_task must be called from the main thread"]


def read_data_interval(data_interval_start, data_interval_end):
    return [data_interval_start.isoformat(), data_interval_end.isoformat()]


@pytest.mark.parametrize(
    ("schedule", "kwargs", "expected"),
    [
        pytest.param(None, {}, ["2026-03-05T00:00:00+00:00"] * 2, id="no-schedule"),
        pytest.param(
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            {"data_interval": (LOGICAL_DATE - timedelta(days=1), LOGICAL_DATE)},
            ["2026-03-04T00:00:00+00:00", "2026-03-05T00:00:00+00:00"],
            id="given",
        ),
    ],
)
def test_data_interval(schedule, kwargs, expected):
    with DAG("data_interval", schedule=schedule):
        op = task(read_data_interval)()

    assert run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE, **kwargs)).return_value == expected


# The default config, which the unit test config changes.
@conf_vars({("scheduler", "create_cron_data_intervals"): "False"})
@time_machine.travel(NOW, tick=False)
def test_manual_run_of_a_dag_with_a_schedule_gets_its_data_interval():
    with DAG("data_interval", schedule="@daily"):
        op = task(read_data_interval)()

    assert run_task(op).return_value == ["2026-03-05T08:30:00+00:00"] * 2


class OwnCronTriggerTimetable(CronTriggerTimetable):
    pass


@pytest.mark.parametrize(
    ("schedule", "kwargs", "match"),
    [
        pytest.param(
            CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            {},
            r"interval of a CronDataIntervalTimetable: only airflow-core computes it\. "
            r"Pass data_interval=\(start, end\) to DagRunInputs\.$",
            id="cron-data-interval",
        ),
        pytest.param(
            OwnCronTriggerTimetable("0 0 * * *", timezone="UTC"),
            {},
            r"interval of a OwnCronTriggerTimetable: only airflow-core computes it\. "
            r"Pass data_interval=\(start, end\) to DagRunInputs\.$",
            id="subclass",
        ),
        pytest.param(
            CronTriggerTimetable("0 0 * * *", timezone="UTC"),
            {"run_type": "scheduled"},
            r"manual run only, not of a 'scheduled' run\. "
            r"Pass data_interval=\(start, end\) to DagRunInputs\.$",
            id="scheduled-run",
        ),
    ],
)
def test_data_interval_run_task_cannot_work_out_is_required(schedule, kwargs, match):
    with DAG("data_interval", schedule=schedule):
        op = task(read_data_interval)()

    with pytest.raises(ValueError, match=match):
        run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE, **kwargs))


def test_run_without_logical_date_has_no_data_interval():
    with DAG("data_interval", schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC")):

        @task
        def read(dag_run):
            return [dag_run.data_interval_start, dag_run.data_interval_end]

        op = read()

    assert run_task(op, dag_run=DagRunInputs(logical_date=None)).return_value == [None, None]


def test_run_details_the_task_sees():
    with DAG("details", schedule=None):

        @task(retries=2)
        def read(ti, dag_run):
            return [ti.max_tries, dag_run.conf]

        op = read()

    assert run_task(op).return_value == [2, {}]


def test_result_holds_only_the_xcoms_of_the_task():
    with DAG("own_xcoms", schedule=None):

        @task(multiple_outputs=True)
        def stats():
            return {"rows": 0}

        @task
        def report(rows, ti):
            ti.xcom_push(key="count", value=rows)
            return rows * 2

        op = report(stats()["rows"])

    assert run_task(op, upstream={"stats": {"rows": 3}}).xcoms == {"return_value": 6, "count": 3}


def test_upstream_with_multiple_outputs_gives_each_key():
    with DAG("multiple_outputs", schedule=None):

        @task(multiple_outputs=True)
        def stats():
            return {"rows": 0}

        @task
        def consume(rows):
            return rows

        op = consume(stats()["rows"])

    assert run_task(op, upstream={"stats": {"rows": 3}}).return_value == 3


XCOM_ROUTE = "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"


@pytest.mark.parametrize(
    ("pull", "upstream", "route"),
    [
        pytest.param(
            lambda ti: ti.xcom_pull(task_ids="extract", dag_id="other"),
            {"extract": 10},
            f"{XCOM_ROUTE}/slice",
            id="other-dag",
        ),
        pytest.param(
            lambda ti: ti.xcom_pull(task_ids="extract", run_id="other"),
            {"extract": 10},
            f"{XCOM_ROUTE}/slice",
            id="other-run",
        ),
        pytest.param(
            lambda ti: ti.xcom_pull(task_ids="extract", map_indexes=-1, run_id="other"),
            {"extract": 10},
            XCOM_ROUTE,
            id="other-run-one-value",
        ),
        pytest.param(
            lambda ti: ti.xcom_pull(task_ids="extract", include_prior_dates=True),
            {"extract": 10},
            f"{XCOM_ROUTE}/slice with include_prior_dates",
            id="every-prior-date",
        ),
        pytest.param(
            lambda ti: ti.xcom_pull(task_ids="extract", map_indexes=-1, include_prior_dates=True),
            {"extract": 10},
            f"{XCOM_ROUTE} with include_prior_dates",
            id="prior-date-and-this-run",
        ),
    ],
)
def test_xcom_of_another_run_is_refused(pull, upstream, route):
    with DAG("this_dag", schedule=None):

        @task
        def extract():
            return 1

        @task
        def read(ti):
            return pull(ti)

        extract() >> (op := read())

    with pytest.raises(NotImplementedError) as refused:
        run_task(op, upstream=upstream)

    assert str(refused.value) == (
        f"run_task does not support a task that asks for data of another Dag run (Execution API request: {route})"
    )


def test_recorded_event_has_its_partition_key():
    regions, totals, untouched, moved = (
        Asset(f"s3://bucket/{name}") for name in ("regions", "totals", "untouched", "moved")
    )
    with DAG("partitioned_events", schedule=None):

        @task(outlets=[regions, totals, untouched, AssetAlias("mover")])
        def publish(*, outlet_events):
            outlet_events[regions].add_partitions(["us", "eu"])
            outlet_events[totals].extra = {"rows": 3}
            outlet_events[AssetAlias("mover")].add(moved)

        op = publish()

    result = run_task(op, dag_run=DagRunInputs(partition_key="2026-03-05"))

    assert sorted((e.name, e.partition_key, e.source_alias_names) for e in result.outlet_events) == [
        ("s3://bucket/moved", "2026-03-05", ("mover",)),
        ("s3://bucket/regions", "eu", ()),
        ("s3://bucket/regions", "us", ()),
        ("s3://bucket/totals", "2026-03-05", ()),
        ("s3://bucket/untouched", "2026-03-05", ()),
    ]


def test_declared_outlet_the_task_did_not_write_to_has_an_event():
    with DAG("outlet_default", schedule=None):

        @task(outlets=[Asset("s3://out")])
        def publish():
            return None

        op = publish()

    assert run_task(op).outlet_events == [AssetEventRecord(name="s3://out", uri="s3://out/", extra={})]


@mock.patch.object(SecretCache, "_ttl", timedelta(minutes=15), create=True)
@mock.patch.object(SecretCache, "_cache", {})
def test_cached_secret_is_not_read():
    SecretCache.save_variable("region", "from-cache")
    with DAG("cached", schedule=None):

        @task
        def read():
            return Variable.get("region")

        op = read()

    assert run_task(op, variables={"region": "from-test"}).return_value == "from-test"
    assert SecretCache.get_variable("region") == "from-cache"


def build_plain():
    @task
    def plain():
        return None

    return plain()


def build_mapped():
    @task
    def double(x):
        return x

    return double.expand(x=[1, 2])


def build_consumer():
    @task
    def one():
        return 1

    @task
    def each(x):
        return x

    @task
    def consume(first, rest):
        return [first, list(rest)]

    return consume(one(), each.expand(x=[1, 2]))


def over_literal(extracted):
    return [1, 2, 3]


def over_nothing(extracted):
    return []


def over_upstream(extracted):
    return extracted


def over_derived_value(extracted):
    return extracted.map(str)


def build_in_mapped_group(expand=over_literal):
    @task
    def extract():
        return [0]

    @task
    def double(x):
        return x

    @task_group
    def group(x):
        return double(x)

    return group.expand(x=expand(extract()))


def build_reader_of_mapped_group():
    @task
    def collect(values):
        return list(values)

    return collect(build_in_mapped_group())


def build_with_asset_reference():
    @task(outlets=[Asset.ref(name="orders")])
    def publish():
        return None

    return publish()


def build_stub():
    @task.stub(queue="java")
    def run_in_java(): ...

    return run_in_java()


@pytest.mark.parametrize(
    ("build", "kwargs", "error", "message"),
    [
        pytest.param(build_plain, {"try_number": 0}, ValueError, "try_number starts at 1", id="try-0"),
        pytest.param(build_plain, {"map_index": 3}, ValueError, "takes no map_index", id="index-unmapped"),
        pytest.param(build_plain, {"map_index": -2}, ValueError, "takes no map_index", id="index-below"),
        pytest.param(build_mapped, {}, ValueError, "needs a map_index", id="mapped-without-index"),
        pytest.param(
            build_in_mapped_group, {}, ValueError, "needs a map_index", id="in-mapped-group-without-index"
        ),
        pytest.param(
            build_plain, {"upstream": {"plain": 1}}, ValueError, "the task that runs", id="upstream-own"
        ),
        pytest.param(
            build_plain, {"upstream": {"extrct": 1}}, ValueError, "not a task of Dag", id="upstream-typo"
        ),
        pytest.param(
            build_consumer,
            {"upstream": {"each": 1}},
            TypeError,
            "one per map index, got int",
            id="mapped-upstream-not-a-list",
        ),
        pytest.param(
            build_consumer,
            {"upstream": {"each": "12"}},
            TypeError,
            "one per map index, got str",
            id="mapped-upstream-str",
        ),
        pytest.param(
            build_consumer,
            {"upstream": {"each": {0: 1}}},
            TypeError,
            "one per map index, got dict",
            id="mapped-upstream-dict",
        ),
        pytest.param(
            build_reader_of_mapped_group,
            {"upstream": {"group.double": 1}},
            TypeError,
            "one per map index, got int",
            id="upstream-in-mapped-group-not-a-list",
        ),
        pytest.param(
            build_consumer,
            {"upstream": {"one": 1, "each": [1]}},
            ValueError,
            "'each' expands to 2 task instances, so upstream takes 2 return values for it, got 1",
            id="mapped-upstream-of-another-length",
        ),
        pytest.param(
            build_plain,
            {"variables": {"limit": 5}},
            TypeError,
            "Variable 'limit' takes text, or a dict or list to store as JSON, got int",
            id="variable-of-another-type",
        ),
        pytest.param(
            build_plain,
            {"variables": {"cfg": {"day": LOGICAL_DATE}}},
            TypeError,
            "Variable 'cfg' cannot be stored as JSON: Object of type datetime is not JSON serializable",
            id="variable-that-json-cannot-hold",
        ),
        pytest.param(
            build_plain,
            {"previous_success": {"start_dat": LOGICAL_DATE}},
            ValueError,
            "previous_success takes",
            id="previous-success-key",
        ),
        pytest.param(
            build_plain,
            {"connections": [Connection(conn_id="api", host="example.com")]},
            ValueError,
            "need a conn_type",
            id="connection-without-type",
        ),
        pytest.param(
            build_plain,
            {"connections": [Connection(conn_id="api", conn_type="http")] * 2},
            ValueError,
            "more than one connection",
            id="connection-twice",
        ),
        pytest.param(
            build_with_asset_reference, {}, NotImplementedError, "asset reference", id="asset-reference"
        ),
        pytest.param(
            build_stub,
            {},
            NotImplementedError,
            r"^run_task does not support a task that a language SDK runs \(@task\.stub\)$",
            id="stub",
        ),
    ],
)
def test_argument_that_cannot_describe_a_real_run_is_rejected(build, kwargs, error, message):
    with DAG("arguments", schedule=None):
        op = build()

    with pytest.raises(error, match=message):
        run_task(op, **kwargs)


def build_argument_reader():
    @task
    def extract():
        return [1]

    @task
    def report(rows):
        return len(rows)

    return report(extract())


def build_template_field_reader():
    @task
    def extract():
        return "hi"

    return BashOperator(task_id="echo", bash_command=extract())


def build_mapped_over_upstream():
    @task
    def extract():
        return [1]

    @task
    def double(x):
        return x * 2

    return double.expand(x=extract())


def build_partial_from_upstream():
    @task
    def extract():
        return 1

    @task
    def add(x, y):
        return x + y

    return add.partial(y=extract()).expand(x=[1, 2])


def build_reader_of_two():
    @task
    def first():
        return 1

    @task
    def second():
        return 2

    @task
    def combine(a, b):
        return a + b

    return combine(first(), second())


def build_reader_of_another_key():
    @task
    def push():
        return None

    @task
    def read(report):
        return report

    return read(push()["report"])


@pytest.mark.parametrize(
    ("build", "kwargs", "message"),
    [
        pytest.param(
            build_argument_reader,
            {},
            "Task 'report' takes XComs of 'extract' as arguments, and the test does not give them. "
            'Pass upstream={"extract": <value>}, also when a value is None.',
            id="argument",
        ),
        pytest.param(
            build_template_field_reader,
            {},
            "Task 'echo' takes XComs of 'extract' as arguments, and the test does not give them. "
            'Pass upstream={"extract": <value>}, also when a value is None.',
            id="template-field",
        ),
        pytest.param(
            build_mapped_over_upstream,
            {"map_index": 0},
            "Task 'double' takes XComs of 'extract' as arguments, and the test does not give them. "
            'Pass upstream={"extract": <value>}, also when a value is None.',
            id="expand",
        ),
        pytest.param(
            build_partial_from_upstream,
            {"map_index": 0},
            "Task 'add' takes XComs of 'extract' as arguments, and the test does not give them. "
            'Pass upstream={"extract": <value>}, also when a value is None.',
            id="partial",
        ),
        pytest.param(
            lambda: build_in_mapped_group(over_upstream),
            {"map_index": 0},
            "Task 'group.double' takes XComs of 'extract' as arguments, and the test does not give them. "
            'Pass upstream={"extract": <value>}, also when a value is None.',
            id="mapped-group-expand",
        ),
        pytest.param(
            build_reader_of_two,
            {"upstream": {"second": 2}, "upstream_xcoms": {("first", "note"): "x"}},
            "Task 'combine' takes XComs of 'first' as arguments, and the test does not give them. "
            'Pass upstream={"first": <value>}, also when a value is None.',
            id="other-key-of-the-task",
        ),
        pytest.param(
            build_reader_of_another_key,
            {"upstream": {"push": "done"}},
            "Task 'read' takes XComs of 'report' of 'push' as arguments, and the test does not give them. "
            'Pass upstream_xcoms={("push", "report"): <value>}, also when a value is None.',
            id="key",
        ),
        pytest.param(
            build_reader_of_two,
            {},
            "Task 'combine' takes XComs of 'first', 'second' as arguments, and the test does not give "
            'them. Pass upstream={"first": <value>, "second": <value>}, also when a value is None.',
            id="two",
        ),
    ],
)
def test_upstream_xcom_the_test_does_not_give_is_rejected(build, kwargs, message):
    with DAG("missing_upstream", schedule=None):
        op = build()

    with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
        run_task(op, **kwargs)


def build_mapped_over_nothing():
    @task
    def double(x):
        return x * 2

    return double.expand(x=[])


def build_mapped_over_mapped_upstream():
    @task
    def extract(x):
        return x

    @task
    def double(x):
        return x * 2

    return double.expand(x=extract.expand(x=[10, None, 30]))


@pytest.mark.parametrize(
    ("build", "kwargs", "message"),
    [
        pytest.param(
            build_mapped,
            {"map_index": 2},
            "'double' expands to 2 task instances, so it has no map_index 2",
            id="literal",
        ),
        pytest.param(
            build_mapped_over_upstream,
            {"upstream": {"extract": [10, 20, 30]}, "map_index": 99},
            "'double' expands to 3 task instances, so it has no map_index 99",
            id="upstream",
        ),
        pytest.param(
            build_mapped_over_mapped_upstream,
            {"upstream": {"extract": [10, None, 30]}, "map_index": 2},
            "'double' expands to 2 task instances, so it has no map_index 2",
            id="mapped-upstream-that-returned-none",
        ),
        pytest.param(
            build_mapped_over_nothing,
            {"map_index": 0},
            "'double' expands to 0 task instances, so it has no map_index 0",
            id="empty",
        ),
        pytest.param(
            build_in_mapped_group,
            {"map_index": 3},
            "'group.double' expands to 3 task instances, so it has no map_index 3",
            id="mapped-group",
        ),
        pytest.param(
            lambda: build_in_mapped_group(over_nothing),
            {"map_index": 0},
            "'group.double' expands to 0 task instances, so it has no map_index 0",
            id="empty-mapped-group",
        ),
    ],
)
def test_map_index_past_the_expansion_is_rejected(build, kwargs, message):
    with DAG("map_index_past_the_end", schedule=None):
        op = build()

    with pytest.raises(ValueError, match=f"^{re.escape(message)}$"):
        run_task(op, **kwargs)


def build_ordering_only():
    @task
    def extract():
        return [1]

    @task
    def read():
        return "ran"

    extract() >> (op := read())
    return op


def build_reader_of_none():
    @task
    def extract():
        return None

    @task
    def read(value, ti):
        return [value, ti.xcom_pull(task_ids="extract", default="no xcom")]

    return read(extract())


@pytest.mark.parametrize(
    ("build", "kwargs", "expected"),
    [
        pytest.param(build_ordering_only, {}, "ran", id="ordering-only"),
        pytest.param(
            build_reader_of_another_key,
            {"upstream_xcoms": {("push", "report"): {"pages": 2}}},
            {"pages": 2},
            id="upstream-xcoms",
        ),
        pytest.param(build_reader_of_none, {"upstream": {"extract": None}}, [None, "no xcom"], id="none"),
    ],
)
def test_upstream_xcom_the_test_gives_or_the_task_does_not_take(build, kwargs, expected):
    with DAG("given_upstream", schedule=None):
        op = build()

    assert run_task(op, **kwargs).return_value == expected


def test_upstream_dict_without_multiple_outputs_stays_one_value():
    with DAG("one_value", schedule=None):

        @task
        def stats():
            return {"rows": 0}

        @task
        def read(ti):
            return [ti.xcom_pull(task_ids="stats"), ti.xcom_pull(task_ids="stats", key="rows")]

        stats() >> (op := read())

    assert run_task(op, upstream={"stats": {"rows": 3}}).return_value == [{"rows": 3}, None]


def test_event_sent_through_an_alias_is_kept():
    with DAG("alias", schedule=None):

        @task(outlets=[AssetAlias("orders")])
        def publish(*, outlet_events):
            outlet_events[AssetAlias("orders")].add(Asset("s3://bucket/orders"), extra={"rows": 3})

        op = publish()

    assert run_task(op).outlet_events == [
        AssetEventRecord(
            name="s3://bucket/orders",
            uri="s3://bucket/orders",
            extra={"rows": 3},
            source_alias_names=("orders",),
        )
    ]


def test_mapped_upstream_with_multiple_outputs_stores_each_key():
    with DAG("mapped_multiple_outputs", schedule=None):

        @task(multiple_outputs=True)
        def source(n):
            return {"rows": n}

        @task
        def collect(rows):
            return list(rows)

        op = collect(source.expand(n=[0, 1])["rows"])

    result = run_task(op, upstream={"source": [{"rows": 3}, {"rows": 4}]})

    assert result.return_value == [3, 4]


def build_mapped_group_dag(expand):
    with DAG("mapped_group", schedule=None) as dag:

        @task
        def extract():
            return [0]

        @task
        def double(x, ti):
            return [x * 2, ti.map_index, ti.expanded_ti_count]

        @task
        def describe(doubled):
            return f"got {doubled}"

        @task
        def collect(values):
            return list(values)

        @task_group
        def group(x):
            return describe(double(x))

        group.expand(x=expand(extract()))
        collect(dag.get_task("group.double").output)
    return dag


def build_nested_groups_dag():
    with DAG("nested_groups", schedule=None) as dag:

        @task
        def cell(a, b, ti):
            return [a, b, ti.expanded_ti_count]

        @task_group
        def inner(a, b):
            cell(a, b)

        @task_group
        def outer(a):
            inner.partial(a=a).expand(b=["x", "y"])

        outer.expand(a=[1, 2, 3])
    return dag


def build_group_of_kwargs_dag():
    with DAG("group_of_kwargs", schedule=None) as dag:

        @task
        def join(a, b):
            return f"{a}{b}"

        @task_group
        def group(a, b):
            join(a, b)

        group.expand_kwargs([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}])
    return dag


@pytest.mark.parametrize(
    ("build", "task_id", "kwargs", "expected"),
    [
        pytest.param(
            lambda: build_mapped_group_dag(over_literal),
            "group.double",
            {"map_index": 1},
            [4, 1, 3],
            id="group-argument",
        ),
        pytest.param(
            lambda: build_mapped_group_dag(over_upstream),
            "group.double",
            {"upstream": {"extract": [10, 20, 30]}, "map_index": 2},
            [60, 2, 3],
            id="group-argument-from-upstream",
        ),
        pytest.param(
            lambda: build_mapped_group_dag(over_literal),
            "group.describe",
            {"upstream": {"group.double": [2, 4, 6]}, "map_index": 1},
            "got 4",
            id="task-of-the-same-group",
        ),
        pytest.param(
            lambda: build_mapped_group_dag(over_literal),
            "collect",
            {"upstream": {"group.double": [2, 4, 6]}},
            [2, 4, 6],
            id="task-outside-the-group",
        ),
        pytest.param(
            build_nested_groups_dag, "outer.inner.cell", {"map_index": 3}, [1, "y", 6], id="nested-groups"
        ),
        pytest.param(build_group_of_kwargs_dag, "group.join", {"map_index": 1}, "2y", id="expand-kwargs"),
    ],
)
def test_task_in_a_mapped_task_group(build, task_id, kwargs, expected):
    result = run_task(build().get_task(task_id), **kwargs)

    assert (result.state, result.return_value) == (TaskInstanceState.SUCCESS, expected)


def test_count_of_a_group_run_task_cannot_work_out_is_refused():
    dag = build_mapped_group_dag(over_derived_value)

    with pytest.raises(NotImplementedError) as refused:
        run_task(
            dag.get_task("group.describe"),
            upstream={"extract": [10, 20], "group.double": [1, 2]},
            map_index=1,
        )

    assert str(refused.value) == (
        "run_task does not support a task that needs the number of instances of a mapped task, which "
        "run_task cannot work out from the values the test gives "
        "(Execution API request: GET /task-instances/count)"
    )


def test_dates_in_another_zone_reach_the_task_in_utc():
    with DAG("zones", schedule=None):

        @task
        def show(ds=None, ts=None, data_interval_end=None, prev_start_date_success=None):
            return [ds, ts, data_interval_end.isoformat(), prev_start_date_success.isoformat()]

        op = show()
    taipei = timezone(timedelta(hours=8))

    result = run_task(
        op,
        dag_run=DagRunInputs(logical_date=datetime(2026, 1, 2, 1, 0, tzinfo=taipei)),
        previous_success={"start_date": datetime(2026, 1, 1, 1, 0, tzinfo=taipei)},
    )

    assert result.return_value == [
        "2026-01-01",
        "2026-01-01T17:00:00+00:00",
        "2026-01-01T17:00:00+00:00",
        "2025-12-31T17:00:00+00:00",
    ]


def test_conf_of_one_call_does_not_reach_the_next():
    with DAG("params", schedule=None, params={"n": 1}):

        @task
        def read(params=None):
            return params["n"]

        op = read()

    assert run_task(op, dag_run=DagRunInputs(conf={"n": 42})).return_value == 42
    assert run_task(op).return_value == 1


def test_change_the_task_makes_to_a_param_value_does_not_reach_the_next_call():
    with DAG("params", schedule=None, params={"items": [1]}):

        @task
        def grow(params=None):
            params["items"].append(2)
            return params["items"]

        op = grow()

    assert [run_task(op).return_value, run_task(op).return_value] == [[1, 2], [1, 2]]


TWO_DAYS = [DagRunInputs(logical_date=LOGICAL_DATE + timedelta(days=days)) for days in (0, 1)]


class Destination:
    template_fields = ("path",)

    def __init__(self, path):
        self.path = path
        self.written = []

    def write(self):
        self.written.append(self.path)
        return self.path


def test_object_in_an_argument_is_rendered_again_in_each_call():
    destination = Destination("/tmp/{{ ds }}/report.csv")
    with DAG("argument", schedule=None):

        @task
        def write(destination):
            return destination.write()

        op = write(destination)

    paths = [run_task(op, dag_run=dag_run).return_value for dag_run in TWO_DAYS]

    assert paths == ["/tmp/2026-03-05/report.csv", "/tmp/2026-03-06/report.csv"]
    assert destination.written == paths


class EnvVar:
    def __init__(self, value):
        self.value = value


class EnvVarOperator(BaseOperator):
    """Renders the ``value`` of an ``EnvVar`` by its own rule, as KubernetesPodOperator renders ``V1EnvVar``."""

    template_fields = ("env_var",)

    def __init__(self, *, env_var, **kwargs):
        super().__init__(**kwargs)
        self.env_var = env_var

    def _render_nested_template_fields(self, content, context, jinja_env, seen_oids):
        if isinstance(content, EnvVar):
            self._do_render_template_fields(content, ("value",), context, jinja_env, seen_oids)
        else:
            super()._render_nested_template_fields(content, context, jinja_env, seen_oids)

    def execute(self, context):
        return self.env_var.value


def test_object_an_operator_renders_by_its_own_rule_is_rendered_again_in_each_call():
    with DAG("own_rule", schedule=None):
        op = EnvVarOperator(task_id="env", env_var=EnvVar("{{ ds }}"))

    assert [run_task(op, dag_run=dag_run).return_value for dag_run in TWO_DAYS] == [
        "2026-03-05",
        "2026-03-06",
    ]


class Announce(BaseNotifier):
    template_fields = ("message",)

    def __init__(self, message):
        super().__init__()
        self.message = message
        self.sent = []

    def notify(self, context):
        self.sent.append(self.message)


def test_notifier_is_rendered_again_in_each_call():
    announce = Announce(message="{{ ds }}")
    with DAG("notifier", schedule=None):

        @task(on_success_callback=announce)
        def noop():
            return None

        op = noop()

    for dag_run in TWO_DAYS:
        run_task(op, dag_run=dag_run, run_callbacks=True)

    assert announce.sent == ["2026-03-05", "2026-03-06"]


class Chart:
    template_fields = ("path", "title")

    def __init__(self, path):
        self.path = path

    @property
    def title(self):
        return "Chart of {{ ds }}"


def test_object_with_a_template_field_that_cannot_be_set_is_put_back_and_the_task_fails():
    chart = Chart("/tmp/{{ ds }}/chart.png")
    with DAG("read_only_field", schedule=None):

        @task
        def draw(chart):
            return chart.path

        op = draw(chart)

    first = run_task(op)
    path_after_the_first_call = chart.path
    second = run_task(op)

    assert [first.state, second.state] == [TaskInstanceState.FAILED, TaskInstanceState.FAILED]
    assert [type(first.exception), type(second.exception)] == [AttributeError, AttributeError]
    assert path_after_the_first_call == "/tmp/{{ ds }}/chart.png"


def test_task_instance_has_the_queue_of_the_task():
    with DAG("queue", schedule=None):

        @task(queue="gpu")
        def read(ti=None):
            return ti.queue

        op = read()

    assert run_task(op).return_value == "gpu"


@mock.patch("airflow.sdk.execution_time.task_runner.finalize", autospec=True)
def test_refusal_is_reported_when_a_later_step_fails(finalize):
    error = RuntimeError("finalizer failed")
    finalize.side_effect = error
    with DAG("finalizer_error", schedule=None):

        @task
        def count_runs(ti):
            return ti.get_dr_count(dag_id="other")

        count = count_runs()
        wait = WaitThenFinish(task_id="wait")

    with pytest.raises(NotImplementedError, match="GET /dag-runs/count") as refused:
        run_task(count)
    with pytest.raises(RuntimeError) as ordinary:
        run_task(wait)

    assert refused.value.__context__ is error
    assert ordinary.value is error


def test_conf_is_checked_against_the_dag_params():
    with DAG("dag_params", schedule=None, params={"batch": Param(1, type="integer")}):

        @task(params={"batch": Param("small", type="string")})
        def read(params=None):
            return params["batch"]

        op = read()

    with pytest.raises(ParamValidationError):
        run_task(op, dag_run=DagRunInputs(conf={"batch": "large"}))


@time_machine.travel(datetime(2026, 3, 5, 8, 30, tzinfo=UTC), tick=False)
def test_manual_run_for_an_earlier_date_runs_now():
    with DAG("run_after", schedule=None):

        @task
        def read(dag_run=None):
            return [dag_run.run_after.isoformat(), dag_run.run_id]

        op = read()

    result = run_task(op, dag_run=DagRunInputs(logical_date=datetime(2025, 1, 1, tzinfo=UTC)))

    assert result.return_value == ["2026-03-05T08:30:00+00:00", "manual__2026-03-05T08:30:00+00:00"]


def test_task_inside_a_task_loop_is_not_supported():
    with DAG("loop", schedule=None) as dag:

        @task_group
        def accumulate():
            @task
            def increment(*, loop):
                return 1

            increment()

        accumulate.loop(max_iterations=2)

    with pytest.raises(NotImplementedError, match="task loop"):
        run_task(dag.get_task("accumulate.increment"))


def build_reader_of_other_keys():
    @task
    def push():
        return None

    @task(multiple_outputs=True)
    def stats():
        return {"rows": 0}

    @task
    def read(ti):
        return [
            ti.xcom_pull(task_ids="push", key="report"),
            ti.xcom_pull(task_ids="push"),
            ti.xcom_pull(task_ids="stats", key="rows"),
            ti.xcom_pull(task_ids="stats", key="note"),
        ]

    [push(), stats()] >> (op := read())
    return op


def test_upstream_xcoms_gives_other_keys():
    with DAG("upstream_xcoms", schedule=None):
        op = build_reader_of_other_keys()

    result = run_task(
        op,
        upstream={"push": "done", "stats": {"rows": 3}},
        upstream_xcoms={("push", "report"): {"pages": 2}, ("stats", "note"): "checked"},
    )

    assert result.return_value == [{"pages": 2}, "done", 3, "checked"]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param({"upstream_xcoms": {("read", "k"): 1}}, "the task that runs", id="own"),
        pytest.param({"upstream_xcoms": {("psh", "k"): 1}}, "not a task of Dag", id="typo"),
        pytest.param({"upstream_xcoms": {("each", "k"): 1}}, "is mapped", id="mapped"),
        pytest.param({"upstream_xcoms": {("push", "return_value"): 1}}, "in upstream", id="return-value"),
        pytest.param({"upstream_xcoms": {("push", "_airflow_loop_count"): 1}}, "is reserved", id="loop-key"),
        pytest.param(
            {"upstream_xcoms": {("push", "_airflow_external_clear_target"): 1}},
            "is reserved",
            id="clear-key",
        ),
        pytest.param(
            {"upstream": {"stats": {"rows": 3}}, "upstream_xcoms": {("stats", "rows"): 4}},
            "through multiple_outputs",
            id="multiple-outputs-key",
        ),
    ],
)
def test_upstream_xcoms_that_cannot_describe_a_real_run_is_rejected(kwargs, message):
    with DAG("upstream_xcoms", schedule=None):
        op = build_reader_of_other_keys()

        @task
        def each(x):
            return x

        each.expand(x=[1, 2]) >> op

    with pytest.raises(ValueError, match=message):
        run_task(op, **kwargs)


def read_run(dag_run):
    return [
        dag_run.run_type,
        dag_run.run_id.split("__")[0],
        dag_run.logical_date and dag_run.logical_date.isoformat(),
        dag_run.run_after.isoformat(),
        dag_run.data_interval_start and dag_run.data_interval_start.isoformat(),
        dag_run.data_interval_end and dag_run.data_interval_end.isoformat(),
    ]


CRON_WITH_INTERVAL = CronTriggerTimetable("0 0 * * *", timezone="UTC", interval=timedelta(hours=6))


@pytest.mark.parametrize(
    ("schedule", "dag_run", "expected"),
    [
        pytest.param(
            None,
            DagRunInputs(logical_date=LOGICAL_DATE),
            ["manual", "manual", "2026-03-05T00:00:00+00:00", "2026-03-05T08:30:00+00:00"]
            + ["2026-03-05T00:00:00+00:00"] * 2,
            id="manual-by-default",
        ),
        pytest.param(
            CRON_WITH_INTERVAL,
            DagRunInputs(
                run_type="scheduled",
                logical_date=LOGICAL_DATE,
                data_interval=(LOGICAL_DATE, LOGICAL_DATE + timedelta(hours=6)),
                run_after=LOGICAL_DATE + timedelta(hours=6),
            ),
            ["scheduled", "scheduled", "2026-03-05T00:00:00+00:00", "2026-03-05T06:00:00+00:00"]
            + ["2026-03-05T00:00:00+00:00", "2026-03-05T06:00:00+00:00"],
            id="scheduled-given",
        ),
        pytest.param(
            [Asset("s3://in")],
            DagRunInputs(triggering_asset_events={Asset("s3://in"): [{}]}),
            ["asset_triggered", "asset_triggered", None, "2026-03-05T08:30:00+00:00", None, None],
            id="asset-triggered-by-default",
        ),
    ],
)
@time_machine.travel(NOW, tick=False)
def test_run_type(schedule, dag_run, expected):
    with DAG("run_type", schedule=schedule):
        op = task(read_run)()

    assert run_task(op, dag_run=dag_run).return_value == expected


def test_one_dag_run_inputs_resolves_now_at_each_call():
    with DAG("now", schedule=None):
        op = task(read_run)()
    dag_run = DagRunInputs()

    with time_machine.travel(NOW, tick=False):
        first = run_task(op, dag_run=dag_run).return_value
        not_given = run_task(op).return_value
    with time_machine.travel(NOW + timedelta(days=1), tick=False):
        second = run_task(op, dag_run=dag_run).return_value

    assert first == not_given == ["manual", "manual"] + ["2026-03-05T08:30:00+00:00"] * 4
    assert second == ["manual", "manual"] + ["2026-03-06T08:30:00+00:00"] * 4


@time_machine.travel(NOW, tick=False)
def test_scheduled_run_of_an_asset_gated_dag_has_events():
    schedule = AssetAndTimeSchedule(
        timetable=CronTriggerTimetable("0 0 * * *", timezone="UTC"), assets=[Asset("s3://in")]
    )
    with DAG("asset_gated", schedule=schedule):

        @task
        def read(triggering_asset_events, dag_run):
            return [dag_run.run_type, [e.extra for e in triggering_asset_events[Asset("s3://in")]]]

        op = read()

    result = run_task(
        op,
        dag_run=DagRunInputs(
            run_type="scheduled",
            logical_date=LOGICAL_DATE,
            data_interval=(LOGICAL_DATE, LOGICAL_DATE),
            triggering_asset_events={Asset("s3://in"): [{"rows": 1}]},
        ),
    )

    assert result.return_value == ["scheduled", [{"rows": 1}]]


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [
        pytest.param(
            {"triggering_asset_events": {Asset("s3://in"): []}}, "no event for", id="asset-without-event"
        ),
        pytest.param({"run_type": "asset_triggered"}, "needs triggering_asset_events", id="no-events"),
        pytest.param(
            {"logical_date": None, "data_interval": (LOGICAL_DATE, LOGICAL_DATE)},
            "no logical date has no data interval",
            id="interval-without-logical-date",
        ),
        pytest.param(
            {
                "triggering_asset_events": {Asset("s3://in"): [{}]},
                "data_interval": (LOGICAL_DATE, LOGICAL_DATE),
            },
            "no logical date has no data interval",
            id="interval-of-an-asset-triggered-run",
        ),
        pytest.param({"run_type": "daily"}, "'daily' is not a valid DagRunType", id="unknown-run-type"),
    ],
)
def test_dag_run_inputs_of_a_run_airflow_cannot_create_are_rejected_when_built(kwargs, message):
    with pytest.raises(ValueError, match=message):
        DagRunInputs(**kwargs)


@pytest.mark.parametrize(
    "schedule",
    [
        pytest.param(CronPartitionTimetable("0 0 * * *", timezone="UTC"), id="cron-partition"),
        pytest.param(PartitionedAtRuntime(), id="partitioned-at-runtime"),
        pytest.param(None, id="not-partitioned"),
    ],
)
def test_partition_key_reaches_the_task_as_given(schedule):
    with DAG("partition", schedule=schedule):

        @task
        def read(dag_run, partition_key):
            return [dag_run.partition_key, partition_key]

        op = read()

    result = run_task(op, dag_run=DagRunInputs(logical_date=None, partition_key="2026-03-05T00:00:00"))

    assert result.return_value == ["2026-03-05T00:00:00", "2026-03-05T00:00:00"]


def test_every_refused_route_says_what_the_task_did():
    assert set(REFUSED_ACTIONS) | {"POST /dag-runs/{dag_id}/{run_id}"} == set(REFUSED_ROUTES)


def test_second_trigger_of_a_run_finds_it_exists():
    answers = []

    @task
    def trigger_twice():
        for _ in range(2):
            answers.append(task_runner.SUPERVISOR_COMMS.send(TriggerDagRun(dag_id="load", run_id="monday")))

    result = run_task(trigger_twice())

    assert [type(answer) for answer in answers] == [OKResponse, ErrorResponse]
    assert answers[1].error == ErrorType.DAGRUN_ALREADY_EXISTS
    assert [(run.dag_id, run.run_id) for run in result.triggered_dag_runs] == [("load", "monday")]


def test_count_of_a_run_the_task_does_not_trigger_is_refused():
    with DAG("count", schedule=None):

        @task
        def count(ti):
            return ti.get_dr_count(dag_id="load", run_ids=["monday"])

        op = count()

    with pytest.raises(NotImplementedError, match="that counts runs of a Dag"):
        run_task(op)


def test_failure_between_the_count_and_the_trigger_is_the_cause_of_the_refusal():
    with DAG("trigger", schedule=None):
        op = TriggerDagRunOperator(task_id="trigger", trigger_dag_id="load", trigger_run_id="bad/id")

    with pytest.raises(NotImplementedError, match="that counts runs of a Dag") as refused:
        run_task(op)

    assert "bad/id" in str(refused.value.__cause__)


@pytest.mark.parametrize("value", [{"a": [1, None]}, ["x", 2]], ids=["dict", "list"])
def test_variable_given_as_a_dict_or_list_is_stored_as_json(value):
    @task
    def read():
        return Variable.get("cfg", deserialize_json=True)

    result = run_task(read(), variables={"cfg": value})

    assert result.return_value == value
    assert result.variables == {"cfg": json.dumps(value)}


def build_operator_outside_a_dag():
    return BashOperator(task_id="alone", bash_command="echo {{ dag.dag_id }}"), {}


def build_mapped_operator_outside_a_dag():
    op = BashOperator.partial(task_id="alone").expand(bash_command=["echo a", "echo {{ dag.dag_id }}"])
    return op, {"map_index": 1}


def build_decorated_task_outside_a_dag():
    @task
    def alone(dag):
        return dag.dag_id

    return alone(), {}


@pytest.mark.parametrize(
    "build",
    [build_operator_outside_a_dag, build_mapped_operator_outside_a_dag, build_decorated_task_outside_a_dag],
)
def test_task_outside_a_dag_runs_in_an_empty_dag_for_each_call(build):
    op, kwargs = build()

    results = [run_task(op, **kwargs) for _ in range(2)]

    assert [result.return_value for result in results] == ["run_task"] * 2
    assert getattr(op, "operator", op).get_dag() is None


def test_template_file_of_a_task_outside_a_dag_is_found_next_to_the_test(request):
    script = request.path.with_name("alone.sh")
    script.write_text("echo from {{ ds }}")
    request.addfinalizer(script.unlink)
    op = BashOperator(task_id="alone", bash_command="alone.sh")

    result = run_task(op, dag_run=DagRunInputs(logical_date=LOGICAL_DATE))

    assert result.return_value == "from 2026-03-05"


def test_template_file_of_a_task_outside_a_dag_is_found_next_to_the_caller_outside_pytest(
    tmp_path, monkeypatch
):
    monkeypatch.delenv("PYTEST_CURRENT_TEST")
    (tmp_path / "alone.sh").write_text("echo helper")
    helper = {"run_task": run_task}
    exec(compile("def call(op): return run_task(op)", tmp_path / "helper.py", "exec"), helper)

    result = helper["call"](BashOperator(task_id="alone", bash_command="alone.sh"))

    assert result.return_value == "helper", result.exception


def test_missing_template_file_of_a_task_in_a_dag_gives_the_error_of_a_real_run():
    with DAG("load"):
        op = BashOperator(task_id="load", bash_command="missing.sh")

    assert run_task(op).exception.args == ("missing.sh",)


@pytest.mark.parametrize("error", [None, ValueError("boom")], ids=["success", "failure"])
def test_environment_and_directory_are_put_back(error, tmp_path, monkeypatch):
    monkeypatch.setenv("CHANGED", "before")
    monkeypatch.setenv("REMOVED", "before")
    monkeypatch.chdir(tmp_path)
    (tmp_path / "work").mkdir()
    before = dict(os.environ)

    @task
    def change():
        os.environ.update(CHANGED="after", ADDED="after")
        del os.environ["REMOVED"]
        os.chdir("work")
        if error:
            raise error

    result = run_task(change())

    assert result.exception is error
    assert dict(os.environ) == before
    assert os.getcwd() == os.path.realpath(tmp_path)


CALLBACKS = [f"on_{kind}_callback" for kind in ("execute", "success", "failure", "retry", "skipped")]


def send_email(to, subject, html_content, **kwargs):
    """Patched with a mock, which the ``[email] email_backend`` option names."""


@pytest.mark.parametrize(
    ("error", "retries", "called", "emails"),
    [
        pytest.param(None, 0, ["on_execute_callback", "on_success_callback"], 0, id="success"),
        pytest.param(ValueError("boom"), 0, ["on_execute_callback", "on_failure_callback"], 1, id="failure"),
        pytest.param(ValueError("boom"), 1, ["on_execute_callback", "on_retry_callback"], 1, id="retry"),
        pytest.param(
            AirflowSkipException("no"), 0, ["on_execute_callback", "on_skipped_callback"], 0, id="skip"
        ),
    ],
)
@pytest.mark.parametrize("run_callbacks", [False, True])
@conf_vars({("email", "email_backend"): f"{__name__}.send_email"})
def test_callbacks_and_emails_are_sent_only_when_the_test_asks(run_callbacks, error, retries, called, emails):
    calls = []
    kwargs = {name: functools.partial(lambda name, context: calls.append(name), name) for name in CALLBACKS}

    @task(retries=retries, email="team@example.com", **kwargs)
    def work():
        if error:
            raise error

    with mock.patch(f"{__name__}.send_email", autospec=True) as sent:
        run_task(work(), run_callbacks=run_callbacks)

    assert (calls, sent.call_count) == ((called, emails) if run_callbacks else ([], 0))


def test_result_can_be_copied():
    result = run_task(noop_task())

    assert copy.deepcopy(result) == result


def test_task_gets_the_same_context_without_callbacks():
    @task
    def get_names(**context):
        return sorted(context)

    op = get_names()

    assert run_task(op).return_value == run_task(op, run_callbacks=True).return_value


class RecordingListener:
    def __init__(self):
        self.calls = []

    @hookimpl
    def on_task_instance_running(self, previous_state, task_instance):
        self.calls.append("running")

    @hookimpl
    def on_task_instance_success(self, previous_state, task_instance):
        self.calls.append("success")

    @hookimpl
    def before_stopping(self, component):
        self.calls.append("stopping")


@pytest.mark.parametrize(
    ("run_callbacks", "calls"), [(False, []), (True, ["running", "success", "stopping"])]
)
def test_listeners_are_called_only_when_the_test_asks(run_callbacks, calls, listener_manager):
    listener = RecordingListener()
    listener_manager(listener)

    run_task(noop_task(), run_callbacks=run_callbacks)

    assert listener.calls == calls


@task
def noop_task():
    return None


@pytest.mark.parametrize("run_callbacks", [False, True])
def test_airflow_sends_no_metrics(run_callbacks, monkeypatch):
    backend = mock.create_autospec(NoStatsLogger, instance=True)
    monkeypatch.setattr(stats, "_backend", backend)

    run_task(noop_task(), run_callbacks=run_callbacks)

    assert backend.mock_calls == []
    assert stats._backend is backend


@pytest.mark.parametrize("run_callbacks", [False, True])
def test_sentry_is_left_out(run_callbacks, monkeypatch):
    pytest.importorskip("sentry_sdk")
    from airflow.sdk.execution_time.sentry.configured import ConfiguredSentry

    sentry = ConfiguredSentry()
    run_with_sentry = sentry.enrich_errors(task_runner.run)
    monkeypatch.setattr(task_runner, "Sentry", sentry)
    monkeypatch.setattr(task_runner, "run", run_with_sentry)

    with mock.patch("sentry_sdk.init", autospec=True) as init:
        result = run_task(noop_task(), run_callbacks=run_callbacks)

    assert result.state == TaskInstanceState.SUCCESS
    init.assert_not_called()
    assert task_runner.run is run_with_sentry


def build_task_that_asks_for_more():
    with DAG("ask", schedule=None):

        @task
        def extract():
            return 1

        @task
        def ask(ti):
            return [
                ti.xcom_pull(task_ids="extract"),
                ti.xcom_pull(task_ids="extract", key="rows"),
                ti.xcom_pull(key="own"),
                Variable.get("region", default="eu"),
                Variable.get("table", default="t"),
            ]

        extract() >> (op := ask())
    return op


def test_missing_inputs_name_what_the_test_did_not_give():
    with pytest.warns(UserWarning, match="pulled XComs that the test did not give") as warned:
        result = run_task(build_task_that_asks_for_more(), variables={"table": "orders"})

    assert result.missing_inputs == [
        "upstream['extract']",
        "upstream_xcoms['extract', 'rows']",
        "variables['region']",
    ]
    assert [warning.filename for warning in warned] == [__file__]


def test_warning_names_a_pulled_task_that_the_dag_does_not_have():
    with DAG("typo", schedule=None):

        @task
        def read(ti):
            return ti.xcom_pull(task_ids="extrct")

        op = read()

    with pytest.warns(UserWarning, match="Dag 'typo' has no task 'extrct'"):
        run_task(op)


def test_missing_connection_is_in_the_missing_inputs():
    @task
    def read():
        return Connection.get("warehouse")

    result = run_task(read())

    assert (result.state, result.missing_inputs) == (TaskInstanceState.FAILED, ["connections['warehouse']"])


def test_input_given_as_none_is_not_missing(recwarn):
    result = run_task(
        build_task_that_asks_for_more(),
        upstream={"extract": None},
        upstream_xcoms={("extract", "rows"): None},
        variables={"region": "us", "table": "orders"},
    )

    assert result.missing_inputs == []
    assert [str(warning.message) for warning in recwarn if warning.category is UserWarning] == []


class SubmitThenFinish(BaseOperator):
    def execute(self, context):
        context["ti"].xcom_push(key="job_id", value="job-7")
        context["task_state_store"].set("attempt", 1)
        self.wait_for("first")

    def wait_for(self, step):
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish", kwargs={"step": step}
        )

    def finish(self, context, step, event):
        if event == "again":
            self.wait_for("second")
        attempt = context["task_state_store"].get("attempt")
        context["task_state_store"].set("attempt", attempt + 1)
        return {
            "job_id": context["ti"].xcom_pull(task_ids=self.task_id, key="job_id"),
            "attempt": attempt,
            "step": step,
            "event": event,
        }


def test_deferred_task_resumes_with_the_event():
    first = run_task(SubmitThenFinish(task_id="submit"))
    second = first.resume(event={"status": "done", "at": LOGICAL_DATE})

    assert second.state == TaskInstanceState.SUCCESS, second.exception
    assert second.return_value == {
        "job_id": "job-7",
        "attempt": 1,
        "step": "first",
        "event": {"status": "done", "at": LOGICAL_DATE},
    }
    assert second.xcoms == {"job_id": "job-7", "return_value": second.return_value}


def test_resume_without_an_event_gives_the_task_none():
    first = run_task(SubmitThenFinish(task_id="submit"))

    assert first.resume().return_value["event"] is None


def test_resumed_task_can_defer_and_resume_again():
    second = run_task(SubmitThenFinish(task_id="submit")).resume(event="again")
    third = second.resume()

    assert second.state == TaskInstanceState.DEFERRED
    assert (third.return_value["job_id"], third.return_value["step"]) == ("job-7", "second")


def test_one_deferral_can_resume_with_different_events():
    first = run_task(SubmitThenFinish(task_id="submit"))

    results = [first.resume(event=event).return_value for event in ("done", "failed")]

    assert [(result["event"], result["attempt"]) for result in results] == [("done", 1), ("failed", 1)]


class DescribeTheTry(BaseOperator):
    def __init__(self, *, table, **kwargs):
        super().__init__(**kwargs)
        self.table = table

    def execute(self, context):
        context["ti"].xcom_push(key="before", value=self.describe(context))
        self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

    def finish(self, context, event):
        return self.describe(context)

    def describe(self, context):
        ti = context["ti"]
        return {
            "id": str(ti.id),
            "run_id": ti.run_id,
            "try": [ti.try_number, ti.map_index, self.table],
            "dates": [ti.start_date, context["logical_date"], context["dag_run"].start_date],
            "upstream": ti.xcom_pull(task_ids="extract"),
            "region": Variable.get("region"),
            "host": Connection.get("warehouse").host,
        }


def test_resumed_task_continues_the_same_try(time_machine):
    with DAG("describe", schedule=None):

        @task
        def extract():
            return 1

        extract() >> (op := DescribeTheTry.partial(task_id="describe").expand(table=["a", "b"]))
    time_machine.move_to(LOGICAL_DATE, tick=False)
    first = run_task(
        op,
        upstream={"extract": 3},
        variables={"region": "eu"},
        connections=[Connection(conn_id="warehouse", conn_type="postgres", host="db.internal")],
        map_index=1,
        try_number=2,
    )
    time_machine.shift(timedelta(days=1))

    second = first.resume()

    assert second.state == TaskInstanceState.SUCCESS, second.exception
    assert second.return_value == first.xcoms["before"]
    assert (second.map_index, second.try_number) == (1, 2)


def test_resumed_task_keeps_the_dag_runs_it_triggered():
    class TriggerThenWait(BaseOperator):
        def execute(self, context):
            task_runner.SUPERVISOR_COMMS.send(TriggerDagRun(dag_id="load", run_id="monday"))
            self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

        def finish(self, context, event):
            return None

    result = run_task(TriggerThenWait(task_id="trigger")).resume()

    assert [(run.dag_id, run.run_id) for run in result.triggered_dag_runs] == [("load", "monday")]


class DeferWithReport(BaseOperator):
    deserialization_allowed_class_fields = ("output_type",)

    def __init__(self, *, output_type, **kwargs):
        super().__init__(**kwargs)
        self.output_type = output_type

    def execute(self, context):
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)),
            method_name="finish",
            kwargs={"report": self.output_type(rows=3)},
        )

    def finish(self, context, report, event):
        return report.rows


@pytest.mark.usefixtures("airflow_classes_only")
def test_class_an_operator_declares_is_loaded_from_its_deferral():
    op = DeferWithReport(task_id="report", output_type=Report)

    first = run_task(op)

    assert first.deferral.next_kwargs == {"report": Report(rows=3)}
    assert first.resume().return_value == 3


@pytest.mark.parametrize("run_callbacks", [False, True])
def test_resumed_task_calls_callbacks_only_when_the_first_call_does(run_callbacks):
    calls = []
    op = SubmitThenFinish(task_id="submit", on_success_callback=lambda context: calls.append("success"))

    result = run_task(op, run_callbacks=run_callbacks).resume(event="done")

    assert result.state == TaskInstanceState.SUCCESS, result.exception
    assert calls == (["success"] if run_callbacks else [])


def test_resumed_task_outside_a_dag_finds_its_template_file(request):
    class QueryThenReturn(BaseOperator):
        template_fields = ("sql",)
        template_ext = (".sql",)

        def __init__(self, *, sql, **kwargs):
            super().__init__(**kwargs)
            self.sql = sql

        def execute(self, context):
            self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

        def finish(self, context, event):
            return self.sql

    query = request.path.with_name("alone.sql")
    query.write_text("SELECT '{{ ds }}'")
    request.addfinalizer(query.unlink)
    first = run_task(
        QueryThenReturn(task_id="query", sql="alone.sql"), dag_run=DagRunInputs(logical_date=LOGICAL_DATE)
    )

    result = first.resume()

    assert result.return_value == "SELECT '2026-03-05'"


def test_task_that_did_not_defer_cannot_resume():
    result = run_task(noop_task())

    with pytest.raises(
        ValueError, match="cannot resume, because it did not defer: it ended in state 'success'"
    ):
        result.resume(event="done")
