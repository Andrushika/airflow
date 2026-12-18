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
Run every task of the example Dags for real and through ``run_task``, and compare the results.

Each Dag gets one real manual run: the scheduler's own state updates decide what runs next, and each
task runs on a worker, a forked task process that parses the example Dag file, with a supervisor that
calls the real Execution API and database, so it sees the XComs its upstream tasks really stored. The
same task then runs through ``run_task`` with those upstream XComs and the run's dates, type and
partition key, and the two results are compared with the projection of ``test_in_memory_execution_api_contract``.

Set ``RUN_TASK_CORPUS_REPORT`` to a file path to also write the outcomes there as JSON.
"""

from __future__ import annotations

import contextlib
import json
import os
import random
import signal
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

import pytest
import time_machine
from sqlalchemy import delete, select

from airflow.api_fastapi.core_api.datamodels.dag_run import TriggerDAGRunPostBody
from airflow.dag_processing.dagbag import DagBag
from airflow.executors.workloads.task import ExecuteTask
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models.asset import AssetEvent, AssetModel
from airflow.models.dagrun import DagRun as DagRunModel
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.python import PythonVirtualenvOperator
from airflow.sdk import BaseSensorOperator, Connection as SDKConnection
from airflow.sdk.api.datamodels._generated import TaskInstance as TIModel
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.serde import deserialize
from airflow.sdk.testing import DagRunInputs, run_task
from airflow.secrets.environment_variables import EnvironmentVariablesBackend
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.compat import DagSerialization
from tests_common.test_utils.dag import sync_dags_to_db
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_connections,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_runs,
    clear_db_serialized_dags,
    clear_db_variables,
    clear_db_xcom,
)

if TYPE_CHECKING:
    from airflow.sdk import DAG

pytestmark = [pytest.mark.db_test, pytest.mark.long_running]

LOGICAL_DATE = datetime(2026, 3, 5, tzinfo=UTC)
NOW = datetime(2026, 3, 5, 8, 30, tzinfo=UTC)
# A task still running after this long would block a unit test: a sensor waiting, or a long sleep.
BLOCKED_AFTER_SECONDS = 30

_REPO = Path(__file__).parents[5]
EXAMPLE_DAG_FOLDERS = [
    _REPO / "airflow-core" / "src" / "airflow" / "example_dags",
    _REPO / "providers" / "standard" / "src" / "airflow" / "providers" / "standard" / "example_dags",
]

# Tasks whose real run reaches outside the test process, by (dag_id, task_id).
NEEDS_OUTSIDE_WORLD = {
    ("example_dag_decorator", "get_ip"): "sends an HTTP request to httpbingo.org",
    ("example_retry_policy", "call_external_api"): "sends an HTTP request to api.example.com",
    ("tutorial_objectstorage", "get_air_quality_data"): (
        "sends an HTTP request to open-meteo.com and writes to S3"
    ),
    ("example_deadline_alert", "hello_deadline"): "sleeps 60 s to miss its deadline",
}


def is_task_of(operator: Any, base: type) -> bool:
    task_class = operator.operator_class if isinstance(operator, MappedOperator) else type(operator)
    return isinstance(task_class, type) and issubclass(task_class, base)


def get_static_skip_reason(dag_id: str, operator: Any) -> str | None:
    if reason := NEEDS_OUTSIDE_WORLD.get((dag_id, operator.task_id)):
        return reason
    if is_task_of(operator, PythonVirtualenvOperator):
        return "builds a virtualenv, installing its requirements from the network"
    return None


@contextlib.contextmanager
def set_same_conditions(operator: Any) -> Iterator[None]:
    """
    Give both runs the same clock and the same random numbers.

    The clock starts at ``NOW`` and stands still, except for a sensor, which waits for time to pass,
    for a moment or for its timeout. Several example tasks pick a branch or a number at random.
    """
    random.seed(0)
    with time_machine.travel(NOW, tick=is_task_of(operator, BaseSensorOperator)):
        yield


def get_environment_connections() -> list[SDKConnection]:
    """
    Return the connections the test environment sets in ``AIRFLOW_CONN_*`` variables.

    A real worker finds them there, and ``run_task`` reads only the connections it is given.
    """
    backend = EnvironmentVariablesBackend()
    connections = []
    for name in sorted(os.environ):
        if not name.startswith("AIRFLOW_CONN_"):
            continue
        conn = backend.get_connection(name.removeprefix("AIRFLOW_CONN_").lower())
        if conn is None or conn.conn_type is None:
            continue
        connections.append(
            SDKConnection(
                conn_id=conn.conn_id,
                conn_type=conn.conn_type,
                host=conn.host,
                login=conn.login,
                password=conn.password,
                schema=conn.schema,
                port=conn.port,
                extra=conn.extra,
            )
        )
    return connections


def find_example_dag_files() -> list[Path]:
    return sorted(
        path for folder in EXAMPLE_DAG_FOLDERS for path in folder.glob("*.py") if path.name != "__init__.py"
    )


def parse(path: Path) -> DagBag:
    # Some Dags read the clock at parse time, such as a sensor that waits until "now".
    with time_machine.travel(NOW, tick=False):
        return DagBag(dag_folder=path, safe_mode=False, load_op_links=False)


def get_states(session, dag_run: DagRunModel) -> dict[tuple[str, int], Any]:
    return {(ti.task_id, ti.map_index): ti.state for ti in dag_run.get_task_instances(session=session)}


def collect_corpus() -> tuple[dict[str, Path], dict[str, list[str]], dict[str, str]]:
    dag_files: dict[str, Path] = {}
    task_ids: dict[str, list[str]] = {}
    import_errors: dict[str, str] = {}
    for path in find_example_dag_files():
        bag = parse(path)
        for error in bag.import_errors.values():
            import_errors[path.name] = error.strip().splitlines()[-1]
        for dag_id, dag in sorted(bag.dags.items()):
            dag_files[dag_id] = path
            task_ids[dag_id] = [t.task_id for t in cast("DAG", dag).topological_sort()]
    return dag_files, task_ids, import_errors


DAG_FILES, TASK_IDS, IMPORT_ERRORS = collect_corpus()
CASES = [(dag_id, task_id) for dag_id in sorted(TASK_IDS) for task_id in TASK_IDS[dag_id]]


@dataclass
class Outcome:
    dag_id: str
    task_id: str
    map_index: int
    skip_reason: str | None = None
    server: dict[str, Any] | None = None
    in_memory: dict[str, Any] | None = None
    finished_by_scheduler: bool = False
    notes: list[str] = field(default_factory=list)

    @property
    def agrees(self) -> bool:
        return self.server == self.in_memory

    def get_differing_fields(self) -> list[str]:
        server, in_memory = self.server or {}, self.in_memory or {}
        return sorted(
            key for key in server.keys() | in_memory.keys() if server.get(key) != in_memory.get(key)
        )


OUTCOMES: dict[str, dict[str, dict[int, Outcome]]] = {}


class Blocked(BaseException):
    """Raised in a task that runs longer than a unit test can wait."""


@contextlib.contextmanager
def stop_if_blocked() -> Iterator[None]:
    def interrupt(signum, frame):
        raise Blocked(f"still running after {BLOCKED_AFTER_SECONDS} s")

    previous = signal.signal(signal.SIGALRM, interrupt)
    signal.setitimer(signal.ITIMER_REAL, BLOCKED_AFTER_SECONDS)
    try:
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def is_mapped(operator: Any) -> bool:
    return isinstance(operator, MappedOperator) or operator.get_closest_mapped_task_group() is not None


def describe_error(error: BaseException) -> str:
    return f"{type(error).__name__}: {str(error).splitlines()[0] if str(error) else ''}"


def get_return_values(session, dag_run: DagRunModel, task_id: str) -> dict[int, Any]:
    values = {}
    for ti in dag_run.get_task_instances(session=session):
        if ti.task_id != task_id:
            continue
        row = session.scalar(
            select(XComModelV2).where(
                XComModelV2.task_instance_id == ti.id, XComModelV2.key == XCOM_RETURN_KEY
            )
        )
        if row is not None:
            values[ti.map_index] = deserialize(row.value)
    return values


def get_other_xcoms(session, dag_run: DagRunModel, operator: Any, return_value: Any) -> dict[str, Any]:
    """Return the XComs an unmapped task stored, except its return value and the keys ``upstream`` stores."""
    ti = dag_run.get_task_instance(operator.task_id, session=session)
    if ti is None:
        return {}
    output_keys = set(return_value) if operator.multiple_outputs and isinstance(return_value, dict) else set()
    rows = session.scalars(
        select(XComModelV2).where(XComModelV2.task_instance_id == ti.id, XComModelV2.key != XCOM_RETURN_KEY)
    )
    return {row.key: deserialize(row.value) for row in rows if row.key not in output_keys}


def get_upstream_values(session, dag_run: DagRunModel, operator: Any, notes: list[str]):
    """Return the XComs the real run stored for the direct upstream tasks, as run_task takes them."""
    upstream: dict[str, Any] = {}
    upstream_xcoms: dict[tuple[str, str], Any] = {}
    dag = operator.get_dag()
    for upstream_id in sorted(operator.upstream_task_ids):
        values = get_return_values(session, dag_run, upstream_id)
        if not is_mapped(dag.task_dict[upstream_id]):
            if -1 in values:
                upstream[upstream_id] = values[-1]
            other = get_other_xcoms(session, dag_run, dag.task_dict[upstream_id], values.get(-1))
            upstream_xcoms.update(((upstream_id, key), value) for key, value in other.items())
            continue
        indexes = sorted(
            ti.map_index
            for ti in dag_run.get_task_instances(session=session)
            if ti.task_id == upstream_id and ti.map_index >= 0
        )
        if indexes and all(index in values for index in indexes):
            upstream[upstream_id] = [values[index] for index in indexes]
        elif values:
            notes.append(f"mapped upstream {upstream_id!r} has return values for only {sorted(values)}")
    return upstream, upstream_xcoms


def project_server(
    session,
    dag_run: DagRunModel,
    *,
    ti_id,
    task_id: str,
    map_index: int,
    error: str,
    before: dict[tuple[str, int], Any],
) -> dict[str, Any]:
    session.expire_all()
    after = {(t.task_id, t.map_index): t for t in dag_run.get_task_instances(session=session)}
    ran = after[task_id, map_index]
    rows = session.scalars(select(XComModelV2).where(XComModelV2.task_instance_id == ti_id)).all()
    rendered = session.scalar(
        select(RenderedTaskInstanceFields).where(RenderedTaskInstanceFields.task_instance_id == ti_id)
    )
    trigger = session.get(Trigger, ran.trigger_id) if ran.trigger_id else None
    return {
        "state": TaskInstanceState(ran.state).value if ran.state else None,
        "xcoms": {row.key: deserialize(row.value) for row in rows},
        "exception": error,
        # Only what this task skipped: earlier tasks of the run may have skipped others already.
        "skipped": sorted(
            other
            for (other, index), ti in after.items()
            if other != task_id
            and ti.state == TaskInstanceState.SKIPPED
            and before.get((other, index)) != TaskInstanceState.SKIPPED
        ),
        "rendered_fields": rendered.rendered_fields if rendered else {},
        "rendered_map_index": ran._rendered_map_index,
        "variables": {row.key: row.val for row in session.scalars(select(Variable))},
        "trigger": (trigger.classpath, trigger.kwargs) if trigger else (None, None),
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
            )
            for event in session.scalars(
                select(AssetEvent).where(
                    AssetEvent.source_dag_id == dag_run.dag_id,
                    AssetEvent.source_run_id == dag_run.run_id,
                    AssetEvent.source_task_id == task_id,
                    AssetEvent.source_map_index == map_index,
                )
            )
        ),
    }


def project_in_memory(result) -> dict[str, Any]:
    deferral = result.deferral
    return {
        "state": result.state.value,
        "xcoms": result.xcoms,
        "exception": type(result.exception).__name__,
        "skipped": sorted(t if isinstance(t, str) else t[0] for t in result.skipped_downstream),
        "rendered_fields": result.rendered_fields,
        "rendered_map_index": result.rendered_map_index,
        "variables": result.variables,
        "trigger": (deferral.classpath, deferral.trigger_kwargs) if deferral else (None, None),
        "next": (deferral.next_method, deferral.next_kwargs) if deferral else (None, None),
        "reschedule_date": result.reschedule_date,
        "outlet_events": sorted(
            (event.name, event.uri, json.dumps(event.extra, sort_keys=True), event.source_alias_names)
            for event in result.outlet_events
        ),
    }


def run_in_memory(operator: Any, dag_run: DagRunModel, *, map_index: int, **kwargs):
    start, end = dag_run.data_interval_start, dag_run.data_interval_end
    run_values: dict[str, Any] = {
        "logical_date": dag_run.logical_date,
        "data_interval": None if start is None else (start, end),
        "run_after": dag_run.run_after,
        "conf": dag_run.conf or None,
        "run_type": DagRunType(dag_run.run_type).value,
        "partition_key": dag_run.partition_key,
    }
    kwargs = {"map_index": map_index, "connections": get_environment_connections(), **kwargs}
    with set_same_conditions(operator):
        try:
            inputs = DagRunInputs(**run_values)
            with stop_if_blocked():
                return project_in_memory(run_task(operator, dag_run=inputs, **kwargs))
        except BaseException as e:
            return {"run_task raised": describe_error(e)}


def run_on_server(
    session, dag_run: DagRunModel, ti, *, server_dag, memory_dag, scheduled_state, run_on_worker
) -> Outcome:
    outcome = Outcome(dag_run.dag_id, ti.task_id, ti.map_index)
    key = (ti.task_id, ti.map_index)
    before = {(t.task_id, t.map_index): t.state for t in dag_run.get_task_instances(session=session)}
    variables = {row.key: row.val for row in session.scalars(select(Variable))}
    upstream, upstream_xcoms = get_upstream_values(
        session, dag_run, memory_dag.task_dict[ti.task_id], outcome.notes
    )
    ti_id = ti.id
    # What an executor sends: a loop iteration carries its region, and its own map index is the public one.
    workload_ti = TIModel.model_validate(ExecuteTask.make(ti).ti.model_dump())
    if workload_ti.map_index != ti.map_index:
        outcome.notes.append(f"loop iteration {ti.map_index}, which run_task cannot be told")
    error = type(None).__name__
    if scheduled_state == TaskInstanceState.SUCCESS:
        outcome.finished_by_scheduler = True
    else:
        ti.state = TaskInstanceState.QUEUED
        session.commit()
        started = time.monotonic()
        with set_same_conditions(server_dag.task_dict[ti.task_id]):
            try:
                with stop_if_blocked():
                    error, _ = run_on_worker(ti, DAG_FILES[dag_run.dag_id], random_seed=0)
            except Blocked:
                outcome.skip_reason = (
                    f"blocked: the real run was still running after {time.monotonic() - started:.0f} s, "
                    "a sensor waiting or a task sleeping"
                )
                return outcome
    outcome.server = project_server(
        session, dag_run, ti_id=ti_id, task_id=key[0], map_index=key[1], error=error, before=before
    )
    outcome.in_memory = run_in_memory(
        memory_dag.task_dict[ti.task_id],
        dag_run,
        map_index=key[1],
        upstream=upstream or None,
        upstream_xcoms=upstream_xcoms or None,
        variables=variables or None,
    )
    return outcome


def describe_not_run(
    ti, tis: dict[tuple[str, int], Any], server_dag, not_run: dict[tuple[str, int], str]
) -> str:
    upstream_ids = server_dag.task_dict[ti.task_id].upstream_task_ids
    if stopped := sorted({task_id for task_id, _ in not_run if task_id in upstream_ids}):
        return (
            f"not reached in the real run: the harness did not run or stopped upstream {', '.join(stopped)}"
        )
    if ti.state == TaskInstanceState.SKIPPED:
        return "not run in the real run: skipped by a branch, short-circuit or trigger rule"
    if ti.state == TaskInstanceState.UPSTREAM_FAILED:
        return "not run in the real run: an upstream task failed"
    waiting = sorted(
        f"{upstream_id}={other.state or 'not run'}"
        for (upstream_id, _), other in tis.items()
        if upstream_id in upstream_ids
        and other.state not in (TaskInstanceState.SUCCESS, TaskInstanceState.SKIPPED)
    )
    return f"not reached in the real run: upstream {', '.join(waiting) or 'unknown'}"


def clean_db() -> None:
    clear_db_runs()
    clear_db_xcom()
    clear_db_assets()
    clear_db_serialized_dags()
    clear_db_dags()
    clear_db_dag_bundles()
    clear_db_variables()
    clear_db_connections(add_default_connections_back=False)


@dataclass
class Registered:
    """The corpus as the Dag processor stores it: each Dag that serializes, and the error of each that does not."""

    dags: dict[str, Any] = field(default_factory=dict)
    serialized: dict[str, Any] = field(default_factory=dict)
    errors: dict[str, str] = field(default_factory=dict)


REGISTERED: list[Registered] = []


def register_corpus(session) -> Registered:
    """
    Store every example Dag at once, as parsing the folder does.

    A Dag can read an asset another example Dag declares, so all assets must exist and be active.
    """
    if REGISTERED:
        return REGISTERED[0]
    registered = Registered()
    clean_db()
    for path in sorted(set(DAG_FILES.values())):
        for dag_id, dag in parse(path).dags.items():
            try:
                DagSerialization.to_dict(dag)
            except Exception as e:
                registered.errors[dag_id] = describe_error(e)
            else:
                registered.dags[dag_id] = dag
    for dag_id, serialized in zip(
        registered.dags, sync_dags_to_db(list(registered.dags.values()), session=session)
    ):
        registered.serialized[dag_id] = serialized
    SchedulerJobRunner._activate_referenced_assets(select(AssetModel).subquery(), session=session)
    session.commit()
    REGISTERED.append(registered)
    return registered


def run_dag(dag_id: str, session, run_on_worker) -> dict[str, dict[int, Outcome]]:
    outcomes: dict[str, dict[int, Outcome]] = {}

    def skip_all(reason: str) -> dict[str, dict[int, Outcome]]:
        for task_id in TASK_IDS[dag_id]:
            outcomes[task_id] = {-1: Outcome(dag_id, task_id, -1, skip_reason=reason)}
        return outcomes

    registered = register_corpus(session)
    if error := registered.errors.get(dag_id):
        return skip_all(f"the Dag does not serialize: {error}")
    # A TriggerDagRunOperator of an earlier Dag may have made a run with the run id this run takes.
    session.execute(delete(TaskInstance).where(TaskInstance.dag_id == dag_id))
    session.execute(delete(DagRunModel).where(DagRunModel.dag_id == dag_id))
    session.execute(delete(TaskStateStoreModel))
    session.commit()
    clear_db_variables()
    clear_db_connections(add_default_connections_back=False)
    server_dag = registered.dags[dag_id]
    serialized = registered.serialized[dag_id]
    memory_dag = parse(DAG_FILES[dag_id]).dags[dag_id]
    try:
        with time_machine.travel(NOW, tick=False):
            params = TriggerDAGRunPostBody(logical_date=LOGICAL_DATE).validate_context(serialized)
            dag_run = serialized.create_dagrun(
                run_id=params["run_id"],
                logical_date=params["logical_date"],
                data_interval=params["data_interval"],
                run_after=params["run_after"],
                conf=params["conf"],
                run_type=DagRunType.MANUAL,
                triggered_by=DagRunTriggeredByType.REST_API,
                # The scheduler starts a queued manual run at once.
                state=DagRunState.RUNNING,
                start_date=NOW,
                session=session,
            )
        session.commit()
    except Exception as e:
        session.rollback()
        return skip_all(f"the real run cannot be created: {describe_error(e)}")

    not_run: dict[tuple[str, int], str] = {}
    while True:
        dag_run.dag = serialized
        states = get_states(session, dag_run)
        with time_machine.travel(NOW, tick=False):
            schedulable, _ = dag_run.update_state(session=session, execute_callbacks=False)
        session.commit()
        ready = []
        for ti in schedulable:
            key = (ti.task_id, ti.map_index)
            if key in not_run:
                continue
            if reason := get_static_skip_reason(dag_id, server_dag.task_dict[ti.task_id]):
                not_run[key] = reason
                continue
            ready.append(ti)
        if not ready:
            # The scheduler skips a task whose upstream tasks were all skipped one level per pass.
            if get_states(session, dag_run) == states:
                break
            continue
        keys = {(ti.task_id, ti.map_index) for ti in ready}
        with time_machine.travel(NOW, tick=False):
            dag_run.schedule_tis(ready, session=session)
        session.commit()
        # schedule_tis sets the try number with a bulk update, so the loaded task instances still hold 0.
        session.expire_all()
        order = {task_id: position for position, task_id in enumerate(TASK_IDS[dag_id])}
        scheduled = sorted(
            (ti for ti in dag_run.get_task_instances(session=session) if (ti.task_id, ti.map_index) in keys),
            key=lambda ti: (order[ti.task_id], ti.map_index),
        )
        for ti in scheduled:
            outcome = run_on_server(
                session,
                dag_run,
                ti,
                server_dag=server_dag,
                memory_dag=memory_dag,
                scheduled_state=ti.state,
                run_on_worker=run_on_worker,
            )
            outcomes.setdefault(ti.task_id, {})[ti.map_index] = outcome
            if outcome.skip_reason:
                not_run[ti.task_id, ti.map_index] = outcome.skip_reason
        session.expire_all()

    tis = {(ti.task_id, ti.map_index): ti for ti in dag_run.get_task_instances(session=session)}
    for key, ti in tis.items():
        if ti.task_id in outcomes and ti.map_index in outcomes[ti.task_id]:
            continue
        reason = not_run.get(key) or describe_not_run(ti, tis, server_dag, not_run)
        outcomes.setdefault(ti.task_id, {})[ti.map_index] = Outcome(dag_id, *key, skip_reason=reason)
    return outcomes


def get_outcomes(dag_id: str, session, run_on_worker) -> dict[str, dict[int, Outcome]]:
    if dag_id not in OUTCOMES:
        OUTCOMES[dag_id] = run_dag(dag_id, session, run_on_worker)
    return OUTCOMES[dag_id]


def build_report() -> list[str]:
    every = [o for tasks in OUTCOMES.values() for indexes in tasks.values() for o in indexes.values()]
    compared = [o for o in every if not o.skip_reason]
    agree = [o for o in compared if o.agrees]
    by_scheduler = [o for o in agree if o.finished_by_scheduler]
    lines = [
        "",
        f"run_task corpus: {len(agree)} agree / {len(compared)} compared / "
        f"{len(every) - len(compared)} skipped "
        f"({len(by_scheduler)} of the agreeing tasks are ones the scheduler finished without a worker)",
    ]
    for o in compared:
        if o.agrees:
            continue
        lines.append(f"MISMATCH {o.dag_id}.{o.task_id}[{o.map_index}] {o.notes or ''}")
        if raised := (o.in_memory or {}).get("run_task raised"):
            server = o.server or {}
            lines.append(f"    run_task raised {raised!r:.300}")
            lines.append(f"    server: state={server.get('state')} exception={server.get('exception')}")
            continue
        for name in o.get_differing_fields():
            lines.append(f"    {name}: in-memory={(o.in_memory or {}).get(name)!r:.300}")
            lines.append(f"    {name}:    server={(o.server or {}).get(name)!r:.300}")
    for o in every:
        if o.skip_reason:
            lines.append(f"SKIP {o.dag_id}.{o.task_id}[{o.map_index}]: {o.skip_reason}")
    for name, error in sorted(IMPORT_ERRORS.items()):
        lines.append(f"SKIP file {name}: does not import: {error}")
    return lines


@pytest.fixture(scope="module", autouse=True)
def _report(request):
    yield
    if path := os.environ.get("RUN_TASK_CORPUS_REPORT"):
        every = [asdict(o) for tasks in OUTCOMES.values() for idx in tasks.values() for o in idx.values()]
        Path(path).write_text(json.dumps({"outcomes": every, "import_errors": IMPORT_ERRORS}, default=repr))
    reporter = request.config.pluginmanager.get_plugin("terminalreporter")
    capture = request.config.pluginmanager.get_plugin("capturemanager")
    if reporter is not None and capture is not None:
        with capture.global_and_fixture_disabled():
            for line in build_report():
                reporter.write_line(line)
    clean_db()


PARSED_AGAIN_WHEN_THE_TASK_RUNS = (
    "the Dag file sets target_time from the clock when it is parsed: a worker parses it again when the "
    "task runs, and run_task runs the task object it is given, which this test parsed with the clock "
    "stopped at NOW, while the clock of a sensor's run moves"
)

KNOWN_DIFFERENCES: dict[tuple[str, str, str], str] = {
    ("example_sensors", "fire_immediately_async", "trigger"): PARSED_AGAIN_WHEN_THE_TASK_RUNS,
    (
        "example_sensors",
        "timeout_after_second_date_in_the_future_async",
        "trigger",
    ): PARSED_AGAIN_WHEN_THE_TASK_RUNS,
}


class KnownDifference(AssertionError):
    """The results differ in exactly the fields that ``KNOWN_DIFFERENCES`` lists for the task."""


def get_known_fields(dag_id: str, task_id: str) -> dict[str, str]:
    return {
        field: reason
        for (known_dag_id, known_task_id, field), reason in KNOWN_DIFFERENCES.items()
        if (known_dag_id, known_task_id) == (dag_id, task_id)
    }


def mark_known_differences(dag_id: str, task_id: str):
    """
    Expect a task with known differences to fail with ``KnownDifference`` only.

    The mark is strict: once a listed difference is gone the test fails until its entry is removed,
    and any other difference fails it as well.
    """
    if not (known := get_known_fields(dag_id, task_id)):
        return pytest.param(dag_id, task_id, id=f"{dag_id}.{task_id}")
    reason = "; ".join(f"{field}: {reason}" for field, reason in known.items())
    marks = pytest.mark.xfail(reason=reason, raises=KnownDifference, strict=True)
    return pytest.param(dag_id, task_id, id=f"{dag_id}.{task_id}", marks=marks)


def check(outcome: Outcome) -> None:
    if outcome.skip_reason:
        pytest.skip(outcome.skip_reason)
    differing = outcome.get_differing_fields()
    if differing and differing == sorted(get_known_fields(outcome.dag_id, outcome.task_id)):
        raise KnownDifference(differing)
    assert outcome.in_memory == outcome.server, outcome.notes


@pytest.mark.parametrize(("dag_id", "task_id"), [mark_known_differences(*case) for case in CASES])
def test_run_task_matches_real_run(dag_id, task_id, session, subtests, run_on_worker):
    outcomes = get_outcomes(dag_id, session, run_on_worker).get(task_id)
    if not outcomes:
        pytest.skip("the real run has no task instance for it")
    if list(outcomes) == [-1]:
        check(outcomes[-1])
        return
    for map_index, outcome in sorted(outcomes.items()):
        with subtests.test(map_index=map_index):
            check(outcome)
