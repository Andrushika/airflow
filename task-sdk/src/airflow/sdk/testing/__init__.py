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
Run one task for real in a test, without a metadata database.

.. note:: |experimental|
"""

from __future__ import annotations

import contextlib
import copy
import itertools
import json
import math
import os
import sys
import threading
import warnings
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence, Set, Sized
from datetime import datetime, timedelta
from pathlib import Path
from types import FrameType, SimpleNamespace
from typing import TYPE_CHECKING, Any, Literal, cast

import attrs
import jinja2
import structlog
from uuid6 import uuid7

from airflow.sdk import timezone
from airflow.sdk._shared.configuration.parser import CUSTOM_BACKEND_CONFIG_KEYS
from airflow.sdk._shared.listeners.listener import ListenerManager
from airflow.sdk._shared.listeners.spec import lifecycle, taskinstance
from airflow.sdk._shared.observability.metrics import stats
from airflow.sdk._shared.observability.metrics.base_stats_logger import NoStatsLogger
from airflow.sdk._shared.secrets_masker import SecretsMasker, _secrets_masker
from airflow.sdk.api._in_memory import get_reserved_xcom_key_error
from airflow.sdk.api.datamodels._generated import (
    AssetEventDagRunReference,
    AssetReferenceAssetEventDagRun,
    ConnectionResponse,
    DagRun,
    DagRunState,
    DagRunType,
    PrevSuccessfulDagRunResponse,
    TaskInstance,
    TaskInstanceState,
    TIDeferredStatePayload,
    TIRescheduleStatePayload,
    TIRunContext,
    TISuccessStatePayload,
)
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.bases.xcom import XComCoordinate
from airflow.sdk.configuration import clear_secrets_backends_cache
from airflow.sdk.definitions._internal.expandinput import DictOfListsExpandInput
from airflow.sdk.definitions._internal.loop import get_enclosing_loop
from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet
from airflow.sdk.definitions.asset import AssetRef
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.timetables.assets import (
    AssetAndTimeSchedule,
    AssetOrTimeSchedule,
    AssetTriggeredTimetable,
    PartitionedAssetTimetable,
    PartitionedAtRuntime,
)
from airflow.sdk.definitions.timetables.events import EventsTimetable
from airflow.sdk.definitions.timetables.interval import DeltaDataIntervalTimetable
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import (
    CronPartitionTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
    MultipleCronTriggerTimetable,
)
from airflow.sdk.definitions.xcom_arg import PlainXComArg, XComArg
from airflow.sdk.execution_time.cache import SecretCache
from airflow.sdk.execution_time.comms import XComResult
from airflow.sdk.execution_time.sentry.noop import NoopSentry
from airflow.sdk.execution_time.supervisor import allow_declared_deserialization_classes, run_task_in_process
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize, serialize
from airflow.sdk.testing._execution_api import RunTaskExecutionAPI

if TYPE_CHECKING:
    from airflow.sdk import DAG, Asset, Connection
    from airflow.sdk.definitions._internal.expandinput import ExpandInput
    from airflow.sdk.definitions.param import ParamsDict

__all__ = [
    "AssetEventRecord",
    "DagRunInputs",
    "DeferralRecord",
    "TaskTestResult",
    "TriggeredDagRunRecord",
    "run_task",
]

log = structlog.get_logger(logger_name=__name__)

# The names airflow-core's EnvironmentVariablesBackend reads, followed by the upper-cased key.
_VARIABLE_ENV_PREFIX = "AIRFLOW_VAR_"
_CONNECTION_ENV_PREFIX = "AIRFLOW_CONN_"
# The config options that name the custom secrets backend a worker puts first in its search path.
_SECRETS_BACKEND_ENV_OPTIONS = tuple(
    f"AIRFLOW__{section.upper()}__{key.upper()}" for section, key in CUSTOM_BACKEND_CONFIG_KEYS.values()
)
# The Dag that a task in no Dag runs in.
_NO_DAG_ID = "run_task"
_PREVIOUS_SUCCESS_KEYS = frozenset(PrevSuccessfulDagRunResponse.model_fields)
_Launch = Callable[[TaskInstance, BaseOperator | MappedOperator, RunTaskExecutionAPI], BaseException | None]


@attrs.define(frozen=True)
class AssetEventRecord:
    """
    An asset event the run records for a task that succeeded.

    .. note:: |experimental|

    :param name: The name of the asset.
    :param uri: The URI of the asset.
    :param extra: The ``extra`` of the event.
    :param source_alias_names: The asset aliases the task sent the event through, if any.
    :param partition_key: The partition key of the event: the one the task gave it, else that of the run.
    """

    name: str
    uri: str
    extra: dict[str, Any]
    source_alias_names: tuple[str, ...] = ()
    partition_key: str | None = None


@attrs.define(frozen=True)
class TriggeredDagRunRecord:
    """
    A Dag run the task asked Airflow to create.

    .. note:: |experimental|

    :param dag_id: The Dag of the run.
    :param run_id: The run id of the run.
    :param logical_date: The logical date the task gave the run, if any.
    :param run_after: The date the task gave the run to start after, if any.
    :param conf: The ``conf`` of the run.
    :param reset_dag_run: Whether the task asked to clear the run if it exists already.
    :param note: The note the task gave the run, if any.
    """

    dag_id: str
    run_id: str
    logical_date: datetime | None = None
    run_after: datetime | None = None
    conf: dict[str, Any] = attrs.field(factory=dict)
    reset_dag_run: bool = False
    note: str | None = None


@attrs.define(frozen=True)
class DeferralRecord:
    """
    The deferral a task asked for, with the field names of the request the task sends Airflow.

    .. note:: |experimental|

    :param classpath: The class of the trigger the task deferred to.
    :param trigger_kwargs: The keyword arguments of that trigger.
    :param trigger_timeout: The ``timeout`` the task gave the deferral, if it gave one. When it passes
        before the trigger fires, Airflow fails the task instance.
    :param next_method: The method the task resumes with after the trigger fires.
    :param next_kwargs: The keyword arguments the task resumes with.
    """

    classpath: str
    trigger_kwargs: dict[str, Any]
    trigger_timeout: timedelta | None
    next_method: str
    next_kwargs: dict[str, Any]


@attrs.define(frozen=True)
class TaskTestResult:
    """
    What happened when ``run_task`` ran a task.

    .. note:: |experimental|

    :param state: The state the task instance ended this try in.
    :param task_id: The task that ran.
    :param map_index: The map index that ran.
    :param try_number: The try that ran.
    :param return_value: The return value the task stored as an XCom, if any.
    :param xcoms: Every XCom the task instance stored, by key.
    :param exception: The exception that made the task fail, if any.
    :param rendered_fields: The template fields of the task after rendering, by field name.
    :param rendered_map_index: The rendered ``map_index_template`` of the task instance, if it has one.
    :param skipped_downstream: The task ids of the downstream tasks the task asked Airflow to skip, in
        the order the task sent them. A mapped instance of a branch or short-circuit task sends no
        request, so the list is empty.
    :param outlet_events: The asset events the run records for the task: one for each asset in its
        ``outlets``, with the ``extra`` the task set, and those the task sent through an alias.
    :param variables: Every Variable after the run, by key.
    :param triggered_dag_runs: The Dag runs the task asked Airflow to create, in order, whatever state
        the task ended in. A real server refuses a request when the Dag does not exist, has import errors,
        does not allow runs that a task triggers or rejects the run id, logical date or conf, or when a
        run with that run id exists from before. ``run_task`` cannot see these cases, so it records each
        request as if none of them holds.
    :param deferral: The deferral the task asked for, if it deferred. ``resume`` runs the rest of the task.
    :param reschedule_date: When a sensor in reschedule mode asked to run again, if it did.
    :param missing_inputs: Each Variable, Connection and XCom of another task that the task asked for in this
        call and did not find, as the input of ``run_task`` that gives it, such as ``"variables['region']"``.
        A read with a default counts.
    """

    state: TaskInstanceState
    task_id: str
    map_index: int = -1
    try_number: int = 1
    return_value: Any = None
    xcoms: dict[str, Any] = attrs.field(factory=dict)
    exception: BaseException | None = None
    rendered_fields: dict[str, Any] = attrs.field(factory=dict)
    rendered_map_index: str | None = None
    skipped_downstream: list[str] = attrs.field(factory=list)
    outlet_events: list[AssetEventRecord] = attrs.field(factory=list)
    variables: dict[str, str] = attrs.field(factory=dict)
    triggered_dag_runs: list[TriggeredDagRunRecord] = attrs.field(factory=list)
    deferral: DeferralRecord | None = None
    reschedule_date: datetime | None = None
    missing_inputs: list[str] = attrs.field(factory=list)
    _attempt: _Attempt | None = attrs.field(default=None, repr=False, eq=False, alias="_attempt")

    def resume(self, *, event: Any = None) -> TaskTestResult:
        """
        Run the rest of a task that deferred, as when its trigger fires, and return the new result.

        The task continues the same try with the method that its deferral names. It has the inputs and the
        ``run_callbacks`` of the call that gave this result, and what it stored before. This result does not
        change, so it can be resumed again with another event.

        :param event: The payload of the event that the trigger fires. If not given, it is ``None``.
        """
        return _resume_task(self, _run_in_this_process, event)


@attrs.define(frozen=True, kw_only=True)
class DagRunInputs:
    """
    The Dag run that ``run_task`` runs the task in.

    Building it checks the values against each other and raises ``ValueError`` for a run Airflow
    cannot create, such as an asset-triggered run without ``triggering_asset_events``. ``run_task``
    checks the rest against the Dag. A date that is not given is resolved each time ``run_task`` is
    called, so one ``DagRunInputs`` can serve many calls.

    .. note:: |experimental|

    :param logical_date: The run's logical date. ``None`` is a run without one. If not given, it is
        now, or ``None`` for a run that asset events triggered.
    :param data_interval: The run's data interval. If not given, a manual run gets the interval
        Airflow gives a run triggered with this logical date, which ``run_task`` works out as
        airflow-core does. Give it for a ``CronDataIntervalTimetable``, a custom timetable, or a
        scheduled or backfill run of a Dag with a schedule. Otherwise ``run_task`` raises
        ``ValueError``.
    :param run_after: When the run is due. If not given, it is now. The run id is made from it.
    :param run_type: The type of the run. If not given, it is ``asset_triggered`` when
        ``triggering_asset_events`` is given, else ``manual``. An asset-triggered run needs
        ``triggering_asset_events``.
    :param conf: The Dag run's ``conf``.
    :param partition_key: The run's partition key, passed to the task as given. airflow-core
        checks it against the Dag when it creates a real run; ``run_task`` does not. The run's
        ``partition_date`` is not set: only airflow-core decodes it from the key.
    :param triggering_asset_events: The ``extra`` of each asset event that triggered the run.
    """

    logical_date: datetime | None | ArgNotSet = NOTSET
    data_interval: tuple[datetime, datetime] | None = None
    run_after: datetime | None = None
    run_type: Literal["manual", "scheduled", "backfill", "asset_triggered"] | None = None
    conf: Mapping[str, Any] | None = None
    partition_key: str | None = None
    triggering_asset_events: Mapping[Asset, Sequence[Mapping[str, Any]]] | None = None

    def __attrs_post_init__(self) -> None:
        events = self.triggering_asset_events or {}
        if no_events := [asset.name for asset, extras in events.items() if not extras]:
            raise ValueError(f"triggering_asset_events has no event for {no_events}")
        run_type = self._get_run_type()
        asset_triggered = run_type == DagRunType.ASSET_TRIGGERED
        has_no_logical_date = self.logical_date is None or (
            isinstance(self.logical_date, ArgNotSet) and asset_triggered
        )
        if has_no_logical_date and self.data_interval is not None:
            raise ValueError("A run with no logical date has no data interval, as Airflow creates it.")
        if asset_triggered and not events:
            raise ValueError("An asset-triggered run needs triggering_asset_events")

    def _get_run_type(self) -> DagRunType:
        if self.run_type is not None:
            return DagRunType(self.run_type)
        return DagRunType.ASSET_TRIGGERED if self.triggering_asset_events else DagRunType.MANUAL


def run_task(
    task: BaseOperator | MappedOperator | XComArg,
    *,
    upstream: Mapping[str, Any] | None = None,
    upstream_xcoms: Mapping[tuple[str, str], Any] | None = None,
    variables: Mapping[str, str | dict | list] | None = None,
    connections: Iterable[Connection] = (),
    dag_run: DagRunInputs | None = None,
    previous_success: Mapping[str, datetime] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    run_callbacks: bool = False,
) -> TaskTestResult:
    """
    Run one try of one task instance through the real Task SDK runner, answering its requests in memory.

    The task renders its templates, pulls XComs, reads Variables and Connections and stores its
    results as it does in a Dag run, but no metadata database, scheduler or API server is
    involved. A request the in-memory API does not support raises ``NotImplementedError``.

    Variables and Connections come from the arguments only: during the call the ``AIRFLOW_VAR_*`` and
    ``AIRFLOW_CONN_*`` environment variables are removed and a configured secrets backend is turned
    off, also for a process the task starts. A custom XCom backend that reads a Variable or Connection
    as ``run_task`` stores the upstream values or loads the results, outside the task, finds none. If
    the task asks for a Variable or Connection that only such an environment variable holds,
    ``run_task`` logs a warning that names the environment variable. The result is the same as
    without it.

    ``run_task`` notifies nobody of the run. It leaves out the callbacks of the task, its failure and retry
    emails and the listeners unless ``run_callbacks`` is set, and it always leaves out the metrics of Airflow
    and Sentry. What the code of the task does itself, such as a request to another system, is real.

    After the call, ``os.environ`` and the working directory are as before it.

    Call it from the main thread: the task runner installs a signal handler.

    .. note:: |experimental|

    :param task: The operator, mapped operator, or the result of calling a ``@task`` function. A task that
        is in no Dag runs in an empty Dag, ``run_task``, whose file is the test file, also when a helper in
        another file makes the call. If no function of the test file is in the call, it is the file of the
        caller.
    :param upstream: The return value the task receives from each upstream task, by task id. The upstream
        task does not run, and its settings are not checked. For a mapped upstream task, or one in
        a mapped task group, give a list with one return value per map index. For a task with
        ``multiple_outputs``, each key of its dict is stored too. Each XCom the arguments of the task
        take must be given, also when its value is ``None``: a return value here, another key here
        through ``multiple_outputs`` or in ``upstream_xcoms``.
    :param upstream_xcoms: Other XComs of upstream tasks, as ``{(task_id, key): value}``. The task
        must not be mapped, and the key must not be ``return_value``: that is the value in
        ``upstream``.
    :param variables: Variable values, by key. A dict or list is stored as JSON.
    :param connections: Connections the task can look up by ``conn_id``.
    :param dag_run: The Dag run the task runs in. If not given, it is ``DagRunInputs()``.
    :param previous_success: The latest earlier run of the Dag that succeeded, as its
        ``data_interval_start``, ``data_interval_end``, ``start_date`` and ``end_date``. If not given,
        there is no such run.
    :param map_index: The map index of the task instance to run, for a mapped task or a task in a
        mapped task group. When ``run_task`` knows the number of instances, it must be below that number.
    :param try_number: The attempt to run, which decides between ``up_for_retry`` and ``failed``.
    :param run_callbacks: Whether to run the ``on_*_callback`` functions of the task, to send its failure and
        retry emails and to call the listeners.
    """
    operator = _get_operator(task)
    with _put_in_a_dag(operator, _find_test_file(sys._getframe(1))):
        return _run_task(
            operator,
            _run_in_this_process,
            upstream=upstream,
            upstream_xcoms=upstream_xcoms,
            variables=variables,
            connections=connections,
            dag_run=dag_run,
            previous_success=previous_success,
            map_index=map_index,
            try_number=try_number,
            run_callbacks=run_callbacks,
        )


def _get_operator(task: BaseOperator | MappedOperator | XComArg) -> BaseOperator | MappedOperator:
    if isinstance(task, PlainXComArg):
        return task.operator
    if isinstance(task, (BaseOperator, MappedOperator)):
        return task
    raise TypeError(
        "run_task takes an operator, a mapped operator or the result of calling a @task function, "
        f"got {type(task).__name__}"
    )


def _find_test_file(caller: FrameType) -> str:
    """Return the file of the test that pytest runs, if it led to this call, else the file of the caller."""
    # Such as "tests/test_etl.py::test_query[a::b] (call)", with a path from the root folder of pytest.
    test_path = os.environ.get("PYTEST_CURRENT_TEST", "").partition("::")[0]
    parts = Path(test_path).parts
    frame: FrameType | None = caller
    while frame is not None:
        if Path(frame.f_code.co_filename).parts[-len(parts) :] == parts:
            return frame.f_code.co_filename
        frame = frame.f_back
    return caller.f_code.co_filename


@contextlib.contextmanager
def _put_in_a_dag(operator: BaseOperator | MappedOperator, file: str) -> Iterator[None]:
    """Put a task that is in no Dag in one for this call. A template file is found next to ``file``."""
    from airflow.sdk import DAG

    if operator.get_dag() is not None:
        yield
        return
    dag = DAG(_NO_DAG_ID, schedule=None)
    dag.fileloc = file
    if isinstance(operator, MappedOperator):
        operator.dag = dag
    try:
        dag.add_task(operator)
        yield
    finally:
        if isinstance(operator, MappedOperator):
            operator.dag = operator.task_group = None
        else:
            operator._dag = operator.task_group = None


def _run_in_this_process(
    ti: TaskInstance, operator: BaseOperator | MappedOperator, api: RunTaskExecutionAPI
) -> BaseException | None:
    """Run the task instance in this process, and return the exception the task raised, if any."""
    return run_task_in_process(ti=ti, task=operator, client=api.build_client()).error


@attrs.define(frozen=True)
class _Attempt:
    """
    A try of a task instance. ``TaskTestResult.resume`` continues the try of a task that deferred.

    :param operator: The task.
    :param dag_file: The file of its Dag.
    :param ti: The task instance.
    :param api: The API that answers its requests.
    :param finished: The tasks whose return values the test gives.
    :param run_callbacks: Whether the try notifies anyone.
    """

    operator: BaseOperator | MappedOperator
    dag_file: str
    ti: TaskInstance
    api: RunTaskExecutionAPI
    finished: frozenset[str]
    run_callbacks: bool


def _run_task(
    task: BaseOperator | MappedOperator | XComArg,
    launch: _Launch,
    **inputs: Any,
) -> TaskTestResult:
    """Run the task instance as ``run_task`` does, started by ``launch``."""
    operator = _get_operator(task)
    attempt, upstream_xcoms = _create_attempt(operator, cast("DAG", operator.get_dag()), **inputs)
    return _run_attempt(attempt, launch, upstream_xcoms)


def _resume_task(
    first: TaskTestResult,
    launch: _Launch,
    event: Any,
) -> TaskTestResult:
    """Run the rest of the try that ``first`` left at a deferral, started by ``launch``."""
    attempt = first._attempt
    if attempt is None or first.deferral is None:
        raise ValueError(
            f"Task {first.task_id!r} cannot resume, because it did not defer: "
            f"it ended in state {first.state.value!r}"
        )
    next_kwargs = cast("dict", serialize({**first.deferral.next_kwargs, "event": event}))
    api = attempt.api.build_resumed(first.deferral.next_method, next_kwargs)
    with _put_in_a_dag(attempt.operator, attempt.dag_file):
        return _run_attempt(attrs.evolve(attempt, api=api), launch, {})


def _run_attempt(
    attempt: _Attempt,
    launch: _Launch,
    upstream_xcoms: Mapping[tuple[str, int, str], Any],
) -> TaskTestResult:
    """
    Store the XComs, run the task instance, and read the result from the API.

    ``launch`` starts the task instance with a client of the in-memory API, waits for it to end, and
    returns the exception the task raised. No request carries that exception, so a launcher that runs the
    task in another process returns None.
    """
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("run_task must be called from the main thread")
    operator, ti, api = attempt.operator, attempt.ti, attempt.api
    dag = cast("DAG", operator.get_dag())
    try:
        with _restore_secrets_masker(), _isolate_environment() as removed_environment_variables:
            for (task_id, index, key), value in upstream_xcoms.items():
                coordinate = XComCoordinate(dag_id=ti.dag_id, run_id=ti.run_id, task_id=task_id)
                api.xcoms[ti.dag_id, ti.run_id, task_id, key, index] = XCom._store(
                    coordinate, index, key, value
                )
            with _notify_nobody(attempt.run_callbacks):
                exception = launch(ti, operator, api)
            update = api.state_updates[-1]
            try:
                # The classes a downstream task of the Dag can load the results with.
                with allow_declared_deserialization_classes(dag):
                    xcoms = {
                        key: XCom._load(XComResult(key=key, value=value))
                        for (*coordinate, key, index), value in api.xcoms.items()
                        if (*coordinate, index) == (ti.dag_id, ti.run_id, ti.task_id, ti.map_index)
                    }
                    deferral = _build_deferral(update) if isinstance(update, TIDeferredStatePayload) else None
            except ImportError as error:
                raise ImportError(
                    f"Task {operator.task_id!r} ended in state {TaskInstanceState(update.state).value!r}. "
                    "run_task cannot read a value the task stored, and a real run cannot load it either, "
                    f"unless [core] allowed_deserialization_classes names its class: {error}"
                ) from error
    except Exception:
        # A refused request can make a later step fail. Name the request, which is the cause.
        api.raise_if_refused()
        raise
    api.raise_if_refused(exception)
    if isinstance(exception, jinja2.TemplateNotFound) and dag.dag_id == _NO_DAG_ID:
        # The repr, which a failed assertion shows, has only the name of the file.
        exception.message = (
            f"{exception.message}. Put the task in a Dag to look in the folders of its template_searchpath."
        )
        exception.args = (exception.message,)

    _warn_of_ignored_environment_variables(operator.task_id, api, removed_environment_variables)
    missing_xcoms = _find_missing_xcoms(operator.task_id, api, attempt.finished)
    if missing_xcoms:
        unknown = sorted({task_id for _, _, task_id, _, _ in api.missing_xcoms} - dag.task_dict.keys())
        warnings.warn(
            f"Task {operator.task_id!r} pulled XComs that the test did not give, so it got the default of "
            f"each pull: {', '.join(missing_xcoms)}. "
            + (
                f"Dag {dag.dag_id!r} has no task {', '.join(map(repr, unknown))}."
                if unknown
                else "Give each to run_task, also when its value is None."
            ),
            stacklevel=4,
        )
    return TaskTestResult(
        state=TaskInstanceState(update.state),
        task_id=ti.task_id,
        map_index=cast("int", ti.map_index),
        try_number=ti.try_number,
        return_value=xcoms.get(XCom.XCOM_RETURN_KEY),
        xcoms=xcoms,
        exception=exception,
        rendered_fields=api.rendered_fields or {},
        rendered_map_index=api.rendered_map_index,
        skipped_downstream=list(
            dict.fromkeys(
                skipped if isinstance(skipped, str) else skipped[0] for skipped in api.skipped_downstream
            )
        ),
        outlet_events=(
            _build_asset_events(update, api.run_context.dag_run.partition_key)
            if isinstance(update, TISuccessStatePayload)
            else []
        ),
        variables=dict(api.variables),
        triggered_dag_runs=[
            TriggeredDagRunRecord(
                dag_id=dag_id,
                run_id=run_id,
                logical_date=payload.logical_date,
                run_after=payload.run_after,
                conf=payload.conf or {},
                reset_dag_run=bool(payload.reset_dag_run),
                note=payload.note,
            )
            for dag_id, run_id, payload in api.triggered_dag_runs
        ],
        deferral=deferral,
        reschedule_date=update.reschedule_date if isinstance(update, TIRescheduleStatePayload) else None,
        missing_inputs=[
            *missing_xcoms,
            *(f"variables[{key!r}]" for key in sorted(api.missing_variables)),
            *(f"connections[{conn_id!r}]" for conn_id in sorted(api.missing_connections)),
        ],
        _attempt=attempt if deferral else None,
    )


def _build_deferral(update: TIDeferredStatePayload) -> DeferralRecord:
    return DeferralRecord(
        classpath=update.classpath,
        trigger_kwargs=cast("dict[str, Any]", deserialize(cast("dict", update.trigger_kwargs or {}))),
        trigger_timeout=update.trigger_timeout,
        next_method=update.next_method,
        next_kwargs=cast("dict[str, Any]", deserialize(update.next_kwargs or {})),
    )


def _create_attempt(
    operator: BaseOperator | MappedOperator,
    dag: DAG,
    *,
    upstream: Mapping[str, Any] | None = None,
    upstream_xcoms: Mapping[tuple[str, str], Any] | None = None,
    variables: Mapping[str, str | dict | list] | None = None,
    connections: Iterable[Connection] = (),
    dag_run: DagRunInputs | None = None,
    previous_success: Mapping[str, datetime] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    run_callbacks: bool = False,
) -> tuple[_Attempt, Mapping[tuple[str, int, str], Any]]:
    """Return a new try in the run that the inputs describe, and the XComs to store before it starts."""
    if dag_run is None:
        dag_run = DagRunInputs()
    connections = list(connections)
    _validate_conf_against_dag_params(dag, dag_run.conf or {})
    _check_arguments(
        operator,
        dag,
        upstream=upstream or {},
        upstream_xcoms=upstream_xcoms or {},
        connections=connections,
        previous_success=previous_success or {},
        map_index=map_index,
        try_number=try_number,
    )
    stored_variables = _serialize_variables(variables or {})
    state = _build_run_state(dag, upstream or {}, upstream_xcoms or {})
    _check_task_instance(operator, state, map_index)

    now = timezone.utcnow()
    events = [
        AssetEventDagRunReference(
            asset=AssetReferenceAssetEventDagRun(name=asset.name, uri=asset.uri, extra=asset.extra),
            extra=dict(extra),
            source_task_id=None,
            source_dag_id=None,
            source_run_id=None,
            source_map_index=None,
            source_aliases=[],
            timestamp=now,
        )
        for asset, extras in (dag_run.triggering_asset_events or {}).items()
        for extra in extras
    ]
    dag_run_type = dag_run._get_run_type()
    logical_date = dag_run.logical_date
    if isinstance(logical_date, ArgNotSet):
        logical_date = None if dag_run_type == DagRunType.ASSET_TRIGGERED else now
    # The server sends every date in UTC, so a test date in another zone must not change ds or ts.
    logical_date = timezone.convert_to_utc(logical_date)
    data_interval = dag_run.data_interval
    if logical_date is not None and data_interval is None:
        if dag_run_type != DagRunType.MANUAL and type(dag.timetable) is not NullTimetable:
            raise ValueError(
                f"Dag {dag.dag_id!r} has a schedule, and run_task works out the data interval of a "
                f"manual run only, not of a {dag_run_type.value!r} run. "
                "Pass data_interval=(start, end) to DagRunInputs."
            )
        data_interval = _infer_manual_data_interval(dag.timetable, logical_date)
    interval_start, interval_end = (timezone.convert_to_utc(date) for date in data_interval or (None, None))
    run_after = now if dag_run.run_after is None else timezone.convert_to_utc(dag_run.run_after)
    run = DagRun(
        dag_id=operator.dag_id,
        run_id=f"{dag_run_type.value}__{run_after.isoformat()}",
        logical_date=logical_date,
        data_interval_start=interval_start,
        data_interval_end=interval_end,
        run_after=run_after,
        start_date=now,
        end_date=None,
        run_type=dag_run_type,
        state=DagRunState.RUNNING,
        conf=dict(dag_run.conf or {}),
        consumed_asset_events=events,
        partition_key=dag_run.partition_key,
    )
    max_tries = operator.retries or 0
    run_context = TIRunContext(
        dag_run=run, max_tries=max_tries, should_retry=try_number <= max_tries, multi_team=False
    )
    api = RunTaskExecutionAPI(
        run_context, task_id=operator.task_id, map_index=map_index, map_indexes=state.task_instances
    )
    api.variables.update(stored_variables)
    api.previous_success = PrevSuccessfulDagRunResponse(
        **{key: timezone.convert_to_utc(date) for key, date in (previous_success or {}).items()}
    )
    for conn in connections:
        api.connections[conn.conn_id] = ConnectionResponse.model_validate(attrs.asdict(conn))

    ti = TaskInstance(
        id=uuid7(),
        task_id=operator.task_id,
        dag_id=operator.dag_id,
        run_id=run.run_id,
        try_number=try_number,
        map_index=map_index,
        dag_version_id=uuid7(),
        queue=operator.queue,
    )
    attempt = _Attempt(
        operator=operator,
        dag_file=dag.fileloc,
        ti=ti,
        api=api,
        finished=state.finished,
        run_callbacks=run_callbacks,
    )
    return attempt, state.xcoms


def _infer_manual_data_interval(timetable: object, logical_date: datetime) -> tuple[datetime, datetime]:
    """
    Return the data interval airflow-core gives a run triggered with ``logical_date``.

    Each branch repeats the ``infer_manual_data_interval`` of an airflow-core timetable, and airflow-core's
    contract test compares the result with a run its REST API triggers. The exact type picks the branch, as
    a subclass can compute the interval in another way.
    """
    if type(timetable) in (
        NullTimetable,
        OnceTimetable,
        ContinuousTimetable,
        AssetTriggeredTimetable,
        PartitionedAtRuntime,
        PartitionedAssetTimetable,
    ):
        return logical_date, logical_date
    if (
        type(timetable) is CronTriggerTimetable
        or type(timetable) is DeltaTriggerTimetable
        or type(timetable) is CronPartitionTimetable
    ):
        return logical_date - timetable.interval, logical_date
    if type(timetable) is DeltaDataIntervalTimetable:
        return logical_date - timetable.delta, logical_date
    if type(timetable) is EventsTimetable:
        return _infer_events_interval(timetable, logical_date)
    if type(timetable) is AssetOrTimeSchedule or type(timetable) is AssetAndTimeSchedule:
        return _infer_manual_data_interval(timetable.timetable, logical_date)
    if type(timetable) is MultipleCronTriggerTimetable:
        return min(
            (_infer_manual_data_interval(t, logical_date) for t in timetable.timetables),
            key=lambda interval: interval[0],
        )
    raise ValueError(
        f"run_task cannot work out the data interval of a {type(timetable).__name__}: only airflow-core "
        "computes it. Pass data_interval=(start, end) to DagRunInputs."
    )


def _infer_events_interval(timetable: EventsTimetable, logical_date: datetime) -> tuple[datetime, datetime]:
    """
    Return the interval that is exact at ``logical_date``, unless the timetable is restricted to its events.

    Then it is exact at the most recent event at or before ``logical_date``, or at the first event if all
    of them are later.
    """
    if not timetable.restrict_to_events or not timetable.event_dates:
        return logical_date, logical_date
    if logical_date < timetable.event_dates[0]:
        return timetable.event_dates[0], timetable.event_dates[0]
    most_recent_event = next(
        itertools.dropwhile(lambda when: when > logical_date, timetable.event_dates[::-1])
    )
    return most_recent_event, most_recent_event


def _is_mapped(task: Any) -> bool:
    return isinstance(task, MappedOperator) or task.get_closest_mapped_task_group() is not None


@attrs.define(frozen=True)
class _RunState:
    """
    The Dag run the arguments of ``run_task`` describe, as it is when the task instance starts.

    :param task_instances: The map indexes of the instances of each task of the Dag: ``[-1]`` for a task
        that is not mapped, or None for a mapped task whose instances the arguments do not tell.
    :param finished: The tasks whose return values the test gives.
    :param xcoms: The value of each XCom stored before the task starts, by task id, map index and key.
        An instance that returned None stored no return value.
    """

    task_instances: dict[str, Sequence[int] | None]
    finished: frozenset[str]
    xcoms: dict[tuple[str, int, str], Any]


def _build_run_state(
    dag: DAG, upstream: Mapping[str, Any], upstream_xcoms: Mapping[tuple[str, str], Any]
) -> _RunState:
    """
    Store the upstream values as the task runner does, and count the task instances as the server does.

    The task runner stores nothing for a return value of None, else each key of a ``multiple_outputs``
    dict, then the whole value. A mapped task has an instance for each combination of the lengths of
    the expand input of the task and of each mapped task group it is in. The length of a literal list
    is known. Over a mapped upstream task it is the number of its instances that stored a return value;
    over an upstream task that is not mapped, the length of its return value. A mapped upstream task
    whose length is not known has an instance for each of its values in ``upstream``.
    """
    xcoms: dict[tuple[str, int, str], Any] = {}
    for task_id, value in upstream.items():
        task = dag.task_dict[task_id]
        for index, returned in enumerate(value) if _is_mapped(task) else [(-1, value)]:
            if returned is None:
                continue
            if getattr(task, "multiple_outputs", False) and isinstance(returned, Mapping):
                xcoms.update({(task_id, index, key): item for key, item in returned.items()})
            xcoms[task_id, index, XCom.XCOM_RETURN_KEY] = returned
    for (task_id, key), value in upstream_xcoms.items():
        if (task_id, -1, key) in xcoms:
            raise ValueError(f"upstream already gives key {key!r} of {task_id!r} through multiple_outputs")
        xcoms[task_id, -1, key] = value

    def get_length(value: Any) -> int | None:
        if isinstance(value, PlainXComArg) and value.key == XCom.XCOM_RETURN_KEY:
            producer = value.operator.task_id
            if producer not in upstream:
                return None
            if _is_mapped(value.operator):
                return sum(
                    1
                    for task_id, index, key in xcoms
                    if (task_id, key) == (producer, XCom.XCOM_RETURN_KEY) and index >= 0
                )
            returned = xcoms.get((producer, -1, XCom.XCOM_RETURN_KEY))
            return len(returned) if isinstance(returned, Sized) else None
        if isinstance(value, XComArg):
            return None
        return len(value) if isinstance(value, Sized) else None

    def get_map_indexes(task: BaseOperator | MappedOperator) -> Sequence[int] | None:
        if not _is_mapped(task):
            return [-1]
        expand_inputs: list[ExpandInput] = [group._expand_input for group in task.iter_mapped_task_groups()]
        if isinstance(task, MappedOperator):
            expand_inputs.append(task._get_specified_expand_input())
        lengths = [
            get_length(value)
            for expand_input in expand_inputs
            for value in (
                expand_input.value.values()
                if isinstance(expand_input, DictOfListsExpandInput)
                else [expand_input.value]
            )
        ]
        if None in lengths:
            return range(len(upstream[task.task_id])) if task.task_id in upstream else None
        count = math.prod(cast("list[int]", lengths))
        if task.task_id in upstream and len(upstream[task.task_id]) != count:
            raise ValueError(
                f"{task.task_id!r} expands to {count} task instances, so upstream takes {count} return "
                f"values for it, got {len(upstream[task.task_id])}"
            )
        return range(count)

    return _RunState(
        task_instances={task_id: get_map_indexes(task) for task_id, task in dag.task_dict.items()},
        finished=frozenset(upstream),
        xcoms=xcoms,
    )


def _check_task_instance(operator: BaseOperator | MappedOperator, state: _RunState, map_index: int) -> None:
    """Reject a task instance the run does not have, or whose arguments take an XCom the test does not give."""
    map_indexes = state.task_instances[operator.task_id]
    if map_indexes is not None and map_index not in map_indexes:
        raise ValueError(
            f"{operator.task_id!r} expands to {len(map_indexes)} task instances, so it has no "
            f"map_index {map_index}"
        )
    given = {(task_id, XCom.XCOM_RETURN_KEY) for task_id in state.finished}
    given.update((task_id, key) for task_id, _, key in state.xcoms)
    if not (not_given := sorted(_get_referenced_xcoms(operator) - given)):
        return
    names = ", ".join(
        repr(task_id) if key == XCom.XCOM_RETURN_KEY else f"{key!r} of {task_id!r}"
        for task_id, key in not_given
    )
    return_values = [f'"{task_id}": <value>' for task_id, key in not_given if key == XCom.XCOM_RETURN_KEY]
    other_keys = [
        f'("{task_id}", "{key}"): <value>' for task_id, key in not_given if key != XCom.XCOM_RETURN_KEY
    ]
    arguments = " and ".join(
        f"{name}={{{', '.join(entries)}}}"
        for name, entries in (("upstream", return_values), ("upstream_xcoms", other_keys))
        if entries
    )
    raise ValueError(
        f"Task {operator.task_id!r} takes XComs of {names} as arguments, and the test does not give them. "
        f"Pass {arguments}, also when a value is None."
    )


def _validate_conf_against_dag_params(dag: DAG, conf: Mapping[str, Any]) -> None:
    """Validate conf against the Params of the Dag, as Airflow does before it creates a Dag run."""
    params = cast("ParamsDict", copy.deepcopy(dag.params))
    for key, value in conf.items():
        params[key] = value
    params.validate()


def _check_arguments(
    operator: BaseOperator | MappedOperator,
    dag: DAG,
    *,
    upstream: Mapping[str, Any],
    upstream_xcoms: Mapping[tuple[str, str], Any],
    connections: Sequence[Connection],
    previous_success: Mapping[str, datetime],
    map_index: int,
    try_number: int,
) -> None:
    """Reject arguments that describe a run Airflow cannot make, which would give a wrong result."""
    if operator.is_stub:
        raise NotImplementedError("run_task does not support a task that a language SDK runs (@task.stub)")
    if get_enclosing_loop(operator) is not None:
        raise NotImplementedError("run_task does not support a task inside a task loop")
    if any(isinstance(outlet, AssetRef) for outlet in operator.outlets):
        raise NotImplementedError("run_task does not support an asset reference in the outlets of a task")
    if try_number < 1:
        raise ValueError(f"try_number starts at 1, got {try_number}")
    if _is_mapped(operator) and map_index < 0:
        raise ValueError(f"{operator.task_id!r} is mapped, so it needs a map_index from 0")
    if not _is_mapped(operator) and map_index != -1:
        raise ValueError(f"{operator.task_id!r} is not mapped, so it takes no map_index, got {map_index}")
    for task_id, value in upstream.items():
        if task_id == operator.task_id:
            raise ValueError(f"upstream names {task_id!r}, the task that runs")
        if task_id not in dag.task_dict:
            raise ValueError(f"upstream names {task_id!r}, which is not a task of Dag {dag.dag_id!r}")
        if _is_mapped(dag.task_dict[task_id]) and (
            not isinstance(value, Sequence) or isinstance(value, (str, bytes, Mapping))
        ):
            raise TypeError(
                f"{task_id!r} is mapped, so upstream takes a list of its return values, one per map "
                f"index, got {type(value).__name__}"
            )
    for task_id, key in upstream_xcoms:
        if task_id == operator.task_id:
            raise ValueError(f"upstream_xcoms names {task_id!r}, the task that runs")
        if task_id not in dag.task_dict:
            raise ValueError(f"upstream_xcoms names {task_id!r}, which is not a task of Dag {dag.dag_id!r}")
        if _is_mapped(dag.task_dict[task_id]):
            raise ValueError(f"{task_id!r} is mapped, and upstream_xcoms takes only tasks that are not")
        if key == XCom.XCOM_RETURN_KEY:
            raise ValueError(f"Give the return value of {task_id!r} in upstream, not in upstream_xcoms")
        if (reserved := get_reserved_xcom_key_error(key)) is not None:
            raise ValueError(f"upstream_xcoms key {key!r} is reserved: {reserved}")
    conn_ids = [conn.conn_id for conn in connections]
    if repeated := sorted({conn_id for conn_id in conn_ids if conn_ids.count(conn_id) > 1}):
        raise ValueError(f"connections has more than one connection for {repeated}")
    if untyped := sorted(conn.conn_id for conn in connections if conn.conn_type is None):
        raise ValueError(f"Connections need a conn_type, as a stored connection has one: {untyped}")
    if unknown := sorted(set(previous_success) - _PREVIOUS_SUCCESS_KEYS):
        raise ValueError(f"previous_success takes {sorted(_PREVIOUS_SUCCESS_KEYS)}, got {unknown}")


def _serialize_variables(variables: Mapping[str, str | dict | list]) -> dict[str, str]:
    """Return the text that each Variable holds, as a Variable holds only text."""
    return {key: _serialize_variable(key, value) for key, value in variables.items()}


def _serialize_variable(key: str, value: str | dict | list) -> str:
    if isinstance(value, str):
        return value
    if not isinstance(value, (dict, list)):
        raise TypeError(
            f"Variable {key!r} takes text, or a dict or list to store as JSON, got {type(value).__name__}"
        )
    try:
        return json.dumps(value)
    except (TypeError, ValueError) as error:
        raise TypeError(f"Variable {key!r} cannot be stored as JSON: {error}") from error


def _get_referenced_xcoms(operator: BaseOperator | MappedOperator) -> set[tuple[str, str]]:
    """Return the task id and key of each XCom the arguments of the task take."""
    if isinstance(operator, MappedOperator):
        arguments = [
            operator._get_specified_expand_input(),
            *(value for field, value in operator.partial_kwargs.items() if field in operator.template_fields),
        ]
    else:
        arguments = [getattr(operator, field, None) for field in operator.template_fields]
    return {
        (task.task_id, key) for argument in arguments for task, key in XComArg.iter_xcom_references(argument)
    }


def _build_asset_events(
    update: TISuccessStatePayload, run_partition_key: str | None
) -> list[AssetEventRecord]:
    """
    Return the asset events the server records for a task that succeeded.

    Each asset in the outlets has an event, also one that the task wrote nothing to. An event sent through an
    alias counts only for a declared alias, and events through several aliases with the same asset and extras
    become one event.
    """
    outlets = update.task_outlets or []
    direct: dict[tuple[str, str], list[AssetEventRecord]] = {
        (outlet.name, outlet.uri): []
        for outlet in outlets
        if outlet.type == "Asset" and outlet.name and outlet.uri
    }
    declared_aliases = {outlet.name for outlet in outlets if outlet.type == "AssetAlias" and outlet.name}
    through_aliases: dict[tuple[str, str, str, str], set[str]] = {}
    for event in update.outlet_events or []:
        name, uri = event["dest_asset_key"]["name"], event["dest_asset_key"]["uri"]
        if (alias := event.get("source_alias_name")) is not None:
            if alias in declared_aliases:
                extras = (event.get("dest_asset_extra", {}), event["extra"])
                asset_extra, extra = (json.dumps(value, sort_keys=True) for value in extras)
                through_aliases.setdefault((name, uri, asset_extra, extra), set()).add(alias)
        elif (name, uri) in direct:
            partition_key = event.get("partition_key")
            direct[name, uri].append(
                AssetEventRecord(
                    name=name,
                    uri=uri,
                    extra=event["extra"],
                    partition_key=run_partition_key if partition_key is None else partition_key,
                )
            )
    return [
        *(
            record
            for (name, uri), records in direct.items()
            for record in records
            or [AssetEventRecord(name=name, uri=uri, extra={}, partition_key=run_partition_key)]
        ),
        *(
            AssetEventRecord(
                name=name,
                uri=uri,
                extra=json.loads(extra),
                source_alias_names=tuple(sorted(aliases)),
                partition_key=run_partition_key,
            )
            for (name, uri, _, extra), aliases in through_aliases.items()
        ),
    ]


def _find_missing_xcoms(task_id: str, api: RunTaskExecutionAPI, finished: Set[str]) -> list[str]:
    """Return the input that gives each XCom of another task that the task did not find."""
    return sorted(
        {
            f"upstream[{producer!r}]"
            if key == XCom.XCOM_RETURN_KEY
            else f"upstream_xcoms[{producer!r}, {key!r}]"
            for *_, producer, key, _ in api.missing_xcoms
            if producer != task_id and (key != XCom.XCOM_RETURN_KEY or producer not in finished)
        }
    )


def _warn_of_ignored_environment_variables(task_id: str, api: RunTaskExecutionAPI, removed: Set[str]) -> None:
    """Log one warning naming each removed environment variable that holds a value the task did not find."""
    asked = {_VARIABLE_ENV_PREFIX + key.upper() for key in api.missing_variables} | {
        _CONNECTION_ENV_PREFIX + conn_id.upper() for conn_id in api.missing_connections
    }
    if names := sorted(asked.intersection(removed)):
        log.warning(
            "run_task ignores the AIRFLOW_VAR_* and AIRFLOW_CONN_* environment variables. "
            "Pass the Variable or Connection the task asked for as variables= or connections=.",
            task_id=task_id,
            environment_variables=names,
        )


@contextlib.contextmanager
def _restore_secrets_masker() -> Iterator[None]:
    """Put back what the secrets masker redacts, so a value one test gave is not redacted in the next."""
    masker = _secrets_masker()
    patterns, replacer = set(masker.patterns), masker.replacer
    has_warned_short_secret = SecretsMasker._has_warned_short_secret
    try:
        yield
    finally:
        masker.patterns, masker.replacer = patterns, replacer
        SecretsMasker._has_warned_short_secret = has_warned_short_secret


@contextlib.contextmanager
def _isolate_environment() -> Iterator[Set[str]]:
    """
    Leave the Execution API as the only source of secrets, and put the environment and directory back after.

    Removes the ``AIRFLOW_VAR_*`` and ``AIRFLOW_CONN_*`` environment variables and empties the options
    that name a custom secrets backend, so a process the task starts inherits the same. Yields the
    names of the removed environment variables.
    """
    environment = dict(os.environ)
    removed = {key for key in environment if key.startswith((_VARIABLE_ENV_PREFIX, _CONNECTION_ENV_PREFIX))}
    directory = os.open(".", os.O_RDONLY)
    # SecretCache has no public way to set its entries aside and put them back.
    cached, SecretCache._cache = SecretCache._cache, None
    try:
        for key in removed:
            del os.environ[key]
        os.environ.update(dict.fromkeys(_SECRETS_BACKEND_ENV_OPTIONS, ""))
        clear_secrets_backends_cache()
        yield removed
    finally:
        os.environ.clear()
        os.environ.update(environment)
        clear_secrets_backends_cache()
        SecretCache._cache = cached
        os.fchdir(directory)
        os.close(directory)


@contextlib.contextmanager
def _notify_nobody(run_callbacks: bool) -> Iterator[None]:
    """
    Run the task without the metrics of Airflow and Sentry.

    Without ``run_callbacks``, also without the callbacks and emails of the task and the listeners.
    """
    from airflow.sdk.execution_time import task_runner

    replaced: dict[str, Any] = {}
    # ConfiguredSentry is a subclass of NoopSentry.
    if type(task_runner.Sentry) is not NoopSentry:
        replaced["run"] = task_runner.run.__wrapped__  # type: ignore[attr-defined]
    if not run_callbacks:
        listeners = ListenerManager()
        listeners.add_hookspecs(lifecycle)
        listeners.add_hookspecs(taskinstance)
        replaced["get_listener_manager"] = lambda: listeners
        run_state_change_callbacks: Callable[..., None] = task_runner._run_task_state_change_callbacks
        replaced["_run_task_state_change_callbacks"] = lambda task, kind, context, log: (
            run_state_change_callbacks(SimpleNamespace(**{kind: ()}), kind, context, log)
        )
        replaced["_send_error_email_notification"] = lambda *args, **kwargs: None
    kept = {name: getattr(task_runner, name) for name in replaced}
    metrics_backend, stats._backend = stats._backend, NoStatsLogger()
    try:
        for name, value in replaced.items():
            setattr(task_runner, name, value)
        yield
    finally:
        for name, value in kept.items():
            setattr(task_runner, name, value)
        stats._backend = metrics_backend
