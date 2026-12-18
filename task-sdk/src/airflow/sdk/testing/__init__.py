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
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence, Set, Sized
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, cast

import attrs
from uuid6 import uuid7

from airflow.sdk import timezone
from airflow.sdk._shared.configuration.parser import CUSTOM_BACKEND_CONFIG_KEYS
from airflow.sdk._shared.execution_api_rules import (
    XComWriteRejected,
    check_xcom_key_writable,
    plan_outlet_events,
)
from airflow.sdk._shared.secrets_masker import SecretsMasker, _secrets_masker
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
from airflow.sdk.execution_time.supervisor import allow_declared_deserialization_classes, run_task_in_process
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize
from airflow.sdk.testing._execution_api import InMemoryExecutionAPI

if TYPE_CHECKING:
    from airflow.sdk import DAG, Asset, Connection

__all__ = [
    "AssetEventRecord",
    "DagRunInputs",
    "DeferralRecord",
    "TaskTestResult",
    "TriggeredDagRunRecord",
    "run_task",
]

# The names airflow-core's EnvironmentVariablesBackend reads, followed by the upper-cased key.
_VARIABLE_ENV_PREFIX = "AIRFLOW_VAR_"
_CONNECTION_ENV_PREFIX = "AIRFLOW_CONN_"
# The config options that name the custom secrets backend a worker puts first in its search path.
_SECRETS_BACKEND_ENV_OPTIONS = tuple(
    f"AIRFLOW__{section.upper()}__{key.upper()}" for section, key in CUSTOM_BACKEND_CONFIG_KEYS.values()
)
_PREVIOUS_SUCCESS_KEYS = frozenset(PrevSuccessfulDagRunResponse.model_fields)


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
    :param exception: The exception the task raised, if any.
    :param rendered_fields: The template fields of the task after rendering, by field name.
    :param rendered_map_index: The rendered ``map_index_template`` of the task instance, if it has one.
    :param skipped_downstream: The downstream tasks the task asked to skip, each in the form the task
        sent it. For a task id, Airflow skips every task instance of that task. For a
        ``(task_id, map_index)`` pair, it skips only the task instance at that map index.
        ``@task.short_circuit`` sends task ids. Branch operators, such as ``@task.branch``, send pairs
        with map index ``-1``. A mapped instance of these tasks sends no request, so the list is empty.
    :param outlet_events: The asset events the run records for the task: one for each asset in its
        ``outlets``, with the ``extra`` the task set, and those the task sent through an alias.
    :param variables: Every Variable after the run, by key.
    :param triggered_dag_runs: The Dag runs the task asked Airflow to create, in order, whatever state
        the task ended in. A real server refuses a request when the Dag does not exist, has import errors,
        does not allow runs that a task triggers or rejects the run id, logical date or conf, or when a
        run with that run id exists from before. ``run_task`` cannot see these cases, so it records each
        request as if none of them holds.
    :param deferral: The deferral the task asked for, if it deferred.
    :param reschedule_date: When a sensor in reschedule mode asked to run again, if it did.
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
    skipped_downstream: list[str | tuple[str, int]] = attrs.field(factory=list)
    outlet_events: list[AssetEventRecord] = attrs.field(factory=list)
    variables: dict[str, str] = attrs.field(factory=dict)
    triggered_dag_runs: list[TriggeredDagRunRecord] = attrs.field(factory=list)
    deferral: DeferralRecord | None = None
    reschedule_date: datetime | None = None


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
    variables: Mapping[str, str] | None = None,
    connections: Iterable[Connection] = (),
    dag_run: DagRunInputs | None = None,
    previous_success: Mapping[str, datetime] | None = None,
    map_index: int = -1,
    try_number: int = 1,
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
    ``run_task`` raises ``ValueError`` after the run.

    Call it from the main thread: the task runner installs a signal handler.

    .. note:: |experimental|

    :param task: The operator, mapped operator, or the result of calling a ``@task`` function. It
        must be in a Dag.
    :param upstream: The return value the task receives from each upstream task, by task id. The upstream
        task does not run, and its settings are not checked. For a mapped upstream task, or one in
        a mapped task group, give a list with one return value per map index. For a task with
        ``multiple_outputs``, each key of its dict is stored too. Each XCom the arguments of the task
        take must be given, also when its value is ``None``: a return value here, another key here
        through ``multiple_outputs`` or in ``upstream_xcoms``.
    :param upstream_xcoms: Other XComs of upstream tasks, as ``{(task_id, key): value}``. The task
        must not be mapped, and the key must not be ``return_value``: that is the value in
        ``upstream``.
    :param variables: Variable values, by key.
    :param connections: Connections the task can look up by ``conn_id``.
    :param dag_run: The Dag run the task runs in. If not given, it is ``DagRunInputs()``.
    :param previous_success: The latest earlier run of the Dag that succeeded, as its
        ``data_interval_start``, ``data_interval_end``, ``start_date`` and ``end_date``. If not given,
        there is no such run.
    :param map_index: The map index of the task instance to run, for a mapped task or a task in a
        mapped task group. When ``run_task`` knows the number of instances, it must be below that number.
    :param try_number: The attempt to run, which decides between ``up_for_retry`` and ``failed``.
    """
    return _run_task(
        task,
        _run_in_this_process,
        upstream=upstream,
        upstream_xcoms=upstream_xcoms,
        variables=variables,
        connections=connections,
        dag_run=dag_run,
        previous_success=previous_success,
        map_index=map_index,
        try_number=try_number,
    )


def _run_in_this_process(
    ti: TaskInstance, operator: BaseOperator | MappedOperator, api: InMemoryExecutionAPI
) -> BaseException | None:
    """Run the task instance in this process, and return the exception the task raised, if any."""
    return run_task_in_process(ti=ti, task=operator, client=api.build_client()).error


def _run_task(
    task: BaseOperator | MappedOperator | XComArg,
    launch: Callable[
        [TaskInstance, BaseOperator | MappedOperator, InMemoryExecutionAPI], BaseException | None
    ],
    *,
    upstream: Mapping[str, Any] | None = None,
    upstream_xcoms: Mapping[tuple[str, str], Any] | None = None,
    variables: Mapping[str, str] | None = None,
    connections: Iterable[Connection] = (),
    dag_run: DagRunInputs | None = None,
    previous_success: Mapping[str, datetime] | None = None,
    map_index: int = -1,
    try_number: int = 1,
) -> TaskTestResult:
    """
    Run the task instance as ``run_task`` does, started by ``launch``, and read the result from the API.

    ``launch`` starts the task instance with a client of the in-memory API, waits for it to end, and
    returns the exception the task raised. No request carries that exception, so a launcher that runs the
    task in another process returns None.
    """
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("run_task must be called from the main thread")
    if isinstance(task, PlainXComArg):
        operator = task.operator
    elif isinstance(task, (BaseOperator, MappedOperator)):
        operator = task
    else:
        raise TypeError(
            "run_task takes an operator, a mapped operator or the result of calling a @task function, "
            f"got {type(task).__name__}"
        )
    dag = operator.get_dag()
    if dag is None:
        raise ValueError(f"Task {operator.task_id!r} is not in a Dag. Create it inside `with DAG(...)`.")
    if dag_run is None:
        dag_run = DagRunInputs()
    connections = list(connections)
    _validate_conf_against_dag_params(dag, dag_run.conf or {})
    _check_arguments(
        operator,
        dag,
        upstream=upstream or {},
        upstream_xcoms=upstream_xcoms or {},
        variables=variables or {},
        connections=connections,
        previous_success=previous_success or {},
        map_index=map_index,
        try_number=try_number,
    )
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
    api = InMemoryExecutionAPI(
        run,
        max_tries=max_tries,
        should_retry=try_number <= max_tries,
        task_instances=state.task_instances,
        task_coordinates=(operator.task_id, map_index),
    )
    api.variables.update(variables or {})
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
    own = (operator.dag_id, run.run_id, operator.task_id)
    try:
        with _restore_secrets_masker(), _isolate_secrets() as removed_environment_variables:
            for (task_id, index, key), value in state.xcoms.items():
                coordinate = XComCoordinate(dag_id=dag.dag_id, run_id=run.run_id, task_id=task_id)
                api.xcoms[dag.dag_id, run.run_id, task_id, key, index] = XCom._store(
                    coordinate, index, key, value
                )
            exception = launch(ti, operator, api)
            update = api.state_updates[-1]
            try:
                # The classes a downstream task of the Dag can load the results with.
                with allow_declared_deserialization_classes(dag):
                    xcoms = {
                        key: XCom._load(XComResult(key=key, value=value))
                        for (*coordinate, key, index), value in api.xcoms.items()
                        if tuple(coordinate) == own and index == map_index
                    }
            except ImportError as error:
                raise ImportError(
                    f"Task {operator.task_id!r} ended in state {TaskInstanceState(update.state).value!r}. "
                    "run_task cannot read an XCom the task stored, and a downstream task cannot either, "
                    f"unless [core] allowed_deserialization_classes names its class: {error}"
                ) from error
    except Exception:
        # A refused request can make a later step fail. Name the request, which is the cause.
        api.raise_if_unhandled()
        raise
    api.raise_if_unhandled()

    _check_ignored_environment_variables(operator.task_id, api, removed_environment_variables, exception)
    result = TaskTestResult(
        state=TaskInstanceState(update.state),
        task_id=operator.task_id,
        map_index=map_index,
        try_number=try_number,
        return_value=xcoms.get(XCom.XCOM_RETURN_KEY),
        xcoms=xcoms,
        exception=exception,
        rendered_fields=api.rendered_fields or {},
        rendered_map_index=api.rendered_map_index,
        skipped_downstream=api.skipped_downstream,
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
    )
    if isinstance(update, TISuccessStatePayload):
        return attrs.evolve(result, outlet_events=_get_recorded_outlet_events(update, dag_run.partition_key))
    if isinstance(update, TIRescheduleStatePayload):
        return attrs.evolve(result, reschedule_date=update.reschedule_date)
    if isinstance(update, TIDeferredStatePayload):
        deferral = DeferralRecord(
            classpath=update.classpath,
            trigger_kwargs=cast("dict[str, Any]", deserialize(cast("dict", update.trigger_kwargs or {}))),
            trigger_timeout=update.trigger_timeout,
            next_method=update.next_method,
            next_kwargs=cast("dict[str, Any]", deserialize(update.next_kwargs or {})),
        )
        return attrs.evolve(result, deferral=deferral)
    return result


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
        expand_inputs = [group._expand_input for group in task.iter_mapped_task_groups()]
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
    params = copy.deepcopy(dag.params)
    for key, value in conf.items():
        params[key] = value
    params.validate()


def _check_arguments(
    operator: BaseOperator | MappedOperator,
    dag: DAG,
    *,
    upstream: Mapping[str, Any],
    upstream_xcoms: Mapping[tuple[str, str], Any],
    variables: Mapping[str, str],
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
        try:
            check_xcom_key_writable(key)
        except XComWriteRejected as e:
            raise ValueError(f"upstream_xcoms key {key!r} is reserved: {e}") from None
    if not_text := sorted(key for key, value in variables.items() if not isinstance(value, str)):
        raise TypeError(
            f"Variables hold text. Serialize the value of {not_text} first, as Variable.set does."
        )
    conn_ids = [conn.conn_id for conn in connections]
    if repeated := sorted({conn_id for conn_id in conn_ids if conn_ids.count(conn_id) > 1}):
        raise ValueError(f"connections has more than one connection for {repeated}")
    if untyped := sorted(conn.conn_id for conn in connections if conn.conn_type is None):
        raise ValueError(f"Connections need a conn_type, as a stored connection has one: {untyped}")
    if unknown := sorted(set(previous_success) - _PREVIOUS_SUCCESS_KEYS):
        raise ValueError(f"previous_success takes {sorted(_PREVIOUS_SUCCESS_KEYS)}, got {unknown}")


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


def _get_recorded_outlet_events(
    update: TISuccessStatePayload, run_partition_key: str | None
) -> list[AssetEventRecord]:
    """Return the asset events the server records for a task that succeeded, with the server's grouping."""
    plan = plan_outlet_events(
        update.task_outlets or [], update.outlet_events or [], run_partition_key=run_partition_key
    )
    recorded: list[AssetEventRecord] = []
    for name, uri in plan.assets:
        payloads = plan.payloads.get((name, uri)) or [({}, run_partition_key)]
        recorded.extend(
            AssetEventRecord(name=name, uri=uri, extra=extra, partition_key=partition_key)
            for extra, partition_key in payloads
        )
    recorded.extend(
        AssetEventRecord(
            name=name,
            uri=uri,
            extra=json.loads(extra),
            source_alias_names=tuple(sorted(aliases)),
            partition_key=run_partition_key,
        )
        for ((name, uri), _, extra), aliases in plan.from_aliases.items()
    )
    return recorded


def _check_ignored_environment_variables(
    task_id: str, api: InMemoryExecutionAPI, removed: Set[str], error: BaseException | None
) -> None:
    """
    Refuse a run in which the task asked for a Variable or Connection that only a removed variable gives.

    The task can go on without the value, with a default, so the state of the run does not show the miss.
    """
    variables = sorted(
        {key for key in api.not_found_variables if _VARIABLE_ENV_PREFIX + key.upper() in removed}
    )
    conn_ids = sorted(
        {
            conn_id
            for conn_id in api.not_found_connections
            if _CONNECTION_ENV_PREFIX + conn_id.upper() in removed
        }
    )
    if not variables and not conn_ids:
        return
    names = sorted(
        [_VARIABLE_ENV_PREFIX + key.upper() for key in variables]
        + [_CONNECTION_ENV_PREFIX + conn_id.upper() for conn_id in conn_ids]
    )
    arguments: list[str] = []
    if variables:
        arguments.append("variables={" + ", ".join(f'"{key}": <value>' for key in variables) + "}")
    if conn_ids:
        arguments.append(
            "connections=[" + ", ".join(f'Connection(conn_id="{conn_id}", ...)' for conn_id in conn_ids) + "]"
        )
    raise ValueError(
        f"Task {task_id!r} asked for a Variable or Connection that only the environment gives: "
        f"{', '.join(names)}. run_task ignores these environment variables. "
        f"Pass {' and '.join(arguments)}."
    ) from error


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
def _isolate_secrets() -> Iterator[Set[str]]:
    """
    Leave the Execution API, which holds the test's values, as the only source of secrets.

    Removes the ``AIRFLOW_VAR_*`` and ``AIRFLOW_CONN_*`` environment variables and empties the options
    that name a custom secrets backend, so a process the task starts inherits the same. Yields the
    names of the removed environment variables.
    """
    removed = {
        key: value
        for key, value in os.environ.items()
        if key.startswith((_VARIABLE_ENV_PREFIX, _CONNECTION_ENV_PREFIX))
    }
    options = {name: os.environ.get(name) for name in _SECRETS_BACKEND_ENV_OPTIONS}
    for key in removed:
        del os.environ[key]
    os.environ.update(dict.fromkeys(options, ""))
    # SecretCache has no public way to set its entries aside and put them back.
    cached, SecretCache._cache = SecretCache._cache, None
    clear_secrets_backends_cache()
    try:
        yield removed.keys()
    finally:
        clear_secrets_backends_cache()
        SecretCache._cache = cached
        for name, value in options.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value
        os.environ.update(removed)
