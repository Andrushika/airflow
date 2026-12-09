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
import json
import math
import os
import signal
import threading
from collections.abc import Iterable, Iterator, Mapping, Sequence, Sized
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, cast

import attrs
import psutil
import structlog
from uuid6 import uuid7

from airflow.sdk import timezone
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
)
from airflow.sdk.bases.xcom import XComCoordinate
from airflow.sdk.definitions._internal.expandinput import DictOfListsExpandInput
from airflow.sdk.definitions._internal.loop import get_enclosing_loop
from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet
from airflow.sdk.definitions.asset import AssetRef
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.timetables.assets import (
    AssetOrTimeSchedule,
    AssetTriggeredTimetable,
    PartitionedAssetTimetable,
    PartitionedAtRuntime,
)
from airflow.sdk.definitions.timetables.events import EventsTimetable
from airflow.sdk.definitions.timetables.simple import ContinuousTimetable, NullTimetable, OnceTimetable
from airflow.sdk.definitions.timetables.trigger import (
    CronPartitionTimetable,
    CronTriggerTimetable,
    DeltaTriggerTimetable,
)
from airflow.sdk.definitions.xcom_arg import PlainXComArg, XComArg
from airflow.sdk.exceptions import AirflowNotFoundException, AirflowRuntimeError, ErrorType
from airflow.sdk.execution_time.cache import SecretCache
from airflow.sdk.execution_time.comms import DeferTask, RescheduleTask, SucceedTask, XComResult
from airflow.sdk.execution_time.secrets import EXECUTION_API_SECRETS_ONLY_ENV
from airflow.sdk.execution_time.supervisor import (
    InProcessSupervisorComms,
    InProcessTestSupervisor,
    run_task_in_process,
    set_supervisor_comms,
)
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize
from airflow.sdk.testing._execution_api import InMemoryExecutionAPI

if TYPE_CHECKING:
    from airflow.sdk import DAG, Asset, BaseOperator, Connection

__all__ = ["TaskTestResult", "run_task"]

_CONTEXT_VARIABLE_PREFIX = "AIRFLOW_CTX_"
# The names airflow-core's EnvironmentVariablesBackend reads, followed by the upper-cased key.
_VARIABLE_ENV_PREFIX = "AIRFLOW_VAR_"
_CONNECTION_ENV_PREFIX = "AIRFLOW_CONN_"
# A manual run of a Dag with one of these has a data interval that starts and ends at its logical date.
_EXACT_INTERVAL_TIMETABLES = (NullTimetable, OnceTimetable, ContinuousTimetable, AssetTriggeredTimetable)
_PREVIOUS_SUCCESS_KEYS = frozenset(PrevSuccessfulDagRunResponse.model_fields)
_TIMETABLE_RUN_TYPES = (DagRunType.SCHEDULED, DagRunType.BACKFILL)
# The width of the partition_key column, airflow.models.base.ID_LEN in airflow-core.
_PARTITION_KEY_MAX_LENGTH = 250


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
    :param skipped_downstream: The downstream tasks the task asked to skip, as task ids, or
        ``(task_id, map_index)`` pairs for mapped task instances.
    :param outlet_events: The asset events the run records for the task: one for each asset in its
        ``outlets``, with the ``extra`` the task set, and those the task sent through an alias.
    :param variables: Every Variable after the run, by key.
    :param trigger_classpath: The class of the trigger the task deferred to, if it deferred.
    :param trigger_kwargs: The keyword arguments of that trigger.
    :param next_method: The method the task resumes with after the trigger fires.
    :param next_kwargs: The keyword arguments the task resumes with.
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
    outlet_events: list[dict[str, Any]] = attrs.field(factory=list)
    variables: dict[str, str] = attrs.field(factory=dict)
    trigger_classpath: str | None = None
    trigger_kwargs: dict[str, Any] | None = None
    next_method: str | None = None
    next_kwargs: dict[str, Any] | None = None
    reschedule_date: datetime | None = None


def run_task(
    task: BaseOperator | MappedOperator | XComArg,
    *,
    upstream: Mapping[str, Any] | None = None,
    mapped_upstream: Mapping[str, Sequence[Any]] | None = None,
    variables: Mapping[str, str] | None = None,
    connections: Iterable[Connection] = (),
    conf: Mapping[str, Any] | None = None,
    logical_date: datetime | None | ArgNotSet = NOTSET,
    data_interval: tuple[datetime, datetime] | None = None,
    previous_success: Mapping[str, datetime] | None = None,
    map_index: int = -1,
    try_number: int = 1,
    triggering_asset_events: Mapping[Asset, Sequence[Mapping[str, Any]]] | None = None,
    upstream_xcoms: Mapping[tuple[str, str], Any] | None = None,
    run_type: Literal["manual", "scheduled", "backfill", "asset_triggered"] | None = None,
    partition_key: str | None = None,
) -> TaskTestResult:
    """
    Run one try of one task instance through the real Task SDK runner, answering its requests in memory.

    The task renders its templates, pulls XComs, reads Variables and Connections and stores its
    results as it does in a Dag run, but no metadata database, scheduler or API server is
    involved. A request the in-memory API does not support raises ``NotImplementedError``.

    Variables and Connections come from the arguments only. Environment variables and a configured
    secrets backend are not read, also by a custom XCom backend as it stores the upstream values and
    loads the results.

    Call it from the main thread: the task runner installs a signal handler.

    .. note:: |experimental|

    :param task: The operator, mapped operator, or the result of calling a ``@task`` function. It
        must be in a Dag.
    :param upstream: Return values of upstream tasks, by task id. For a task with
        ``multiple_outputs``, each key of its dict is stored too.
    :param upstream_xcoms: Other XComs of upstream tasks, as ``{(task_id, key): value}``. The task
        must not be mapped, and the key must not be ``return_value``: that is the value in
        ``upstream``.
    :param mapped_upstream: Return values of mapped upstream tasks, one per map index, by task id.
    :param variables: Variable values, by key.
    :param connections: Connections the task can look up by ``conn_id``.
    :param conf: The Dag run's ``conf``.
    :param logical_date: The run's logical date. ``None`` is a run without one. If not given, it is
        now, or ``None`` for a run that asset events triggered.
    :param data_interval: The run's data interval. Needed when the Dag's timetable computes it in a
        way only airflow-core knows, such as a cron schedule with ``create_cron_data_intervals``.
        A scheduled or backfill run's data interval starts at its logical date.
    :param previous_success: The latest earlier run of the Dag that succeeded, as its
        ``data_interval_start``, ``data_interval_end``, ``start_date`` and ``end_date``. If not given,
        there is no such run.
    :param map_index: The map index of the task instance to run.
    :param try_number: The attempt to run, which decides between ``up_for_retry`` and ``failed``.
    :param triggering_asset_events: The ``extra`` of each asset event that triggered the run.
    :param run_type: The type of the run. If not given, it is ``asset_triggered`` when
        ``triggering_asset_events`` is given, else ``manual``. A manual or asset-triggered run runs
        now. A scheduled or backfill run runs at the end of its data interval, as the scheduler
        creates it, and needs a logical date.
    :param partition_key: The run's partition key. The Dag's timetable must be partitioned. The
        run's ``partition_date`` is not set: only airflow-core decodes it from the key.
    """
    if threading.current_thread() is not threading.main_thread():
        raise RuntimeError("run_task must be called from the main thread")
    if isinstance(task, PlainXComArg):
        operator = task.operator
    elif isinstance(task, XComArg):
        raise TypeError(f"Pass the operator or the result of calling a @task function, not {task!r}")
    else:
        operator = task
    dag = operator.get_dag()
    if dag is None:
        raise ValueError(f"Task {operator.task_id!r} is not in a Dag. Create it inside `with DAG(...)`.")
    connections = list(connections)
    _validate_conf_against_dag_params(dag, conf or {})
    _check_arguments(
        operator,
        dag,
        upstream=upstream or {},
        upstream_xcoms=upstream_xcoms or {},
        mapped_upstream=mapped_upstream or {},
        variables=variables or {},
        connections=connections,
        previous_success=previous_success or {},
        triggering_asset_events=triggering_asset_events or {},
        map_index=map_index,
        try_number=try_number,
    )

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
        for asset, extras in (triggering_asset_events or {}).items()
        for extra in extras
    ]
    if run_type is not None:
        dag_run_type = DagRunType(run_type)
    else:
        dag_run_type = DagRunType.ASSET_TRIGGERED if events else DagRunType.MANUAL
    if isinstance(logical_date, ArgNotSet):
        logical_date = None if dag_run_type == DagRunType.ASSET_TRIGGERED else now
    # The server sends every date in UTC, so a test date in another zone must not change ds or ts.
    logical_date = timezone.convert_to_utc(logical_date)
    if logical_date is None and data_interval is not None:
        raise ValueError("A run with no logical date has no data interval, as Airflow creates it.")
    _check_run(dag, dag_run_type, logical_date=logical_date, has_events=bool(events))
    _check_partition_key(dag, partition_key)
    interval_start, interval_end = (
        timezone.convert_to_utc(date)
        for date in _get_data_interval(dag.timetable, logical_date, data_interval, dag_run_type)
    )
    if dag_run_type in _TIMETABLE_RUN_TYPES:
        # A timetable gives the scheduler a run whose logical date starts its data interval and that
        # runs at its end: DagRunInfo in airflow-core's airflow/timetables/base.py.
        if interval_start != logical_date:
            raise ValueError(
                f"A {dag_run_type.value} run's data interval starts at its logical date, "
                f"got {interval_start} for {logical_date}"
            )
        run_after = cast("datetime", interval_end)
    else:
        # A manual trigger runs now, also for an earlier logical date.
        run_after = now
    dag_run = DagRun(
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
        conf=dict(conf or {}),
        consumed_asset_events=events,
        partition_key=partition_key,
    )
    max_tries = operator.retries or 0
    api = InMemoryExecutionAPI(
        dag_run,
        max_tries=max_tries,
        should_retry=try_number <= max_tries,
        mapped_tasks={task_id: _is_mapped(t) for task_id, t in dag.task_dict.items()},
        task_coordinates=(operator.task_id, map_index),
        expanded_ti_count=_count_mapped_instances(operator, upstream or {}, mapped_upstream or {}),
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
        run_id=dag_run.run_id,
        try_number=try_number,
        map_index=map_index,
        dag_version_id=uuid7(),
        queue=operator.queue,
    )
    own = (operator.dag_id, dag_run.run_id, operator.task_id)
    try:
        # A custom XCom backend can read Variables and Connections, also as it stores the upstream
        # values and loads the results, so those steps see only the test's values too.
        with (
            _restore_process_state(),
            _read_secrets_from_execution_api_only(),
            _answer_requests_outside_the_task(api, ti),
        ):
            _store_upstream_values(
                api, dag, dag_run.run_id, upstream or {}, mapped_upstream or {}, upstream_xcoms or {}
            )
            with _restore_params(operator, dag):
                outcome = run_task_in_process(ti=ti, task=operator, client=api.build_client())
            xcoms = {
                key: XCom._load(XComResult(key=key, value=value))
                for (*coordinate, key, index), value in api.xcoms.items()
                if tuple(coordinate) == own and index == map_index
            }
    except Exception:
        # A refused request can make a later step fail. Name the request, which is the cause.
        api.raise_if_unhandled()
        raise
    api.raise_if_unhandled()

    if outcome.error is not None:
        _explain_ignored_environment_variable(outcome.error, api)
    result = TaskTestResult(
        state=TaskInstanceState(outcome.state),
        task_id=operator.task_id,
        map_index=map_index,
        try_number=try_number,
        return_value=xcoms.get(XCom.XCOM_RETURN_KEY),
        xcoms=xcoms,
        exception=outcome.error,
        rendered_fields=api.rendered_fields or {},
        rendered_map_index=api.rendered_map_index,
        skipped_downstream=api.skipped_downstream,
        variables=dict(api.variables),
    )
    if isinstance(outcome.msg, SucceedTask):
        return attrs.evolve(result, outlet_events=_get_recorded_outlet_events(outcome.msg))
    if isinstance(outcome.msg, RescheduleTask):
        return attrs.evolve(result, reschedule_date=outcome.msg.reschedule_date)
    if isinstance(outcome.msg, DeferTask):
        return attrs.evolve(
            result,
            trigger_classpath=outcome.msg.classpath,
            trigger_kwargs=cast(
                "dict[str, Any]", deserialize(cast("dict", outcome.msg.trigger_kwargs or {}))
            ),
            next_method=outcome.msg.next_method,
            next_kwargs=cast("dict[str, Any]", deserialize(outcome.msg.next_kwargs or {})),
        )
    return result


def _is_mapped(task: Any) -> bool:
    return isinstance(task, MappedOperator) or task.get_closest_mapped_task_group() is not None


def _count_mapped_instances(
    operator: BaseOperator | MappedOperator,
    upstream: Mapping[str, Any],
    mapped_upstream: Mapping[str, Sequence[Any]],
) -> int | None:
    """
    Return the number of instances of a mapped task, as the server gives it in ``expanded_ti_count``.

    A length comes from a literal list, from an upstream value, or from the number of instances of a
    mapped upstream. If a length is not known, the count is None.
    """
    if not isinstance(operator, MappedOperator):
        return None

    def get_length(value: Any) -> int | None:
        if isinstance(value, PlainXComArg) and value.key == XCom.XCOM_RETURN_KEY:
            task_id = value.operator.task_id
            if task_id in mapped_upstream:
                return len(mapped_upstream[task_id])
            if isinstance(upstream.get(task_id), Sized):
                return len(upstream[task_id])
            return None
        if isinstance(value, XComArg):
            return None
        return len(value) if isinstance(value, Sized) else None

    expand_input = operator._get_specified_expand_input()
    if isinstance(expand_input, DictOfListsExpandInput):
        lengths = [get_length(value) for value in expand_input.value.values()]
        return None if None in lengths else math.prod(cast("list[int]", lengths))
    return get_length(expand_input.value)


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
    mapped_upstream: Mapping[str, Sequence[Any]],
    variables: Mapping[str, str],
    connections: Sequence[Connection],
    previous_success: Mapping[str, datetime],
    triggering_asset_events: Mapping[Asset, Sequence[Mapping[str, Any]]],
    map_index: int,
    try_number: int,
) -> None:
    """Reject arguments that describe a run Airflow cannot make, which would give a wrong result."""
    if operator.get_closest_mapped_task_group() is not None:
        raise NotImplementedError("run_task does not support a task inside a mapped task group")
    if get_enclosing_loop(operator) is not None:
        raise NotImplementedError("run_task does not support a task inside a task loop")
    if any(isinstance(outlet, AssetRef) for outlet in operator.outlets):
        raise NotImplementedError("run_task does not support an asset reference in the outlets of a task")
    if try_number < 1:
        raise ValueError(f"try_number starts at 1, got {try_number}")
    if isinstance(operator, MappedOperator) and map_index < 0:
        raise ValueError(f"{operator.task_id!r} is mapped, so it needs a map_index from 0")
    if not isinstance(operator, MappedOperator) and map_index != -1:
        raise ValueError(f"{operator.task_id!r} is not mapped, so it takes no map_index, got {map_index}")
    for name, given, mapped in (("upstream", upstream, False), ("mapped_upstream", mapped_upstream, True)):
        for task_id in given:
            if task_id == operator.task_id:
                raise ValueError(f"{name} names {task_id!r}, the task that runs")
            if task_id not in dag.task_dict:
                raise ValueError(f"{name} names {task_id!r}, which is not a task of Dag {dag.dag_id!r}")
            if _is_mapped(dag.task_dict[task_id]) != mapped:
                other = "upstream" if mapped else "mapped_upstream"
                raise ValueError(f"{task_id!r} is {'not ' if mapped else ''}mapped, so it belongs in {other}")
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
            raise ValueError(f"upstream_xcoms key {key!r} is reserved: {e.message}") from None
        if key in _get_multiple_output_keys(dag.task_dict[task_id], upstream.get(task_id)):
            raise ValueError(f"upstream already gives key {key!r} of {task_id!r} through multiple_outputs")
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
    if no_events := [asset.name for asset, extras in triggering_asset_events.items() if not extras]:
        raise ValueError(f"triggering_asset_events has no event for {no_events}")


def _is_partitioned(timetable: Any) -> bool:
    """Whether airflow-core's form of the timetable sets ``partitioned``."""
    return isinstance(timetable, (CronPartitionTimetable, PartitionedAssetTimetable))


def _is_periodic(timetable: Any) -> bool:
    """Whether airflow-core's form of the timetable sets ``periodic``, which a backfill needs."""
    if isinstance(timetable, AssetOrTimeSchedule):
        return _is_periodic(timetable.timetable)
    return not isinstance(
        timetable,
        (NullTimetable, OnceTimetable, ContinuousTimetable, PartitionedAtRuntime, AssetTriggeredTimetable),
    )


def _check_run(dag: DAG, run_type: DagRunType, *, logical_date: datetime | None, has_events: bool) -> None:
    """Reject a run type, logical date and asset events that no Airflow component creates together."""
    timetable = dag.timetable
    if run_type == DagRunType.ASSET_TRIGGERED:
        if not has_events:
            raise ValueError("An asset-triggered run needs triggering_asset_events")
        if logical_date is not None:
            raise ValueError("Airflow creates an asset-triggered run with no logical date")
    elif has_events and not (run_type == DagRunType.SCHEDULED and timetable.asset_gated):
        raise ValueError(f"A {run_type.value} run of Dag {dag.dag_id!r} has no triggering asset events")
    if run_type not in _TIMETABLE_RUN_TYPES:
        return
    if _is_partitioned(timetable):
        raise NotImplementedError(
            f"run_task does not support a {run_type.value} run of a partitioned Dag: "
            "it has no logical date, and only airflow-core knows when it runs"
        )
    if logical_date is None:
        raise ValueError(f"Airflow gives a {run_type.value} run of Dag {dag.dag_id!r} a logical date")
    name = type(timetable).__name__
    if run_type == DagRunType.SCHEDULED and (
        not timetable.can_be_scheduled or type(timetable) is AssetTriggeredTimetable
    ):
        raise ValueError(f"The scheduler creates no scheduled run for a Dag with {name}")
    if run_type == DagRunType.BACKFILL and not _is_periodic(timetable):
        raise ValueError(f"Airflow does not backfill a Dag with {name}, which is not periodic")


def _check_partition_key(dag: DAG, partition_key: str | None) -> None:
    """Reject a partition key as airflow-core's ``SerializedDAG.validate_partition_key`` does."""
    if partition_key is None:
        return
    if not _is_partitioned(dag.timetable) and not dag.timetable.partitioned_at_runtime:
        raise ValueError(f"Dag {dag.dag_id!r} is not a partitioned Dag and does not accept a partition_key")
    if not isinstance(partition_key, str):
        raise TypeError(f"partition_key is a str, got {type(partition_key).__name__}")
    if not partition_key.strip():
        raise ValueError("partition_key must not be empty or whitespace-only")
    if len(partition_key) > _PARTITION_KEY_MAX_LENGTH:
        raise ValueError(
            f"partition_key must be at most {_PARTITION_KEY_MAX_LENGTH} characters, got {len(partition_key)}"
        )


def _get_multiple_output_keys(task: Any, value: Any) -> set[str]:
    """Return the keys the task runner stores from a ``multiple_outputs`` return value."""
    if getattr(task, "multiple_outputs", False) and isinstance(value, Mapping):
        return set(value)
    return set()


def _get_data_interval(
    timetable: Any,
    logical_date: datetime | None,
    data_interval: tuple[datetime, datetime] | None,
    run_type: DagRunType,
) -> tuple[datetime | None, datetime | None]:
    if data_interval is not None:
        return data_interval
    if logical_date is None:
        return None, None
    # A subclass can compute the interval in another way, so only these exact classes count.
    if run_type in _TIMETABLE_RUN_TYPES:
        if type(timetable) in (OnceTimetable, EventsTimetable):
            return logical_date, logical_date
        if type(timetable) is CronTriggerTimetable or type(timetable) is DeltaTriggerTimetable:
            return logical_date, logical_date + timetable.interval
        raise ValueError(
            f"Only airflow-core can compute the data interval of a {run_type.value} run for "
            f"{type(timetable).__name__}. Pass data_interval=(start, end)."
        )
    if type(timetable) in _EXACT_INTERVAL_TIMETABLES:
        return logical_date, logical_date
    if type(timetable) is CronTriggerTimetable or type(timetable) is DeltaTriggerTimetable:
        return logical_date - timetable.interval, logical_date
    raise ValueError(
        f"Only airflow-core can compute the data interval of a manual run for {type(timetable).__name__}. "
        "Pass data_interval=(start, end)."
    )


def _get_recorded_outlet_events(msg: SucceedTask) -> list[dict[str, Any]]:
    """Return the asset events the server records for a task that succeeded, with the server's grouping."""
    plan = plan_outlet_events(msg.task_outlets or [], msg.outlet_events or [])
    recorded: list[dict[str, Any]] = []
    for name, uri in plan.assets:
        payloads = plan.payloads.get((name, uri)) or [({}, None)]
        recorded.extend(
            {"dest_asset_key": {"name": name, "uri": uri}, "extra": extra} for extra, _ in payloads
        )
    recorded.extend(
        {
            "dest_asset_key": {"name": name, "uri": uri},
            "extra": json.loads(extra),
            "source_alias_names": sorted(aliases),
        }
        for ((name, uri), _, extra), aliases in plan.from_aliases.items()
    )
    return recorded


def _explain_ignored_environment_variable(error: BaseException, api: InMemoryExecutionAPI) -> None:
    """Note the environment variable for a missing Variable or Connection, which ``run_task`` ignores."""
    if isinstance(error, AirflowRuntimeError) and error.error.error == ErrorType.VARIABLE_NOT_FOUND:
        missing = [
            (f"{_VARIABLE_ENV_PREFIX}{key.upper()}", "Variables only from its variables argument")
            for key in api.not_found_variables
            if error.error.detail == {"message": f"Variable {key} not found"}
        ]
    elif isinstance(error, AirflowNotFoundException):
        missing = [
            (f"{_CONNECTION_ENV_PREFIX}{conn_id.upper()}", "Connections only from its connections argument")
            for conn_id in api.not_found_connections
            if str(error) == f"The conn_id `{conn_id}` isn't defined"
        ]
    else:
        return
    for name, source in missing:
        if name in os.environ:
            error.add_note(f"run_task reads {source}, so it ignored the environment variable {name}.")
            return


@contextlib.contextmanager
def _answer_requests_outside_the_task(api: InMemoryExecutionAPI, ti: TaskInstance) -> Iterator[None]:
    """Answer the requests made before and after the task runs, such as an XCom backend's, from ``api``."""
    supervisor = InProcessTestSupervisor(
        id=ti.id,
        pid=os.getpid(),
        process=psutil.Process(),
        process_log=structlog.get_logger(logger_name="task").bind(),
        client=api.build_client(),
    )
    supervisor.comms = InProcessSupervisorComms(supervisor=supervisor)
    try:
        with set_supervisor_comms(supervisor.comms):
            yield
    finally:
        supervisor.selector.close()


@contextlib.contextmanager
def _restore_process_state() -> Iterator[None]:
    """
    Put back what the task runner changes for the whole process.

    That is the SIGTERM handler, the context environment variables, and the values the secrets masker
    redacts: a value the test gave must not be redacted in a later test.
    """
    handler = signal.getsignal(signal.SIGTERM)
    saved = {key: value for key, value in os.environ.items() if key.startswith(_CONTEXT_VARIABLE_PREFIX)}
    masker = _secrets_masker()
    patterns, replacer = set(masker.patterns), masker.replacer
    has_warned_short_secret = SecretsMasker._has_warned_short_secret
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, signal.SIG_DFL if handler is None else handler)
        for key in [key for key in os.environ if key.startswith(_CONTEXT_VARIABLE_PREFIX)]:
            del os.environ[key]
        os.environ.update(saved)
        masker.patterns, masker.replacer = patterns, replacer
        SecretsMasker._has_warned_short_secret = has_warned_short_secret


@contextlib.contextmanager
def _restore_params(operator: BaseOperator | MappedOperator, dag: DAG) -> Iterator[None]:
    """
    Run on copies of the params, so a value from ``conf`` does not stay for the next call.

    Applying ``conf`` sets the value of each Param object. A worker parses the Dag again for each run,
    so a real run never sees the value of an earlier run.
    """
    task_params, dag_params = operator.params, dag.params
    operator.params, dag.params = copy.deepcopy(task_params), copy.deepcopy(dag_params)
    try:
        yield
    finally:
        operator.params, dag.params = task_params, dag_params


@contextlib.contextmanager
def _read_secrets_from_execution_api_only() -> Iterator[None]:
    """Keep environment variables, a configured secrets backend and cached secrets out of the call."""
    previous = os.environ.get(EXECUTION_API_SECRETS_ONLY_ENV)
    cached, SecretCache._cache = SecretCache._cache, None
    os.environ[EXECUTION_API_SECRETS_ONLY_ENV] = "1"
    try:
        yield
    finally:
        SecretCache._cache = cached
        if previous is None:
            del os.environ[EXECUTION_API_SECRETS_ONLY_ENV]
        else:
            os.environ[EXECUTION_API_SECRETS_ONLY_ENV] = previous


def _store_upstream_values(
    api: InMemoryExecutionAPI,
    dag: DAG,
    run_id: str,
    upstream: Mapping[str, Any],
    mapped_upstream: Mapping[str, Sequence[Any]],
    upstream_xcoms: Mapping[tuple[str, str], Any],
) -> None:
    def store(task_id: str, map_index: int, key: str, value: Any) -> None:
        coordinate = XComCoordinate(dag_id=dag.dag_id, run_id=run_id, task_id=task_id)
        api.xcoms[dag.dag_id, run_id, task_id, key, map_index] = XCom._store(
            coordinate, map_index, key, value
        )

    def store_return_value(task_id: str, map_index: int, value: Any) -> None:
        # As the task runner does: each key of a multiple_outputs dict first, then the whole value.
        for key in _get_multiple_output_keys(dag.task_dict[task_id], value):
            store(task_id, map_index, key, value[key])
        store(task_id, map_index, XCom.XCOM_RETURN_KEY, value)

    for task_id, value in upstream.items():
        store_return_value(task_id, -1, value)
    for task_id, values in mapped_upstream.items():
        for index, value in enumerate(values):
            store_return_value(task_id, index, value)
    for (task_id, key), value in upstream_xcoms.items():
        store(task_id, -1, key, value)
