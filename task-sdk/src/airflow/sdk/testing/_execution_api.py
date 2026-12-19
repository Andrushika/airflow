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
An in-memory stand-in for the Execution API, serving one task instance from dictionaries.

The rules for the XCom keys only Airflow writes, the mapped length of a return value and the asset events
a task records repeat those of the airflow-core server. airflow-core's contract test compares what a task
gets from them with the real server.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from functools import cached_property
from typing import Any
from urllib.parse import quote

import httpx2
from pydantic import JsonValue, TypeAdapter, ValidationError

from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import (
    AssetProfile,
    ConnectionResponse,
    DagRun,
    PrevSuccessfulDagRunResponse,
    TaskStateStorePutBody,
    TIAwaitingInputStatePayload,
    TIDeferredStatePayload,
    TIEnterRunningPayload,
    TIHeartbeatInfo,
    TIRescheduleStatePayload,
    TIRetryStatePayload,
    TIRunContext,
    TISkippedDownstreamTasksStatePayload,
    TISuccessStatePayload,
    TITargetStatePayload,
    TITerminalStatePayload,
    TriggerDAGRunPayload,
    VariablePostBody,
)
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.configuration import conf

# dag_id, run_id, task_id, key, map_index
_XComKey = tuple[str, str, str, str, int]

_NOT_FOUND = {"detail": {"reason": "not_found"}}

_READS_PREVIOUS_ITERATION = "reads the result of the previous iteration of a task loop"
_READS_ANOTHER_RUN = "reads an XCom of another Dag run"
_COUNTS_OTHER_TASK_INSTANCES = "counts task instances other than those of its own mapped task in this Dag run"
_COUNTS_UNKNOWN_EXPANSION = (
    "counts the instances of its own mapped task, and run_task cannot work out their number from the "
    "values the test gives"
)

_TIStateUpdate = (
    TITerminalStatePayload
    | TISuccessStatePayload
    | TITargetStatePayload
    | TIDeferredStatePayload
    | TIRescheduleStatePayload
    | TIAwaitingInputStatePayload
    | TIRetryStatePayload
)
_STATE_UPDATE_ADAPTER: TypeAdapter[_TIStateUpdate] = TypeAdapter(_TIStateUpdate)


@dataclass(frozen=True)
class RouteSpec:
    handler: str
    query: tuple[str, ...] = ()
    refused_query: dict[str, str] = field(default_factory=dict)
    body: Any = None
    assumption: str | None = None

    @cached_property
    def body_adapter(self) -> TypeAdapter[Any]:
        return TypeAdapter(self.body)


# The routes of the real Execution API that this server answers, as "METHOD path", with the method that
# answers each, the query parameters it answers, those it refuses with what a task that sends one does,
# and the type of the request body. A request to a route in neither table, with any other query
# parameter, or with a body that its type rejects, is refused. airflow-core's contract test fails when a
# route of either table, or a query parameter here, is not on the real server, when a body type here
# differs from the real one, or when a real route that neither table names matches a route here, which
# this server would answer. Any other real route or query parameter that neither table names passes it: a
# task sends one only once the Task SDK client does, and this server refuses it. A request is matched to
# the first entry of REFUSED_ROUTES that matches it, else to the first entry of ROUTES, so no answered
# route takes the request of a refused one, and in each table a literal path segment is listed before a
# parameter in its place.
ROUTES: dict[str, RouteSpec] = {
    "PATCH /task-instances/{task_instance_id}/run": RouteSpec(
        "_start_task_instance",
        body=TIEnterRunningPayload,
        assumption="this try was not rescheduled before, and Airflow does not run in multi-team mode",
    ),
    "PATCH /task-instances/{task_instance_id}/state": RouteSpec("_accept", body=_TIStateUpdate),
    "PUT /task-instances/{task_instance_id}/heartbeat": RouteSpec("_accept_heartbeat", body=TIHeartbeatInfo),
    "PUT /task-instances/{task_instance_id}/rtif": RouteSpec(
        "_set_rendered_fields", body=dict[str, JsonValue]
    ),
    "PATCH /task-instances/{task_instance_id}/rendered-map-index": RouteSpec(
        "_set_rendered_map_index", body=str
    ),
    "PATCH /task-instances/{task_instance_id}/skip-downstream": RouteSpec(
        "_skip_downstream", body=TISkippedDownstreamTasksStatePayload
    ),
    "GET /task-instances/{task_instance_id}/validate-inlets-and-outlets": RouteSpec(
        "_validate_assets", assumption="every asset in the inlets and outlets of the task is active"
    ),
    "GET /task-instances/{task_instance_id}/previous-successful-dagrun": RouteSpec("_get_previous_success"),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/slice": RouteSpec(
        "_get_xcom_slice",
        query=("start", "stop", "step"),
        refused_query={
            "include_prior_dates": _READS_ANOTHER_RUN,
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/item/{offset}": RouteSpec(
        "_get_xcom_item", refused_query={"previous_iteration": _READS_PREVIOUS_ITERATION}
    ),
    "GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": RouteSpec(
        "_get_xcom",
        query=("map_index", "include_prior_dates"),
        refused_query={
            "offset": "reads a value of a mapped task by its position",
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "HEAD /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": RouteSpec(
        "_count_xcoms",
        refused_query={
            "map_index": "counts the XComs of one map index",
            "previous_iteration": _READS_PREVIOUS_ITERATION,
        },
    ),
    "POST /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": RouteSpec(
        "_set_xcom", query=("map_index", "dag_result", "mapped_length"), body=JsonValue
    ),
    "DELETE /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}": RouteSpec("_delete_xcom", query=("map_index",)),
    "GET /connections/{connection_id:path}": RouteSpec("_get_connection"),
    "GET /variables/keys": RouteSpec("_list_variable_keys", query=("prefix", "limit", "offset")),
    "GET /variables/{variable_key:path}": RouteSpec("_get_variable"),
    "PUT /variables/{variable_key:path}": RouteSpec("_set_variable", body=VariablePostBody),
    "DELETE /variables/{variable_key:path}": RouteSpec("_delete_variable"),
    "GET /store/ti/{task_instance_id}/{key:path}": RouteSpec(
        "_get_task_state",
        assumption="no earlier try or reschedule of the task instance stored a value under the key",
    ),
    "PUT /store/ti/{task_instance_id}/{key:path}": RouteSpec("_set_task_state", body=TaskStateStorePutBody),
    "DELETE /store/ti/{task_instance_id}/{key:path}": RouteSpec("_delete_task_state"),
    "DELETE /store/ti/{task_instance_id}": RouteSpec("_clear_task_state"),
    "POST /dag-runs/{dag_id}/{run_id}": RouteSpec(
        "_trigger_dag_run",
        body=TriggerDAGRunPayload,
        assumption="the Dag to trigger exists, accepts the run and has no other run with the run id",
    ),
    "GET /task-instances/count": RouteSpec(
        "_count_own_task_instances",
        query=("dag_id", "run_ids", "task_ids"),
        refused_query=dict.fromkeys(
            ("map_index", "task_group_id", "logical_dates", "states"), _COUNTS_OTHER_TASK_INSTANCES
        ),
    ),
}

# Routes of the real Execution API that a task's token may call and this server refuses, with what a task
# that sends the request does, which completes "run_task does not support a task that ...".
REFUSED_ROUTES: dict[str, str] = {
    "PATCH /task-instances/{task_instance_id}/dag-run-note": "sets the note of its Dag run",
    "GET /task-instances/breadcrumbs": "reads the finished task instances of a Dag run",
    "GET /task-instances/states": "reads the states of task instances of a Dag",
    "GET /task-instances/previous/{dag_id}/{task_id}": "reads an earlier task instance of a task",
    "GET /task-reschedules/{task_instance_id}/start_date": "reads the start date of its first reschedule",
    "GET /store/asset/by-name/value": "reads a value from the state store of an asset",
    "PUT /store/asset/by-name/value": "writes a value to the state store of an asset",
    "DELETE /store/asset/by-name/value": "deletes a value from the state store of an asset",
    "DELETE /store/asset/by-name/clear": "clears the state store of an asset",
    "GET /store/asset/by-uri/value": "reads a value from the state store of an asset",
    "PUT /store/asset/by-uri/value": "writes a value to the state store of an asset",
    "DELETE /store/asset/by-uri/value": "deletes a value from the state store of an asset",
    "DELETE /store/asset/by-uri/clear": "clears the state store of an asset",
    "GET /asset-events/by-asset": "reads the events of an asset",
    "GET /asset-events/by-asset-alias": "reads the events of an asset alias",
    "GET /assets/by-alias": "reads the assets of an asset alias",
    "GET /assets/by-name": "reads an asset by its name",
    "GET /assets/by-uri": "reads an asset by its URI",
    "GET /dag-runs/count": "counts runs of a Dag",
    "GET /dag-runs/previous": "reads an earlier run of a Dag",
    "GET /dag-runs/{dag_id}/previous": "reads an earlier run of a Dag",
    "GET /dag-runs/{dag_id}/{run_id}": "reads a Dag run",
    "GET /dag-runs/{dag_id}/{run_id}/state": "reads the state of a Dag run",
    "POST /dag-runs/{dag_id}/{run_id}/clear": "clears a Dag run",
    "GET /dags/{dag_id}": "reads the details of a Dag",
    "GET /hitlDetails/{task_instance_id}": "reads the response to a request for human input",
    "PATCH /hitlDetails/{task_instance_id}": "records the response to a request for human input",
    "POST /hitlDetails/{task_instance_id}": "asks a human for input",
}

_DOT_SEGMENTS = {".": "%2E", "..": "%2E%2E"}


def _compile_path(template: str) -> re.Pattern[str]:
    """
    Match a path the way Starlette matches the template: ``{name}`` is one segment, ``{name:path}`` any.

    The Task SDK does not depend on Starlette, so its ``compile_path`` is not available here.
    """
    return re.compile(
        "".join(
            f"(?P<{param[1]}>{'.+' if param[2] else '[^/]+'})"
            if (param := re.fullmatch(r"\{(\w+)(:path)?\}", part))
            else re.escape(part)
            for part in re.split(r"(\{\w+(?::path)?\})", template)
        )
    )


def _includes_prior_dates(request: httpx2.Request) -> bool:
    return request.url.params.get("include_prior_dates", "").lower() == "true"


def _get_int(request: httpx2.Request, name: str) -> int | None:
    value = request.url.params.get(name)
    return None if value is None else int(value)


LOOP_XCOM_PREFIX = "_airflow_loop_"
EXTERNAL_CLEAR_TARGET_XCOM_KEY = "_airflow_external_clear_target"


class XComWriteRejected(ValueError):
    """An XCom write the Execution API refuses with a 400, with the ``detail`` it answers with."""

    def __init__(self, detail: str | dict[str, str]) -> None:
        super().__init__(detail if isinstance(detail, str) else detail["message"])
        self.detail = detail


def check_xcom_key_writable(key: str) -> None:
    """Refuse a key that only Airflow writes."""
    if key.startswith(LOOP_XCOM_PREFIX):
        raise XComWriteRejected("Reserved loop XCom key")
    if key == EXTERNAL_CLEAR_TARGET_XCOM_KEY:
        raise XComWriteRejected("Reserved XCom key")


def check_mapped_length(key: str, mapped_length: int | None, *, max_map_length: int) -> None:
    """Refuse a mapped length on a key the scheduler does not read, or one longer than the limit."""
    if mapped_length is None:
        return
    if key != BaseXCom.XCOM_RETURN_KEY:
        raise XComWriteRejected(
            {
                "reason": "invalid_mapped_length_key",
                "message": f"mapped_length is only valid for the {BaseXCom.XCOM_RETURN_KEY!r} key.",
            }
        )
    if mapped_length > max_map_length:
        raise XComWriteRejected(
            {
                "reason": "unmappable_return_value_length",
                "message": "pushed value is too large to map as a downstream's dependency",
            }
        )


# An asset by name and URI.
AssetKey = tuple[str, str]


@dataclass
class OutletEventPlan:
    """
    The asset events to record for a task that succeeded.

    Every event is recorded with the partition key of the run, unless the task gave the event its own.

    :param assets: The declared assets, without duplicates, in the order the task declares them.
    :param payloads: For each asset, the events the task wrote to it directly, as extra and the partition
        key to record. An asset with no payload gets one event with no extra.
    :param from_aliases: For each distinct asset, asset extra and event extra sent through a declared alias,
        the names of the aliases that sent it. The extras are JSON with sorted keys.
    """

    assets: list[AssetKey] = field(default_factory=list)
    payloads: dict[AssetKey, list[tuple[dict[str, Any], str | None]]] = field(default_factory=dict)
    from_aliases: dict[tuple[AssetKey, str, str], set[str]] = field(default_factory=dict)


def plan_outlet_events(
    task_outlets: Iterable[AssetProfile],
    outlet_events: Iterable[Mapping[str, Any]],
    *,
    run_partition_key: str | None,
) -> OutletEventPlan:
    """
    Group the outlet events a task sent into the asset events to record.

    An event sent through an alias is recorded only for a declared alias. Events through several aliases
    with the same asset and extras become one event.
    """
    outlets = list(task_outlets)
    events = list(outlet_events)
    plan = OutletEventPlan()
    for outlet in outlets:
        if (
            outlet.type == "Asset"
            and outlet.name
            and outlet.uri
            and (outlet.name, outlet.uri) not in plan.assets
        ):
            plan.assets.append((outlet.name, outlet.uri))
    for event in events:
        if "source_alias_name" in event:
            continue
        key = (event["dest_asset_key"]["name"], event["dest_asset_key"]["uri"])
        partition_key = event.get("partition_key")
        plan.payloads.setdefault(key, []).append(
            (event["extra"], run_partition_key if partition_key is None else partition_key)
        )
    aliases = {outlet.name for outlet in outlets if outlet.type == "AssetAlias" and outlet.name}
    for event in events:
        alias = event.get("source_alias_name")
        if alias is None or alias not in aliases:
            continue
        key = (event["dest_asset_key"]["name"], event["dest_asset_key"]["uri"])
        group = (
            key,
            json.dumps(event.get("dest_asset_extra", {}), sort_keys=True),
            json.dumps(event["extra"], sort_keys=True),
        )
        plan.from_aliases.setdefault(group, set()).add(alias)
    return plan


class _NoRetryClient(Client):
    def request(self, *args: Any, **kwargs: Any) -> httpx2.Response:
        kwargs["retry"] = False
        return super().request(*args, **kwargs)


class InMemoryExecutionAPI:
    """
    Answer the Execution API requests of one task instance from dictionaries.

    A request it refuses gets a 501 and is recorded in ``unhandled``, so the caller can fail loudly
    instead of letting the task see an answer the real server would not give.
    """

    def __init__(
        self,
        dag_run: DagRun,
        *,
        max_tries: int,
        should_retry: bool,
        task_instances: Mapping[str, Sequence[int] | None],
        task_coordinates: tuple[str, int] = ("", -1),
    ) -> None:
        own = task_instances.get(task_coordinates[0])
        self.run_context = TIRunContext(
            dag_run=dag_run,
            max_tries=max_tries,
            should_retry=should_retry,
            expanded_ti_count=None if own is None or -1 in own else len(own),
        )
        self.task_instances = task_instances
        # The task id and map index of the task instance this server runs.
        self.task_coordinates = task_coordinates
        self.xcoms: dict[_XComKey, Any] = {}
        self.variables: dict[str, str] = {}
        self.connections: dict[str, ConnectionResponse] = {}
        self.not_found_variables: list[str] = []
        self.not_found_connections: list[str] = []
        self.task_store: dict[str, Any] = {}
        self.previous_success = PrevSuccessfulDagRunResponse()
        self.skipped_downstream: list[str] = []
        self.rendered_fields: dict[str, Any] | None = None
        self.rendered_map_index: str | None = None
        # dag_id, run_id and request body of each Dag run the task triggered.
        self.triggered_dag_runs: list[tuple[str, str, TriggerDAGRunPayload]] = []
        # The body of each state update the task instance sent, in order.
        self.state_updates: list[_TIStateUpdate] = []
        self.unhandled: list[str] = []
        self.answered_routes: set[str] = set()
        self._routes = [
            (route, _compile_path(route.split(" ", 1)[1])) for route in [*REFUSED_ROUTES, *ROUTES]
        ]

    def build_client(self) -> Client:
        client = _NoRetryClient(base_url=None, dry_run=True, token="", transport=httpx2.MockTransport(self))
        client.base_url = "http://in-memory.invalid./"
        return client

    def __call__(self, request: httpx2.Request) -> httpx2.Response:
        route, match = self._match_route(request)
        if match is None:
            return self._refuse(request, None, ", a route it does not declare")
        if route not in ROUTES:
            return self._refuse(request, REFUSED_ROUTES[route])
        spec = ROUTES[route]
        for name in request.url.params:
            if name not in spec.query:
                return self._refuse(
                    request, spec.refused_query.get(name), f" with the query parameter {name}"
                )
        try:
            spec.body_adapter.validate_json(request.content or b"null")
        except ValidationError as e:
            return self._refuse(request, None, f" with a body that its type rejects: {e}")
        self.answered_routes.add(route)
        return getattr(self, spec.handler)(match, request)

    def _match_route(self, request: httpx2.Request) -> tuple[str, re.Match[str] | None]:
        """Return the first real route that matches the request, or the method and path if none does."""
        for route, pattern in self._routes:
            if route.startswith(f"{request.method} ") and (match := pattern.fullmatch(request.url.path)):
                return route, match
        return f"{request.method} {request.url.path}", None

    def _refuse(self, request: httpx2.Request, task_action: str | None, suffix: str = "") -> httpx2.Response:
        route, _ = self._match_route(request)
        if task_action is None:
            message = f"run_task does not support the Execution API request {route}{suffix}"
        else:
            message = f"run_task does not support a task that {task_action} (Execution API request: {route})"
        self.unhandled.append(message)
        return httpx2.Response(
            501, json={"detail": {"reason": "not implemented in memory", "message": message}}
        )

    def raise_if_unhandled(self) -> None:
        if self.unhandled:
            raise NotImplementedError("\n".join(sorted(set(self.unhandled))))

    def _start_task_instance(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, content=self.run_context.model_dump_json())

    def _accept(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.state_updates.append(_STATE_UPDATE_ADAPTER.validate_json(request.content))
        payload = json.loads(request.content)
        # The server stores the label a terminal state carries, also when it is None after a retry.
        if "rendered_map_index" in payload:
            self.rendered_map_index = payload["rendered_map_index"]
        succeeded = payload.get("state") == "success"
        if succeeded and (target := payload.get("external_clear_target")) is not None:
            # Tasks cannot write this key, so the server writes it from the payload of the success.
            task_id, map_index = self.task_coordinates
            dag_run = self.run_context.dag_run
            key = (dag_run.dag_id, dag_run.run_id, task_id, EXTERNAL_CLEAR_TARGET_XCOM_KEY, map_index)
            # The server serializes the payload once more as it writes it, so a reader gets the JSON text.
            self.xcoms[key] = json.dumps(target)
        if succeeded and conf.getboolean("state_store", "clear_on_success", fallback=False):
            self.task_store.clear()
        return httpx2.Response(204)

    def _accept_heartbeat(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(204)

    def _get_previous_success(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, content=self.previous_success.model_dump_json())

    def _set_rendered_fields(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.rendered_fields = json.loads(request.content)
        return httpx2.Response(201, json={"message": "ok"})

    def _set_rendered_map_index(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.rendered_map_index = json.loads(request.content)
        return httpx2.Response(204)

    def _skip_downstream(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        for task in json.loads(request.content)["tasks"]:
            task_id = task if isinstance(task, str) else task[0]
            if task_id not in self.skipped_downstream:
                self.skipped_downstream.append(task_id)
        return httpx2.Response(204)

    def _count_own_task_instances(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        """Answer the count the task runner asks for its own task, to read a task of its mapped task group."""
        task_id, _ = self.task_coordinates
        dag_run = self.run_context.dag_run
        own = [("dag_id", dag_run.dag_id), ("run_ids", dag_run.run_id), ("task_ids", task_id)]
        map_indexes = self.task_instances.get(task_id, [-1])
        if sorted(request.url.params.multi_items()) != own or (map_indexes is not None and -1 in map_indexes):
            return self._refuse(request, _COUNTS_OTHER_TASK_INSTANCES)
        if self.run_context.expanded_ti_count is None:
            return self._refuse(request, _COUNTS_UNKNOWN_EXPANSION)
        return httpx2.Response(200, json=self.run_context.expanded_ti_count)

    def _trigger_dag_run(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        target = (match["dag_id"], match["run_id"])
        dag_run = self.run_context.dag_run
        existing = {(dag_run.dag_id, dag_run.run_id), *(run[:2] for run in self.triggered_dag_runs)}
        if target in existing:
            message = f"A run already exists for Dag '{target[0]}' with run_id '{target[1]}'"
            return httpx2.Response(409, json={"detail": {"reason": "already_exists", "message": message}})
        self.triggered_dag_runs.append((*target, TriggerDAGRunPayload.model_validate_json(request.content)))
        return httpx2.Response(204)

    def _validate_assets(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        return httpx2.Response(200, json={"inactive_assets": []})

    def _get_xcom_values(self, match: re.Match[str]) -> list[Any]:
        """Return the XComs of every map index of the task the request names, in map index order."""
        wanted = (match["dag_id"], match["run_id"], match["task_id"], match["key"])
        return [value for key, value in sorted(self.xcoms.items()) if key[:4] == wanted]

    def _get_xcom_key(self, match: re.Match[str], request: httpx2.Request) -> _XComKey:
        map_index = _get_int(request, "map_index")
        return (
            match["dag_id"],
            match["run_id"],
            match["task_id"],
            match["key"],
            -1 if map_index is None else map_index,
        )

    def _refuse_read(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response | None:
        """Refuse a read of XComs this server does not hold: those of another run."""
        dag_run = self.run_context.dag_run
        if (match["dag_id"], match["run_id"]) != (dag_run.dag_id, dag_run.run_id):
            return self._refuse(request, _READS_ANOTHER_RUN)
        return None

    def _get_xcom_slice(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        if (refused := self._refuse_read(match, request)) is not None:
            return refused
        selected = slice(_get_int(request, "start"), _get_int(request, "stop"), _get_int(request, "step"))
        return httpx2.Response(200, json=self._get_xcom_values(match)[selected])

    def _get_xcom_item(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        # A key that ends in "/item/<text>" reaches this route on the server too, which rejects the offset.
        if not re.fullmatch(r"-?\d+", match["offset"]):
            return httpx2.Response(422, json={"detail": "offset is not an integer"})
        if (refused := self._refuse_read(match, request)) is not None:
            return refused
        values = self._get_xcom_values(match)
        offset = int(match["offset"])
        if -len(values) <= offset < len(values):
            return httpx2.Response(200, json=values[offset])
        return httpx2.Response(404, json=_NOT_FOUND)

    def _get_xcom(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        if (refused := self._refuse_read(match, request)) is not None:
            return refused
        key = self._get_xcom_key(match, request)
        if key in self.xcoms:
            return httpx2.Response(200, json={"key": match["key"], "value": self.xcoms[key]})
        # The server then answers with the value of the latest earlier run that has one.
        if _includes_prior_dates(request):
            return self._refuse(request, _READS_ANOTHER_RUN)
        params = request.url.params
        if "map_index" not in params and self._get_xcom_values(match):
            # The server redirects a read of every instance of a mapped task to its slice.
            segment = quote(match["key"], safe="")
            location = f"{_DOT_SEGMENTS.get(segment, segment)}/slice"
            if request.url.query:
                location = f"{location}?{request.url.query.decode()}"
            return httpx2.Response(307, headers={"location": location})
        return httpx2.Response(404, json=_NOT_FOUND)

    def _count_xcoms(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        if (refused := self._refuse_read(match, request)) is not None:
            return refused
        count = len(self._get_xcom_values(match))
        return httpx2.Response(200, headers={"Content-Range": f"map_indexes {count}"})

    def _set_xcom(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        try:
            check_xcom_key_writable(match["key"])
            check_mapped_length(
                match["key"],
                _get_int(request, "mapped_length"),
                max_map_length=conf.getint("core", "max_map_length", fallback=1024),
            )
        except XComWriteRejected as e:
            return httpx2.Response(400, json={"detail": e.detail})
        key = self._get_xcom_key(match, request)
        if not self._has_task_instance(key):
            message = f"Task Instance {match['task_id']!r} not found in {match['run_id']!r}"
            return httpx2.Response(404, json={"detail": {"reason": "not_found", "message": message}})
        # The client sends no body for a None value, and the server stores it as None.
        self.xcoms[key] = json.loads(request.content) if request.content else None
        return httpx2.Response(201, json={"message": "ok"})

    def _delete_xcom(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        try:
            check_xcom_key_writable(match["key"])
        except XComWriteRejected as e:
            return httpx2.Response(400, json={"detail": e.detail})
        self.xcoms.pop(self._get_xcom_key(match, request), None)
        return httpx2.Response(200, json={"message": "ok"})

    def _has_task_instance(self, key: _XComKey) -> bool:
        """
        Whether the XCom key names a task instance of this run.

        A mapped task whose instances ``run_task`` cannot work out takes any map index from 0.
        """
        dag_id, run_id, task_id, _, map_index = key
        dag_run = self.run_context.dag_run
        if (dag_id, run_id) != (dag_run.dag_id, dag_run.run_id) or task_id not in self.task_instances:
            return False
        map_indexes = self.task_instances[task_id]
        return map_index >= 0 if map_indexes is None else map_index in map_indexes

    def _get_connection(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        if conn := self.connections.get(match["connection_id"]):
            return httpx2.Response(200, content=conn.model_dump_json(by_alias=True))
        self.not_found_connections.append(match["connection_id"])
        return httpx2.Response(404, json=_NOT_FOUND)

    def _list_variable_keys(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        prefix = request.url.params.get("prefix", "")
        offset = _get_int(request, "offset") or 0
        limit = _get_int(request, "limit")
        keys = sorted(key for key in self.variables if key.startswith(prefix))
        page = keys[offset:] if limit is None else keys[offset : offset + limit]
        return httpx2.Response(200, json={"keys": page, "total_entries": len(keys)})

    def _get_variable(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        key = match["variable_key"]
        if key in self.variables:
            return httpx2.Response(200, json={"key": key, "value": self.variables[key]})
        self.not_found_variables.append(key)
        return httpx2.Response(404, json=_NOT_FOUND)

    def _set_variable(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.variables[match["variable_key"]] = json.loads(request.content)["val"]
        return httpx2.Response(201, json={"message": "ok"})

    def _delete_variable(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.variables.pop(match["variable_key"], None)
        return httpx2.Response(204)

    def _get_task_state(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        if match["key"] in self.task_store:
            return httpx2.Response(200, json={"value": self.task_store[match["key"]]})
        return httpx2.Response(404, json=_NOT_FOUND)

    def _set_task_state(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.task_store[match["key"]] = json.loads(request.content)["value"]
        return httpx2.Response(204)

    def _delete_task_state(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.task_store.pop(match["key"], None)
        return httpx2.Response(204)

    def _clear_task_state(self, match: re.Match[str], request: httpx2.Request) -> httpx2.Response:
        self.task_store.clear()
        return httpx2.Response(204)
