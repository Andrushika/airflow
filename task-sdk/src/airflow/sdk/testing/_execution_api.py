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
"""What ``run_task`` adds to the in-memory Execution API: Dag run triggers and the wording of a refusal."""

from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Any

import httpx2

from airflow.sdk.api._in_memory import InMemoryExecutionAPI, Refusal, _Request
from airflow.sdk.api.datamodels._generated import TriggerDAGRunPayload

if TYPE_CHECKING:
    from datetime import datetime

_COUNT_ROUTE = "GET /dag-runs/count"
_TRIGGER_ROUTE = "POST /dag-runs/{dag_id}/{run_id}"

# What a task that sends each refused request does, which completes "run_task does not support a task that".
REFUSED_ACTIONS: dict[str, str] = {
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
    _COUNT_ROUTE: "counts runs of a Dag",
    "GET /dag-runs/previous": "reads an earlier run of a Dag",
    "POST /dag-runs/{dag_id}/{run_id}/clear": "clears a Dag run",
    "GET /dags/{dag_id}": "reads the details of a Dag",
    "GET /hitlDetails/{task_instance_id}": "reads the response to a request for human input",
    "PATCH /hitlDetails/{task_instance_id}": "records the response to a request for human input",
    "POST /hitlDetails/{task_instance_id}": "asks a human for input",
}

_READS_ANOTHER_RUN = "asks for data of another Dag run"
_READS_AN_ITERATION = "reads the result of a given iteration of a task loop"
_ACTIONS_BY_REASON: dict[str, str] = {
    "other_dag_run": _READS_ANOTHER_RUN,
    "other_task_instances": "counts task instances other than those of its own mapped task in this Dag run",
    "unknown_expansion": (
        "needs the number of instances of a mapped task, which run_task cannot work out from the values "
        "the test gives"
    ),
    "awaiting_input": "waits for human input",
}
_ACTIONS_BY_QUERY_PARAMETER: dict[str | None, str] = {
    "include_prior_dates": _READS_ANOTHER_RUN,
    "previous_iteration": _READS_AN_ITERATION,
    "region_id": _READS_AN_ITERATION,
    "region_index": _READS_AN_ITERATION,
}


_KEPT_AFTER_A_DEFERRAL = (
    "variables",
    "connections",
    "xcoms",
    "dag_result_xcoms",
    "task_state",
    "previous_success",
    "skipped_downstream",
    "triggered_dag_runs",
)


def describe_refusal(refusal: Refusal) -> str:
    """Say what the task tried to do, and name the request."""
    request = refusal.route or f"{refusal.method} {refusal.path}"
    if refusal.reason == "route":
        action = REFUSED_ACTIONS.get(request)
    elif refusal.reason == "query_parameter":
        action = _ACTIONS_BY_QUERY_PARAMETER.get(refusal.query_param)
        request = f"{request} with {refusal.query_param}"
    else:
        action = _ACTIONS_BY_REASON.get(refusal.reason)
    if action is None:
        return f"run_task does not support the Execution API request {request} (reason: {refusal.reason})"
    return f"run_task does not support a task that {action} (Execution API request: {request})"


class RunTaskExecutionAPI(InMemoryExecutionAPI):
    """
    Record the Dag runs that the task triggers, which ``InMemoryExecutionAPI`` refuses, and resume a deferral.

    ``TriggerDagRunOperator`` first counts the runs that have the run id it is about to trigger. The count
    is 0 for a run that this API does not know, and that is only right if the task then triggers the run. So
    ``raise_if_refused`` also reports a count that no trigger followed.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        # dag_id, run_id and request body of each Dag run the task triggered.
        self.triggered_dag_runs: list[tuple[str, str, TriggerDAGRunPayload]] = []
        self._counted: dict[tuple[str, str], Refusal] = {}
        self._start_date: datetime | None = None

    def raise_if_refused(self, task_error: BaseException | None = None) -> None:
        refusals = [*self.refusals, *self._counted.values()]
        if not refusals:
            return
        error = NotImplementedError("\n".join(sorted(set(map(describe_refusal, refusals)))))
        if task_error is not None and not self.refusals:
            # The task can fail for a reason of its own between the count and the trigger.
            raise error from task_error
        raise error

    def build_resumed(self, next_method: str, next_kwargs: dict[str, Any]) -> RunTaskExecutionAPI:
        """Return the API for the rest of the try after a deferral, with what the task stored before it."""
        run_context = self.run_context.model_copy(
            update={"next_method": next_method, "next_kwargs": next_kwargs, "start_date": self._start_date}
        )
        api = RunTaskExecutionAPI(
            run_context, task_id=self.task_id, map_index=self.map_index, map_indexes=self.map_indexes
        )
        for name in _KEPT_AFTER_A_DEFERRAL:
            setattr(api, name, copy.copy(getattr(self, name)))
        return api

    def _answer(self, request: httpx2.Request) -> httpx2.Response:
        route, path = self.match_route(request)
        params = request.url.params
        if route == _TRIGGER_ROUTE:
            return self._trigger_dag_run(path["dag_id"], path["run_id"], request)
        if route == _COUNT_ROUTE and sorted(params.keys()) == ["dag_id", "run_ids"]:
            return self._count_dag_runs(params["dag_id"], params.get_list("run_ids"), request)
        return super()._answer(request)

    def _start_task_instance(self, request: _Request) -> httpx2.Response:
        self._start_date = self.run_context.start_date or request.body.start_date
        return super()._start_task_instance(request)

    def _has_dag_run(self, dag_id: str, run_id: str) -> bool:
        dag_run = self.run_context.dag_run
        return (dag_id, run_id) == (dag_run.dag_id, dag_run.run_id) or any(
            (dag_id, run_id) == triggered[:2] for triggered in self.triggered_dag_runs
        )

    def _count_dag_runs(self, dag_id: str, run_ids: list[str], request: httpx2.Request) -> httpx2.Response:
        known = {run_id for run_id in run_ids if self._has_dag_run(dag_id, run_id)}
        for run_id in set(run_ids) - known:
            self._counted[dag_id, run_id] = Refusal(request.method, request.url.path, _COUNT_ROUTE, "route")
        return httpx2.Response(200, json=len(known))

    def _trigger_dag_run(self, dag_id: str, run_id: str, request: httpx2.Request) -> httpx2.Response:
        self._counted.pop((dag_id, run_id), None)
        if self._has_dag_run(dag_id, run_id):
            return httpx2.Response(409, json={"detail": "A run with this run id exists"})
        body = TriggerDAGRunPayload.model_validate_json(request.content)
        self.triggered_dag_runs.append((dag_id, run_id, body))
        return httpx2.Response(204)
