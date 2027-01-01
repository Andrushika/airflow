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

import asyncio
import json
import os
import random
import signal
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
import structlog
from asgiref.sync import SyncToAsync
from fastapi import FastAPI, Request
from fastapi.testclient import TestClient
from starlette.routing import Mount
from structlog.testing import CapturingLogger

from airflow import settings
from airflow.api_fastapi.app import cached_app
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.executors.workloads.task import ExecuteTask
from airflow.sdk.api.client import Client
from airflow.sdk.api.datamodels._generated import BundleInfo, TaskInstance as TIModel
from airflow.sdk.execution_time.supervisor import ActivitySubprocess
from airflow.sdk.execution_time.task_runner import main

from tests_common.test_utils.config import conf_vars

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance


@pytest.fixture(autouse=True)
def _restore_lifespan_registry():
    snapshot = dict(lifespan.registry._services)
    yield
    lifespan.registry._services = snapshot


def _get_execution_api_app(root_app: FastAPI) -> FastAPI:
    """Find the mounted execution API sub-app."""
    for route in root_app.routes:
        if isinstance(route, Mount) and route.path == "/execution" and isinstance(route.app, FastAPI):
            return route.app
    raise RuntimeError("Execution API sub-app not found")


@pytest.fixture
def exec_app(client):
    """Return the execution API sub-app."""
    return _get_execution_api_app(client.app)


@pytest.fixture
def async_db_engine():
    previous_engine, previous_session = settings.async_engine, settings.AsyncSession
    settings._configure_async_session()
    try:
        yield settings.async_engine
    finally:
        settings.async_engine, settings.AsyncSession = previous_engine, previous_session


@pytest.fixture
def client(request: pytest.FixtureRequest, async_db_engine):
    app = cached_app(apps="execution")
    exec_app = _get_execution_api_app(app)

    async def mock_require_auth(request: Request) -> TIToken:
        from uuid import UUID

        raw_id = request.path_params.get(
            "task_instance_id",
            request.path_params.get(
                "connection_test_id",
                request.path_params.get("callback_id", "00000000-0000-0000-0000-000000000000"),
            ),
        )
        try:
            ti_id = UUID(raw_id)
        except ValueError:
            # Raw (uncoerced) path param; fall back so the route's own validation returns 422.
            ti_id = UUID("00000000-0000-0000-0000-000000000000")
        return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

    exec_app.dependency_overrides[require_auth] = mock_require_auth

    with TestClient(app, headers={"Authorization": "Bearer fake"}) as client:
        try:
            yield client
        finally:
            client.portal.call(async_db_engine.dispose)

    exec_app.dependency_overrides.pop(require_auth, None)


@pytest.fixture(scope="module")
def in_process_execution_api():
    # Building the versioned routes is expensive, but each test needs its own client headers and cookies.
    return InProcessExecutionAPI()


@pytest.fixture
def task_sdk_client(in_process_execution_api):
    """
    A Task SDK client that sends its real requests to this tree's Execution API in process.

    It is built the way the Dag processor and triggerer build theirs. Requests carry the
    client's real ``Airflow-API-Version`` header and reach the real routes and database,
    so a mismatch between what the client assumes and what the server does fails here.
    Authorization is bypassed in process; the security tests cover it.
    """
    client = Client(base_url=None, token="", dry_run=True, transport=in_process_execution_api.transport)
    client.base_url = "http://in-process.invalid./"
    with client:
        yield client
    # discard_async_engine_pool drops the pool after each test without closing its connections, and this API
    # outlives the test, so they would stay open until garbage collection and could use up the server's limit.
    loop = in_process_execution_api.transport.app.loop
    asyncio.run_coroutine_threadsafe(settings.dispose_async_engine(), loop).result(timeout=5)


@pytest.fixture
def run_in_task_process():
    """
    Run a task instance in a task process as a worker does, and return the exception its task log reports.

    The exception is its class name and its text, as ``type(e).__name__`` and ``str(e)`` give them:
    ``("NoneType", "None")`` when the task raised none.

    A supervisor in this process starts a task process that runs ``task_runner.main()``: it parses the
    Dag file, runs the task and sends its requests to the supervisor, which answers them with the client
    it is given.

    A worker on macOS starts a new interpreter; this task process is always forked, so it keeps the
    test's clock and configuration. It gets what a new process has where this test process differs:
    asgiref's one ``sync_to_async`` executor, which a fork would leave without its thread once this
    process used it, and, when ``random_seed`` is given, the random numbers that ``random`` reseeds
    after a fork.
    """

    def run(
        what: TIModel, dag_file: Path, client: Client, *, random_seed: int | None = None
    ) -> tuple[str, str]:
        def target() -> None:
            SyncToAsync.single_thread_executor = ThreadPoolExecutor(max_workers=1)
            if random_seed is not None:
                random.seed(random_seed)
            main()

        bundle = {
            "name": "worker",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(dag_file.parent)},
        }
        task_log = CapturingLogger()
        with conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps([bundle])}):
            process = ActivitySubprocess.start(
                what=what,
                dag_rel_path=dag_file.name,
                bundle_info=BundleInfo(name="worker", version=None),
                client=client,
                target=target,
                logger=structlog.wrap_logger(task_log, processors=[]),
            )
            try:
                process.wait()
            except BaseException:
                os.killpg(process.pid, signal.SIGKILL)
                raise
        errors = (
            call.kwargs["error_detail"][0]
            for call in task_log.calls
            if call.kwargs.get("event") == "Task failed with exception"
        )
        if (error := next(errors, None)) is None:
            return type(None).__name__, str(None)
        return error["exc_type"], error["exc_value"]

    return run


@pytest.fixture
def run_on_worker(task_sdk_client, run_in_task_process):
    """
    Run a task instance of the database as a worker does, with ``run_in_task_process``.

    The supervisor's client calls this tree's Execution API, with a header that names the task
    instance, as a worker's token does.
    """

    def run(ti: TaskInstance, dag_file: Path, *, random_seed: int | None = None) -> tuple[str, str]:
        task_sdk_client.headers["X-Airflow-In-Process-Attempt-Id"] = str(ti.id)
        what = TIModel.model_validate(ExecuteTask.make(ti).ti.model_dump())
        return run_in_task_process(what, dag_file, task_sdk_client, random_seed=random_seed)

    return run
