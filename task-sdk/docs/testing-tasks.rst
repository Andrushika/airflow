 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

.. _sdk-testing-tasks:

Testing Tasks
=============

|experimental|

``run_task`` runs one try of one task instance in a test. The task goes
through the real Task SDK runner, so its context, its rendered templates, its XComs and its end
state are what a Dag run gives it. No metadata database, scheduler or API server is needed.

.. code-block:: python

    from airflow.sdk import DAG, Variable, task
    from airflow.sdk.testing import run_task


    def test_build_report():
        with DAG("report"):

            @task
            def extract():
                return [1, 2, 3]

            @task
            def build_report(rows):
                return {"rows": len(rows), "region": Variable.get("region")}

            report = build_report(extract())

        result = run_task(report, upstream={"extract": [10, 20]}, variables={"region": "eu"})

        assert result.state == "success", result.exception
        assert result.return_value == {"rows": 2, "region": "eu"}

Only ``build_report`` runs. The ``extract`` task does not run: the test gives its return value
with ``upstream``.

What the test gives
-------------------

* ``upstream``: the return value that the task receives from each upstream task, by task id.
  ``run_task`` does not run an upstream task, and it does not check that the upstream task stores
  this value. For a mapped upstream task, or one
  in a mapped task group, give a list with one return value per map index. If ``run_task`` can work out the number of
  instances of that task, the list must have that length. For an upstream task
  with ``multiple_outputs``, give its dict, and each key is stored too. A task can take the XCom of an upstream task in an
  argument, in a template field, or in ``expand`` or ``partial``. Give each such XCom. A return value goes in
  ``upstream``. Another key goes in ``upstream_xcoms``, or in a ``multiple_outputs`` dict in
  ``upstream``. If a value is missing, ``run_task`` raises
  ``ValueError`` before the task runs. For an upstream task that returned ``None``, give ``None``.
  Then ``run_task`` stores no XCom for that task, as a Dag run does. ``run_task`` does not check
  the XComs that the task pulls with ``ti.xcom_pull``. A task can pull only the XComs of this Dag
  run. For a pull from another Dag run, ``run_task`` raises ``NotImplementedError``. See
  `Requests that are not supported`_.
* ``upstream_xcoms``: XComs an upstream task pushed under another key than ``return_value``, as
  ``{(task_id, key): value}``. For example, ``{("extract", "row_count"): 3}`` answers
  ``ti.xcom_pull(task_ids="extract", key="row_count")``. The upstream task must not be mapped.
* ``variables`` and ``connections``: the only Variables and Connections the task can read.
  Environment variables such as ``AIRFLOW_VAR_*``, a configured secrets backend and the secrets
  cache are not read, so the machine that runs the test cannot change its result. A subprocess
  the task starts follows the same rule when it inherits the environment, which is the default
  for the virtualenv operators. Variable values are text, as ``Variable.set`` stores them.
  A Variable or Connection that the test does not give is not found, also when an
  ``AIRFLOW_VAR_*`` or ``AIRFLOW_CONN_*`` environment variable holds it. Then ``run_task`` logs a
  warning that names the environment variable. The warning does not change the result. Give the
  value in ``variables`` or ``connections``.
* ``map_index`` and ``try_number``: the task instance. To test a retry, call ``run_task`` again
  with the next ``try_number``. Each call starts from nothing: the task state
  store and the XComs of an earlier try are not carried over. ``run_task`` can know the number of
  instances of a mapped task. Then a ``map_index`` outside that number makes ``run_task`` raise
  ``ValueError`` before the run.
* ``previous_success``: the latest earlier run of the Dag that succeeded, for templates such as
  ``prev_data_interval_end_success``.
* ``dag_run``: the Dag run, as a ``DagRunInputs``. Without it, the run is ``DagRunInputs()``: a
  manual run whose logical date and ``run_after`` are now. ``DagRunInputs`` checks its values
  against each other when it is built. For example, ``DagRunInputs(run_type="asset_triggered")``
  raises ``ValueError``, because an asset-triggered run needs ``triggering_asset_events``. A date
  it does not give is resolved each time ``run_task`` is called, so one ``DagRunInputs`` can serve
  many calls. It takes:

  * ``conf``: the ``conf`` of the run.
  * ``logical_date``, ``data_interval`` and ``run_after``: the dates of the run. If the data interval
    is not given, a manual run gets the interval Airflow gives a run triggered with that logical
    date. ``run_task`` works it out as airflow-core does. This covers no
    schedule, a cron string with the default config, a ``timedelta``, ``@once``, ``@continuous``,
    assets, events and the trigger timetables. Give the data interval for a
    ``CronDataIntervalTimetable`` (a cron string with ``[scheduler] create_cron_data_intervals``
    on), for a custom timetable, and for a scheduled or backfill run of a Dag with a schedule.
    Otherwise ``run_task`` raises ``ValueError``. ``run_after`` is now if not given.
  * ``triggering_asset_events``: the asset events that triggered the run.
  * ``run_type``: ``manual``, ``scheduled``, ``backfill`` or ``asset_triggered``. If not given, the
    run is ``asset_triggered`` when ``triggering_asset_events`` is given, else ``manual``. A task
    that checks the run type, such as ``LatestOnlyOperator``, sees the type given. For a scheduled
    run, give the dates the scheduler gives it. An asset-triggered run needs
    ``triggering_asset_events``.
  * ``partition_key``: the partition key of the run, passed to the task as given. airflow-core
    checks it when it creates a real run; ``run_task`` does not. The run's ``partition_date`` is not
    set, because only airflow-core decodes it from the key.

What the test can assert
------------------------

The returned ``TaskTestResult`` has these fields:

* ``state``: the state of this try.
* ``task_id``, ``map_index`` and ``try_number``: the task instance and the try that ran.
* ``return_value``: the return value the task stored.
* ``xcoms``: every XCom the task pushed, by key.
* ``exception``: the exception object the task raised.
* ``rendered_fields``: the template fields after rendering.
* ``rendered_map_index``: the rendered ``map_index_template``, if the task has one.
* ``skipped_downstream``: the downstream tasks the task asked to skip.
* ``outlet_events``: the asset events the run records, as ``AssetEventRecord`` objects. Each holds
  the partition key of the event. That is the key the task gave the event, or else the partition
  key of the run.
* ``variables``: the Variables after the run.
* ``triggered_dag_runs``: the Dag runs the task asked Airflow to create, as
  ``TriggeredDagRunRecord`` objects.
* ``deferral``: for a deferred task, a ``DeferralRecord`` with the trigger, the ``timeout`` the task
  gave the deferral and the method that resumes the task. For any other task it is ``None``.
* ``reschedule_date``: for a sensor in reschedule mode, the time of the next poke.

``run_task`` stops when the task defers. It does not run the trigger, and it cannot continue the
task with the resume method.

When the task fails, ``run_task`` does not raise. It returns the result. The result keeps what the
task did before it failed, such as the Variables it set and the Dag runs it asked Airflow to create.
So a test that checks only those values can pass while the task failed. Assert the state first,
with the exception as the message:

.. code-block:: python

    assert result.state == "success", result.exception

If the task failed, the pytest output then says why, for example
``AssertionError: ValueError('bad row')``.

``skipped_downstream`` holds the task ids of the downstream tasks the task asked Airflow to skip,
in the order the task sent them. For example, a ``@task.branch`` task that follows ``a`` and not
``b`` gives ``["b"]``. A mapped instance of a branch or short-circuit task sends no request, so the
list is empty.

``run_task`` loads the XComs of the task as a downstream task loads them. An operator of the Dag
can declare the class of its output, for example with ``output_type``. That class loads. Another
class must be in ``[core] allowed_deserialization_classes``, as a downstream task needs it there
too. If it is not, ``run_task`` raises ``ImportError`` after the run. The message gives the state
the task ended in.

The task runs in the process of the test. So a callback such as ``on_failure_callback`` runs
there too, ``caplog`` gets the log records of the task, and ``capsys`` gets what it prints. An
async task can await the async calls of the Task SDK, such as ``Variable.aget``. A task with an
``execution_timeout`` uses the ``SIGALRM`` signal of the process. After the task, ``run_task``
puts back the ``SIGALRM`` handler and the timer that the test had, such as those of
``pytest-timeout``. The timer keeps its deadline. If the deadline passed during the task, the
alarm goes off when the task ends.

A test can run the same task object in many calls, for example a task of a Dag that the test
imports from its file. Each call renders the templates from the Dag as written, also those of a
notifier and of an object in an argument of the task. Each call also gives the task its own copy of
each Param value, or the value itself when it cannot be copied, such as an object that holds a lock.
A change that the task makes to a value that cannot be copied stays for the next call.
Other objects are not copied, so a mock or a fake that the test gives the task records what the task
did with it.

A task that triggers a Dag run
------------------------------

A ``TriggerDagRunOperator`` task asks Airflow to create a run of a Dag. ``run_task`` does not
create the run. It records the request in ``triggered_dag_runs`` of the result. Each
``TriggeredDagRunRecord`` holds the Dag id, the run id, the logical date, the ``run_after`` date,
the ``conf``, the reset flag and the note of the request. The result holds the records in every
end state of the task.

.. code-block:: python

    from datetime import UTC, datetime

    from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
    from airflow.sdk import DAG
    from airflow.sdk.testing import DagRunInputs, run_task


    def test_trigger_load():
        with DAG("extract"):
            trigger = TriggerDagRunOperator(
                task_id="trigger_load",
                trigger_dag_id="load",
                trigger_run_id="load_{{ ds }}",
                conf={"day": "{{ ds }}"},
            )

        result = run_task(trigger, dag_run=DagRunInputs(logical_date=datetime(2026, 3, 5, tzinfo=UTC)))

        assert result.state == "success", result.exception
        [run] = result.triggered_dag_runs
        assert (run.dag_id, run.run_id, run.conf) == ("load", "load_2026-03-05", {"day": "2026-03-05"})

``run_task`` does not know the other Dags of the deployment or their earlier runs. A real server
refuses the request when the Dag does not exist, has import errors or does not allow runs that a
task triggers. It also refuses the request when the Dag rejects the run id, the logical date or the
``conf``, or when a run with that run id exists from before. ``run_task`` records each request as
if none of these cases holds.

``run_task`` knows two kinds of runs that exist: the run of the task, and a run that the task
triggered earlier in the same call. A request for such a run gets the answer of a real server. With
``skip_when_already_exists=True`` the task then ends as skipped. Otherwise the task fails.

A task with ``wait_for_completion=True`` reads the state of the run it triggered. ``run_task`` does
not know that state, so it raises ``NotImplementedError``. With ``deferrable=True`` the task defers
instead, and the result holds the trigger and the record. A task with ``reset_dag_run=True`` clears
a run that exists. ``run_task`` raises ``NotImplementedError`` for that request too.

A task in a mapped task group
-----------------------------

``run_task`` treats a task in a mapped task group as a mapped task. Give it a ``map_index`` from 0.
The task gets the group arguments of that index. For an upstream task in a mapped task group, give a list
with one return value per map index. A task of the same group reads the value of its own index. A
task outside the group reads the whole list.

.. code-block:: python

    from airflow.sdk import DAG, task, task_group
    from airflow.sdk.testing import run_task


    def test_load_one_file():
        with DAG("load") as dag:

            @task
            def download(path):
                return f"/tmp/{path}"

            @task
            def load(local_path):
                return f"loaded {local_path}"

            @task_group
            def per_file(path):
                load(download(path))

            per_file.expand(path=["a.csv", "b.csv", "c.csv"])

        result = run_task(
            dag.get_task("per_file.load"),
            map_index=1,
            upstream={"per_file.download": ["/tmp/a.csv", "/tmp/b.csv", "/tmp/c.csv"]},
        )

        assert result.state == "success", result.exception
        assert result.return_value == "loaded /tmp/b.csv"

``run_task`` works out the number of instances from the expand input of each mapped task group
around the task. For nested mapped task groups, the number is the product of their lengths. A
``map_index`` outside that number makes ``run_task`` raise ``ValueError``. To read a task of its own
group, the task asks Airflow for the number of its own instances. ``run_task`` answers with the
number it worked out. It can work out a length only from a literal list or from the return value of
an upstream task. For a mapped upstream task, the length is the number of its instances that
returned a value other than ``None``, as in a Dag run. For a group that expands over another value, such as the result of ``map``,
``zip`` or ``concat``, ``run_task`` raises ``NotImplementedError`` for that request.

What a passing test does not prove
----------------------------------

``run_task`` skips these parts of a real run, and a test that passes says nothing about them:

* Dag parsing: in a real run, Airflow loads the Dag from a file.
* Serialization: the scheduler reads a saved form of the Dag, not the Python object.
* The supervisor process: each task runs in a child process that a supervisor watches.
* The scheduler and the executor: trigger rules, the order of the tasks, pools and priorities.
* The secrets lookup: a real run reads a configured secrets backend and environment variables
  before it asks Airflow.
* The upstream tasks: the task gets the values in ``upstream`` and ``upstream_xcoms``. ``run_task``
  does not check that an upstream task returns or stores them. For example, an upstream task with
  ``do_xcom_push=False`` stores no return value in a real run. Test the upstream task in its own test.

In these cases the task or the test sees something other than in a real run, and ``run_task`` raises
no error:

* Asset aliases: in a real run, a triggering asset event that came through an asset alias puts an
  ``AssetAlias`` key in ``triggering_asset_events`` as well as the ``Asset`` key. In ``run_task``
  the task sees only the ``Asset`` key.
* Listeners: a real task process calls the ``on_starting`` hook of each listener before the task
  runs. ``run_task`` does not, and neither does ``dag.test()``. A listener sees the task start
  running, end and stop, with no ``on_starting`` call first.
* ``expand`` over ``.map()`` of an upstream value: ``ti.expanded_ti_count`` is ``None`` in
  ``run_task``. In a real run it is the number of instances, such as 3 for an upstream value of
  three items.

``run_task`` answers some requests of the task on an assumption, and a test that passes says
nothing about a case where the assumption is false. Each item names the request and what
``run_task`` assumes:

.. BEGIN AUTO-GENERATED RUN_TASK ASSUMPTIONS

* ``PATCH /task-instances/{task_instance_id}/run``: this try was not rescheduled before, and Airflow does not run in multi-team mode.
* ``GET /task-instances/{task_instance_id}/validate-inlets-and-outlets``: every asset in the inlets and outlets of the task is active.
* ``GET /store/ti/{task_instance_id}/{key:path}``: no earlier try or reschedule of the task instance stored a value under the key.
* ``POST /dag-runs/{dag_id}/{run_id}``: the Dag to trigger exists, accepts the run and has no other run with the run id.

.. END AUTO-GENERATED RUN_TASK ASSUMPTIONS

Requests that are not supported
-------------------------------

A task talks to Airflow through the Execution API, and ``run_task`` answers those requests from
memory. Each answer comes from the Dag and the values the test gives, or from an assumption.
`What a passing test does not prove`_ lists the assumptions. For a request that ``run_task`` does
not support, ``run_task`` raises ``NotImplementedError``. The message first says what the task
tried to do. Then the message names the request. For example, an ``ExternalTaskSensor`` that counts
the runs of another Dag gives this message:

.. code-block:: text

    run_task does not support a task that counts runs of a Dag (Execution API request: GET /dag-runs/count)

``run_task`` raises ``NotImplementedError`` for each of these requests. Each item names the request
and what a task that sends it does:

.. BEGIN AUTO-GENERATED RUN_TASK REFUSALS

* ``PATCH /task-instances/{task_instance_id}/dag-run-note``: sets the note of its Dag run.
* ``GET /task-instances/breadcrumbs``: reads the finished task instances of a Dag run.
* ``GET /task-instances/states``: reads the states of task instances of a Dag.
* ``GET /task-instances/previous/{dag_id}/{task_id}``: reads an earlier task instance of a task.
* ``GET /task-reschedules/{task_instance_id}/start_date``: reads the start date of its first reschedule.
* ``GET /store/asset/by-name/value``: reads a value from the state store of an asset.
* ``PUT /store/asset/by-name/value``: writes a value to the state store of an asset.
* ``DELETE /store/asset/by-name/value``: deletes a value from the state store of an asset.
* ``DELETE /store/asset/by-name/clear``: clears the state store of an asset.
* ``GET /store/asset/by-uri/value``: reads a value from the state store of an asset.
* ``PUT /store/asset/by-uri/value``: writes a value to the state store of an asset.
* ``DELETE /store/asset/by-uri/value``: deletes a value from the state store of an asset.
* ``DELETE /store/asset/by-uri/clear``: clears the state store of an asset.
* ``GET /asset-events/by-asset``: reads the events of an asset.
* ``GET /asset-events/by-asset-alias``: reads the events of an asset alias.
* ``GET /assets/by-alias``: reads the assets of an asset alias.
* ``GET /assets/by-name``: reads an asset by its name.
* ``GET /assets/by-uri``: reads an asset by its URI.
* ``GET /dag-runs/count``: counts runs of a Dag.
* ``GET /dag-runs/previous``: reads an earlier run of a Dag.
* ``GET /dag-runs/{dag_id}/previous``: reads an earlier run of a Dag.
* ``GET /dag-runs/{dag_id}/{run_id}``: reads a Dag run.
* ``GET /dag-runs/{dag_id}/{run_id}/state``: reads the state of a Dag run.
* ``POST /dag-runs/{dag_id}/{run_id}/clear``: clears a Dag run.
* ``GET /dags/{dag_id}``: reads the details of a Dag.
* ``GET /hitlDetails/{task_instance_id}``: reads the response to a request for human input.
* ``PATCH /hitlDetails/{task_instance_id}``: records the response to a request for human input.
* ``POST /hitlDetails/{task_instance_id}``: asks a human for input.
* ``GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/slice`` with ``include_prior_dates``: reads an XCom of another Dag run.
* ``GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/slice`` with ``previous_iteration``: reads the result of the previous iteration of a task loop.
* ``GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}/item/{offset}`` with ``previous_iteration``: reads the result of the previous iteration of a task loop.
* ``GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}`` with ``offset``: reads a value of a mapped task by its position.
* ``GET /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}`` with ``previous_iteration``: reads the result of the previous iteration of a task loop.
* ``HEAD /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}`` with ``map_index``: counts the XComs of one map index.
* ``HEAD /xcoms/{dag_id}/{run_id}/{task_id}/{key:path}`` with ``previous_iteration``: reads the result of the previous iteration of a task loop.
* ``GET /task-instances/count`` with ``map_index``: counts task instances other than those of its own mapped task in this Dag run.
* ``GET /task-instances/count`` with ``task_group_id``: counts task instances other than those of its own mapped task in this Dag run.
* ``GET /task-instances/count`` with ``logical_dates``: counts task instances other than those of its own mapped task in this Dag run.
* ``GET /task-instances/count`` with ``states``: counts task instances other than those of its own mapped task in this Dag run.

.. END AUTO-GENERATED RUN_TASK REFUSALS

A request that ``run_task`` neither answers nor lists here raises ``NotImplementedError`` too, with
a message that names only the request.

``run_task`` also raises ``NotImplementedError`` for a task that reads an XCom of another Dag
run. Examples are ``ti.xcom_pull(dag_id=...)`` and ``ti.xcom_pull(run_id=...)``. ``ti.xcom_pull`` with
``include_prior_dates=True`` also reads earlier Dag runs. Without ``map_indexes``, Airflow returns
the values of every earlier run too, so ``run_task`` raises. With ``map_indexes``, Airflow returns
the value of this run if it has one, and ``run_task`` returns that value. If this run has no
value, ``run_task`` raises.

``run_task`` answers a request that counts task instances only when a task in a mapped task group
counts its own instances. For any other count, ``run_task`` raises ``NotImplementedError``.

Three more cases are not supported, and ``run_task`` raises ``NotImplementedError`` for each:

* A task inside a task loop.
* A task with an asset reference (``Asset.ref``) in its outlets.
* A ``@task.stub`` task. A language SDK runs that task, not Python.

``run_task`` takes an operator, a mapped operator, or the result of calling a ``@task``
function. For other objects it raises ``TypeError``. An ``@asset`` definition is such an object.

The ``expanded_ti_count`` of a mapped task, or of a task in a mapped task group, is set only when
each length comes from a literal list or from ``upstream``.

The arguments and the result fields are in the :ref:`API reference <sdk-testing-api>`.
