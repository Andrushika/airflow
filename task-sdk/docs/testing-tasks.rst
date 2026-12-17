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

        assert result.state == "success"
        assert result.return_value == {"rows": 2, "region": "eu"}

Only ``build_report`` runs. The ``extract`` task does not run: the test gives its return value
with ``upstream``.

What the test gives
-------------------

* ``upstream``: the return values of upstream tasks, by task id. For a mapped upstream task, give
  a list with one return value per map index. For an upstream task with ``multiple_outputs``, give
  its dict, and each key is stored too. A task can take the XCom of an upstream task in an
  argument, in a template field, or in ``expand`` or ``partial``. Give a value for each such upstream
  task in ``upstream`` or ``upstream_xcoms``. If a value is missing, ``run_task`` raises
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
  The task can ask for a Variable or Connection that the test does not give. If an
  ``AIRFLOW_VAR_*`` or ``AIRFLOW_CONN_*`` environment variable holds that value, ``run_task``
  raises ``ValueError`` after the run. It also raises when the task used a default instead.
  The message names the environment variable. Give the value in ``variables`` or ``connections``.
* ``conf``, ``map_index`` and ``try_number``: the run and the task instance. To test a retry, call
  ``run_task`` again with the next ``try_number``. Each call starts from nothing: the task state
  store and the XComs of an earlier try are not carried over. ``run_task`` can know the number of
  instances of a mapped task. Then a ``map_index`` outside that number makes ``run_task`` raise
  ``ValueError`` before the run.
* ``logical_date``, ``data_interval`` and ``run_after``: the dates of the run. If the data interval
  is not given, a manual run gets the interval Airflow gives a run triggered with that logical
  date. ``run_task`` computes it with the rule it shares with airflow-core. This covers no
  schedule, a cron string with the default config, a ``timedelta``, ``@once``, ``@continuous``,
  assets, events and the trigger timetables. Give the data interval for a
  ``CronDataIntervalTimetable`` (a cron string with ``[scheduler] create_cron_data_intervals``
  on), for a custom timetable, and for a scheduled or backfill run of a Dag with a schedule.
  Otherwise ``run_task`` raises ``ValueError``. ``run_after`` is now if not given.
* ``previous_success``: the latest earlier run of the Dag that succeeded, for templates such as
  ``prev_data_interval_end_success``.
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

The returned ``TaskTestResult`` holds the state of this try, the return value, every XCom the task
pushed, the exception object the task raised, the rendered template fields, the downstream tasks
a branch asked to skip, the asset events the run records as ``AssetEventRecord`` objects, and the
Variables after the run. Each ``AssetEventRecord`` holds the partition key of the event. That is
the key the task gave the event, or else the partition key of the run. For a deferred task the
result holds the trigger and the method that resumes the task. ``run_task`` stops when the task
defers. It does not run the trigger, and it cannot continue the task with the resume
method. For a sensor in reschedule mode the result holds the time of the next poke.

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

What a passing test does not prove
----------------------------------

``run_task`` skips these parts of a real run, and a test that passes says nothing about them:

* Dag parsing: in a real run, Airflow loads the Dag from a file.
* Serialization: the scheduler reads a saved form of the Dag, not the Python object.
* The supervisor process: each task runs in a child process that a supervisor watches.
* The scheduler and the executor: trigger rules, the order of the tasks, pools and priorities.
* The secrets lookup: a real run reads a configured secrets backend and environment variables
  before it asks Airflow.

Requests that are not supported
-------------------------------

A task talks to Airflow through the Execution API, and ``run_task`` answers those requests from
memory. A task never gets a made-up answer. For a request that ``run_task`` does not support,
``run_task`` raises ``NotImplementedError``. The message first says what the task tried to do.
Then the message names the request. For example, a ``TriggerDagRunOperator`` task gives this message:

.. code-block:: text

    run_task does not support a task that triggers a Dag run (Execution API request: POST /dag-runs/{dag_id}/{run_id})

Other examples are a task that asks a human for input, an ``ExternalTaskSensor`` that counts the
runs of another Dag, and a task that reads the state of a Dag run.

``run_task`` also raises ``NotImplementedError`` for a task that reads an XCom of another Dag
run. Examples are ``ti.xcom_pull(dag_id=...)`` and ``ti.xcom_pull(run_id=...)``. ``ti.xcom_pull`` with
``include_prior_dates=True`` also reads earlier Dag runs. Without ``map_indexes``, Airflow returns
the values of every earlier run too, so ``run_task`` raises. With ``map_indexes``, Airflow returns
the value of this run if it has one, and ``run_task`` returns that value. If this run has no
value, ``run_task`` raises.

Four more cases are not supported, and ``run_task`` raises ``NotImplementedError`` for each:

* A task inside a mapped task group.
* A task inside a task loop.
* A task with an asset reference (``Asset.ref``) in its outlets.
* A ``@task.stub`` task. A language SDK runs that task, not Python.

``run_task`` takes an operator, a mapped operator, or the result of calling a ``@task``
function. For other objects it raises ``TypeError``. An ``@asset`` definition is such an object.

The ``expanded_ti_count`` of a mapped task is set only when its length comes from a literal list
or from ``upstream``.

The arguments and the result fields are in the :ref:`API reference <sdk-testing-api>`.
