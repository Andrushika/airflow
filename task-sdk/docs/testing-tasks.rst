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
  the XComs that the task pulls with ``ti.xcom_pull``, or those in an object that has its own template
  fields. Airflow finds no upstream task in such an object either. A task can pull only the XComs of this Dag
  run. For a pull from another Dag run, ``run_task`` raises ``NotImplementedError``. See
  `Requests that are not supported`_.
* ``upstream_xcoms``: XComs an upstream task pushed under another key than ``return_value``, as
  ``{(task_id, key): value}``. For example, ``{("extract", "row_count"): 3}`` answers
  ``ti.xcom_pull(task_ids="extract", key="row_count")``. The upstream task must not be mapped.
* ``variables`` and ``connections``: the only Variables and Connections the task can read.
  Environment variables such as ``AIRFLOW_VAR_*``, a configured secrets backend and the secrets
  cache are not read, so the machine that runs the test cannot change its result. A subprocess
  the task starts follows the same rule when it inherits the environment, which is the default
  for the virtualenv operators. A Variable holds text. A dict or a list is stored as JSON, for a
  task that reads it with ``deserialize_json=True`` or ``{{ var.json.cfg }}``.
  A Variable or Connection that the test does not give is not found, also when an
  ``AIRFLOW_VAR_*`` or ``AIRFLOW_CONN_*`` environment variable holds it. Then ``run_task`` logs a
  warning that names the environment variable. The warning does not change the result. Give the
  value in ``variables`` or ``connections``.
* ``map_index`` and ``try_number``: the task instance. To test a retry, call ``run_task`` again
  with the next ``try_number``. Each call starts from nothing: the task state
  store and the XComs of an earlier try are not carried over. ``run_task`` can know the number of
  instances of a mapped task. Then a ``map_index`` outside that number makes ``run_task`` raise
  ``ValueError`` before the run.
* ``run_callbacks``: whether the callbacks, the emails and the listeners run. See
  `What leaves the test process`_.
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
* ``exception``: the exception object that made the task fail.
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
* ``missing_inputs``: each Variable, Connection and XCom of another task that the task asked for in
  this call and did not find, as the input that gives it, such as ``"upstream['extract']"`` or
  ``"variables['region']"``. A read with a default counts too.

A pull of an XCom that the test did not give returns ``None``, or its default, as in a Dag run where
the upstream task stored nothing. So a template can render ``None`` and the task can still succeed.
``run_task`` then gives a Python warning, which pytest shows after the tests. To say that the
upstream task returned ``None``, pass ``upstream={"extract": None}``, and there is no warning.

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

The task runs in the process of the test. So ``caplog`` gets the log records of the task, and
``capsys`` gets what it prints. An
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

After each call, ``run_task`` puts back ``os.environ`` and the working directory, also when the task
fails. ``run_task`` is not a sandbox: anything else that the code of the task changes in
the process stays changed, such as ``sys.path``, the umask, the state of ``random``, a log level or a
signal handler of its own.

What leaves the test process
----------------------------

``run_task`` notifies nobody of the run. It does not run the ``on_*_callback`` functions of the task,
send its failure and retry emails or call the listeners, such as that of OpenLineage. It never sends
the metrics of Airflow or an event to Sentry. So a test of a Dag with ``on_failure_callback`` in its
``default_args`` does not post to the channel of the team.

To test a callback, pass ``run_callbacks=True``. The callbacks, the emails and the listeners then run
as in a Dag run, so replace what they call:

.. code-block:: python

    from unittest import mock

    from airflow.sdk import DAG, task
    from airflow.sdk.testing import run_task


    def test_failure_names_the_task():
        notify = mock.Mock()
        with DAG("load"):

            @task(on_failure_callback=lambda context: notify(context["ti"].task_id))
            def load():
                raise ValueError("bad row")

            op = load()

        result = run_task(op, run_callbacks=True)

        assert result.state == "failed"
        notify.assert_called_once_with("load")

The code of the task runs for real, and so does a hook that it calls. Mock a hook that reaches an
external system. A connection with no credentials is not enough: with a blank Google connection, for
example, the hook uses the login of the machine. A custom XCom backend or state store backend that the
configuration names stores its values for real too.

A task that is in no Dag
------------------------

The author of an operator can test it on its own, without a Dag:

.. code-block:: python

    from airflow.providers.standard.operators.bash import BashOperator
    from airflow.sdk.testing import run_task


    def test_command():
        result = run_task(BashOperator(task_id="greet", bash_command="echo hello"))

        assert result.state == "success", result.exception
        assert result.return_value == "hello"

For the call, ``run_task`` puts the task in an empty Dag with the id ``run_task``. A task that takes a
value from another task needs a Dag, because Airflow relates tasks only in a Dag.

A relative template file, such as ``query.sql``, is looked up next to the test file, also when the test calls
``run_task`` through a helper in ``conftest.py`` or in a plugin. To look in another folder, put the task in a
Dag with a ``template_searchpath``. Do this too for a fixture in ``conftest.py`` that itself calls ``run_task``
through a helper in another file, because the file is then looked up next to the helper.

A deferrable task
-----------------

``run_task`` returns when the task defers. It does not run the trigger. To run the rest of the task,
call ``resume`` on the result with the payload that the trigger sends as ``event``. Without ``event``, the
payload is ``None``:

.. code-block:: python

    from datetime import timedelta

    from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
    from airflow.sdk import BaseOperator
    from airflow.sdk.testing import run_task


    class ExportTable(BaseOperator):
        def execute(self, context):
            context["ti"].xcom_push(key="job_id", value="job-7")
            self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")

        def finish(self, context, event):
            if event["status"] != "done":
                raise RuntimeError(event["message"])
            return context["ti"].xcom_pull(task_ids=self.task_id, key="job_id")


    def test_export_returns_the_job():
        op = ExportTable(task_id="export")

        waiting = run_task(op)
        assert waiting.state == "deferred", waiting.exception

        result = waiting.resume(event={"status": "done"})
        assert result.state == "success", result.exception
        assert result.return_value == "job-7"

``resume`` continues the same try. It runs the method that the deferral names, with the arguments of
the deferral and the event. The task has the inputs of the ``run_task`` call, such as ``upstream``,
``variables`` and ``run_callbacks``, and the XComs and the task state that it stored before. One result
can be resumed many times, for example once with an event that reports success and once with an error. If
the task defers again, resume the new result.

The test decides what the event holds, so it does not show that the trigger sends such an event. Test
the trigger in its own test. A trigger that fails or reaches the ``timeout`` of the deferral resumes
the task in another way, and ``run_task`` has no input for that.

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
triggered earlier in the same try. The operator can first ask whether a run with that run id exists, and
``run_task`` says no for any other run. A request for such a run gets the answer of a real server. With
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
* Listeners: with ``run_callbacks=True``, a listener sees the task start running, end and stop. It gets
  no ``on_starting`` call first, which a real task process makes. ``dag.test()`` does not make it either.
* ``expand`` over ``.map()`` of an upstream value: ``ti.expanded_ti_count`` is ``None`` in
  ``run_task``. In a real run it is the number of instances, such as 3 for an upstream value of
  three items.

``run_task`` answers some requests on an assumption, and a test that passes says nothing about a case
where the assumption is false:

* Every asset in the inlets and outlets of the task is active. A real run fails a task whose asset is not.
* This try was not rescheduled before, and no earlier try or reschedule stored a value in the task state
  store.
* Airflow does not run in multi-team mode.
* The Dag that the task triggers exists and accepts the run. See `A task that triggers a Dag run`_.

A real server can also reject a value that ``run_task`` stores, because ``run_task`` does not repeat every
check of the server.

Requests that are not supported
-------------------------------

A task talks to Airflow through the Execution API, and ``run_task`` answers those requests from
memory. Each answer comes from the Dag and the values the test gives, or from an assumption that
`What a passing test does not prove`_ lists. For a request that ``run_task`` does not support, it raises
``NotImplementedError``. The message first says what the task tried to do, and then it names the request.
For example, an ``ExternalTaskSensor`` that counts the runs of another Dag gives this message:

.. code-block:: text

    run_task does not support a task that counts runs of a Dag (Execution API request: GET /dag-runs/count)

A task gets this error when it does one of these things:

.. BEGIN AUTO-GENERATED RUN_TASK REFUSALS

* sets the note of its Dag run: ``PATCH /task-instances/{task_instance_id}/dag-run-note``
* reads the finished task instances of a Dag run: ``GET /task-instances/breadcrumbs``
* reads the states of task instances of a Dag: ``GET /task-instances/states``
* reads an earlier task instance of a task: ``GET /task-instances/previous/{dag_id}/{task_id}``
* reads the start date of its first reschedule: ``GET /task-reschedules/{task_instance_id}/start_date``
* reads a value from the state store of an asset: ``GET /store/asset/by-name/value``
* writes a value to the state store of an asset: ``PUT /store/asset/by-name/value``
* deletes a value from the state store of an asset: ``DELETE /store/asset/by-name/value``
* clears the state store of an asset: ``DELETE /store/asset/by-name/clear``
* reads a value from the state store of an asset: ``GET /store/asset/by-uri/value``
* writes a value to the state store of an asset: ``PUT /store/asset/by-uri/value``
* deletes a value from the state store of an asset: ``DELETE /store/asset/by-uri/value``
* clears the state store of an asset: ``DELETE /store/asset/by-uri/clear``
* reads the events of an asset: ``GET /asset-events/by-asset``
* reads the events of an asset alias: ``GET /asset-events/by-asset-alias``
* reads the assets of an asset alias: ``GET /assets/by-alias``
* reads an asset by its name: ``GET /assets/by-name``
* reads an asset by its URI: ``GET /assets/by-uri``
* counts runs of a Dag: ``GET /dag-runs/count``
* reads an earlier run of a Dag: ``GET /dag-runs/previous``
* clears a Dag run: ``POST /dag-runs/{dag_id}/{run_id}/clear``
* reads the details of a Dag: ``GET /dags/{dag_id}``
* reads the response to a request for human input: ``GET /hitlDetails/{task_instance_id}``
* records the response to a request for human input: ``PATCH /hitlDetails/{task_instance_id}``
* asks a human for input: ``POST /hitlDetails/{task_instance_id}``

.. END AUTO-GENERATED RUN_TASK REFUSALS

A count of runs by their run ids has an answer for the run of the task and for a run that the task
triggers. See `A task that triggers a Dag run`_.

The error comes in these cases too:

* The task reads an XCom of another Dag run, such as with ``ti.xcom_pull(run_id=...)`` or
  ``ti.xcom_pull(include_prior_dates=True)``.
* The task counts task instances, other than a task in a mapped task group that counts its own.
* The task parks to wait for human input.

Three more cases are not supported, and ``run_task`` raises ``NotImplementedError`` for each:

* A task inside a task loop.
* A task with an asset reference (``Asset.ref``) in its outlets.
* A ``@task.stub`` task. A language SDK runs that task, not Python.

``run_task`` takes an operator, a mapped operator, or the result of calling a ``@task``
function. For other objects it raises ``TypeError``. An ``@asset`` definition is such an object.

The ``expanded_ti_count`` of a mapped task, or of a task in a mapped task group, is set only when
each length comes from a literal list or from ``upstream``.

The arguments and the result fields are in the :ref:`API reference <sdk-testing-api>`.
