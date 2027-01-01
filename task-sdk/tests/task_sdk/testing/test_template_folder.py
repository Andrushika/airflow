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
"""Where ``run_task`` finds the template file of a task in no Dag, in a small project with its own pytest run."""

from __future__ import annotations

import sys

import pytest

PACKAGE = """
from datetime import timedelta

from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import BaseOperator
from airflow.sdk.testing import run_task


class Query(BaseOperator):
    template_fields = ("sql",)
    template_ext = (".sql",)

    def __init__(self, *, defer=False, **kwargs):
        super().__init__(task_id="query", **kwargs)
        self.sql = "query.sql"
        self.wait = defer

    def execute(self, context):
        if self.wait:
            self.defer(trigger=TimeDeltaTrigger(timedelta(minutes=5)), method_name="finish")
        return self.sql

    def finish(self, context, event):
        return self.sql


def run_query(**kwargs):
    return run_task(Query(**kwargs))
"""

CONFTEST = """
import pytest
from sql_testing import Query, run_query

from airflow.sdk.testing import run_task


def run_in_conftest():
    return run_task(Query())


@pytest.fixture
def one_helper():
    return run_in_conftest


@pytest.fixture
def two_helpers():
    return lambda: run_query()


@pytest.fixture
def conftest_result():
    return run_task(Query())


@pytest.fixture(scope="session")
def deferred():
    return run_task(Query(defer=True))
"""


class Reports:
    def __init__(self):
        self.outcomes = []
        self.errors = []

    def pytest_collectreport(self, report):
        if report.failed:
            self.errors.append(report.longreprtext)

    def pytest_runtest_logreport(self, report):
        if report.when == "call":
            self.outcomes.append(report.outcome)
        if report.failed:
            self.errors.append(report.longreprtext)


@pytest.fixture
def run_project(tmp_path, monkeypatch):
    """Run a test file in ``project/etl``. ``templates`` names the folders that hold a ``query.sql``."""
    folders = {
        "package": tmp_path / "site" / "sql_testing",
        "conftest": tmp_path / "project",
        "test": tmp_path / "project" / "etl",
    }
    for folder in folders.values():
        folder.mkdir(parents=True)
    (folders["package"] / "__init__.py").write_text(PACKAGE)
    (folders["conftest"] / "conftest.py").write_text(CONFTEST)
    monkeypatch.syspath_prepend(tmp_path / "site")
    monkeypatch.setenv("PYTEST_DISABLE_PLUGIN_AUTOLOAD", "1")
    monkeypatch.delenv("PYTEST_ADDOPTS", raising=False)
    monkeypatch.delenv("PYTEST_PLUGINS", raising=False)
    modules = set(sys.modules)

    def run(test, templates, root="project", cwd="project"):
        for name in templates:
            (folders[name] / "query.sql").write_text(f"from the {name} folder")
        path = folders["test"] / "test_etl.py"
        path.write_text(test)
        reports = Reports()
        (tmp_path / cwd).mkdir(exist_ok=True)
        monkeypatch.chdir(tmp_path / cwd)
        options = [f"--rootdir={tmp_path / root}", "-c", "/dev/null", "-p", "no:cacheprovider"]
        pytest.main([str(path), "--import-mode=importlib", *options], plugins=[reports])
        return reports, folders

    yield run
    for name in set(sys.modules) - modules:
        if name.partition(".")[0] in ("sql_testing", "conftest", "etl", "test_etl"):
            del sys.modules[name]


DIRECT_CALL = """
from sql_testing import Query
from airflow.sdk.testing import run_task

def test_query():
    result = run_task(Query())
    assert result.return_value == "from the test folder", result.exception
"""
ONE_HELPER = """
def test_query(one_helper):
    result = one_helper()
    assert result.return_value == "from the test folder", result.exception
"""
TWO_HELPERS = ONE_HELPER.replace("one_helper", "two_helpers")
HELPER_IN_A_PACKAGE = """
from sql_testing import run_query

def test_query():
    result = run_query()
    assert result.return_value == "from the test folder", result.exception
"""
RESUME = HELPER_IN_A_PACKAGE.replace("run_query()", "run_query(defer=True).resume()")
TEST_ID_WITH_SEPARATORS = """
import pytest
from sql_testing import run_query

@pytest.mark.parametrize("value", ["a/b.py::c", "d (call)"])
def test_query(value):
    result = run_query()
    assert result.return_value == "from the test folder", result.exception
"""
HELPER_FILE_WITH_THE_NAME_OF_THE_TEST_FILE = """
from sql_testing import run_query

exec(compile("def call(): return run_query()", "/helpers/test_etl.py", "exec"))

def test_query():
    result = call()
    assert result.return_value == "from the test folder", result.exception
"""
FIXTURE_OF_THE_CONFTEST = """
def test_query(conftest_result):
    assert conftest_result.return_value == "from the conftest folder", conftest_result.exception
"""
RESUME_OF_A_FIXTURE = """
def test_query(deferred):
    result = deferred.resume()
    assert result.return_value == "from the conftest folder", result.exception
"""


@pytest.mark.parametrize(
    ("test", "kwargs"),
    [
        pytest.param(DIRECT_CALL, {}, id="direct-call"),
        pytest.param(ONE_HELPER, {}, id="function-from-a-fixture"),
        pytest.param(TWO_HELPERS, {}, id="two-helpers"),
        pytest.param(HELPER_IN_A_PACKAGE, {}, id="helper-in-a-package"),
        pytest.param(TEST_ID_WITH_SEPARATORS, {}, id="test-id-with-separators"),
        pytest.param(HELPER_FILE_WITH_THE_NAME_OF_THE_TEST_FILE, {}, id="helper-file-with-the-same-name"),
        pytest.param(HELPER_IN_A_PACKAGE, {"cwd": "project/etl"}, id="run-from-the-test-folder"),
        pytest.param(HELPER_IN_A_PACKAGE, {"cwd": "other"}, id="run-from-another-folder"),
        pytest.param(HELPER_IN_A_PACKAGE, {"root": "project/etl"}, id="root-is-the-test-folder"),
        pytest.param(RESUME, {}, id="resume"),
        pytest.param(FIXTURE_OF_THE_CONFTEST, {}, id="direct-call-in-a-fixture-of-the-conftest"),
        pytest.param(RESUME_OF_A_FIXTURE, {}, id="resume-of-a-fixture-of-the-conftest"),
    ],
)
def test_template_file_is_found(test, kwargs, run_project):
    reports, _ = run_project(test, ["package", "conftest", "test"], **kwargs)

    assert reports.errors == []
    assert set(reports.outcomes) == {"passed"}


def test_missing_template_file_names_the_folder_and_what_to_do(run_project):
    test = """
import pytest

def test_query(one_helper):
    exception = one_helper().exception
    pytest.fail(f"{exception} | {exception!r}")
"""

    reports, folders = run_project(test, ["package", "conftest"])

    [error] = reports.errors
    message = (
        f"'query.sql' not found in search path: {str(folders['test'])!r}. "
        "Put the task in a Dag to look in the folders of its template_searchpath."
    )
    assert f'{message} | TemplateNotFound("{message}")' in error
