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

import contextlib
import json
import os
import subprocess
from pathlib import Path
from unittest import mock

import click
import pytest
import yaml
from click.testing import CliRunner

from airflow_breeze.commands import ci_image_commands
from airflow_breeze.commands.ci_image_commands import (
    build_ci_image_if_needed,
    confirm_build_if_sources_changed,
    get_ci_image_sources_hash_label,
    import_mount_cache,
    is_ci_image_built_from_current_sources,
    load,
    pull,
    run_build_ci_image,
    save,
)
from airflow_breeze.global_constants import CI_IMAGE_SOURCES_HASH_LABEL
from airflow_breeze.params.build_ci_params import BuildCiParams
from airflow_breeze.params.shell_params import ShellParams
from airflow_breeze.utils.console import Output
from airflow_breeze.utils.md5_build_check import calculate_ci_sources_hash
from airflow_breeze.utils.path_utils import AIRFLOW_ROOT_PATH

CI_IMAGE = BuildCiParams(python="3.11").airflow_image_name


def test_calculate_ci_sources_hash_is_stable_across_checkouts(tmp_path, monkeypatch):
    watched_files = ["Dockerfile.ci", "scripts/docker/common.sh"]
    for checkout in ("worktree-a", "worktree-b"):
        root = tmp_path / checkout
        (root / "scripts" / "docker").mkdir(parents=True)
        (root / "Dockerfile.ci").write_text("FROM base")
        (root / "scripts" / "docker" / "common.sh").write_text("echo common")
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.FILES_FOR_REBUILD_CHECK", watched_files)
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.AIRFLOW_ROOT_PATH", tmp_path / "worktree-a")
    hash_of_first_checkout = calculate_ci_sources_hash()
    monkeypatch.setattr("airflow_breeze.utils.md5_build_check.AIRFLOW_ROOT_PATH", tmp_path / "worktree-b")
    assert calculate_ci_sources_hash() == hash_of_first_checkout
    (tmp_path / "worktree-b" / "Dockerfile.ci").write_text("FROM other")
    assert calculate_ci_sources_hash() != hash_of_first_checkout


@pytest.mark.parametrize(
    ("returncode", "stdout", "expected"),
    [
        pytest.param(0, json.dumps({CI_IMAGE_SOURCES_HASH_LABEL: "abc"}), "abc", id="label-present"),
        pytest.param(0, json.dumps({"other-label": "abc"}), None, id="label-absent"),
        pytest.param(0, "null", None, id="no-labels-at-all"),
        pytest.param(0, "", None, id="empty-output"),
        pytest.param(0, "not-json", None, id="invalid-json"),
        pytest.param(1, "", None, id="image-missing"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command")
def test_get_ci_image_sources_hash_label(mock_run_command, returncode, stdout, expected):
    mock_run_command.return_value = mock.MagicMock(returncode=returncode, stdout=stdout)
    assert get_ci_image_sources_hash_label(CI_IMAGE) == expected


@pytest.mark.parametrize(
    ("image_hash", "current_hash", "expected"),
    [
        pytest.param("abc", "abc", True, id="match"),
        pytest.param("abc", "def", False, id="mismatch"),
        pytest.param(None, "abc", False, id="no-label"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.calculate_ci_sources_hash")
@mock.patch("airflow_breeze.commands.ci_image_commands.get_ci_image_sources_hash_label")
def test_is_ci_image_built_from_current_sources(
    mock_get_ci_image_sources_hash_label,
    mock_calculate_ci_sources_hash,
    image_hash,
    current_hash,
    expected,
):
    mock_get_ci_image_sources_hash_label.return_value = image_hash
    mock_calculate_ci_sources_hash.return_value = current_hash
    assert is_ci_image_built_from_current_sources(BuildCiParams()) is expected


@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_confirm_build_if_sources_changed_skips_build_when_image_matches_current_sources(
    mock_is_ci_image_built_from_current_sources, mock_mark_image_as_rebuilt
):
    mock_is_ci_image_built_from_current_sources.return_value = True
    build_ci_params = BuildCiParams()
    assert confirm_build_if_sources_changed(build_ci_params) is False
    mock_mark_image_as_rebuilt.assert_called_once_with(ci_image_params=build_ci_params)


@mock.patch("airflow_breeze.commands.ci_image_commands.md5sum_check_if_build_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_confirm_build_if_sources_changed_falls_back_to_md5_check_when_image_does_not_match(
    mock_is_ci_image_built_from_current_sources,
    mock_mark_image_as_rebuilt,
    mock_md5sum_check_if_build_is_needed,
):
    mock_is_ci_image_built_from_current_sources.return_value = False
    mock_md5sum_check_if_build_is_needed.return_value = False
    assert confirm_build_if_sources_changed(BuildCiParams()) is False
    mock_mark_image_as_rebuilt.assert_not_called()
    mock_md5sum_check_if_build_is_needed.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_reuses_image_built_in_another_checkout(
    mock_is_ci_image_built_from_current_sources,
    mock_mark_image_as_rebuilt,
    mock_run_build_ci_image,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_is_ci_image_built_from_current_sources.return_value = True
    build_ci_image_if_needed(command_params=BuildCiParams())
    mock_mark_image_as_rebuilt.assert_called_once()
    mock_run_build_ci_image.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_forces_build_when_image_does_not_match_sources(
    mock_is_ci_image_built_from_current_sources,
    mock_run_build_ci_image,
    mock_check_if_image_building_is_needed,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_is_ci_image_built_from_current_sources.return_value = False
    mock_check_if_image_building_is_needed.return_value = True
    mock_run_build_ci_image.return_value = (0, "built")
    build_ci_image_if_needed(command_params=BuildCiParams())
    assert mock_check_if_image_building_is_needed.call_args.kwargs["ci_image_params"].force_build is True
    mock_run_build_ci_image.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.run_build_ci_image")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_does_not_reuse_image_when_force_build_requested(
    mock_is_ci_image_built_from_current_sources,
    mock_run_build_ci_image,
    mock_check_if_image_building_is_needed,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    mock_check_if_image_building_is_needed.return_value = True
    mock_run_build_ci_image.return_value = (0, "built")
    build_ci_image_if_needed(command_params=BuildCiParams(force_build=True))
    mock_is_ci_image_built_from_current_sources.assert_not_called()
    mock_run_build_ci_image.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.check_if_image_building_is_needed")
@mock.patch("airflow_breeze.commands.ci_image_commands.is_ci_image_built_from_current_sources")
def test_build_ci_image_if_needed_does_not_query_docker_when_marker_present(
    mock_is_ci_image_built_from_current_sources,
    mock_check_if_image_building_is_needed,
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr("airflow_breeze.commands.ci_image_commands.BUILD_CACHE_PATH", tmp_path)
    command_params = BuildCiParams()
    marker = tmp_path / command_params.airflow_branch / f".built_{command_params.python}"
    marker.parent.mkdir(parents=True)
    marker.touch()
    mock_check_if_image_building_is_needed.return_value = False
    build_ci_image_if_needed(command_params=command_params)
    mock_is_ci_image_built_from_current_sources.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.make_sure_builder_configured", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_import_mount_cache_does_not_prune_the_imported_cache_mount(
    mock_perform_environment_checks,
    mock_make_sure_builder_configured,
    mock_run_command,
    tmp_path,
):
    cache_file = tmp_path / "ci-cache-mount-save-v3-3.11.tar.gz"
    cache_file.write_bytes(b"")
    import_mount_cache.callback(builder="autodetect", cache_file=cache_file)
    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert commands[-2:] == [
        ["docker", "rmi", "airflow-import-cache"],
        ["docker", "image", "prune", "-f"],
    ]


def save_snapshot(snapshot_file, image_file_dir):
    save.callback(
        python="3.11",
        platform="linux/amd64",
        github_repository="apache/airflow",
        image_file=None,
        image_file_dir=image_file_dir,
        snapshot_file=snapshot_file,
    )


def load_snapshot(snapshot_file, image_file_dir):
    load.callback(
        from_run=None,
        from_pr=None,
        github_repository="apache/airflow",
        github_token=None,
        image_file=None,
        image_file_dir=image_file_dir,
        platform="linux/amd64",
        python="3.11",
        skip_image_file_deletion=False,
        snapshot_file=snapshot_file,
        tag_as=None,
    )


def get_stash_key_of_workflow() -> str:
    """The key that ci-image-build.yml stashes the image under, for linux/amd64 and Python 3.11."""
    workflow = yaml.safe_load((AIRFLOW_ROOT_PATH / ".github/workflows/ci-image-build.yml").read_text())
    keys = [
        step["with"]["key"]
        for step in workflow["jobs"]["build-ci-images"]["steps"]
        if step.get("uses", "").endswith("/stash-save")
        and step["with"]["key"].startswith("ci-image-save-")
        and "image-stash-ref" not in step["with"]["key"]
    ]
    assert len(keys) == 1
    key = keys[0].replace("${{ inputs.platform }}", "linux_amd64")
    return key.replace("${{ env.PYTHON_MAJOR_MINOR_VERSION }}", "3.11")


@pytest.mark.parametrize("image_file", [None, Path("ci-image-save-v3-linux_amd64-custom-3.11.tar")])
@pytest.mark.parametrize("source", ["from_run", "from_pr"])
@mock.patch("airflow_breeze.commands.ci_image_commands.download_artifact_from_pr", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.download_artifact_from_run_id", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_downloads_the_artifact_stashed_by_the_workflow(
    mock_perform_environment_checks,
    mock_run_command,
    mock_mark_image_as_rebuilt,
    mock_download_from_run,
    mock_download_from_pr,
    source,
    image_file,
    tmp_path,
):
    mock_download = {"from_run": mock_download_from_run, "from_pr": mock_download_from_pr}[source]
    mock_download.side_effect = lambda _id, _prefix, output_file, *_: output_file.touch()
    mock_run_command.return_value = mock.MagicMock(spec=subprocess.CompletedProcess, returncode=0)
    expected_file = tmp_path / (image_file or "ci-image-save-v3-linux_amd64-3.11.tar")

    load.callback(
        **{"from_run": "", "from_pr": "", source: "123"},
        github_repository="apache/airflow",
        github_token="token",
        image_file=image_file,
        image_file_dir=tmp_path,
        platform="linux/amd64",
        python="3.11",
        skip_image_file_deletion=False,
        snapshot_file=None,
        tag_as=None,
    )

    mock_download.assert_called_once_with(
        "123", get_stash_key_of_workflow(), expected_file, "apache/airflow", "token"
    )
    assert ["docker", "image", "load", "-i", expected_file.as_posix()] in [
        call.args[0] for call in mock_run_command.call_args_list
    ]


@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_restores_snapshot_with_the_checks_of_an_image_file_load(
    mock_perform_environment_checks, mock_run_command, mock_mark_image_as_rebuilt, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=0)
    snapshot_file = tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst"

    load_snapshot(snapshot_file, tmp_path)

    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert commands[0][1:] == ["restore", str(snapshot_file)]
    assert commands[0][0].endswith("scripts/ci/docker_data_root_snapshot.sh")
    assert commands[1] == ["docker", "image", "inspect", "--format", "{{.Id}}", CI_IMAGE]
    assert not [command for command in commands if command[:3] == ["docker", "image", "load"]]
    mock_perform_environment_checks.assert_called_once()
    mock_mark_image_as_rebuilt.assert_called_once()


@pytest.mark.parametrize(
    ("returncodes", "expected_exit"),
    [pytest.param([3], 3, id="snapshot-does-not-fit"), pytest.param([0, 1], 1, id="image-missing")],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_load_exits_when_snapshot_is_not_restored(
    mock_perform_environment_checks,
    mock_run_command,
    mock_mark_image_as_rebuilt,
    tmp_path,
    returncodes,
    expected_exit,
):
    mock_run_command.side_effect = [mock.MagicMock(returncode=code) for code in returncodes]

    with pytest.raises(SystemExit) as exit_info:
        load_snapshot(tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst", tmp_path)

    assert exit_info.value.code == expected_exit
    mock_mark_image_as_rebuilt.assert_not_called()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_save_creates_snapshot_with_the_snapshot_script(
    mock_perform_environment_checks, mock_run_command, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=0)
    snapshot_file = tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst"

    save_snapshot(snapshot_file, tmp_path)

    commands = [call.args[0] for call in mock_run_command.call_args_list]
    assert len(commands) == 1
    assert commands[0][0].endswith("scripts/ci/docker_data_root_snapshot.sh")
    assert commands[0][1:] == ["create", str(snapshot_file)]
    mock_perform_environment_checks.assert_called_once()


@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_save_exits_with_the_snapshot_script_code(
    mock_perform_environment_checks, mock_run_command, tmp_path
):
    mock_run_command.return_value = mock.MagicMock(returncode=3)

    with pytest.raises(SystemExit) as exit_info:
        save_snapshot(tmp_path / "ci-image-snapshot-linux_amd64-3.11.tar.zst", tmp_path)

    assert exit_info.value.code == 3


@pytest.mark.parametrize(
    ("parallel", "returncode", "expected_calls"),
    [
        pytest.param(
            False, 0, [mock.call(airflow_image_name=CI_IMAGE, docker_host="tcp://docker:2375")], id="single"
        ),
        pytest.param(True, 0, [], id="parallel"),
        pytest.param(False, 1, [], id="build-fails"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.report_unused_ci_images", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.mark_image_as_rebuilt", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.prepare_docker_build_command", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.get_docker_build_env", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.subprocess.run", autospec=True)
def test_run_build_ci_image_reports_unused_images_only_after_a_single_successful_build(
    mock_subprocess_run,
    _mock_get_docker_build_env,
    _mock_prepare_docker_build_command,
    mock_run_command,
    _mock_mark_image_as_rebuilt,
    mock_report_unused_ci_images,
    parallel,
    returncode,
    expected_calls,
    tmp_path,
    monkeypatch,
):
    monkeypatch.delenv("BREEZE_CI_DEPENDENCY_BASE", raising=False)
    mock_subprocess_run.return_value = subprocess.CompletedProcess(args=[], returncode=0)
    mock_run_command.return_value = subprocess.CompletedProcess(args=[], returncode=returncode)
    output = Output(title="3.11", file_name=str(tmp_path / "build.log")) if parallel else None

    run_build_ci_image(
        ci_image_params=BuildCiParams(python="3.11", docker_host="tcp://docker:2375"),
        param_description="3.11",
        output=output,
    )

    assert mock_report_unused_ci_images.call_args_list == expected_calls


@pytest.mark.parametrize(
    ("pull_result", "exit_code", "expected_calls"),
    [
        pytest.param((0, "pulled"), 0, [mock.call(airflow_image_name=CI_IMAGE)], id="pulled"),
        pytest.param((1, "failed"), 1, [], id="pull-fails"),
    ],
)
@mock.patch("airflow_breeze.commands.ci_image_commands.report_unused_ci_images", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.run_pull_image", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.check_remote_ghcr_io_commands", autospec=True)
@mock.patch("airflow_breeze.commands.ci_image_commands.perform_environment_checks", autospec=True)
def test_pull_reports_unused_images_only_after_a_successful_pull(
    _mock_perform_environment_checks,
    _mock_check_remote_ghcr_io_commands,
    mock_run_pull_image,
    mock_report_unused_ci_images,
    pull_result,
    exit_code,
    expected_calls,
    monkeypatch,
):
    monkeypatch.setenv("SKIP_SAVING_CHOICES", "true")
    mock_run_pull_image.return_value = pull_result

    result = CliRunner().invoke(pull, ["--python", "3.11"], catch_exceptions=False)

    assert result.exit_code == exit_code
    assert mock_report_unused_ci_images.call_args_list == expected_calls


@pytest.fixture
def git(tmp_path, monkeypatch):
    def run_git(*args):
        return subprocess.run(
            [
                "git",
                "-c",
                "user.name=Test",
                "-c",
                "user.email=test@example.org",
                "-c",
                "commit.gpgsign=false",
                "-c",
                f"core.hooksPath={os.devnull}",
                *args,
            ],
            cwd=tmp_path,
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    for variable in ("GIT_DIR", "GIT_WORK_TREE", "GIT_INDEX_FILE", "CI", "DOCKER_CACHE"):
        monkeypatch.delenv(variable, raising=False)
    run_git("init")
    (tmp_path / "pyproject.toml").write_text("root")
    run_git("add", ".")
    run_git("commit", "-m", "Without a lock")
    (tmp_path / "uv.lock").write_text("base")
    (tmp_path / "dev").mkdir()
    (tmp_path / "dev/pyproject.toml").write_text("member")
    (tmp_path / ".gitattributes").write_text("dev export-ignore\n")
    (tmp_path / "dev/uv.lock").write_text("unrelated")
    (tmp_path / "dev/tool.py").write_text("unrelated")
    run_git("add", ".")
    run_git("commit", "-m", "With a lock")
    (tmp_path / "uv.lock").write_text("checkout")
    run_git("add", "uv.lock")
    monkeypatch.setattr(ci_image_commands, "AIRFLOW_ROOT_PATH", tmp_path)
    monkeypatch.setattr(ci_image_commands, "BUILD_CACHE_PATH", tmp_path / ".build")
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", run_git("rev-parse", "HEAD").upper())
    return run_git


def test_dependency_context_contains_only_committed_manifests(git, tmp_path):
    git("config", "filter.proof.smudge", "sed s/base/filtered/")
    (tmp_path / ".git/info/attributes").write_text("uv.lock filter=proof\n")
    git("replace", "HEAD", "HEAD^")
    with ci_image_commands.get_ci_dependency_build_args(BuildCiParams()) as args:
        option, value, build_arg, flag = args
        assert (build_arg, flag) == ("--build-arg", "USE_CI_DEPENDENCY_BASE=true")
        assert option == "--build-context"
        name, path = value.split("=", 1)
        assert name == "dependency-manifests"
        context = Path(path)
        assert {str(f.relative_to(context)): f.read_text() for f in context.rglob("*") if f.is_file()} == {
            "dependency-manifests/pyproject.toml": "root",
            "dependency-manifests/dev/pyproject.toml": "member",
            "dependency-manifests/uv.lock": "base",
        }
    assert not context.exists()
    assert git("show", ":uv.lock") == "checkout"
    assert (tmp_path / "uv.lock").read_text() == "checkout"


@pytest.mark.parametrize(("existing_path", "collision"), [("dev/other", "dev"), ("uv.lock", "uv.lock")])
def test_dependency_context_rejects_path_collisions(git, tmp_path, existing_path, collision):
    # Simulate a second Git path resolving to an existing directory or file even on Linux.
    manifests = tmp_path / "manifests"
    existing = manifests / existing_path
    existing.parent.mkdir(parents=True)
    existing.write_text("original")
    with pytest.raises(FileExistsError) as error:
        ci_image_commands.write_ci_dependency_manifests(git("rev-parse", "HEAD"), manifests)
    assert Path(error.value.filename) == manifests / collision
    assert existing.read_text() == "original"


@mock.patch.object(ci_image_commands, "get_dry_run", autospec=True, return_value=True)
def test_dependency_context_dry_run_shows_base_without_materializing_it(_dry_run, git, tmp_path, monkeypatch):
    revision = "1" * 40
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", revision)
    with ci_image_commands.get_ci_dependency_build_args(BuildCiParams()) as args:
        assert args == [
            "--build-context",
            f"dependency-manifests=<manifests at {revision}>",
            "--build-arg",
            "USE_CI_DEPENDENCY_BASE=true",
        ]
    assert not (tmp_path / ".build").exists()


@pytest.mark.parametrize(
    ("revision", "ci", "options"),
    [
        pytest.param("", "", {}, id="unset"),
        pytest.param("invalid", "true", {}, id="ci"),
        pytest.param("invalid", "", {"push": True}, id="push"),
        pytest.param("invalid", "", {"upgrade_to_newer_dependencies": True}, id="upgrade"),
        pytest.param("invalid", "", {"docker_cache": "disabled"}, id="disabled"),
    ],
)
def test_dependency_context_is_local_and_opt_in(monkeypatch, revision, ci, options):
    monkeypatch.setenv("CI", ci)
    monkeypatch.delenv("DOCKER_CACHE", raising=False)
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", revision)
    with ci_image_commands.get_ci_dependency_build_args(BuildCiParams(**options)) as args:
        assert args == []


@mock.patch.object(ci_image_commands, "run_build_ci_image", autospec=True, return_value=(0, "built"))
@mock.patch.object(ci_image_commands, "check_if_image_building_is_needed", autospec=True, return_value=True)
def test_dependency_base_disabled_for_implicit_shell_build(_needed, build, tmp_path, monkeypatch):
    monkeypatch.setattr(ci_image_commands, "BUILD_CACHE_PATH", tmp_path)
    monkeypatch.delenv("CI", raising=False)
    monkeypatch.setenv("DOCKER_CACHE", "disabled")
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", "unavailable")
    build_ci_image_if_needed(ShellParams(force_build=True))
    with ci_image_commands.get_ci_dependency_build_args(build.call_args.kwargs["ci_image_params"]) as args:
        assert args == []


@pytest.mark.parametrize("revision", ["main", "0" * 40, "0" * 64])
@mock.patch.object(ci_image_commands, "prepare_docker_build_command", autospec=True)
def test_invalid_dependency_base_returns_a_worker_error(prepare, git, monkeypatch, tmp_path, revision):
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", revision)
    output = Output(title="3.11", file_name=str(tmp_path / "build.log"))
    status, message = run_build_ci_image(BuildCiParams(), "3.11", output)
    assert status == 1
    assert revision in message
    prepare.assert_not_called()


@mock.patch.object(ci_image_commands, "get_dry_run", autospec=True, return_value=True)
def test_dependency_base_dry_run_checks_format(_dry_run, git, monkeypatch):
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", "main")
    with (
        pytest.raises(click.ClickException, match="full local Git commit SHA"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("A branch name passed dry-run validation")


def test_dependency_base_rejects_a_hex_tag_name(git, monkeypatch):
    tag = "1" * (64 if len(git("rev-parse", "HEAD")) == 40 else 40)
    git("tag", "--no-sign", tag)
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", tag)
    with (
        pytest.raises(click.ClickException, match="is not a commit"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("A mutable tag was accepted as a commit")


def test_dependency_context_stays_out_of_the_source_copy(git, tmp_path, monkeypatch):
    monkeypatch.setattr(ci_image_commands.tempfile, "tempdir", str(tmp_path / "dev"))
    with ci_image_commands.get_ci_dependency_build_args(BuildCiParams()) as args:
        context = Path(args[1].split("=", 1)[1])
        assert context.parent == tmp_path / ".build"
        assert (context / "dependency-manifests/uv.lock").read_text() == "base"
    assert not context.exists()


def test_dependency_context_normalizes_permissions(git):
    previous = os.umask(0o002)
    try:
        with ci_image_commands.get_ci_dependency_build_args(BuildCiParams()) as args:
            context = Path(args[1].split("=", 1)[1]) / "dependency-manifests"
            assert context.stat().st_mode & 0o777 == 0o755
            assert (context / "dev").stat().st_mode & 0o777 == 0o755
            assert (context / "dev/pyproject.toml").stat().st_mode & 0o777 == 0o644
    finally:
        os.umask(previous)


@mock.patch.object(
    ci_image_commands,
    "write_ci_dependency_manifests",
    autospec=True,
    side_effect=PermissionError("read-only volume"),
)
def test_dependency_context_write_failure_returns_a_worker_error(_write, git, tmp_path):
    output = Output(title="3.11", file_name=str(tmp_path / "build.log"))
    status, message = run_build_ci_image(BuildCiParams(), "3.11", output)
    assert status == 1
    assert "read-only volume" in message


def test_dependency_base_must_contain_lock(git, monkeypatch):
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", git("rev-parse", "HEAD^"))
    with (
        pytest.raises(click.ClickException, match=r"Missing uv\.lock"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("Invalid dependency context reached the build")


def test_dependency_base_rejects_an_annotated_tag_object(git, monkeypatch):
    git("tag", "-a", "--no-sign", "-m", "Base", "base")
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", git("rev-parse", "base"))
    with (
        pytest.raises(click.ClickException, match="is not a commit"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("Tag accepted as a commit")


def test_dependency_base_rejects_symlinked_manifests(git, tmp_path, monkeypatch):
    (tmp_path / "linked").mkdir()
    (tmp_path / "linked/pyproject.toml").symlink_to("../pyproject.toml")
    git("add", "linked")
    git("commit", "-m", "Link a manifest")
    monkeypatch.setenv("BREEZE_CI_DEPENDENCY_BASE", git("rev-parse", "HEAD"))
    with (
        pytest.raises(click.ClickException, match="Invalid dependency manifest"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("Symlink accepted as a manifest")


def test_dependency_base_does_not_fetch_missing_blobs(git, tmp_path, monkeypatch):
    git("config", "uploadpack.allowFilter", "true")
    clone = tmp_path / "partial"
    git("clone", "--no-checkout", "--filter=blob:none", tmp_path.as_uri(), str(clone))
    monkeypatch.setattr(ci_image_commands, "AIRFLOW_ROOT_PATH", clone)
    with (
        pytest.raises(click.ClickException, match="Cannot read"),
        ci_image_commands.get_ci_dependency_build_args(BuildCiParams()),
    ):
        pytest.fail("Missing blobs were fetched from the promisor remote")


DEPENDENCY_BASE_ARGS = [
    "--build-context",
    "dependency-manifests=/tmp/base",
    "--build-arg",
    "USE_CI_DEPENDENCY_BASE=true",
]
DOCKER_BUILD_COMMAND = ["docker", "buildx", "build", "."]


@pytest.mark.parametrize(
    ("dependency_base_args", "results", "expected", "upgrade_on_failure", "upgraded", "prepare_calls"),
    [
        pytest.param(
            DEPENDENCY_BASE_ARGS,
            [0],
            [[*DOCKER_BUILD_COMMAND, *DEPENDENCY_BASE_ARGS]],
            False,
            False,
            1,
            id="base-success",
        ),
        pytest.param(
            DEPENDENCY_BASE_ARGS,
            [1, 0],
            [[*DOCKER_BUILD_COMMAND, *DEPENDENCY_BASE_ARGS], DOCKER_BUILD_COMMAND],
            True,
            False,
            1,
            id="retry-checkout",
        ),
        pytest.param(
            DEPENDENCY_BASE_ARGS,
            [1, 1, 0],
            [[*DOCKER_BUILD_COMMAND, *DEPENDENCY_BASE_ARGS], DOCKER_BUILD_COMMAND, DOCKER_BUILD_COMMAND],
            True,
            True,
            2,
            id="upgrade-after-retry",
        ),
        pytest.param([], [1], [DOCKER_BUILD_COMMAND], False, False, 1, id="no-base-no-retry"),
    ],
)
@mock.patch.object(ci_image_commands, "report_unused_ci_images", autospec=True)
@mock.patch.object(ci_image_commands, "mark_image_as_rebuilt", autospec=True)
@mock.patch.object(ci_image_commands, "run_command", autospec=True)
@mock.patch.object(
    ci_image_commands, "prepare_docker_build_command", autospec=True, return_value=DOCKER_BUILD_COMMAND
)
@mock.patch.object(ci_image_commands, "get_ci_dependency_build_args", autospec=True)
@mock.patch.object(ci_image_commands, "subprocess", autospec=True)
def test_build_uses_base_then_retries_with_checkout_before_upgrade(
    mock_subprocess,
    get_args,
    prepare,
    run,
    _mark,
    _report,
    dependency_base_args,
    results,
    expected,
    upgrade_on_failure,
    upgraded,
    prepare_calls,
):
    get_args.return_value = contextlib.nullcontext(dependency_base_args)
    mock_subprocess.run.return_value = subprocess.CompletedProcess([], 0)
    run.side_effect = [subprocess.CompletedProcess([], code) for code in results]
    params = BuildCiParams(upgrade_on_failure=upgrade_on_failure)
    assert run_build_ci_image(params, "3.11", None)[0] == results[-1]
    assert params.upgrade_to_newer_dependencies is upgraded
    assert prepare.call_count == prepare_calls
    assert [call.args[0] for call in run.call_args_list] == expected
