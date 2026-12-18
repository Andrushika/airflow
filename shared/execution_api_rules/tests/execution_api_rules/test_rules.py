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

from dataclasses import dataclass

import pytest

from airflow_shared.execution_api_rules import (
    XComWriteRejected,
    check_mapped_length,
    check_xcom_key_writable,
    plan_outlet_events,
)


@dataclass
class Outlet:
    type: str
    name: str | None
    uri: str | None = None


ORDERS = {"name": "orders", "uri": "s3://orders"}


@pytest.mark.parametrize(
    ("key", "detail"),
    [
        ("_airflow_loop_state", "Reserved loop XCom key"),
        ("_airflow_external_clear_target", "Reserved XCom key"),
    ],
)
def test_reserved_key_is_not_writable(key, detail):
    with pytest.raises(XComWriteRejected) as rejected:
        check_xcom_key_writable(key)

    assert rejected.value.detail == detail


@pytest.mark.parametrize(
    ("key", "length", "reason", "message"),
    [
        ("rows", 2, "invalid_mapped_length_key", "mapped_length is only valid for the 'return_value' key."),
        (
            "return_value",
            1025,
            "unmappable_return_value_length",
            "pushed value is too large to map as a downstream's dependency",
        ),
    ],
)
def test_mapped_length_is_refused(key, length, reason, message):
    with pytest.raises(XComWriteRejected) as rejected:
        check_mapped_length(key, length, max_map_length=1024)

    assert rejected.value.detail == {"reason": reason, "message": message}


def test_mapped_length_within_the_limit_is_accepted():
    check_mapped_length("return_value", 1024, max_map_length=1024)


def test_declared_asset_is_recorded_once_with_its_payloads():
    plan = plan_outlet_events(
        [Outlet("Asset", "orders", "s3://orders"), Outlet("Asset", "orders", "s3://orders")],
        [{"dest_asset_key": ORDERS, "extra": {"rows": 3}}],
        run_partition_key=None,
    )

    assert plan.assets == [("orders", "s3://orders")]
    assert plan.payloads == {("orders", "s3://orders"): [({"rows": 3}, None)]}


@pytest.mark.parametrize(
    ("event", "partition_key"),
    [
        pytest.param({"dest_asset_key": ORDERS, "extra": {}, "partition_key": "us"}, "us", id="own"),
        pytest.param({"dest_asset_key": ORDERS, "extra": {}}, "2026-03-05", id="run"),
    ],
)
def test_event_without_a_partition_key_takes_that_of_the_run(event, partition_key):
    plan = plan_outlet_events(
        [Outlet("Asset", "orders", "s3://orders")], [event], run_partition_key="2026-03-05"
    )

    assert plan.payloads == {("orders", "s3://orders"): [({}, partition_key)]}


def test_alias_events_are_grouped_and_undeclared_aliases_ignored():
    plan = plan_outlet_events(
        [Outlet("AssetAlias", "left"), Outlet("AssetAlias", "right")],
        [
            {"dest_asset_key": ORDERS, "extra": {"rows": 3}, "source_alias_name": "left"},
            {"dest_asset_key": ORDERS, "extra": {"rows": 3}, "source_alias_name": "right"},
            {"dest_asset_key": ORDERS, "extra": {"rows": 3}, "source_alias_name": "undeclared"},
        ],
        run_partition_key=None,
    )

    assert plan.from_aliases == {(("orders", "s3://orders"), "{}", '{"rows": 3}'): {"left", "right"}}
    assert plan.payloads == {}
