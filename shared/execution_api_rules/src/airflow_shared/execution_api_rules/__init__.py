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
Rules the Execution API applies to what a task reports.

airflow-core's Execution API routes and the Task SDK's in-memory Execution API for tests both call these
functions, so a test run cannot apply a different rule from a real run.
"""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Protocol

RETURN_VALUE_KEY = "return_value"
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
    if key != RETURN_VALUE_KEY:
        raise XComWriteRejected(
            {
                "reason": "invalid_mapped_length_key",
                "message": f"mapped_length is only valid for the {RETURN_VALUE_KEY!r} key.",
            }
        )
    if mapped_length > max_map_length:
        raise XComWriteRejected(
            {
                "reason": "unmappable_return_value_length",
                "message": "pushed value is too large to map as a downstream's dependency",
            }
        )


class Outlet(Protocol):
    """A declared outlet of a task, as the task reports it on success."""

    type: str
    name: str | None
    uri: str | None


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
    task_outlets: Iterable[Outlet],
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
