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

from datetime import UTC, datetime, timedelta

import pytest
from dateutil.relativedelta import relativedelta

from airflow_shared.timetables import (
    infer_events_interval,
    infer_exact_interval,
    infer_interval_ending_at,
    pick_earliest_start,
)

RUN_AFTER = datetime(2026, 3, 31, 6, tzinfo=UTC)
EVENTS = [
    datetime(2026, 3, 1, tzinfo=UTC),
    datetime(2026, 3, 31, 6, tzinfo=UTC),
    datetime(2026, 4, 9, tzinfo=UTC),
]


def test_exact_interval():
    assert infer_exact_interval(RUN_AFTER) == (RUN_AFTER, RUN_AFTER)


@pytest.mark.parametrize(
    ("length", "start"),
    [
        pytest.param(timedelta(), RUN_AFTER, id="zero"),
        pytest.param(timedelta(hours=6), datetime(2026, 3, 31, tzinfo=UTC), id="timedelta"),
        pytest.param(relativedelta(months=1), datetime(2026, 2, 28, 6, tzinfo=UTC), id="relativedelta"),
    ],
)
def test_interval_ending_at(length, start):
    assert infer_interval_ending_at(RUN_AFTER, length) == (start, RUN_AFTER)


@pytest.mark.parametrize(
    ("run_after", "event_dates", "restrict_to_events", "expected"),
    [
        pytest.param(
            datetime(2026, 3, 5, tzinfo=UTC),
            EVENTS,
            False,
            datetime(2026, 3, 5, tzinfo=UTC),
            id="not-restricted",
        ),
        pytest.param(
            datetime(2026, 3, 5, tzinfo=UTC), [], True, datetime(2026, 3, 5, tzinfo=UTC), id="no-events"
        ),
        pytest.param(datetime(2026, 2, 1, tzinfo=UTC), EVENTS, True, EVENTS[0], id="before-first-event"),
        pytest.param(datetime(2026, 4, 1, tzinfo=UTC), EVENTS, True, EVENTS[1], id="between-events"),
        pytest.param(EVENTS[1], EVENTS, True, EVENTS[1], id="at-an-event"),
        pytest.param(datetime(2026, 5, 1, tzinfo=UTC), EVENTS, True, EVENTS[2], id="after-last-event"),
    ],
)
def test_events_interval(run_after, event_dates, restrict_to_events, expected):
    interval = infer_events_interval(run_after, event_dates, restrict_to_events=restrict_to_events)

    assert interval == (expected, expected)


def test_earliest_start_is_picked_and_the_first_wins_a_tie():
    later = (RUN_AFTER, RUN_AFTER)
    first = (RUN_AFTER - timedelta(hours=1), RUN_AFTER)
    tied = (RUN_AFTER - timedelta(hours=1), RUN_AFTER + timedelta(hours=1))

    assert pick_earliest_start([later, first, tied]) is first
