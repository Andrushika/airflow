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
The data interval of a manually triggered run, for the timetables whose rule needs no schedule arithmetic.

airflow-core's timetables and the Task SDK's ``run_task`` both call these functions, so a test run cannot
get a different interval from a run triggered in Airflow. Each takes ``run_after``, the logical date of the
run, and returns ``(start, end)``.
"""

from __future__ import annotations

import datetime
import itertools
import operator
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, TypeVar

if TYPE_CHECKING:
    from dateutil.relativedelta import relativedelta

DateT = TypeVar("DateT", bound=datetime.datetime)
IntervalT = TypeVar("IntervalT", bound=tuple[datetime.datetime, datetime.datetime])


def infer_exact_interval(run_after: DateT) -> tuple[DateT, DateT]:
    """Return the interval that starts and ends at ``run_after``."""
    return run_after, run_after


def infer_interval_ending_at(
    run_after: DateT, length: datetime.timedelta | relativedelta
) -> tuple[DateT, DateT]:
    """Return the interval of ``length`` that ends at ``run_after``."""
    return run_after - length, run_after


def infer_events_interval(
    run_after: DateT, event_dates: Sequence[DateT], *, restrict_to_events: bool
) -> tuple[DateT, DateT]:
    """
    Return the interval of a timetable that runs at ``event_dates``, given in ascending order.

    It is exact at ``run_after``, unless the timetable is restricted to its events. Then it is exact at the
    most recent event at or before ``run_after``, or at the first event if all of them are later.
    """
    if not restrict_to_events or not event_dates:
        return run_after, run_after
    if run_after < event_dates[0]:
        return event_dates[0], event_dates[0]
    most_recent_event = next(itertools.dropwhile(lambda when: when > run_after, event_dates[::-1]))
    return most_recent_event, most_recent_event


def pick_earliest_start(intervals: Iterable[IntervalT]) -> IntervalT:
    """Return the interval that starts first, or the first of those that start together."""
    return min(intervals, key=operator.itemgetter(0))
