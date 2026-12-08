from datetime import datetime, timedelta, timezone

import pytest
from bytewax.operators.windowing import (
    UTC_MAX,
    UTC_MIN,
    EventClock,
    _EventClockLogic,
)
from bytewax.testing import TimeTestingGetter


@pytest.mark.parametrize("skew_seconds", [-60, 60])
def test_notification_follows_event_watermark(skew_seconds: int) -> None:
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    source = TimeTestingGetter(start)
    clock = EventClock(lambda ts: ts, timedelta(seconds=2), now_getter=source.get)
    logic = clock.build(None)
    event_time = start + timedelta(seconds=skew_seconds)
    logic.on_item(event_time)

    # An ordered window can process the queued event after the two-second wait.
    assert logic.to_system_utc(event_time) == start + timedelta(seconds=2)
    # A session close point is a further fifteen seconds ahead in event time.
    close_time = event_time + timedelta(seconds=15)
    wake = start + timedelta(seconds=17)
    assert logic.to_system_utc(close_time) == wake

    source.advance(timedelta(seconds=3))
    resumed = clock.build(logic.snapshot())
    resumed.on_item(event_time - timedelta(seconds=10))
    assert resumed.to_system_utc(close_time) == wake
    source.advance(timedelta(seconds=14))
    assert resumed.on_notify() == close_time


def test_custom_notification_receives_event_timestamp() -> None:
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    clock = EventClock(
        lambda ts: ts,
        timedelta(seconds=2),
        now_getter=lambda: start,
        to_system_utc=lambda ts: ts + timedelta(hours=1),
    )
    logic = clock.build(None)
    event_time = start - timedelta(minutes=1)
    logic.on_item(event_time)
    assert logic.to_system_utc(event_time) == event_time + timedelta(hours=1)


def test_notification_beyond_last_system_time() -> None:
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    clock = EventClock(lambda ts: ts, timedelta.max, now_getter=lambda: start)
    logic = clock.build(None)
    logic.on_item(start)
    assert logic.to_system_utc(UTC_MAX) is None


def test_watermark_starts_at_beginning_of_time() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    assert logic.on_notify() == UTC_MIN


def test_watermark_is_item_timestamp_minus_wait() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    item_timestamp = datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc)
    logic.before_batch()
    _, found_watermark = logic.on_item(item_timestamp)
    assert found_watermark == datetime(2024, 1, 1, 0, 0, 2, tzinfo=timezone.utc)


def test_watermark_forwards_by_system_time() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    item_timestamp = datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc)
    logic.before_batch()
    logic.on_item(item_timestamp)
    source.advance(timedelta(seconds=2))
    assert logic.on_notify() == datetime(2024, 1, 1, 0, 0, 4, tzinfo=timezone.utc)


def test_watermark_advances_in_batch() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.before_batch()
    logic.on_item(datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc))
    _, found_watermark = logic.on_item(
        datetime(2024, 1, 1, 0, 0, 10, tzinfo=timezone.utc)
    )
    assert found_watermark == datetime(2024, 1, 1, 0, 0, 5, tzinfo=timezone.utc)


def test_watermark_does_not_reverse_in_batch() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.before_batch()
    logic.on_item(datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc))
    _, found_watermark = logic.on_item(
        datetime(2024, 1, 1, 0, 0, 3, tzinfo=timezone.utc)
    )
    assert found_watermark == datetime(2024, 1, 1, 0, 0, 2, tzinfo=timezone.utc)


def test_watermark_does_not_reverse_and_forwards_by_system_time_next_batch() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.before_batch()
    logic.on_item(datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc))
    source.advance(timedelta(seconds=2))
    logic.before_batch()
    _, found_watermark = logic.on_item(
        datetime(2024, 1, 1, 0, 0, 3, tzinfo=timezone.utc)
    )
    assert found_watermark == datetime(2024, 1, 1, 0, 0, 4, tzinfo=timezone.utc)


def test_watermark_does_not_reverse_advancing_item_is_slower_than_system_time_gap() -> (
    None
):
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.before_batch()
    # Watermark should be 7 - 5 = 2
    logic.on_item(datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc))
    # Watermark should be 2 + 2 = 4
    source.advance(timedelta(seconds=2))
    logic.before_batch()
    # Watermark from just this item would be 3.
    _, found_watermark = logic.on_item(
        datetime(2024, 1, 1, 0, 0, 8, tzinfo=timezone.utc)
    )
    # But must stay as 4.
    assert found_watermark == datetime(2024, 1, 1, 0, 0, 4, tzinfo=timezone.utc)


def test_watermark_is_end_of_time_on_eof() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.on_eof()
    assert logic.on_eof() == UTC_MAX


def test_watermark_doesnt_overflow_after_eof() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta(seconds=5),
    )
    logic.on_eof()
    source.advance(timedelta(seconds=2))
    assert logic.on_eof() == UTC_MAX


def test_allows_max_wait_for_system_duration_init() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta.max,
    )
    item_timestamp = datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc)
    logic.before_batch()
    _, found_watermark = logic.on_item(item_timestamp)
    assert found_watermark == UTC_MIN


def test_allows_max_wait_for_system_duration_update_does_not_regress() -> None:
    source = TimeTestingGetter(datetime(2024, 1, 1, tzinfo=timezone.utc))

    logic = _EventClockLogic(
        source.get,
        lambda x: x,
        lambda x: x,
        timedelta.max,
    )
    logic.before_batch()
    logic.on_item(datetime(2024, 1, 1, 0, 0, 7, tzinfo=timezone.utc))
    source.advance(timedelta(seconds=2))
    logic.before_batch()
    _, found_watermark = logic.on_item(
        datetime(2024, 1, 1, 0, 0, 10, tzinfo=timezone.utc)
    )
    assert found_watermark == UTC_MIN + timedelta(seconds=2)
