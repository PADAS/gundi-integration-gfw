from datetime import datetime, timedelta, timezone

import pytest

from app.actions.handlers import generate_date_pairs


def _days(lower, upper):
    """Every calendar day an inclusive (lower, upper) query covers."""
    return {lower + timedelta(days=n) for n in range((upper - lower).days + 1)}


END = datetime(2026, 12, 4, tzinfo=timezone.utc)


@pytest.mark.parametrize("lookback_days, interval", [(1, 7), (5, 7), (7, 7), (8, 7), (10, 7), (15, 10), (30, 10)])
def test_date_chunks_cover_every_day_exactly_once(lookback_days, interval):
    start = END - timedelta(days=lookback_days)

    chunks = list(generate_date_pairs(start, END, interval=interval))

    covered = [day for lower, upper in chunks for day in _days(lower, upper)]
    assert len(covered) == len(set(covered)), "a day is queried by two chunks"
    assert set(covered) == _days(start, END)
    assert all((upper - lower).days + 1 <= interval for lower, upper in chunks)


def test_ten_day_fire_lookback_splits_into_two_chunks_without_a_shared_day():
    start = END - timedelta(days=10)

    chunks = list(generate_date_pairs(start, END, interval=7))

    assert chunks == [
        (END - timedelta(days=6), END),
        (start, END - timedelta(days=7)),
    ]


def test_empty_range_yields_no_chunks():
    assert list(generate_date_pairs(END, END - timedelta(days=1), interval=7)) == []
