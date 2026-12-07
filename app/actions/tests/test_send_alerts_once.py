"""Alerts Gundi already accepted are not sent again when a send is retried."""
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from gundi_client_v2.errors import GundiAPIError
from gundi_core.schemas.v2 import Integration

from app.actions import handlers
from app.actions.configurations import GetNasaVIIRSFireAlertsForGeostoreID
from app.actions.gfwclient import DatasetResponseItem
from app.actions.handlers import (
    AlertsBeingSent, SEND_LOCKS, action_get_nasa_viirs_fire_alerts_for_geostore_and_date_range, send_alerts_once,
)


INTEGRATION_ID = "779ff3ab-5589-4f4c-9e0a-ae8d6c9edff0"


def event(n):
    return {"title": "GNW VIIRS Alert", "event_type": "gfwfirealert", "recorded_at": f"2026-12-0{n}T00:00:00+00:00",
            "location": {"lat": float(n), "lon": 2.0}, "event_details": {"confidence": "high"}}


@pytest.fixture
def state(mocker):
    sets = {}
    state = MagicMock()

    async def get_set_members(integration_id, action_id, source_id="no-source"):
        return set(sets.get((integration_id, action_id, source_id), set()))

    async def add_to_set(integration_id, action_id, members, *, ttl_seconds, source_id="no-source"):
        sets.setdefault((integration_id, action_id, source_id), set()).update(members)

    locks = {}

    async def acquire_lock(integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in locks:
            return None
        locks[key] = "token"
        return "token"

    async def release_lock(integration_id, action_id, token, source_id="no-source"):
        locks.pop((integration_id, action_id, source_id), None)

    state.locks = locks
    state.get_set_members = AsyncMock(side_effect=get_set_members)
    state.add_to_set = AsyncMock(side_effect=add_to_set)
    state.acquire_lock = AsyncMock(side_effect=acquire_lock)
    state.extend_lock = AsyncMock(return_value=True)
    state.release_lock = AsyncMock(side_effect=release_lock)
    state.get_reset_generation = AsyncMock(return_value=0)
    mocker.patch("app.actions.handlers.state_manager", state)
    return state


@pytest.fixture
def gundi(mocker):
    return mocker.patch("app.actions.handlers.send_events_to_gundi", AsyncMock(return_value={"ok": True}))


@pytest.fixture(autouse=True)
def small_batches(mocker):
    mocker.patch.object(handlers, "SEND_BATCH_SIZE", 2)


@pytest.mark.asyncio
async def test_a_retried_send_only_sends_the_batches_gundi_did_not_take(state, gundi):
    alerts = [event(n) for n in range(1, 6)]
    gundi.side_effect = [{"ok": True}, GundiAPIError(503, "unavailable")]

    with pytest.raises(GundiAPIError):
        await send_alerts_once(alerts, INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    gundi.side_effect = None
    result = await send_alerts_once(alerts, INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    assert result == {"sent": 3, "already_sent": 2}
    resent = [e for call in gundi.await_args_list[2:] for e in call.kwargs["events"]]
    assert resent == alerts[2:]


@pytest.mark.asyncio
async def test_a_rejected_batch_is_reported_not_raised(state, gundi):
    gundi.side_effect = GundiAPIError(400, "event rejected")

    result = await send_alerts_once([event(1)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    assert result["sent"] == 0
    assert "event rejected" in result["error"]


@pytest.mark.asyncio
async def test_without_raise_transient_a_gundi_outage_is_reported(state, gundi):
    gundi.side_effect = GundiAPIError(503, "unavailable")

    result = await send_alerts_once([event(1)], INTEGRATION_ID, "pull_events", sent_marker="job.job-1")

    assert "error" in result


@pytest.mark.asyncio
async def test_the_same_alert_twice_in_one_send_goes_out_once(state, gundi):
    result = await send_alerts_once([event(1), event(1)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1")

    assert result == {"sent": 1, "already_sent": 1}


@pytest.mark.asyncio
async def test_a_batch_that_cannot_be_recorded_stops_the_send_without_a_retry(state, gundi):
    state.add_to_set = AsyncMock(side_effect=RuntimeError("redis down"))
    # A later batch failing would retry the run and resend the unrecorded one.
    gundi.side_effect = [{"ok": True}, GundiAPIError(503, "unavailable")]

    result = await send_alerts_once(
        [event(n) for n in range(1, 6)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True,
    )

    assert result == {"sent": 2, "already_sent": 0, "not_sent": 3}
    assert gundi.await_count == 1


@pytest.mark.asyncio
async def test_a_send_already_in_progress_is_retried_not_repeated(state, gundi):
    state.locks[(INTEGRATION_ID, SEND_LOCKS, "chunk-1")] = "another-run"

    with pytest.raises(AlertsBeingSent):
        await send_alerts_once([event(1)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    gundi.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_poll_finding_a_send_in_progress_reports_it_and_sends_nothing(state, gundi):
    state.locks[(INTEGRATION_ID, SEND_LOCKS, "job.job-1")] = "another-run"

    result = await send_alerts_once([event(1)], INTEGRATION_ID, "pull_events", sent_marker="job.job-1")

    assert result["sent"] == 0
    assert "already being sent" in result["error"]
    gundi.assert_not_awaited()


@pytest.mark.asyncio
async def test_the_send_lock_is_released_after_a_send_and_after_a_failure(state, gundi):
    await send_alerts_once([event(1)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)
    assert state.locks == {}

    gundi.side_effect = GundiAPIError(503, "unavailable")
    with pytest.raises(GundiAPIError):
        await send_alerts_once([event(2)], INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)
    assert state.locks == {}


@pytest.mark.asyncio
async def test_a_lapsed_send_lock_stops_the_send(state, gundi):
    state.extend_lock = AsyncMock(return_value=False)
    alerts = [event(n) for n in range(1, 4)]

    with pytest.raises(AlertsBeingSent):
        await send_alerts_once(alerts, INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    assert gundi.await_count == 1  # only the first batch, sent before the lock needed extending


@pytest.mark.asyncio
async def test_a_rejected_batch_does_not_drop_the_batches_after_it(state, gundi):
    alerts = [event(n) for n in range(1, 6)]
    gundi.side_effect = [{"ok": True}, GundiAPIError(400, "event rejected"), {"ok": True}]

    result = await send_alerts_once(alerts, INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True)

    assert gundi.await_count == 3
    assert result["sent"] == 3
    assert "event rejected" in result["error"]


@pytest.mark.asyncio
async def test_a_poll_stops_at_the_first_failed_batch(state, gundi):
    alerts = [event(n) for n in range(1, 6)]
    gundi.side_effect = [{"ok": True}, GundiAPIError(400, "event rejected"), {"ok": True}]

    result = await send_alerts_once(alerts, INTEGRATION_ID, "pull_events", sent_marker="job.job-1")

    assert gundi.await_count == 2
    assert result["sent"] == 2
    assert "event rejected" in result["error"]


@pytest.mark.asyncio
async def test_the_rest_is_not_sent_once_the_area_is_no_longer_current(state, gundi):
    alerts = [event(n) for n in range(1, 6)]
    current = AsyncMock(side_effect=[True, False])

    result = await send_alerts_once(
        alerts, INTEGRATION_ID, "pull_events", sent_marker="chunk-1", raise_transient=True, still_current=current,
    )

    assert gundi.await_count == 1
    assert result["sent"] == 2
    assert result["skipped"] == "stale_area"


@pytest.fixture
def gfw_integration(integration_v2_as_dict):
    data = dict(integration_v2_as_dict)
    data["configurations"] = [{
        "id": "30f8878c-4a98-4c95-88eb-79f73c40fb2f",
        "integration": INTEGRATION_ID,
        "action": {"id": "80448d1c-4696-4b32-a59f-f3494fc949ac", "type": "auth", "name": "Authenticate", "value": "auth"},
        "data": {"email": "ranger@example.com", "password": "secret"},
    }]
    return Integration.parse_obj(data)


@pytest.mark.asyncio
async def test_fire_sub_action_fails_on_a_gundi_outage_so_pubsub_retries_it(gfw_integration, state, gundi, mocker):
    api = MagicMock()
    alert = MagicMock()
    api.get_nasa_viirs_fire_alerts = AsyncMock(return_value=[alert])
    mocker.patch("app.actions.handlers.DataAPI", return_value=api)
    mocker.patch("app.actions.handlers._work_is_current", AsyncMock(return_value=True))
    mocker.patch("app.actions.handlers.transform_fire_alert", return_value=event(1))
    gundi.side_effect = GundiAPIError(503, "unavailable")
    config = GetNasaVIIRSFireAlertsForGeostoreID(
        integration_id=INTEGRATION_ID,
        geostore_id="geo-1",
        date_range=(datetime(2026, 11, 28, tzinfo=timezone.utc), datetime(2026, 12, 4, tzinfo=timezone.utc)),
        lowest_confidence="high",
        dataset=DatasetResponseItem(
            created_on="2026-01-01T00:00:00Z", updated_on="2026-12-03T00:00:00Z",
            dataset="nasa_viirs_fire_alerts", version="v1", is_latest=True, is_mutable=True,
        ),
    )

    with pytest.raises(GundiAPIError):
        await action_get_nasa_viirs_fire_alerts_for_geostore_and_date_range(integration=gfw_integration, action_config=config)
