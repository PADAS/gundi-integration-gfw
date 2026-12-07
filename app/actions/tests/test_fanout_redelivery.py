"""A redelivered fan-out command (PubSub retrying a run that failed after its
side effects) must not start the same sub-actions or batch jobs again."""
from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from gundi_core.schemas.v2 import Integration
from redis.exceptions import RedisError

from app.actions.configurations import (
    GetFireAlertsDatasetAndGeostoresConfig,
    GetIntegratedAlertsDatasetAndGeostoresConfig,
    PullEventsConfig,
)
from app.actions.gfwclient import AOIData, DatasetResponseItem
from app.actions.handlers import (
    CLAIM_IN_PROGRESS,
    CLAIM_TTL_SECONDS,
    FIRE_FANOUT_MARKERS,
    INTEGRATED_FANOUT_MARKERS,
    DONE_TTL_SECONDS,
    FORCE_FETCH_TTL_SECONDS,
    action_get_gfw_integrated_alerts,
    action_get_nasa_viirs_fire_alerts,
)


INTEGRATION_ID = "779ff3ab-5589-4f4c-9e0a-ae8d6c9edff0"
SHARE_LINK = "https://www.globalforestwatch.org/dashboards/aoi/abc123"


def _aoi():
    return AOIData.parse_obj({
        "type": "area", "id": "aoi-1",
        "attributes": {
            "name": "Test AOI", "geostore": "geo-1",
            "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
            "use": {}, "env": "production", "status": "saved", "public": False,
        },
    })


def _metadata(dataset):
    return DatasetResponseItem(
        created_on="2026-01-01T00:00:00Z", updated_on="2026-12-03T00:00:00Z",
        dataset=dataset, version="v1", is_latest=True, is_mutable=True,
    )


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


def fire_config(window_end=None, run_id=None, **pull_overrides):
    return GetFireAlertsDatasetAndGeostoresConfig(
        integration_id=INTEGRATION_ID,
        pull_events_config=PullEventsConfig(gfw_share_link_url=SHARE_LINK, fire_lookback_days=10, **pull_overrides),
        aoi_data=_aoi(),
        window_end=window_end,
        run_id=run_id,
    )


def integrated_config(window_end=None, run_id=None, **pull_overrides):
    return GetIntegratedAlertsDatasetAndGeostoresConfig(
        integration_id=INTEGRATION_ID,
        pull_events_config=PullEventsConfig(gfw_share_link_url=SHARE_LINK, **pull_overrides),
        aoi_data=_aoi(),
        window_end=window_end,
        run_id=run_id,
    )


@pytest.fixture
def state(mocker):
    """A state manager whose claims and sent-alert sets behave like Redis."""
    ttls = {}  # (integration, kind, marker) -> ttl seconds
    values = {}  # (integration, kind, marker) -> value
    sets = {}
    locks = {}
    state = MagicMock()
    state.ttls = ttls
    state.values = values
    state.sets = sets

    async def set_if_absent(integration_id, action_id, *, ttl_seconds, source_id="no-source", value="1"):
        key = (integration_id, action_id, source_id)
        if key in ttls:
            return False
        ttls[key] = ttl_seconds
        values[key] = value
        return True

    async def set_value(integration_id, action_id, value, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        ttls[key] = ttl_seconds
        values[key] = value

    async def get_value(integration_id, action_id, source_id="no-source"):
        return values.get((integration_id, action_id, source_id))

    async def delete_state(integration_id, action_id, source_id="no-source"):
        ttls.pop((integration_id, action_id, source_id), None)
        values.pop((integration_id, action_id, source_id), None)

    async def get_set_members(integration_id, action_id, source_id="no-source"):
        return set(sets.get((integration_id, action_id, source_id), set()))

    async def add_to_set(integration_id, action_id, members, *, ttl_seconds, source_id="no-source"):
        sets.setdefault((integration_id, action_id, source_id), set()).update(members)

    async def acquire_lock(integration_id, action_id, *, ttl_seconds, source_id="no-source"):
        key = (integration_id, action_id, source_id)
        if key in locks:
            return None
        locks[key] = "token"
        return "token"

    async def release_lock(integration_id, action_id, token, source_id="no-source"):
        locks.pop((integration_id, action_id, source_id), None)

    state.set_if_absent = AsyncMock(side_effect=set_if_absent)
    state.set_value = AsyncMock(side_effect=set_value)
    state.get_value = AsyncMock(side_effect=get_value)
    state.delete_state = AsyncMock(side_effect=delete_state)
    state.get_set_members = AsyncMock(side_effect=get_set_members)
    state.add_to_set = AsyncMock(side_effect=add_to_set)
    state.acquire_lock = AsyncMock(side_effect=acquire_lock)
    state.extend_lock = AsyncMock(return_value=True)
    state.release_lock = AsyncMock(side_effect=release_lock)
    state.get_aoi_data = AsyncMock(return_value=_aoi().dict())
    state.get_reset_generation = AsyncMock(return_value=0)
    state.get_state = AsyncMock(return_value=None)  # dataset never processed: fan out
    state.set_state = AsyncMock()
    state.set_quiet_period = AsyncMock()
    state.get_pending_jobs = AsyncMock(return_value=[])
    state.add_pending_job = AsyncMock()
    mocker.patch("app.actions.handlers.state_manager", state)
    return state


@pytest.fixture
def dataapi(mocker):
    api = MagicMock()
    api.get_dataset_metadata = AsyncMock(side_effect=_metadata)
    api.query_batch_gfw_integrated_alerts = AsyncMock(return_value={
        "status": "success", "data": {"job_id": "job-1", "job_link": "https://gfw.example/job/job-1", "status": "pending"},
    })
    mocker.patch("app.actions.handlers.DataAPI", return_value=api)
    return api


@pytest.fixture
def trigger(mocker):
    return mocker.patch("app.actions.handlers.trigger_action", AsyncMock())


@pytest.fixture(autouse=True)
def activity_log(mocker):
    return mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())


@pytest.mark.asyncio
async def test_redelivered_fire_fanout_does_not_trigger_sub_actions_again(gfw_integration, state, dataapi, trigger):
    # Run 1 triggers both chunks, then fails saving the dataset status: PubSub redelivers.
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())
    assert trigger.await_count == 2

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert trigger.await_count == 2  # nothing new
    assert result["fire_alerts_actions_triggered"] == 0
    assert result["fire_alerts_actions_already_sent"] == 2
    state.set_state.assert_awaited()  # the retry still records the dataset as processed


@pytest.mark.asyncio
async def test_fire_retry_sends_only_the_chunk_whose_trigger_failed(gfw_integration, state, dataapi, trigger):
    trigger.side_effect = [None, RuntimeError("pubsub down")]
    with pytest.raises(RuntimeError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    trigger.side_effect = None
    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert result["fire_alerts_actions_triggered"] == 1
    assert result["fire_alerts_actions_already_sent"] == 1
    first_range = trigger.await_args_list[0].kwargs["config"].date_range
    retried_range = trigger.await_args_list[2].kwargs["config"].date_range
    assert first_range != retried_range


@pytest.mark.asyncio
async def test_fire_claims_are_short_until_the_sub_action_is_triggered(gfw_integration, state, dataapi, trigger):
    seen = []
    trigger.side_effect = lambda *a, **k: seen.append(sorted(state.ttls.values()))

    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert seen[0][-1] == CLAIM_TTL_SECONDS  # while triggering, the claim is short-lived
    assert set(state.ttls.values()) == {DONE_TTL_SECONDS}  # extended once triggered


@pytest.mark.asyncio
async def test_retried_forced_fire_run_does_not_trigger_again(gfw_integration, state, dataapi, trigger):
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(force_fetch=True))

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(force_fetch=True))

    assert trigger.await_count == 2
    assert result["fire_alerts_actions_already_sent"] == 2
    assert set(state.ttls.values()) == {FORCE_FETCH_TTL_SECONDS}


@pytest.mark.asyncio
async def test_forced_fire_run_is_not_blocked_by_a_scheduled_run(gfw_integration, state, dataapi, trigger):
    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(force_fetch=True))

    assert result["fire_alerts_actions_triggered"] == 2
    assert trigger.await_count == 4


@pytest.mark.asyncio
async def test_fire_claim_left_behind_by_redis_is_short_lived(gfw_integration, state, dataapi, trigger):
    trigger.side_effect = RuntimeError("pubsub down")
    state.delete_state = AsyncMock(side_effect=RedisError("down"))

    with pytest.raises(RuntimeError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert list(state.ttls.values()) == [CLAIM_TTL_SECONDS]


@pytest.mark.asyncio
async def test_new_dataset_update_triggers_fire_chunks_again(gfw_integration, state, dataapi, trigger):
    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())
    newer = _metadata("nasa_viirs_fire_alerts").copy(update={"updated_on": _metadata("x").updated_on.replace(day=4)})
    dataapi.get_dataset_metadata = AsyncMock(return_value=newer)

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert result["fire_alerts_actions_triggered"] == 2


@pytest.mark.asyncio
async def test_redelivered_integrated_fanout_does_not_create_a_second_batch_job(gfw_integration, state, dataapi):
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())
    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 1

    result = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())

    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 1
    assert result["batch_jobs_created"] == 0
    assert result["batch_jobs_already_created"] == 1


@pytest.mark.asyncio
async def test_integrated_job_that_was_never_saved_is_created_again(gfw_integration, state, dataapi):
    # The job was created but saving it failed, so nothing would ever download it.
    state.add_pending_job = AsyncMock(side_effect=[RedisError("down"), None])
    first = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())
    assert first["batch_jobs_created"] == 0
    assert first["batch_jobs_not_created"] == 1
    state.set_state.assert_not_awaited()  # the dataset update stays unprocessed

    second = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())

    assert second["batch_jobs_created"] == 1
    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 2


@pytest.mark.asyncio
async def test_integrated_claim_is_kept_once_the_job_is_saved(gfw_integration, state, dataapi):
    await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())

    assert list(state.ttls.values()) == [DONE_TTL_SECONDS]


@pytest.mark.asyncio
async def test_retried_forced_integrated_run_does_not_create_a_second_job(gfw_integration, state, dataapi):
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(force_fetch=True))

    result = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(force_fetch=True))

    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 1
    assert result["batch_jobs_already_created"] == 1
    assert list(state.ttls.values()) == [FORCE_FETCH_TTL_SECONDS]


@pytest.mark.asyncio
async def test_forced_integrated_run_is_not_blocked_by_a_scheduled_run(gfw_integration, state, dataapi):
    await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())
    await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(force_fetch=True))

    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 2


@pytest.mark.asyncio
async def test_a_fire_chunk_claimed_but_never_triggered_is_triggered_once_the_claim_lapses(
    gfw_integration, state, dataapi, trigger
):
    # Another run claimed every chunk and stopped before triggering them.
    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())
    for key in list(state.values):
        state.values[key] = CLAIM_IN_PROGRESS
    trigger.reset_mock()
    state.set_state.reset_mock()
    state.get_state = AsyncMock(return_value=None)

    held = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert held["fire_alerts_actions_in_progress"] == 2
    assert held["fire_alerts_actions_already_sent"] == 0
    trigger.assert_not_awaited()
    state.set_state.assert_not_awaited()  # the dataset update stays unprocessed
    assert held["quiet_period_minutes"] <= 60

    for key in [k for k in state.values if k[1] == FIRE_FANOUT_MARKERS]:
        await state.delete_state(*key)  # the claims lapse
    retried = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config())

    assert retried["fire_alerts_actions_triggered"] == 2
    state.set_state.assert_awaited()


@pytest.mark.asyncio
async def test_an_integrated_job_another_run_is_creating_holds_the_dataset_back(gfw_integration, state, dataapi):
    await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())
    for key in [k for k in state.values if k[1] == INTEGRATED_FANOUT_MARKERS]:
        state.values[key] = CLAIM_IN_PROGRESS
    state.set_state.reset_mock()

    result = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config())

    assert result["batch_jobs_in_progress"] == 1
    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 1
    state.set_state.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_redelivered_fire_fanout_queries_the_window_it_was_sent_with(gfw_integration, state, dataapi, trigger):
    window_end = datetime(2026, 12, 4, tzinfo=timezone.utc)

    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(window_end=window_end))

    ranges = [call.kwargs["config"].date_range for call in trigger.await_args_list]
    assert ranges[0][1] == window_end
    assert min(lower for lower, _ in ranges) == datetime(2026, 11, 24, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_a_redelivered_integrated_fanout_queries_the_window_it_was_sent_with(gfw_integration, state, dataapi):
    window_end = datetime(2026, 12, 4, tzinfo=timezone.utc)

    await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(window_end=window_end))

    _, end = dataapi.query_batch_gfw_integrated_alerts.await_args.kwargs["date_range"]
    assert end == window_end


def _updated_a_day_later(dataset):
    return _metadata(dataset).copy(update={"updated_on": _metadata(dataset).updated_on.replace(day=4)})


@pytest.mark.asyncio
async def test_a_redelivered_fire_fanout_keeps_its_dataset_version_after_an_update(gfw_integration, state, dataapi, trigger):
    # Run 1 triggers both chunks, then fails saving the dataset status; the dataset updates before PubSub redelivers.
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(run_id="run-1"))
    dataapi.get_dataset_metadata = AsyncMock(side_effect=_updated_a_day_later)

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(run_id="run-1"))

    assert trigger.await_count == 2  # nothing sent again
    assert result["fire_alerts_actions_already_sent"] == 2


@pytest.mark.asyncio
async def test_a_new_run_uses_the_updated_dataset_version(gfw_integration, state, dataapi, trigger):
    await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(run_id="run-1"))
    dataapi.get_dataset_metadata = AsyncMock(side_effect=_updated_a_day_later)

    result = await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(run_id="run-2"))

    assert result["fire_alerts_actions_triggered"] == 2


@pytest.mark.asyncio
async def test_a_redelivered_integrated_fanout_keeps_its_dataset_version_after_an_update(gfw_integration, state, dataapi):
    state.set_state = AsyncMock(side_effect=[RedisError("down"), None])
    with pytest.raises(RedisError):
        await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(run_id="run-1"))
    dataapi.get_dataset_metadata = AsyncMock(side_effect=_updated_a_day_later)

    result = await action_get_gfw_integrated_alerts(integration=gfw_integration, action_config=integrated_config(run_id="run-1"))

    assert dataapi.query_batch_gfw_integrated_alerts.await_count == 1
    assert result["batch_jobs_already_created"] == 1


@pytest.mark.asyncio
async def test_a_fire_fanout_that_cannot_pin_its_dataset_version_triggers_nothing(gfw_integration, state, dataapi, trigger):
    state.set_if_absent = AsyncMock(side_effect=RedisError("down"))

    with pytest.raises(RedisError):
        await action_get_nasa_viirs_fire_alerts(integration=gfw_integration, action_config=fire_config(run_id="run-1"))

    trigger.assert_not_awaited()
