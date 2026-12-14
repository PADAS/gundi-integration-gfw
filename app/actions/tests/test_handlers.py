from datetime import datetime, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest
from gundi_core.schemas.v2 import Integration, LogLevel

from app.actions.configurations import SampleDataConfig
from app.actions.gfwclient import (
    IntegratedAlert,
    IntegratedAlertsConfidenceEnum,
    NasaViirsFireAlert,
    NasaViirsFireAlertConfidenceEnum,
    DatasetResponseItem,
)
from app.actions.handlers import action_sample_data, DATASET_NASA_VIIRS_FIRE_ALERTS, DATASET_GFW_INTEGRATED_ALERTS


INTEGRATION_ID = "779ff3ab-5589-4f4c-9e0a-ae8d6c9edff0"


def make_integrated(confidence):
    return IntegratedAlert.parse_obj({
        "latitude": 1.0, "longitude": 2.0,
        "gfw_integrated_alerts__confidence": confidence,
        "gfw_integrated_alerts__date": "2026-10-01",
    })


def make_fire(cat):
    return NasaViirsFireAlert.parse_obj({
        "latitude": 1.0, "longitude": 2.0,
        "confidence__cat": cat,
        "alert__date": "2026-10-01",
    })


@pytest.fixture
def gfw_integration(integration_v2_as_dict):
    data = dict(integration_v2_as_dict)
    data["configurations"] = [
        {
            "id": "30f8878c-4a98-4c95-88eb-79f73c40fb2f",
            "integration": INTEGRATION_ID,
            "action": {"id": "80448d1c-4696-4b32-a59f-f3494fc949ac", "type": "auth", "name": "Authenticate", "value": "auth"},
            "data": {"email": "ranger@example.com", "password": "secret"},
        },
        {
            "id": "431af42b-c431-40af-8b57-a349253e15df",
            "integration": INTEGRATION_ID,
            "action": {"id": "4b721b37-f4ca-4f20-b07c-2caadb095ecb", "type": "pull", "name": "Pull Events", "value": "pull_events"},
            "data": {
                "gfw_share_link_url": "https://www.globalforestwatch.org/dashboards/aoi/abc123",
                "include_fire_alerts": True,
                "fire_alerts_lowest_confidence": "high",
                "fire_lookback_days": 5,
                "include_integrated_alerts": True,
                "integrated_alerts_lowest_confidence": "highest",
                "integrated_alerts_lookback_days": 15,
            },
        },
    ]
    return Integration.parse_obj(data)


@pytest.fixture
def aoi_data():
    return {
        "type": "area",
        "id": "aoi-1",
        "attributes": {"name": "Test AOI", "geostore": "geo-1",
                       "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
                       "use": {}, "env": "production", "status": "saved", "public": False},
    }


@pytest.fixture
def mock_dataapi(mocker):
    api = MagicMock()
    # Lookback windows are queried in date chunks; return integrated alerts on
    # the first chunk only so counts reflect distinct alerts rather than chunks.
    integrated_chunks = iter([[make_integrated("nominal"), make_integrated("highest")]])

    async def sample_alerts(*, dataset, **kwargs):
        if dataset == DATASET_NASA_VIIRS_FIRE_ALERTS:
            return [make_fire("l"), make_fire("n"), make_fire("h")]
        return next(integrated_chunks, [])

    api.sample_alerts = AsyncMock(side_effect=sample_alerts)
    api.get_a_valid_api_key = AsyncMock()
    api.get_dataset_metadata = AsyncMock(return_value=DatasetResponseItem(
        created_on="2026-01-01T00:00:00Z", updated_on="2026-10-11T00:00:00Z",
        dataset="x", version="v1", is_latest=True, is_mutable=True,
    ))
    mocker.patch("app.actions.handlers.DataAPI", return_value=api)
    return api


@pytest.fixture
def mock_state(mocker, aoi_data):
    state = MagicMock()
    state.get_aoi_data = AsyncMock(return_value=aoi_data)
    state.set_aoi_data = AsyncMock()
    state.get_state = AsyncMock(return_value=None)
    state.is_quiet_period = AsyncMock(return_value=False)
    state.get_pending_jobs = AsyncMock(return_value=[])
    mocker.patch("app.actions.handlers.state_manager", state)
    return state


@pytest.fixture
def mock_activity_log(mocker, mock_publish_event):
    mocker.patch("app.services.activity_logger.publish_event", mock_publish_event)
    return mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())


@pytest.mark.asyncio
async def test_sample_data_reports_available_vs_sent_for_each_feed(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    fire = result["fire_alerts"]
    assert fire["lookback_days"] == 5
    assert fire["available_total"] == 3
    assert fire["sent_total"] == 1
    assert fire["available_by_confidence"] == {"low": 1, "nominal": 1, "high": 1}

    integrated = result["integrated_alerts"]
    assert integrated["lookback_days"] == 15
    assert integrated["available_total"] == 2
    assert integrated["sent_total"] == 1
    assert integrated["sent_by_confidence"] == {"highest": 1}

    assert result["aoi_id"] == "aoi-1"
    assert result["geostore_id"] == "geo-1"


@pytest.mark.asyncio
async def test_sample_data_queries_every_confidence_level_through_the_raising_path(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    calls = mock_dataapi.sample_alerts.call_args_list
    assert all("lowest_confidence" not in c.kwargs for c in calls)
    assert all(c.kwargs["geostore_id"] == "geo-1" for c in calls)
    # 15-day integrated window is queried in 10-day chunks, covering the whole range
    integrated = [c for c in calls if c.kwargs["dataset"] == DATASET_GFW_INTEGRATED_ALERTS]
    assert len(integrated) == 2
    spans = sorted((c.kwargs["date_range"] for c in integrated), key=lambda r: r[0])
    assert (spans[-1][1] - spans[0][0]).days == 15
    # the client is authenticated once, before the feeds fan out
    mock_dataapi.get_a_valid_api_key.assert_awaited_once()


@pytest.mark.asyncio
async def test_sample_data_lookback_override_applies_to_both_feeds(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig(lookback_days=2))

    assert result["fire_alerts"]["lookback_days"] == 2
    assert result["integrated_alerts"]["lookback_days"] == 2
    start, end = mock_dataapi.sample_alerts.call_args.kwargs["date_range"]
    assert (end - start).days == 2


@pytest.mark.asyncio
async def test_sample_data_isolates_a_failing_feed(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    integrated_chunks = iter([[make_integrated("nominal"), make_integrated("highest")]])  # first chunk only

    async def sample_alerts(*, dataset, **kwargs):
        if dataset == DATASET_NASA_VIIRS_FIRE_ALERTS:
            raise RuntimeError("GFW timed out")
        return next(integrated_chunks, [])
    mock_dataapi.sample_alerts = AsyncMock(side_effect=sample_alerts)

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert "GFW timed out" in result["fire_alerts"]["error"]
    assert result["integrated_alerts"]["available_total"] == 2


@pytest.mark.asyncio
async def test_sample_data_skips_disabled_feeds(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    pull_config = next(c for c in gfw_integration.configurations if c.action.value == "pull_events")
    pull_config.data["include_fire_alerts"] = False

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert result["fire_alerts"] == {"enabled": False}
    assert all(c.kwargs["dataset"] != DATASET_NASA_VIIRS_FIRE_ALERTS for c in mock_dataapi.sample_alerts.call_args_list)


@pytest.mark.asyncio
async def test_sample_data_includes_pipeline_state(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    mock_state.is_quiet_period = AsyncMock(side_effect=lambda integration_id, feed: feed == "fire_alerts")
    mock_state.get_pending_jobs = AsyncMock(return_value=[{"job_id": "job-1"}])
    mock_state.get_state = AsyncMock(return_value={
        "dataset": "x", "version": "v1", "latest_updated_on": "2026-10-10T00:00:00+00:00"
    })

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert result["fire_alerts"]["quiet_period_active"] is True
    assert result["integrated_alerts"]["quiet_period_active"] is False
    assert result["integrated_alerts"]["pending_jobs"] == 1
    assert result["fire_alerts"]["dataset_updated_on"] == "2026-10-11T00:00:00+00:00"
    assert result["fire_alerts"]["last_processed_dataset_update"] == "2026-10-10T00:00:00+00:00"


@pytest.mark.asyncio
async def test_sample_data_writes_one_activity_log_summary(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    mock_activity_log.assert_awaited_once()
    kwargs = mock_activity_log.call_args.kwargs
    assert kwargs["action_id"] == "sample_data"
    assert "3 available" in kwargs["title"]
    assert "1 pass 'high'" in kwargs["title"]


@pytest.mark.asyncio
async def test_sample_data_reports_missing_pull_config(integration_v2, mock_dataapi, mock_state, mock_activity_log):
    # integration_v2 has a pull_events config but it is not a GFW one, and no GFW auth.
    result = await action_sample_data(integration=integration_v2, action_config=SampleDataConfig())

    assert "error" in result
    mock_dataapi.sample_alerts.assert_not_called()


@pytest.mark.asyncio
async def test_sample_data_can_run_without_redis_state(gfw_integration, mock_dataapi, mock_state, aoi_data):
    from app.actions.gfwclient import AOIData
    from app.actions.handlers import sample_integration_data

    mock_state.get_aoi_data = AsyncMock(side_effect=RuntimeError("redis down"))
    mock_state.get_state = AsyncMock(side_effect=RuntimeError("redis down"))
    mock_dataapi.aoi_from_url = AsyncMock(return_value="aoi-1")
    mock_dataapi.get_aoi = AsyncMock(return_value=AOIData.parse_obj(aoi_data))
    mock_dataapi.get_a_valid_api_key = AsyncMock()

    result = await sample_integration_data(gfw_integration, SampleDataConfig(), use_state=False)

    mock_state.get_aoi_data.assert_not_called()
    mock_state.get_state.assert_not_called()
    mock_state.is_quiet_period.assert_not_called()
    assert result["fire_alerts"]["available_total"] == 3
    assert result["fire_alerts"]["dataset_updated_on"] == "2026-10-11T00:00:00+00:00"
    assert "quiet_period_active" not in result["fire_alerts"]
    assert "state_errors" not in result["fire_alerts"]


@pytest.mark.asyncio
async def test_sample_data_counts_a_boundary_day_alert_once_across_chunks(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    # Date chunks are inclusive on both ends, so an alert on the shared boundary
    # day comes back from both chunks. It must be counted once.
    async def sample_alerts(*, dataset, **kwargs):
        return [make_integrated("highest")] if dataset == DATASET_GFW_INTEGRATED_ALERTS else []
    mock_dataapi.sample_alerts = AsyncMock(side_effect=sample_alerts)

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert sum(1 for c in mock_dataapi.sample_alerts.call_args_list if c.kwargs["dataset"] == DATASET_GFW_INTEGRATED_ALERTS) == 2
    assert result["integrated_alerts"]["available_total"] == 1
    assert result["integrated_alerts"]["sent_total"] == 1


@pytest.mark.asyncio
async def test_sample_data_names_the_invalid_pull_config_field(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    pull_config = next(c for c in gfw_integration.configurations if c.action.value == "pull_events")
    pull_config.data["fire_lookback_days"] = 99  # le=10

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert "fire_lookback_days" in result["error"]
    mock_dataapi.sample_alerts.assert_not_called()


@pytest.mark.asyncio
async def test_sample_data_reports_missing_dataset_metadata_plainly(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    mock_dataapi.get_dataset_metadata = AsyncMock(return_value=None)  # DataAPI returns None on non-2xx

    result = await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert result["fire_alerts"]["dataset_updated_on"] is None
    assert any("no metadata" in e for e in result["fire_alerts"]["state_errors"])
    assert "NoneType" not in str(result["fire_alerts"]["state_errors"])


@pytest.mark.asyncio
async def test_sample_data_logs_a_feed_failure_as_a_warning(gfw_integration, mock_dataapi, mock_state, mock_activity_log):
    async def sample_alerts(*, dataset, **kwargs):
        if dataset == DATASET_NASA_VIIRS_FIRE_ALERTS:
            raise RuntimeError("GFW timed out")
        return []
    mock_dataapi.sample_alerts = AsyncMock(side_effect=sample_alerts)

    await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert mock_activity_log.call_args.kwargs["level"] == LogLevel.WARNING


@pytest.mark.asyncio
async def test_sample_data_publishes_only_the_start_event_itself(gfw_integration, mock_dataapi, mock_state, mock_activity_log, mock_publish_event):
    # The handler writes its own completion entry via log_action_activity; the
    # decorator's completion event would duplicate the full result payload.
    await action_sample_data(integration=gfw_integration, action_config=SampleDataConfig())

    assert mock_publish_event.await_count == 1
    event = mock_publish_event.call_args.kwargs["event"]
    assert type(event).__name__ == "IntegrationActionStarted"


def test_type_description_defaults_to_the_portal_text():
    from app import settings

    assert settings.INTEGRATION_TYPE_DESCRIPTION == "Near real-time fire and disturbance alerts from satellite imagery."
