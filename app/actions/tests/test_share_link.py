"""The share link check, and what pull_events does when the link changes."""
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from gundi_core.schemas.v2 import Integration, LogLevel

from app.actions.configurations import CheckShareLinkConfig, PullEventsConfig
from app.actions.gfwclient import AOIData, DataAPIAuthException, GFWClientException, ShareLinkNotAnAreaError
from app.actions.handlers import SHARE_LINK_STATE, action_check_share_link, action_pull_events
from app.actions.share_link import check_share_link, describe_link


INTEGRATION_ID = "779ff3ab-5589-4f4c-9e0a-ae8d6c9edff0"
LINK_A = "https://www.globalforestwatch.org/dashboards/aoi/aoi-a"
LINK_B = "https://www.globalforestwatch.org/dashboards/aoi/aoi-b"


def aoi(aoi_id="aoi-a", name="Reserve A", geostore="geo-a"):
    return AOIData.parse_obj({
        "type": "area", "id": aoi_id,
        "attributes": {
            "name": name, "geostore": geostore,
            "createdAt": "2026-01-01T00:00:00Z", "updatedAt": "2026-01-01T00:00:00Z",
            "use": {}, "env": "production", "status": "saved", "public": False,
        },
    })


def dataapi_for(areas: dict):
    """A DataAPI that knows `areas` (link -> AOIData); any other link isn't a saved area."""
    api = MagicMock()
    by_id = {area.id: area for area in areas.values()}

    async def aoi_from_url(url):
        if str(url) in areas:
            return areas[str(url)].id
        raise GFWClientException(f"Unable to parse AOI from URL: '{url}'")

    async def get_aoi(aoi_id):
        if aoi_id in by_id:
            return by_id[aoi_id]
        request = httpx.Request("GET", f"https://api.example/v2/area/{aoi_id}")
        raise httpx.HTTPStatusError("not found", request=request, response=httpx.Response(404, request=request))

    api.aoi_from_url = AsyncMock(side_effect=aoi_from_url)
    api.get_aoi = AsyncMock(side_effect=get_aoi)
    return api


# --- check_share_link -------------------------------------------------------

@pytest.mark.asyncio
async def test_a_saved_area_link_is_valid():
    check = await check_share_link(dataapi_for({LINK_A: aoi()}), LINK_A)

    assert check.valid
    assert check.aoi_id == "aoi-a"
    assert check.geostore_id == "geo-a"
    assert "Reserve A" in check.message


@pytest.mark.parametrize("url, kind", [
    ("https://www.globalforestwatch.org/dashboards/country/TTO/", "a country dashboard"),
    ("https://www.globalforestwatch.org/map/country/BRB/?map=abc", "a country map view"),
    ("https://www.globalforestwatch.org/map/geostore/0123abcd/", "a shape drawn on the map"),
    ("https://www.globalforestwatch.org/map/?map=abc", "a map view"),
    ("https://example.com/my-area", "a page outside Global Nature Watch"),
])
def test_describe_link_names_what_the_link_opens(url, kind):
    assert describe_link(url) == kind


@pytest.mark.asyncio
async def test_a_country_dashboard_link_says_what_to_do():
    check = await check_share_link(dataapi_for({}), "https://www.globalforestwatch.org/dashboards/country/TTO/")

    assert not check.valid
    assert "country dashboard" in check.message
    assert "My Areas" in check.message


@pytest.mark.asyncio
async def test_a_short_link_is_described_by_where_it_leads():
    api = MagicMock()
    api.aoi_from_url = AsyncMock(side_effect=ShareLinkNotAnAreaError(
        "no area", resolved_url="https://www.globalnaturewatch.org/dashboards/country/TTO/",
    ))

    check = await check_share_link(api, "https://gfw.global/abc")

    assert not check.valid
    assert "country dashboard" in check.message


@pytest.mark.asyncio
async def test_a_link_that_cannot_be_opened_is_invalid():
    api = dataapi_for({})
    api.aoi_from_url = AsyncMock(side_effect=httpx.ConnectError("no such host"))

    check = await check_share_link(api, "https://nowhere.example/area")

    assert not check.valid
    assert "couldn't be opened" in check.message


@pytest.mark.asyncio
async def test_an_area_gnw_does_not_return_is_invalid():
    api = dataapi_for({})
    api.aoi_from_url = AsyncMock(return_value="aoi-gone")

    check = await check_share_link(api, LINK_A)

    assert not check.valid
    assert check.aoi_id == "aoi-gone"
    assert "didn't return it" in check.message


@pytest.mark.asyncio
async def test_an_area_without_a_shape_is_invalid():
    check = await check_share_link(dataapi_for({LINK_A: aoi(geostore=None)}), LINK_A)

    assert not check.valid
    assert "no shape" in check.message


@pytest.mark.asyncio
async def test_a_server_error_reading_the_area_is_raised_not_blamed_on_the_link():
    api = dataapi_for({})
    api.aoi_from_url = AsyncMock(return_value="aoi-a")
    request = httpx.Request("GET", "https://api.example/v2/area/aoi-a")
    api.get_aoi = AsyncMock(side_effect=httpx.HTTPStatusError("boom", request=request, response=httpx.Response(503, request=request)))

    with pytest.raises(httpx.HTTPStatusError):
        await check_share_link(api, LINK_A)


def test_a_malformed_address_is_described_not_raised():
    assert describe_link("https://[::1") == "an address that isn't a valid link"


@pytest.mark.asyncio
async def test_a_refused_sign_in_is_raised_not_blamed_on_the_link():
    api = dataapi_for({})
    api.aoi_from_url = AsyncMock(return_value="aoi-a")
    request = httpx.Request("POST", "https://api.example/auth/token")
    error = DataAPIAuthException("sign-in refused")
    error.response = httpx.Response(401, request=request)
    api.get_aoi = AsyncMock(side_effect=error)

    with pytest.raises(DataAPIAuthException):
        await check_share_link(api, LINK_A)


# --- pull_events when the share link changes --------------------------------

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


@pytest.fixture
def state(mocker):
    state = MagicMock()
    state.saved = {}
    state.get_aoi_data = AsyncMock(return_value=None)
    state.set_aoi_data = AsyncMock()

    async def get_state(integration_id, action_id, source_id="no-source"):
        return state.saved.get((action_id, source_id), {})

    async def set_state(integration_id, action_id, value, source_id="no-source"):
        state.saved[(action_id, source_id)] = value

    state.get_state = AsyncMock(side_effect=get_state)
    state.set_state = AsyncMock(side_effect=set_state)
    state.get_reset_generation = AsyncMock(return_value=0)
    state.is_quiet_period = AsyncMock(return_value=True)  # stop after the area is resolved
    state.get_pending_jobs = AsyncMock(return_value=[])
    mocker.patch("app.actions.handlers.state_manager", state)
    return state


@pytest.fixture
def reset(mocker):
    return mocker.patch("app.actions.handlers.reset_saved_area", AsyncMock(return_value={"cleared": True, "pending_jobs_removed": 0}))


@pytest.fixture
def activity_log(mocker):
    mocker.patch("app.services.activity_logger.publish_event", AsyncMock())
    return mocker.patch("app.actions.handlers.log_action_activity", AsyncMock())


def use_dataapi(mocker, api):
    mocker.patch("app.actions.handlers.DataAPI", return_value=api)
    mocker.patch("app.actions.handlers.trigger_action", AsyncMock())


@pytest.mark.asyncio
async def test_same_link_uses_the_cached_area_without_checking(mocker, gfw_integration, state, reset, activity_log):
    api = dataapi_for({LINK_A: aoi()})
    use_dataapi(mocker, api)
    state.get_aoi_data = AsyncMock(return_value=aoi().dict())
    state.saved[("pull_events", SHARE_LINK_STATE)] = {"url": LINK_A}

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=LINK_A))

    api.get_aoi.assert_not_called()
    reset.assert_not_called()


@pytest.mark.asyncio
async def test_a_link_to_another_area_replaces_the_saved_area(mocker, gfw_integration, state, reset, activity_log):
    use_dataapi(mocker, dataapi_for({LINK_B: aoi("aoi-b", "Reserve B", "geo-b")}))
    state.get_aoi_data = AsyncMock(return_value=aoi().dict())
    state.saved[("pull_events", SHARE_LINK_STATE)] = {"url": LINK_A}

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=LINK_B))

    reset.assert_awaited_once_with(INTEGRATION_ID)
    assert state.set_aoi_data.await_args.args[1]["id"] == "aoi-b"
    assert state.saved[("pull_events", SHARE_LINK_STATE)] == {"url": LINK_B, "aoi_id": "aoi-b"}
    titles = [c.kwargs["title"] for c in activity_log.await_args_list]
    assert any("Reserve B" in t for t in titles)


@pytest.mark.asyncio
async def test_a_new_link_to_the_same_area_keeps_its_progress(mocker, gfw_integration, state, reset, activity_log):
    same_area_link = LINK_A + "?lang=en"
    use_dataapi(mocker, dataapi_for({same_area_link: aoi()}))
    state.get_aoi_data = AsyncMock(return_value=aoi().dict())
    state.saved[("pull_events", SHARE_LINK_STATE)] = {"url": LINK_A}

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=same_area_link))

    reset.assert_not_called()
    assert state.saved[("pull_events", SHARE_LINK_STATE)] == {"url": same_area_link, "aoi_id": "aoi-a"}


@pytest.mark.asyncio
async def test_a_link_to_another_area_after_the_cache_expired_still_replaces_the_saved_area(
    mocker, gfw_integration, state, reset, activity_log,
):
    use_dataapi(mocker, dataapi_for({LINK_B: aoi("aoi-b", "Reserve B", "geo-b")}))
    state.saved[("pull_events", SHARE_LINK_STATE)] = {"url": LINK_A, "aoi_id": "aoi-a"}

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=LINK_B))

    reset.assert_awaited_once_with(INTEGRATION_ID)


@pytest.mark.asyncio
async def test_a_cached_area_without_a_recorded_link_is_checked_once(mocker, gfw_integration, state, reset, activity_log):
    # Areas cached before links were recorded: the link may have changed since.
    use_dataapi(mocker, dataapi_for({LINK_B: aoi("aoi-b", "Reserve B", "geo-b")}))
    state.get_aoi_data = AsyncMock(return_value=aoi().dict())

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=LINK_B))

    reset.assert_awaited_once()
    assert state.saved[("pull_events", SHARE_LINK_STATE)] == {"url": LINK_B, "aoi_id": "aoi-b"}


@pytest.mark.asyncio
async def test_a_link_that_is_not_a_saved_area_stops_the_run_with_a_clear_error(mocker, gfw_integration, state, reset, activity_log):
    country_link = "https://www.globalforestwatch.org/dashboards/country/TTO/"
    use_dataapi(mocker, dataapi_for({}))

    result = await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=country_link))

    assert "country dashboard" in result["message"]
    error = next(c.kwargs for c in activity_log.await_args_list if c.kwargs["level"] == LogLevel.ERROR)
    assert error["title"].startswith("Alerts weren't fetched because of the share link.")
    assert "My Areas" in error["title"]
    reset.assert_not_called()
    state.set_aoi_data.assert_not_called()
    assert ("pull_events", SHARE_LINK_STATE) not in state.saved


# --- the Check Share Link reference action ----------------------------------

@pytest.mark.asyncio
async def test_check_action_checks_the_given_link(mocker, gfw_integration):
    mocker.patch("app.actions.handlers.DataAPI", return_value=dataapi_for({LINK_A: aoi()}))

    result = await action_check_share_link(gfw_integration, CheckShareLinkConfig(gfw_share_link_url=LINK_A))

    assert result["valid"] is True
    assert result["aoi_name"] == "Reserve A"
    assert "aoi_data" not in result


@pytest.mark.asyncio
async def test_check_action_falls_back_to_the_routes_saved_link(mocker, gfw_integration):
    gfw_integration.configurations.append(gfw_integration.configurations[0].copy(update={
        "action": gfw_integration.configurations[0].action.copy(update={"value": "pull_events", "type": "pull"}),
        "data": {"gfw_share_link_url": LINK_A},
    }))
    mocker.patch("app.actions.handlers.DataAPI", return_value=dataapi_for({LINK_A: aoi()}))

    result = await action_check_share_link(gfw_integration, CheckShareLinkConfig())

    assert result["valid"] is True


@pytest.mark.asyncio
async def test_check_action_without_a_link_says_so(mocker, gfw_integration):
    result = await action_check_share_link(gfw_integration, CheckShareLinkConfig())

    assert result["valid"] is False
    assert "no share link" in result["message"]


@pytest.mark.asyncio
async def test_check_action_uses_the_shared_account_when_no_sign_in_is_set_up(mocker, gfw_integration):
    gfw_integration.configurations = []
    mocker.patch("app.actions.configurations.settings.GNW_DEFAULT_EMAIL", "shared@example.com", create=True)
    mocker.patch("app.actions.configurations.settings.GNW_DEFAULT_PASSWORD", "x", create=True)
    data_api = mocker.patch("app.actions.handlers.DataAPI", return_value=dataapi_for({LINK_A: aoi()}))

    result = await action_check_share_link(gfw_integration, CheckShareLinkConfig(gfw_share_link_url=LINK_A))

    assert result["valid"] is True
    assert data_api.call_args.kwargs["account_label"] == "gundi-default-account"


@pytest.mark.asyncio
async def test_pull_events_gives_both_fan_outs_the_same_query_window(mocker, gfw_integration, state, reset, activity_log):
    api = dataapi_for({LINK_A: aoi()})
    mocker.patch("app.actions.handlers.DataAPI", return_value=api)
    trigger = mocker.patch("app.actions.handlers.trigger_action", AsyncMock())
    state.is_quiet_period = AsyncMock(return_value=False)

    await action_pull_events(integration=gfw_integration, action_config=PullEventsConfig(gfw_share_link_url=LINK_A))

    configs = [call.kwargs["config"] for call in trigger.await_args_list]
    assert len(configs) == 2
    assert configs[0].window_end is not None
    assert configs[0].window_end == configs[1].window_end
    assert configs[0].run_id and configs[0].run_id == configs[1].run_id
