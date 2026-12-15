from datetime import datetime, timedelta, timezone
import asyncio

import pytest
import httpx
import respx
from unittest.mock import AsyncMock, patch

from app.actions.gfwclient import DataAPI, DataAPIKeysResponse, GFWClientException, ShareLinkNotAnAreaError

@pytest.fixture
def fast_backoff():
    """Fixture to speed up backoff delays during testing."""
    # Mock asyncio.sleep to return immediately
    async def mock_sleep(delay):
        # Return immediately without delay
        return
    
    with patch('asyncio.sleep', side_effect=mock_sleep):
        yield

@pytest.fixture
def f_api_keys_response():
    return {
        "data": [
            {
                "created_on": "2025-09-05T23:15:00.000Z",  # After magic_value_ignore_apikeys_before
                "updated_on": "2025-09-05T23:15:00.000Z",
                "user_id": "er_user",
                "expires_on": (datetime.now(tz=timezone.utc) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "api_key": "1234567890",
                "alias": "test_key",
                "email": "test@example.com",
                "organization": "EarthRanger",
                "domains": []
            }
        ]
    }

@pytest.fixture
def f_auth_token_response():
    return {
        "data": 
            {
                "access_token": "a fancy access token",
                "token_type": "bearer",
                "expires_in": 3600
            }
    }

@pytest.fixture
def f_create_api_key_response():
    return {
        "data": {
            "created_on": "2025-09-05T23:15:00.000Z",  # After magic_value_ignore_apikeys_before
            "updated_on": "2025-09-05T23:15:00.000Z",
            "user_id": "er_user",
            "expires_on": (datetime.now(tz=timezone.utc) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
            "api_key": "1234567890",
            "alias": "test_key",
            "email": "test@example.com",
            "organization": "EarthRanger",
            "domains": []
        }
    }

@pytest.fixture
def f_api_keys_with_one_expired_response():
    return {
        "data": [
            {
                "created_on": "2025-09-05T23:02:00.000Z",
                "updated_on": "2025-09-05T23:01:00.000Z",
                "user_id": "er_user",
                "expires_on": (datetime.now(tz=timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S.%fZ"),
                "api_key": "1234567890",
                "alias": "test_key",
                "email": "test@example.com",
                "organization": "EarthRanger",
                "domains": []
            }
        ]
    }


@pytest.mark.asyncio
@respx.mock
async def test_get_api_keys(f_api_keys_response, f_auth_token_response):
    '''
    Test the code to authenticate and fetch API Keys.
    '''
    access_token_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock successful lookup for apikeys
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(
        status_code=200, json=f_api_keys_response
    )

    client = DataAPI(username="test@example.com", password="test_password")
    api_keys = await client.get_api_keys()
    assert api_keys == DataAPIKeysResponse.parse_obj(f_api_keys_response).data
    assert access_token_route.called


@pytest.mark.asyncio
@respx.mock
async def test_get_a_valid_api_key_creates_new_when_none_exist(f_auth_token_response, f_create_api_key_response):
    '''
    Test that get_a_valid_api_key creates a new API key when none exist.
    '''
    access_token_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock 404 response for apikeys (no keys exist)
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(status_code=404)
    
    # Mock successful API key creation
    create_api_key_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/apikey").respond(
        status_code=201, json=f_create_api_key_response
    )

    client = DataAPI(username="test@example.com", password="test_password")
    api_key = await client.get_a_valid_api_key()
    
    assert api_key.api_key == f_create_api_key_response["data"]["api_key"]
    assert create_api_key_route.called
    assert access_token_route.called


@pytest.mark.asyncio
@respx.mock
async def test_get_a_valid_api_key_creates_new_when_all_expired(f_api_keys_with_one_expired_response, f_auth_token_response, f_create_api_key_response):
    '''
    Test that get_a_valid_api_key creates a new API key when all existing keys are expired.
    '''
    access_token_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock response with expired API keys
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(
        status_code=200, json=f_api_keys_with_one_expired_response
    )
    
    # Mock successful API key creation
    create_api_key_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/apikey").respond(
        status_code=201, json=f_create_api_key_response
    )

    client = DataAPI(username="test@example.com", password="test_password")
    api_key = await client.get_a_valid_api_key()
    
    assert api_key.api_key == f_create_api_key_response["data"]["api_key"]
    assert create_api_key_route.called
    assert access_token_route.called


@pytest.mark.asyncio
@respx.mock
async def test_get_a_valid_api_key_uses_existing_valid_key(f_api_keys_response, f_auth_token_response):
    '''
    Test that get_a_valid_api_key returns existing valid API key when available.
    '''
    access_token_route = respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock successful lookup for apikeys with valid keys
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(
        status_code=200, json=f_api_keys_response
    )

    client = DataAPI(username="test@example.com", password="test_password")
    api_key = await client.get_a_valid_api_key()
    
    assert api_key.api_key == f_api_keys_response["data"][0]["api_key"]
    assert access_token_route.called


@pytest.mark.asyncio
@respx.mock
async def test_fetch_integrated_alerts(f_api_keys_response, f_auth_token_response, f_create_api_key_response, f_get_alerts_response):

    respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock lookup for apikeys, before and after creation.
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").mock(
        side_effect=[httpx.Response(status_code=404), httpx.Response(status_code=200, json=f_api_keys_response)]
    )
    
    respx.post(f"{DataAPI.DATA_API_URL}/auth/apikey").mock(
        side_effect=[httpx.Response(status_code=201, json=f_create_api_key_response),]
    )
    '''
    Test the code to fetch integrated alerts.
    '''
    dataset = 'gfw_integrated_alerts'
    respx.get(f"{DataAPI.DATA_API_URL}/dataset/{dataset}/latest/query/json").mock(
        side_effect=[httpx.Response(status_code=200, json=f_get_alerts_response)]
    )

    client = DataAPI(username="test@example.com", password="test_password")
    end_date = datetime(2024,7,30, tzinfo=timezone.utc)
    start_date = end_date - timedelta(days=7)
    sema = asyncio.Semaphore(5)
    alerts = await client.get_gfw_integrated_alerts(geostore_id="668c84df810f3b001fe61acf", date_range=(start_date, end_date), semaphore=sema)

    assert len(alerts) == len(f_get_alerts_response['data'])


@pytest.mark.asyncio
@respx.mock
async def test_fetch_integrated_alerts_backs_off_3_times_then_gives_up(
        caplog,
        f_api_keys_response,
        f_auth_token_response,
        f_create_api_key_response,
        fast_backoff
):
    respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock lookup for apikeys, before and after creation.
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").mock(
        side_effect=[httpx.Response(status_code=404), httpx.Response(status_code=200, json=f_api_keys_response)]
    )

    respx.post(f"{DataAPI.DATA_API_URL}/auth/apikey").mock(
        side_effect=[httpx.Response(status_code=201, json=f_create_api_key_response), ]
    )
    '''
    Test the code to fetch integrated alerts.
    '''
    dataset = 'gfw_integrated_alerts'
    # Calling GFW DataApi 3 times with 504 response
    respx.get(f"{DataAPI.DATA_API_URL}/dataset/{dataset}/latest/query/json").mock(
        side_effect=[httpx.Response(504), httpx.Response(504), httpx.Response(504)]
    )

    client = DataAPI(username="test@example.com", password="test_password")
    end_date = datetime(2024, 7, 30, tzinfo=timezone.utc)
    start_date = end_date - timedelta(days=7)
    sema = asyncio.Semaphore(5)

    alerts = await client.get_gfw_integrated_alerts(
        geostore_id="668c84df810f3b001fe61acf",
        date_range=(start_date, end_date), semaphore=sema
    )

    assert len([i.response.status_code for i in respx.calls if i.response.status_code == 504]) == 3
    assert len([log for log in caplog.messages if "Backing off" in log]) == 5  # 1 from get_api_keys + 4 from get_alerts
    assert len([log for log in caplog.messages if "Giving up" in log]) == 1
    assert alerts == []


@pytest.mark.asyncio
@respx.mock
async def test_fetch_integrated_alerts_backs_off_2_times_then_succeed(
        caplog,
        f_api_keys_response,
        f_auth_token_response,
        f_create_api_key_response,
        f_get_alerts_response,
        fast_backoff
):
    respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)

    # Mock lookup for apikeys, before and after creation.
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").mock(
        side_effect=[httpx.Response(status_code=404), httpx.Response(status_code=200, json=f_api_keys_response)]
    )

    respx.post(f"{DataAPI.DATA_API_URL}/auth/apikey").mock(
        side_effect=[httpx.Response(status_code=201, json=f_create_api_key_response), ]
    )
    '''
    Test the code to fetch integrated alerts.
    '''
    dataset = 'gfw_integrated_alerts'
    # Calling GFW DataApi 2 times with 504 response, then 200
    respx.get(f"{DataAPI.DATA_API_URL}/dataset/{dataset}/latest/query/json").mock(
        side_effect=[
            httpx.Response(504),
            httpx.Response(504),
            httpx.Response(status_code=200, json=f_get_alerts_response)
        ]
    )

    client = DataAPI(username="test@example.com", password="test_password")
    end_date = datetime(2024, 7, 30, tzinfo=timezone.utc)
    start_date = end_date - timedelta(days=7)
    sema = asyncio.Semaphore(5)
    alerts = await client.get_gfw_integrated_alerts(
        geostore_id="668c84df810f3b001fe61acf",
        date_range=(start_date, end_date), semaphore=sema
    )
    assert len([i.response.status_code for i in respx.calls if i.response.status_code == 504]) == 2
    assert len([log for log in caplog.messages if "Backing off" in log]) == 5  # 1 from get_api_keys + 4 from get_alerts
    assert len(alerts) == len(f_get_alerts_response['data'])


@pytest.fixture
def f_dataset_metadata_response():
    return {
        "data": {
            "created_on": "2024-01-01T00:00:00",
            "updated_on": "2026-10-16T12:00:00",
            "dataset": "gfw_integrated_alerts",
            "version": "v20261016",
            "is_latest": True,
            "is_mutable": False,
        }
    }


@pytest.mark.asyncio
@respx.mock
async def test_get_dataset_metadata_raises_after_retrying_non_2xx(
        f_api_keys_response, f_auth_token_response, fast_backoff
):
    respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(status_code=200, json=f_api_keys_response)
    metadata_route = respx.get(f"{DataAPI.DATA_API_URL}/dataset/gfw_integrated_alerts/latest").respond(status_code=503)

    client = DataAPI(username="test@example.com", password="test_password")
    with pytest.raises(httpx.HTTPStatusError) as excinfo:
        await client.get_dataset_metadata("gfw_integrated_alerts")

    assert metadata_route.call_count == 3
    assert excinfo.value.response.status_code == 503


@pytest.mark.asyncio
@respx.mock
async def test_get_dataset_metadata_retries_non_2xx_then_succeeds(
        f_api_keys_response, f_auth_token_response, f_dataset_metadata_response, fast_backoff
):
    respx.post(f"{DataAPI.DATA_API_URL}/auth/token").respond(status_code=200, json=f_auth_token_response)
    respx.get(f"{DataAPI.DATA_API_URL}/auth/apikeys").respond(status_code=200, json=f_api_keys_response)
    respx.get(f"{DataAPI.DATA_API_URL}/dataset/gfw_integrated_alerts/latest").mock(
        side_effect=[httpx.Response(429), httpx.Response(200, json=f_dataset_metadata_response)]
    )

    client = DataAPI(username="test@example.com", password="test_password")
    metadata = await client.get_dataset_metadata("gfw_integrated_alerts")

    assert metadata.version == "v20261016"
    assert metadata.updated_on == datetime(2026, 10, 16, 12, 0, tzinfo=timezone.utc)


@pytest.mark.asyncio
async def test_aoi_from_url_parses_globalforestwatch_url_directly():
    client = DataAPI(username="test@example.com", password="test_password")
    aoi_id = await client.aoi_from_url(
        "https://www.globalforestwatch.org/map/aoi/64020c320ec654001bada78e/?mainMap=eyJzaG93QW5hbHlzaXMiOnRydWV9"
    )
    assert aoi_id == "64020c320ec654001bada78e"


@pytest.fixture
def public_dns(mocker):
    """Share link hosts resolve to a public address (no real DNS in tests)."""
    return mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(return_value=["93.184.216.34"]))


@pytest.mark.asyncio
@respx.mock
async def test_aoi_from_url_follows_redirect_to_globalnaturewatch(public_dns):
    short_url = "https://gfw.global/3Jhekkw"
    final_url = "https://globalnaturewatch.org/map/aoi/64020c320ec654001bada78e/?mainMap=eyJzaG93QW5hbHlzaXMiOnRydWV9"
    respx.head(short_url).respond(status_code=302, headers={"Location": final_url})
    respx.head(final_url).respond(status_code=200)

    client = DataAPI(username="test@example.com", password="test_password")
    aoi_id = await client.aoi_from_url(short_url)
    assert aoi_id == "64020c320ec654001bada78e"


@pytest.mark.asyncio
@respx.mock
async def test_aoi_from_url_raises_on_unparseable_url(public_dns):
    short_url = "https://gfw.global/3Jhekkw"
    final_url = "https://globalnaturewatch.org/some/other/page"
    respx.head(short_url).respond(status_code=302, headers={"Location": final_url})
    respx.head(final_url).respond(status_code=200)

    client = DataAPI(username="test@example.com", password="test_password")
    with pytest.raises(GFWClientException) as excinfo:
        await client.aoi_from_url(short_url)
    assert short_url in str(excinfo.value)
    assert final_url in str(excinfo.value)


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [
    "http://169.254.169.254/latest/meta-data/",
    "https://internal.example.com/aoi/abc",
    "https://evil.example.com/?next=globalforestwatch.org/aoi/abc",
    "https://globalforestwatch.org.evil.example.com/dashboards/aoi/abc",
    "file:///etc/passwd",
])
async def test_aoi_from_url_refuses_links_outside_global_nature_watch_without_a_request(url):
    with respx.mock(assert_all_called=False) as router:
        client = DataAPI(username="test@example.com", password="test_password")
        with pytest.raises(ShareLinkNotAnAreaError):
            await client.aoi_from_url(url)
        assert not router.calls


@pytest.mark.asyncio
async def test_aoi_from_url_does_not_follow_a_redirect_outside_global_nature_watch(public_dns):
    short_url = "https://gfw.global/abc"
    with respx.mock(assert_all_called=False) as router:
        router.head(short_url).respond(status_code=302, headers={"Location": "http://169.254.169.254/latest/"})
        metadata = router.head("http://169.254.169.254/latest/").respond(status_code=200)

        client = DataAPI(username="test@example.com", password="test_password")
        with pytest.raises(ShareLinkNotAnAreaError) as excinfo:
            await client.aoi_from_url(short_url)

    assert not metadata.called
    assert excinfo.value.resolved_url == "http://169.254.169.254/latest/"


@pytest.mark.asyncio
async def test_aoi_from_url_refuses_a_gnw_name_that_resolves_to_a_private_address(mocker):
    mocker.patch("app.services.url_policy._resolve_addresses", AsyncMock(return_value=["10.0.0.5"]))
    with respx.mock(assert_all_called=False) as router:
        client = DataAPI(username="test@example.com", password="test_password")
        with pytest.raises(ShareLinkNotAnAreaError):
            await client.aoi_from_url("https://gfw.global/abc")
        assert not router.calls


@pytest.mark.asyncio
async def test_aoi_from_url_follows_relative_redirects_within_gnw(public_dns):
    with respx.mock() as router:
        router.head("https://gfw.global/abc").respond(status_code=301, headers={"Location": "/xyz"})
        router.head("https://gfw.global/xyz").respond(
            status_code=302, headers={"Location": "https://www.globalforestwatch.org/dashboards/aoi/aoi-9"},
        )
        client = DataAPI(username="test@example.com", password="test_password")
        assert await client.aoi_from_url("https://gfw.global/abc") == "aoi-9"


@pytest.mark.asyncio
async def test_aoi_from_url_stops_after_too_many_redirects(public_dns):
    with respx.mock(assert_all_called=False) as router:
        router.head("https://gfw.global/loop").respond(status_code=302, headers={"Location": "/loop"})
        client = DataAPI(username="test@example.com", password="test_password")
        with pytest.raises(ShareLinkNotAnAreaError):
            await client.aoi_from_url("https://gfw.global/loop")


@pytest.mark.parametrize("label,expected", [
    ("nominal", 0.0),
    ("high", 0.5),
    ("highest", 1.0),
])
def test_integrated_alert_confidence_mapping(label, expected):
    from app.actions.gfwclient import IntegratedAlert
    alert = IntegratedAlert(**{
        "latitude": 0.0,
        "longitude": 0.0,
        "gfw_integrated_alerts__confidence": label,
        "gfw_integrated_alerts__date": "2024-01-01",
    })
    assert alert.confidence == expected
