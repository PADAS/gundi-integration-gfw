import httpx
import json
import logging
import asyncio
import pydantic
import random
import re
import backoff
from enum import Enum
from types import SimpleNamespace
from urllib.parse import urljoin, urlparse, parse_qs

import httpx
from pydantic import HttpUrl
from datetime import datetime, timedelta, timezone
from typing import ClassVar, Optional, List, Set, Tuple, Dict, Any


logger = logging.getLogger(__name__)

DATASET_GFW_INTEGRATED_ALERTS = "gfw_integrated_alerts"
DATASET_NASA_VIIRS_FIRE_ALERTS = "nasa_viirs_fire_alerts"

def random_string(n=4):
    return "".join(random.sample([chr(x) for x in range(97, 97 + 26)], n))


class DatasetStatus(pydantic.BaseModel):
    latest_updated_on: datetime = pydantic.Field(
        default_factory=lambda: datetime(1970, 1, 1, tzinfo=timezone.utc)
    )
    version: Optional[str] = ""
    dataset: Optional[str] = ""

    class Config:
        json_encoders = {datetime: lambda val: val.isoformat()}


class DataAPIToken(pydantic.BaseModel):
    access_token: str
    token_type: str

    # In case GFW's Oauth2 token does not provide expiration, we assume it's good for a day
    expires_in: int = 86400
    expires_at: datetime = None

    @pydantic.root_validator
    def calculator(cls, values):
        expires_at = values.get("expires_at")
        if not expires_at:
            values["expires_at"] = datetime.now(tz=timezone.utc) + timedelta(
                seconds=values["expires_in"]
            )
        return values


class DatasetResponseItem(pydantic.BaseModel):
    created_on: datetime
    updated_on: datetime
    dataset: str
    version: str
    is_latest: bool
    is_mutable: bool

    @pydantic.validator("created_on", "updated_on")
    def clean_timestamp(val):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)


class DataAPIKey(pydantic.BaseModel):
    created_on: datetime
    updated_on: datetime
    alias: str
    user_id: str
    api_key: str
    organization: str
    email: str
    domains: List[str]
    expires_on: datetime

    @pydantic.validator("created_on", "updated_on", "expires_on")
    def sanitize_datetimes(val):
        if not val.tzinfo:
            return val.replace(tzinfo=timezone.utc)
        return val


class DataAPIKeyResponse(pydantic.BaseModel):
    data: DataAPIKey


class DataAPIKeysResponse(pydantic.BaseModel):
    data: List[DataAPIKey]


class DataAPIAuthException(Exception):
    """
    Global Nature Watch answered a sign-in or API-key request with an error.
    Carries the status (so 429/5xx are still retried) but never the failed
    request, whose body holds the login.
    """
    def __init__(self, message: str, status_code: Optional[int] = None):
        super().__init__(message)
        self.response = SimpleNamespace(status_code=status_code) if status_code is not None else None


class DataAPIConnectionError(ConnectionError):
    """
    A sign-in or API-key request didn't reach Global Nature Watch (timeout,
    connection error). A ConnectionError, so it is retried like one, without
    the failed request attached.
    """


def _login_failure(e: httpx.HTTPError, attempt: str, account_label: str) -> Exception:
    """A copy of `e` that names the account by its label and leaves the request behind."""
    if isinstance(e, httpx.HTTPStatusError):
        return DataAPIAuthException(
            f"Global Nature Watch rejected the request to {attempt} for {account_label} "
            f"(HTTP {e.response.status_code}).",
            status_code=e.response.status_code,
        )
    return DataAPIConnectionError(
        f"Couldn't reach Global Nature Watch to {attempt} for {account_label} ({type(e).__name__})."
    )


class DataAPIQueryException(Exception):
    pass

class GFWClientException(Exception):
    pass


class ShareLinkNotAnAreaError(GFWClientException):
    """A share link that doesn't lead to a saved area. `resolved_url` is the
    last address followed, so a message can say what the link opens."""

    def __init__(self, message: str, resolved_url: Optional[str] = None):
        super().__init__(message)
        self.resolved_url = resolved_url


# Hosts a share link may point to or redirect through. Anything else is refused
# before a request is made, so a link can't make the runner call other hosts.
SHARE_LINK_HOSTS = ("globalforestwatch.org", "globalnaturewatch.org", "gfw.global")
SHARE_LINK_MAX_REDIRECTS = 5
_AOI_PATH = re.compile(r"/aoi/([^/?#]+)")


def is_share_link_host(url: str) -> bool:
    try:
        parsed = urlparse(str(url))
        host = (parsed.hostname or "").rstrip(".").lower()
    except ValueError:
        return False
    if parsed.scheme not in ("http", "https"):
        return False
    return any(host == name or host.endswith("." + name) for name in SHARE_LINK_HOSTS)


def _aoi_id_in(url: str) -> Optional[str]:
    if not is_share_link_host(url):
        return None
    match = _AOI_PATH.search(urlparse(str(url)).path)
    return match[1] if match else None


class DownloadLinkExpiredException(Exception):
    """Raised when a batch job's download link has expired."""
    pass


def is_download_link_expired(download_link: str) -> bool:
    """
    Check if a download link has expired by parsing its Expires parameter.
    
    The download_link contains an 'Expires' query parameter with a Unix timestamp.
    Returns True if the link has expired, False otherwise.
    """
    try:
        parsed = urlparse(download_link)
        params = parse_qs(parsed.query)
        
        if 'Expires' in params:
            expires_timestamp = int(params['Expires'][0])
            expires_at = datetime.fromtimestamp(expires_timestamp, tz=timezone.utc)
            return datetime.now(tz=timezone.utc) >= expires_at
        
        # If no Expires param, assume it's valid
        return False
    except (ValueError, KeyError, IndexError):
        # If we can't parse, assume it's valid and let the request fail naturally
        return False


def get_download_link_expiry(download_link: str) -> Optional[datetime]:
    """
    Get the expiry datetime of a download link.
    
    Returns the expiry datetime or None if it can't be parsed.
    """
    try:
        parsed = urlparse(download_link)
        params = parse_qs(parsed.query)
        
        if 'Expires' in params:
            expires_timestamp = int(params['Expires'][0])
            return datetime.fromtimestamp(expires_timestamp, tz=timezone.utc)
        
        return None
    except (ValueError, KeyError, IndexError):
        return None


class AOIAttributes(pydantic.BaseModel):
    name: Optional[str]
    application: Optional[str]
    geostore: Optional[str] = None
    createdAt: datetime
    updatedAt: datetime
    datasets: Optional[List[str]] = []
    use: dict
    env: str
    tags: Optional[List[str]]
    status: str
    public: bool
    fireAlerts: Optional[bool] = True
    deforestationAlerts: Optional[bool] = True
    webhookUrl: Optional[str]
    monthlySummary: Optional[bool] = False
    subscriptionId: Optional[str]
    email: Optional[str]
    language: Optional[str]
    confirmed: Optional[bool] = True


class AOIData(pydantic.BaseModel):
    type: str
    id: str
    attributes: AOIAttributes


class JobResponse(pydantic.BaseModel):
    class Data(pydantic.BaseModel):
        job_id: str
        job_link: Optional[HttpUrl] = None  # May be null when polling job status
        status: str
        message: Optional[str] = None
        download_link: Optional[HttpUrl] = None
        failed_geometries_link: Optional[HttpUrl] = None
        progress: Optional[str] = None  # May not be present in all responses

    data: Data
    status: str # "success" or ?

class GeostoreAttributes(pydantic.BaseModel):
    geojson: dict
    hash: str
    provider: dict
    areaHa: float
    bbox: List[float]
    lock: bool
    info: dict


class Geostore(pydantic.BaseModel):
    type: str = pydantic.Field("geoStore", const=True)
    id: str
    attributes: GeostoreAttributes
    area: float = 0

class GeostoreView(pydantic.BaseModel):
    view_link: str

class IntegratedAlert(pydantic.BaseModel):
    latitude: float
    longitude: float
    confidence_label: str = pydantic.Field(
        ..., alias="gfw_integrated_alerts__confidence"
    )
    confidence: float = 0.0
    recorded_at: datetime = pydantic.Field(..., alias="gfw_integrated_alerts__date")
    intensity: float = pydantic.Field(0.0, alias="gfw_integrated_alerts__intensity")

    CONFIDENCE_MAP: ClassVar[dict] = {
        "nominal": 0.0,
        "high": 0.5,
        "highest": 1.0,
    }

    @pydantic.validator(
        "recorded_at",
        pre=True,
    )
    def sanitized_date(cls, val) -> datetime:
        return datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=timezone.utc)

    @pydantic.root_validator
    def compute_confidence(cls, values):
        values["confidence"] = cls.CONFIDENCE_MAP.get(values.get("confidence_label", ""), 0.0)
        return values

class NasaViirsFireAlert(pydantic.BaseModel):
    latitude: float
    longitude: float
    confidence: str = pydantic.Field(..., alias="confidence__cat")

    alert_date: datetime = pydantic.Field(..., alias="alert__date")
    frp: float = pydantic.Field(0.0, alias="frp__MW")
    bright_ti4: float = pydantic.Field(0.0, alias="bright_ti4__K")
    bright_ti5: float = pydantic.Field(0.0, alias="bright_ti5__K")

    @pydantic.validator("alert_date", pre=True)
    def sanitized_date(cls, val) -> datetime:
        return datetime.strptime(val, "%Y-%m-%d").replace(tzinfo=timezone.utc)


class Geometry(pydantic.BaseModel):
    type: str
    coordinates: List[List[List[float]]]


class CreatedGeostore(pydantic.BaseModel):
    created_on: datetime
    updated_on: datetime
    gfw_geostore_id: str
    gfw_geojson: Geometry
    gfw_area__ha: float
    gfw_bbox: List[float]

    @pydantic.validator("created_on", "updated_on")
    def clean_timestamp(val):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)

    @pydantic.validator("gfw_geostore_id")
    def simply_geostore_id(val):
        # when we get a Geostore ID back, it's in standard form, but 
        # when using it as a query parameter, it needs to in compact form.
        return val.replace('-', '').lower() if val else val


class GeoStoreResponse(pydantic.BaseModel):
    data: CreatedGeostore
    status: str

class DatasetMetadata(pydantic.BaseModel):
    created_on: Optional[datetime] = None
    updated_on: Optional[datetime] = None
    resolution: Optional[int] = None
    geographic_coverage: Optional[str] = None
    update_frequency: Optional[str] = None
    scale: Optional[str] = None
    citation: Optional[str] = None
    title: Optional[str] = None
    source: Optional[str] = None
    license: Optional[str] = None
    data_language: Optional[str] = None
    overview: Optional[str] = None
    function: Optional[str] = None
    cautions: Optional[str] = None
    key_restrictions: Optional[str] = None
    tags: Optional[List[str]] = pydantic.Field(default_factory=list)
    why_added: Optional[Any] = None
    learn_more: Optional[Any] = None
    id: Optional[str] = None

    @pydantic.validator("created_on", "updated_on")
    def clean_timestamp(val):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)


class Dataset(pydantic.BaseModel):
    created_on: datetime
    updated_on: datetime
    dataset: str
    is_downloadable: bool
    metadata: DatasetMetadata
    versions: Optional[List[str]] = pydantic.Field(default_factory=list)

    @pydantic.validator("created_on", "updated_on")
    def clean_timestamp(val):
        return val if val.tzinfo else val.replace(tzinfo=timezone.utc)


class DatasetsResponse(pydantic.BaseModel):
    data: List[Dataset] = []
    status: Optional[str] = None

class DatasetResponse(pydantic.BaseModel):
    data: Optional[Dataset] = None
    status: Optional[str] = None

class DatasetField(pydantic.BaseModel):
    name: str
    alias: str
    description: Any
    data_type: str
    unit: Any
    is_feature_info: bool
    is_filter: bool


class DatasetFields(pydantic.BaseModel):
    data: Optional[List[DatasetField]] = None
    status: Optional[str] = None

class IntegratedAlertsConfidenceEnum(str, Enum):
    high = 'high'
    highest = 'highest'
    nominal = 'nominal'

IntegratedAlertsConfidenceEnumOrder = [IntegratedAlertsConfidenceEnum.nominal, IntegratedAlertsConfidenceEnum.high, IntegratedAlertsConfidenceEnum.highest]

class NasaViirsFireAlertConfidenceEnum(str, Enum):
    low = 'low'
    nominal = 'nominal'
    high = 'high'

NasaViirsFireAlertConfidenceEnumOrder = [NasaViirsFireAlertConfidenceEnum.low, NasaViirsFireAlertConfidenceEnum.nominal, NasaViirsFireAlertConfidenceEnum.high]

def giveup_handler(details):
    d1, d2 = details['kwargs']['daterange']
    d1 = d1.strftime("%Y-%m-%d")
    d2 = d2.strftime("%Y-%m-%d")
    logger.error(f"Failed to get alerts for dataset: {details['kwargs']['dataset']}, geostore_id:{details['kwargs']['geostore_id']}, daterange: ({d1} - {d2})")

def backoff_hdlr(details):
    logger.warning("Backing off {wait:0.1f} seconds after {tries} tries "
           "calling function {target} with args {args} and kwargs "
           "{kwargs}".format(**details))
    

# Custom backoff strategy starting at 5, incrementing by 10, and capping at 45
def custom_backoff():
    delay = 5
    while delay <= 45:
        yield delay
        delay += 10

DEFAULT_REQUEST_TIMEOUT = httpx.Timeout(60.0, connect=3.1)
class DataAPI:

    DATA_API_URL = "https://data-api.globalforestwatch.org"
    RESOURCE_WATCH_URL = "https://api.resourcewatch.org"

    def __init__(self, *, username: str = None, password: str = None, account_label: str = None):

        self._username = username
        # Names the account in logs and errors. The shared account passes a label
        # so its email never reaches a log or the portal.
        self._account_label = account_label or username
        self._password = password
        self._auth_gen = None
        self._api_keys = []

    async def get_access_token(self):
        try:
            return await self._request_access_token()
        except (httpx.HTTPStatusError, httpx.RequestError) as e:
            # Raised without the failed request: its body holds the login, and the
            # runner copies a failed request into the portal activity log.
            raise _login_failure(e, "sign in", self._account_label) from None

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3)
    async def _request_access_token(self):

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.post(
                url=f"{self.DATA_API_URL}/auth/token",
                data={"username": self._username, "password": self._password},
                follow_redirects=True
            )
            
            # Raise HTTPStatusError for non-success status codes so backoff can retry
            response.raise_for_status()
            
            dapitoken = DataAPIToken.parse_obj(response.json()["data"])
            return dapitoken

    async def auth_generator(self):
        """
        Simple generator to provide a header and keep it for a designated TTL.
        """
        expire_at = datetime(1970, 1, 1, tzinfo=timezone.utc)

        while True:
            present = datetime.now(tz=timezone.utc)
            try:
                if expire_at <= present:
                    token = await self.get_access_token()

                    ttl_seconds = token.expires_in - 5
                    expire_at = present + timedelta(seconds=ttl_seconds)
                if logger.isEnabledFor(logging.DEBUG):
                    ttl = (expire_at - present).total_seconds()
                    logger.debug(f"Using cached auth, expires in {ttl} seconds.")

            except DataAPIAuthException as e:
                logger.error(f"Failed to authenticate with GNW Data API: {e}")
                raise e
            else:
                yield token

    async def get_auth_header(self, refresh=False) -> Dict[str, str]:
        if not self._auth_gen or refresh:
            self._auth_gen = self.auth_generator()
        try:
            token = await anext(self._auth_gen)
        except StopIteration:
            self._auth_gen = self.auth_generator()
            token = await anext(self._auth_gen)
        return {"authorization": f"{token.token_type} {token.access_token}"}

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), factor=5, max_tries=3)
    async def create_api_key(self) -> DataAPIKey:

        headers = await self.get_auth_header()

        payload = {
            "alias": "-".join((self._username, random_string())),
            "email": self._username,
            "organization": "EarthRanger",
            "domains": [],
        }

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.post(
                url=f"{self.DATA_API_URL}/auth/apikey",
                headers=headers,
                json=payload,
                follow_redirects=True
            )

            if httpx.codes.is_success(response.status_code):
                return DataAPIKeyResponse.parse_obj(response.json()).data
            
            response.raise_for_status()

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), factor=5, max_tries=3)
    async def get_api_keys(self) -> List[DataAPIKey]:

        headers = await self.get_auth_header()

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                f"{self.DATA_API_URL}/auth/apikeys", headers=headers,
                follow_redirects=True
            )

            response.raise_for_status()

            if httpx.codes.is_success(response.status_code):
                response = DataAPIKeysResponse.parse_obj(response.json())
                return response.data

    async def get_a_valid_api_key(self) -> DataAPIKey:

        # If we already have API keys, filter to only those that are still valid.
        if not self._api_keys:
            try:
                self._api_keys = await self.get_api_keys()
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 404:
                    # No API keys exist, we'll create one below
                    self._api_keys = []
                else:
                    # Re-raise other HTTP errors
                    raise

        magic_value_ignore_apikeys_before = datetime(2025, 9, 5, 23, 11, 8, tzinfo=timezone.utc) 

        # Filter to only those that are still valid.
        if good_api_keys := [
                            api_key for api_key in self._api_keys if api_key.expires_on > datetime.now(tz=timezone.utc) 
                                and api_key.created_on > magic_value_ignore_apikeys_before
                        ]:
            return good_api_keys[-1]

        try:
            data = await self.create_api_key()
        except (httpx.HTTPStatusError, httpx.RequestError) as e:
            # The failed request's body names the account's email: keep it out of logs.
            raise _login_failure(e, "create an API key", self._account_label) from None
        self._api_keys.append(data)
        return data

    async def delete_api_key(self, api_key: str):
        headers = await self.get_auth_header()
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.delete(
                f"{self.DATA_API_URL}/auth/apikey/{api_key}", headers=headers, follow_redirects=True
            )
            response.raise_for_status()

    async def validate_api_key(self, api_key: str):
        headers = await self.get_auth_header()
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                f"{self.DATA_API_URL}/auth/apikey/{api_key}/validate", headers=headers, follow_redirects=True
            )
            response.raise_for_status()
            return response.json()

    @backoff.on_exception(backoff.constant, httpx.HTTPError, max_tries=3, interval=10)
    async def get_aoi(self, aoi_id: str):
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                url=f"{self.RESOURCE_WATCH_URL}/v2/area/{aoi_id}",
                headers=await self.get_auth_header()
,
                follow_redirects=True
            )
            response.raise_for_status()
            response = response.json()

            try:
                return AOIData.parse_obj(response.get("data"))
            except pydantic.ValidationError as e:
                logger.exception(f"Unexpected error parsing AOI data: {e}")

            logger.error(
                "Failed to get AOI for id: %s. result is: %s", aoi_id, response.text[:250]
            )

            raise GFWClientException(f"Failed to get AOI for id: '{aoi_id}'")


    @backoff.on_exception(backoff.constant, httpx.HTTPError, max_tries=3, interval=10)
    async def get_geostore(self, geostore_id=None):
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                url=f"{self.RESOURCE_WATCH_URL}/v2/geostore/{geostore_id}",
                follow_redirects=True,
                headers=await self.get_auth_header()
            )
            response.raise_for_status()
            response = response.json()

            try:
                return Geostore.parse_obj(response.get("data"))
            except pydantic.ValidationError as e:
                logger.exception(f"Unexpected error parsing Geostore data: {e}")

            logger.error(
                "Failed to get Geostore for id: %s. result is: %s", geostore_id, response.text[:250]
            )

            raise GFWClientException(f"Failed to get Geostore for id: '{geostore_id}'")
        

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3)
    async def create_geostore(self, geometry) -> CreatedGeostore:
        
        headers = await self.get_auth_header()

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.post(
                # url=f"{integration.base_url}/geostore",
                url=f"{self.DATA_API_URL}/geostore/",
                headers=headers,
                json={'geometry': geometry},
                follow_redirects=True
            )
            response.raise_for_status()
            val = response.json()

            val = GeoStoreResponse.parse_obj(val)
            if val.status == 'success':
                return val.data

    @backoff.on_exception(custom_backoff, (httpx.TimeoutException, httpx.HTTPStatusError),
                          max_tries=3, 
                          on_giveup=giveup_handler, raise_on_giveup=False,
                          on_backoff=backoff_hdlr)
    async def get_alerts(self, **kwargs):
        """Pipeline query: retries, then gives up quietly (returns None) so a pull run continues."""
        return await self._query_alerts(**kwargs)

    @backoff.on_exception(custom_backoff, (httpx.TimeoutException, httpx.HTTPStatusError),
                          max_tries=3,
                          on_giveup=giveup_handler,
                          on_backoff=backoff_hdlr)
    async def get_alerts_or_raise(self, **kwargs):
        """Same query, but a failure after the retries propagates (used by diagnostics)."""
        return await self._query_alerts(**kwargs)

    async def _query_alerts(
        self,
        *,
        dataset: str,
        fields: Set[str],
        date_field: str,
        daterange: Tuple[datetime, datetime],
        extra_where: str = "",
        geostore_id: str
    ):

        api_key = await self.get_a_valid_api_key()
        headers = {"x-api-key": api_key.api_key}

        fields = {"latitude", "longitude"} | fields or set()

        lower_bound, upper_bound = daterange

        lower_date = lower_bound.strftime("%Y-%m-%d")
        upper_date = upper_bound.strftime("%Y-%m-%d")

        sql_query = f"SELECT {','.join(fields)} FROM results WHERE ({date_field} >= '{lower_date}' AND {date_field} <= '{upper_date}')"
        if extra_where:
            sql_query += f" AND {extra_where}"

        logger.debug(f"Querying dataset with sql: {sql_query}")
        payload = {
            'geostore_id': geostore_id,
            'sql': sql_query
        }

        async def fn():
            async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:

                response = await client.get(f"{self.DATA_API_URL}/dataset/{dataset}/latest/query/json",
                    headers=headers,
                    params=payload,
                    follow_redirects=True
                )

                if httpx.codes.is_success(response.status_code):
                    data = response.json()
                    data_len = len(data.get("data"))
                    logger.info(f"Extracted {data_len} alerts from dataset {dataset}, geostore_id: {geostore_id} for period {lower_date} - {upper_date}.")
                    return data.get("data", [])
                else:
                    logger.error(
                        f"Failed getting data for dataset {dataset}. status: {response.status_code}, text: {response.text}",
                        extra=payload,
                    )
                    response.raise_for_status() 

        return await fn()

    @backoff.on_exception(custom_backoff, (httpx.TimeoutException, httpx.HTTPStatusError),
                          max_tries=3, 
                          on_giveup=giveup_handler, raise_on_giveup=False,
                          on_backoff=backoff_hdlr)
    async def query_batch(
        self,
        *,
        dataset: str,
        fields: Set[str],
        date_field: str,
        daterange: Tuple[datetime, datetime],
        extra_where: str = "",
        geostore_ids: List[str]
    ):

        api_key = await self.get_a_valid_api_key()
        headers = {"x-api-key": api_key.api_key}

        fields = {"latitude", "longitude"} | fields or set()

        lower_bound, upper_bound = daterange

        lower_date = lower_bound.strftime("%Y-%m-%d")
        upper_date = upper_bound.strftime("%Y-%m-%d")

        sql_query = f"SELECT {','.join(fields)} FROM results WHERE ({date_field} >= '{lower_date}' AND {date_field} <= '{upper_date}')"
        if extra_where:
            sql_query += f" AND {extra_where}"

        logger.debug(f"Batch querying dataset {dataset} with sql: {sql_query}")
        payload = {
            'geostore_ids': geostore_ids,
            'sql': sql_query,
        }

        async def fn():
            async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:

                response = await client.post(f"{self.DATA_API_URL}/dataset/{dataset}/latest/query/batch",
                    headers=headers,
                    json=payload,
                    follow_redirects=True
                )

                if httpx.codes.is_success(response.status_code):
                    data = response.json()
                    return data 
                else:
                    logger.error(
                        f"Failed getting data for dataset {dataset}. status: {response.status_code}, text: {response.text}",
                        extra=payload,
                    )
                    response.raise_for_status() 

        return await fn()

    # Per-dataset query shape shared by the pipeline wrappers below and sample_alerts().
    ALERT_QUERY_SPECS: ClassVar[dict] = {
        "gfw_integrated_alerts": dict(
            date_field="gfw_integrated_alerts__date",
            fields={"gfw_integrated_alerts__date", "gfw_integrated_alerts__confidence"},
            model=IntegratedAlert,
        ),
        "nasa_viirs_fire_alerts": dict(
            date_field="alert__date",
            fields={"confidence__cat", "alert__date"},
            model=NasaViirsFireAlert,
        ),
    }

    async def sample_alerts(self, *, dataset: str, geostore_id: str, date_range: Tuple[datetime, datetime],
                            semaphore: asyncio.Semaphore):
        """
        Diagnostic query: every alert in the window at every confidence level.
        Unlike the pipeline wrappers, a query that still fails after the retries
        raises, so a failed query is never reported as "no alerts".
        """
        spec = self.ALERT_QUERY_SPECS[dataset]
        async with semaphore:
            rows = await self.get_alerts_or_raise(
                dataset=dataset,
                date_field=spec["date_field"],
                daterange=date_range,
                fields=spec["fields"],
                extra_where="",
                geostore_id=geostore_id,
            )
        return [spec["model"].parse_obj(row) for row in rows or []]

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, on_backoff=backoff_hdlr)
    async def get_gfw_integrated_alerts(self, *, geostore_id: str,date_range: Tuple[datetime, datetime],
                                        lowest_confidence: IntegratedAlertsConfidenceEnum = IntegratedAlertsConfidenceEnum.highest,
                                          semaphore: asyncio.Semaphore = None):

        try:
            index = IntegratedAlertsConfidenceEnumOrder.index(lowest_confidence)
            confidence_values = IntegratedAlertsConfidenceEnumOrder[index:] 
            confidence_values = ' OR '.join(f'gfw_integrated_alerts__confidence = \'{confidence_value.value}\'' for confidence_value in confidence_values)
            extra_where = f"({confidence_values})"
        except ValueError:
            extra_where = ''
            logger.warning(f"Invalid confidence value: {lowest_confidence}. Using all confidence values.")

        async with semaphore:
            fields = {"gfw_integrated_alerts__date", "gfw_integrated_alerts__confidence"}
            alerts = await self.get_alerts(
                dataset="gfw_integrated_alerts",
                date_field="gfw_integrated_alerts__date",
                daterange=date_range,
                fields=fields,
                extra_where=extra_where,
                geostore_id=geostore_id
            )
        
        return [IntegratedAlert.parse_obj(alert) for alert in alerts] if alerts else []

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, on_backoff=backoff_hdlr)
    async def query_batch_gfw_integrated_alerts(self, *, geostore_id: str,date_range: Tuple[datetime, datetime],
                                        lowest_confidence: IntegratedAlertsConfidenceEnum = IntegratedAlertsConfidenceEnum.highest,
                                          semaphore: asyncio.Semaphore = None):

        batch_result = None
        try:
            index = IntegratedAlertsConfidenceEnumOrder.index(lowest_confidence)
            confidence_values = IntegratedAlertsConfidenceEnumOrder[index:] 
            confidence_values = ' OR '.join(f'gfw_integrated_alerts__confidence = \'{confidence_value.value}\'' for confidence_value in confidence_values)
            extra_where = f"({confidence_values})"
        except ValueError:
            extra_where = ''
            logger.warning(f"Invalid confidence value: {lowest_confidence}. Using all confidence values.")

        async with semaphore:
            fields = {"gfw_integrated_alerts__date", "gfw_integrated_alerts__confidence"}
            batch_result = await self.query_batch(
                dataset="gfw_integrated_alerts",
                date_field="gfw_integrated_alerts__date",
                daterange=date_range,
                fields=fields,
                extra_where=extra_where,
                geostore_ids=[geostore_id]
            )
        
        return batch_result

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, on_backoff=backoff_hdlr)
    async def get_nasa_viirs_fire_alerts(self, *, geostore_id: str,date_range: Tuple[datetime, datetime],
                                         lowest_confidence: NasaViirsFireAlertConfidenceEnum = NasaViirsFireAlertConfidenceEnum.high,
                                         semaphore: asyncio.Semaphore = None):

        try:
            index = NasaViirsFireAlertConfidenceEnumOrder.index(lowest_confidence)
            confidence_values = NasaViirsFireAlertConfidenceEnumOrder[index:] 
            confidence_values = [str(confidence_value.value).lower()[:1] for confidence_value in confidence_values]
            confidence_values = ' OR '.join(f'confidence__cat = \'{value}\'' for value in confidence_values)
            extra_where = f"({confidence_values})"
        except ValueError:
            extra_where = ''
            logger.warning(f"Invalid confidence value: {lowest_confidence}. Using all confidence values.")

        async with semaphore:
            # fields = {"confidence__cat", "alert__date", "frp__MW", "bright_ti4__K", "bright_ti5__K"}
            fields = {"confidence__cat", "alert__date"} 
            alerts = await self.get_alerts(
                dataset="nasa_viirs_fire_alerts",
                date_field="alert__date",
                daterange=date_range,
                fields=fields,
                extra_where=extra_where,
                geostore_id=geostore_id
            )
        
        return [NasaViirsFireAlert.parse_obj(alert) for alert in alerts] if alerts else []
        

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, on_backoff=backoff_hdlr)
    async def query_batch_nasa_viirs_fire_alerts(self, *, geostore_id: str,date_range: Tuple[datetime, datetime],
                                         lowest_confidence: NasaViirsFireAlertConfidenceEnum = NasaViirsFireAlertConfidenceEnum.high,
                                         semaphore: asyncio.Semaphore = None):

        try:
            index = NasaViirsFireAlertConfidenceEnumOrder.index(lowest_confidence)
            confidence_values = NasaViirsFireAlertConfidenceEnumOrder[index:] 
            confidence_values = [str(confidence_value.value).lower()[:1] for confidence_value in confidence_values]
            confidence_values = ' OR '.join(f'confidence__cat = \'{value}\'' for value in confidence_values)
            extra_where = f"({confidence_values})"
        except ValueError:
            extra_where = ''
            logger.warning(f"Invalid confidence value: {lowest_confidence}. Using all confidence values.")

        async with semaphore:
            # fields = {"confidence__cat", "alert__date", "frp__MW", "bright_ti4__K", "bright_ti5__K"}
            fields = {"confidence__cat", "alert__date"} 
            batch_result = await self.query_batch(
                dataset="nasa_viirs_fire_alerts",
                date_field="alert__date",
                daterange=date_range,
                fields=fields,    
                extra_where=extra_where,
                geostore_ids=[geostore_id]
            )
        
        return batch_result
        

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, factor=3)
    async def get_dataset_metadata(self, dataset: str = "", version: str = "latest") -> DatasetResponseItem:

        api_key = await self.get_a_valid_api_key()
        headers = {"x-api-key": api_key.api_key}

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                f"{self.DATA_API_URL}/dataset/{dataset}/{version}",
                headers=headers,
                follow_redirects=True
            )
            response.raise_for_status()
            return DatasetResponseItem.parse_obj(response.json().get("data"))


    @backoff.on_exception(backoff.constant, httpx.HTTPError, max_tries=3, interval=10)
    async def aoi_from_url(self, url) -> str:
        """
        Extracts the AOI ID from a GFW share link URL.

        Only Global Nature Watch hosts are requested, and redirects are followed
        one at a time so each one is checked before it is requested.
        """
        url = str(url)
        if aoi_id := _aoi_id_in(url):
            return aoi_id

        current = url
        for _ in range(SHARE_LINK_MAX_REDIRECTS + 1):
            if not is_share_link_host(current):
                logger.error("Share link leads outside Global Nature Watch: %s (at: %s)", url, current)
                raise ShareLinkNotAnAreaError(
                    f"Share link '{url}' leads outside Global Nature Watch", resolved_url=current,
                )
            await self._check_public_address(current)
            async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
                head = await client.head(current, follow_redirects=False)
            location = head.headers.get("location")
            if not head.is_redirect or not location:
                break
            current = urljoin(current, location)
            if aoi_id := _aoi_id_in(current):
                return aoi_id
        else:
            raise ShareLinkNotAnAreaError(f"Share link '{url}' redirects too many times", resolved_url=current)

        logger.error("Unable to parse AOI from URL: %s (resolved to: %s)", url, current)
        raise ShareLinkNotAnAreaError(
            f"Unable to parse AOI from URL: '{url}' (resolved to: '{current}')", resolved_url=current,
        )

    @staticmethod
    async def _check_public_address(url: str):
        """Refuse a Global Nature Watch host name that resolves to a private address."""
        # Imported here: the client stays importable without the runner's services.
        from app.services.url_policy import validate_outbound_url
        parsed = urlparse(url)
        try:
            # The policy only accepts https; the address check is the same for http.
            await validate_outbound_url(parsed._replace(scheme="https").geturl(), what="share link")
        except ValueError as e:
            if "private or reserved" in str(e):
                raise ShareLinkNotAnAreaError(str(e), resolved_url=url) from None
            # The name didn't resolve in time: a connection problem, not the link's.
            raise httpx.ConnectError(str(e)) from None


    @backoff.on_exception(backoff.constant, httpx.HTTPError, max_tries=3, interval=10)
    async def get_datasets(self):
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                f"{self.DATA_API_URL}/datasets",
                follow_redirects=True
            )
            response.raise_for_status()
            content = response.json()
            datasets_response = DatasetsResponse.parse_obj(content)
            return datasets_response.data
        
    @backoff.on_exception(backoff.constant, httpx.HTTPError, max_tries=3, interval=10)
    async def get_dataset_fields(self, *, dataset:str, version:str="latest"):
        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                f"{self.DATA_API_URL}/dataset/{dataset}/{version}/fields",
                follow_redirects=True
            )
            response.raise_for_status()
            content = response.json()
            fields_response = DatasetFields.parse_obj(content)

            return fields_response.data


    @backoff.on_exception(backoff.expo, (httpx.TimeoutException, httpx.HTTPStatusError), max_tries=3, factor=3)
    async def get_job_status(self, job_link: str) -> JobResponse.Data:
        """
        Poll a batch job's status using its job_link.
        
        Returns the job data with status, download_link, etc.
        """
        api_key = await self.get_a_valid_api_key()
        headers = {"x-api-key": api_key.api_key}

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                job_link,
                headers=headers,
                follow_redirects=True
            )
            response.raise_for_status()

            if httpx.codes.is_success(response.status_code):
                data = response.json()
                return JobResponse.parse_obj(data).data

    @backoff.on_exception(backoff.expo, (httpx.TimeoutException,), max_tries=3, factor=3)
    async def download_job_results(self, download_link: str) -> List[dict]:
        """
        Download JSON results from a completed batch job's download_link.
        
        The response is an array of objects with 'result' lists and 'fid' strings:
        [
            {"result": [{alert}, {alert}, ...], "fid": "..."},
            {"result": [{alert}, {alert}, ...], "fid": "..."},
            ...
        ]
        
        Returns a flattened list of alert records from all result arrays.
        
        Raises:
            DownloadLinkExpiredException: If the download link has expired (either
                detected via Expires parameter or 403 response).
        """
        # Check if the download link has expired before making the request
        if is_download_link_expired(download_link):
            expiry = get_download_link_expiry(download_link)
            raise DownloadLinkExpiredException(
                f"Download link expired at {expiry.isoformat() if expiry else 'unknown time'}"
            )
        
        api_key = await self.get_a_valid_api_key()
        headers = {"x-api-key": api_key.api_key}

        async with httpx.AsyncClient(timeout=DEFAULT_REQUEST_TIMEOUT) as client:
            response = await client.get(
                download_link,
                headers=headers,
                follow_redirects=True
            )
            
            # Handle 403 Forbidden as expired link
            if response.status_code == 403:
                raise DownloadLinkExpiredException(
                    f"Download link returned 403 Forbidden (likely expired)"
                )
            
            response.raise_for_status()

            if httpx.codes.is_success(response.status_code):
                data = response.json()
                
                # Response is an array of objects with 'result' lists
                # Flatten all result arrays into a single list of alerts
                if isinstance(data, list):
                    alerts = []
                    for item in data:
                        if isinstance(item, dict) and 'result' in item:
                            alerts.extend(item['result'])
                    return alerts
                
                return []
