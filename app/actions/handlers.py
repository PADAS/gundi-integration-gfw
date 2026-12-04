import asyncio
import hashlib
import httpx
import json
import logging
import random
import uuid
import app.settings

from app.actions.gfwclient import DataAPI, DatasetStatus, \
    AOIData, DATASET_GFW_INTEGRATED_ALERTS, DATASET_NASA_VIIRS_FIRE_ALERTS, DataAPIAuthException, \
    JobResponse, IntegratedAlert, DownloadLinkExpiredException, \
    IntegratedAlertsConfidenceEnum, IntegratedAlertsConfidenceEnumOrder, \
    NasaViirsFireAlertConfidenceEnum, NasaViirsFireAlertConfidenceEnumOrder
from datetime import timezone, timedelta, datetime

from app.actions.configurations import (
    AuthenticateConfig,
    PullEventsConfig,
    get_auth_config,
    GetFireAlertsDatasetAndGeostoresConfig,
    GetIntegratedAlertsDatasetAndGeostoresConfig,
    GetNasaVIIRSFireAlertsForGeostoreID,
    GetIntegratedAlertsForGeostoreID,
    SampleDataConfig,
    ClearCacheConfig,
    CheckShareLinkConfig,
    get_pull_events_config,
)
from app.actions.share_link import check_share_link
from app.actions.utils import summarize_by_confidence, fire_alert_confidence, integrated_alert_confidence, unique_alerts
from app.services.errors import (
    ConfigurationNotFound, ConfigurationValidationError, IntegrationConfigurationError, IntegrationRateLimitError,
)
from app.services.action_scheduler import trigger_action
from app.services.activity_logger import activity_logger, log_action_activity
from app.services.action_scheduler import crontab_schedule
from app.actions.core import action_title
from app.services.gundi import send_events_to_gundi
from app.services.retry_policies import is_retryable_failure
from app.services.state import IntegrationStateManager

from gundi_client_v2.errors import AuthenticationError, GundiAPIError
from gundi_core.schemas.v2 import Integration, LogLevel
from pydantic import ValidationError

GFW_INTEGRATED_ALERTS = "gfwgladalert"
# The share link the cached area was read from (pull_events state).
SHARE_LINK_STATE = "share_link"
GFW_FIRE_ALERT = "gfwfirealert"

logger = logging.getLogger(__name__)
state_manager = IntegrationStateManager()


# This semaphore is meant to limit the concurrent requests to GFW's dataset API query endpoints.
# When configuring a cloud run service, include this in a calculation so that
# GFW_DATASET_QUERY_CONCURRENCY * maximum-number-of-instances * maximum-concurrent-requests-per-instance <= N
# where N is the maximum concurrent requests allowed by GFW's API.
# (ex. in practice, N is around 50)
sema = asyncio.Semaphore(app.settings.GFW_DATASET_QUERY_CONCURRENCY)


async def handle_transformed_data(transformed_data, integration_id, action_id, raise_transient=False):
    try:
        response = await send_events_to_gundi(
            events=transformed_data,
            integration_id=integration_id
        )
    except (httpx.HTTPError, GundiAPIError) as e:
        # gundi-client-v2 3.x raises GundiAPIError (not an httpx error) for 4xx/5xx
        # responses; transport failures still surface as httpx errors. Our own
        # Gundi OAuth failures (AuthenticationError) are deliberately not caught:
        # they are not Sensors API errors, and the runner classifies them.
        if raise_transient and is_retryable_failure(e):
            # Gundi is down or overloaded even after the client's own retries:
            # fail the run so PubSub redelivers it later.
            logger.warning(
                f"Sensors API unavailable for integration_id: {integration_id}; failing the run so it is retried. Exception: {e}",
                extra={'integration_id': integration_id, 'action_id': action_id},
            )
            raise
        msg = f'Sensors API returned error for integration_id: {integration_id}. Exception: {e}'
        logger.exception(
            msg,
            extra={
                'needs_attention': True,
                'integration_id': integration_id,
                'action_id': action_id
            }
        )
        return {"error": msg}
    else:
        return response


async def _work_is_current(integration_id: str, geostore_id, reset_generation: int) -> bool:
    """
    Whether work dispatched for `geostore_id` under `reset_generation` is still
    current. False once Clear Saved Area of Interest ran since it was queued (even
    if the same area was saved again), or if the saved area is another one, so
    stale work neither sends its alerts nor writes back the quiet period and dataset
    status the clear reset. Checked right before each send and each state write.
    """
    if await state_manager.get_reset_generation(integration_id) != reset_generation:
        return False
    cached = await state_manager.get_aoi_data(integration_id)
    if not cached:
        return False
    return AOIData.parse_obj(cached).attributes.geostore == geostore_id


def _stale_area_result(integration_id: str, action_id: str, geostore_id) -> dict:
    logger.info(
        f"Skipping '{action_id}' for integration {integration_id}: area {geostore_id} is no longer the saved area.",
        extra={"integration_id": integration_id, "geostore_id": geostore_id},
    )
    return {"skipped": "stale_area", "geostore_id": geostore_id}


def transform_fire_alert(alert):
    event_time = alert.alert_date.replace(tzinfo=timezone.utc).isoformat()
    title = "GNW VIIRS Alert"

    return dict(
        title=title,
        event_type=GFW_FIRE_ALERT,
        recorded_at=event_time,
        location={"lat": alert.latitude, "lon": alert.longitude},
        event_details=dict(
            confidence=alert.confidence,
            alert_time=event_time
        )
    )


def transform_integrated_alert(alert):
    title = ("GNW Integrated Deforestation Alert")

    return dict(
        title=title,
        event_type=GFW_INTEGRATED_ALERTS,
        recorded_at=alert.recorded_at,
        location={"lat": alert.latitude, "lon": alert.longitude},
        event_details=dict(
            confidence=alert.confidence
        )
    )


@action_title("Authentication")
async def action_auth(integration, action_config: AuthenticateConfig):
    # Log ids only: Integration.configurations[].data is a plain dict that carries the GFW password.
    logger.info(f"Executing auth action for integration {integration.id} ({integration.name})...")
    try:
        dataapi = DataAPI(**action_config.data_api_credentials())
        token = await dataapi.get_access_token()
    except IntegrationConfigurationError as e:
        return {"valid_credentials": False, "message": str(e)}
    except DataAPIAuthException as e:
        return {"valid_credentials": False, "message": f"Failed to authenticate with Global Nature Watch Data API: {e}"}
    else:
        logger.info("Authenticated with Global Nature Watch Data API successfully.")
    
    return {"valid_credentials": token is not None}


@action_title("Fetch Alerts from Global Nature Watch")
@activity_logger()
@crontab_schedule("*/10 * * * *")
async def action_pull_events(integration: Integration, action_config: PullEventsConfig):
    result = {}

    # Log ids only: Integration.configurations[].data is a plain dict that carries the GFW password.
    logger.info(f"Executing 'pull_events' action for integration {integration.id} ({integration.name}) with action_config {action_config}")

    auth_config = get_auth_config(integration)

    # Get AOI data from API, with fallback to cached data
    dataapi = DataAPI(**auth_config.data_api_credentials())
    aoi_data = None

    # Prefer the cached area while the share link is the one it was read from.
    # A new link (or one not recorded yet) is checked: a link that doesn't point
    # to a saved area stops the run with a message saying what to fix, and one
    # that points to another area replaces the old one, as Clear Saved Area does.
    integration_id = str(integration.id)
    share_link = str(action_config.gfw_share_link_url)
    pull_action_id = action_pull_events.__name__.replace("action_", "")
    cached_data = await state_manager.get_aoi_data(integration_id)
    saved_link_state = await state_manager.get_state(integration_id, pull_action_id, SHARE_LINK_STATE) or {}
    saved_link = saved_link_state.get("url")
    if cached_data and saved_link == share_link:
        aoi_data = AOIData.parse_obj(cached_data)
        logger.info(f"Using cached AOI data for integration {integration.id}")
    else:
        try:
            check = await check_share_link(dataapi, share_link)
        except Exception as e:
            msg = f"Alerts weren't fetched because the saved area couldn't be read from Global Nature Watch: {e}"
            logger.error(msg, extra={"needs_attention": True, "integration_id": integration_id})
            await log_action_activity(
                integration_id=integration.id,
                action_id=pull_action_id,
                level=LogLevel.ERROR,
                title=msg,
                data={"error": str(e), "share_link": share_link}
            )
            result["message"] = msg
            return result
        if not check.valid:
            msg = f"Alerts weren't fetched because of the share link. {check.message}"
            logger.error(msg, extra={"needs_attention": True, "integration_id": integration_id})
            await log_action_activity(
                integration_id=integration.id,
                action_id=pull_action_id,
                level=LogLevel.ERROR,
                title=msg,
                data={"share_link": share_link, "aoi_id": check.aoi_id}
            )
            result["message"] = msg
            return result
        aoi_data = check.aoi_data
        # The area id saved with the link outlives the cached area, so a link
        # changed after the cache expired still resets the old area's progress.
        previous_aoi_id = (AOIData.parse_obj(cached_data).id if cached_data else None) or saved_link_state.get("aoi_id")
        if previous_aoi_id and previous_aoi_id != aoi_data.id:
            reset = await reset_saved_area(integration_id)
            msg = (
                f"The share link changed to the saved area '{aoi_data.attributes.name}', so alerts are now "
                "fetched for that area, starting with the lookback days."
            )
            logger.info(msg, extra={"integration_id": integration_id, "aoi_id": aoi_data.id, "previous_aoi_id": previous_aoi_id})
            await log_action_activity(
                integration_id=integration.id,
                action_id=pull_action_id,
                level=LogLevel.INFO,
                title=msg,
                data={"share_link": share_link, "aoi_id": aoi_data.id, "previous_aoi_id": previous_aoi_id, **reset}
            )
        # Cache the AOI data for future use
        await state_manager.set_aoi_data(integration_id, aoi_data.dict())
        await state_manager.set_state(integration_id, pull_action_id, {"url": share_link, "aoi_id": aoi_data.id}, source_id=SHARE_LINK_STATE)
        logger.info(f"Fetched and cached AOI data for integration {integration.id}")

    # Some AOIs do not have an associated Geostore so we short-circuit here and report in the logs.
    if not aoi_data.attributes.geostore:
        msg = f"No Geostore associated with AOI {aoi_data.id}."
        logger.error(
            msg,
            extra={
                "needs_attention": True,
                "integration_id": str(integration.id),
                "aoi_id": aoi_data.id,
                "gfw_url": integration.base_url,
            },
        )
        await log_action_activity(
            integration_id=integration.id,
            action_id=action_pull_events.__name__.replace("action_", ""),
            level=LogLevel.ERROR,
            title=msg,
            data={"aoi_data": aoi_data.dict()}
        )
        result["message"] = msg
        return result

    # Trigger feed-specific sub-actions independently (each with its own quiet period)
    reset_generation = await state_manager.get_reset_generation(str(integration.id))
    # One query window per run, carried in each command so a redelivered fan-out
    # queries the same days even after midnight.
    window_end = _next_midnight()
    run_id = uuid.uuid4().hex
    triggered_actions = []
    skipped_actions = []
    
    # Fire alerts - check its own quiet period
    if action_config.include_fire_alerts:
        if not action_config.force_fetch and await state_manager.is_quiet_period(str(integration.id), "fire_alerts"):
            logger.info("Fire alerts quiet period active, skipping")
            skipped_actions.append("fire_alerts")
        else:
            fire_config = GetFireAlertsDatasetAndGeostoresConfig(
                integration_id=str(integration.id),
                pull_events_config=action_config,
                aoi_data=aoi_data,
                reset_generation=reset_generation,
                window_end=window_end,
                run_id=run_id,
            )
            await trigger_action(integration.id, action_get_nasa_viirs_fire_alerts.__name__.replace("action_", ""), config=fire_config)
            triggered_actions.append("fire_alerts")
    
    # Integrated alerts - check its own quiet period (but always run if pending jobs exist)
    if action_config.include_integrated_alerts:
        # Check if there are pending jobs that need polling (download links expire in 15 min)
        integrated_action_id = action_get_gfw_integrated_alerts.__name__.replace("action_", "")
        has_pending_jobs = len(await state_manager.get_pending_jobs(str(integration.id), integrated_action_id)) > 0
        
        if has_pending_jobs:
            # Always trigger if there are pending jobs - we need to poll them regardless of quiet period
            logger.info("Integrated alerts has pending jobs, triggering to poll them")
            integrated_config = GetIntegratedAlertsDatasetAndGeostoresConfig(
                integration_id=str(integration.id),
                pull_events_config=action_config,
                aoi_data=aoi_data,
                reset_generation=reset_generation,
                window_end=window_end,
                run_id=run_id,
            )
            await trigger_action(integration.id, integrated_action_id, config=integrated_config)
            triggered_actions.append("integrated_alerts (polling jobs)")
        elif not action_config.force_fetch and await state_manager.is_quiet_period(str(integration.id), "integrated_alerts"):
            logger.info("Integrated alerts quiet period active, skipping")
            skipped_actions.append("integrated_alerts")
        else:
            integrated_config = GetIntegratedAlertsDatasetAndGeostoresConfig(
                integration_id=str(integration.id),
                pull_events_config=action_config,
                aoi_data=aoi_data,
                reset_generation=reset_generation,
                window_end=window_end,
                run_id=run_id,
            )
            await trigger_action(integration.id, integrated_action_id, config=integrated_config)
            triggered_actions.append("integrated_alerts")

    # Build result message
    messages = []
    if triggered_actions:
        messages.append(f"Actions triggered: {', '.join(triggered_actions)}")
    if skipped_actions:
        messages.append(f"Skipped (quiet period): {', '.join(skipped_actions)}")
    if not triggered_actions and not skipped_actions:
        messages.append("No actions configured.")
    
    result["message"] = ". ".join(messages)
    return result


# Redelivery safety. PubSub resends a command whose run failed for a transient
# reason, and can deliver it again while a slow run is still going, so work a
# run already did must not be done twice:
# - a fan-out claims each sub-action or batch job before starting it, and marks
#   the claim done once it started. A redelivered run skips what is done; a
#   claim still in progress (another run is starting it, or a run stopped
#   halfway) holds back the dataset's progress, so a later run starts the work
#   once the claim lapses instead of losing it;
# - a send holds a lock for its alerts and records each batch Gundi accepted, so
#   two runs never send the same alerts at once and a retried send only sends
#   the rest.
# Keys carry the dataset's updated_on and the reset generation, so a new dataset
# version, or Clear Saved Area of Interest, starts fresh.
CLAIM_TTL_SECONDS = 30 * 60  # while the sub-action or job is being started
DONE_TTL_SECONDS = 24 * 60 * 60  # once started: until the next daily dataset update
FORCE_FETCH_TTL_SECONDS = 15 * 60  # a forced run: long enough for its own retries
SENT_ALERTS_TTL_SECONDS = 48 * 60 * 60  # outlives a pending batch job (24 h) re-sent across polls
SEND_LOCK_TTL_SECONDS = 10 * 60  # restarted before each batch; lapses if a run stops mid-send
SEND_BATCH_SIZE = 500
FIRE_FANOUT_MARKERS = "get_nasa_viirs_fire_alerts.dispatched"
INTEGRATED_FANOUT_MARKERS = "get_gfw_integrated_alerts.dispatched"
SENT_ALERTS = "sent_alerts"
SEND_LOCKS = "sending_alerts"
CLAIM_IN_PROGRESS = "in_progress"
CLAIM_DONE = "done"


class AlertsBeingSent(IntegrationRateLimitError):
    """Another run is sending the same alerts. Retryable: PubSub redelivers the
    run later, and it then sends whatever the other run didn't."""
    default_title = "These alerts were already being sent by another run"


def _next_midnight() -> datetime:
    """Date ranges are in whole days, so a query window ends at the next UTC midnight."""
    return (datetime.now(tz=timezone.utc) + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)


def _fanout_marker(dataset_metadata, geostore_id: str, reset_generation: int, lower: datetime, upper: datetime,
                   *, force_fetch: bool = False) -> str:
    parts = [
        dataset_metadata.dataset,
        dataset_metadata.updated_on.isoformat(),
        geostore_id,
        str(reset_generation),
        lower.date().isoformat(),
        upper.date().isoformat(),
    ]
    if force_fetch:
        # Its own short-lived claims: a forced run is never skipped because a
        # scheduled run already did this window, only its own retries are.
        parts.append("force")
    return ":".join(parts)


async def _claim(integration_id: str, kind: str, marker: str, *, force_fetch: bool) -> str:
    """
    Claim a piece of fan-out work. Returns "claimed" when this run should start
    it, CLAIM_DONE when a run already started it, and CLAIM_IN_PROGRESS when a
    claim exists but the work isn't known to have started.
    """
    claimed = await state_manager.set_if_absent(
        integration_id, kind,
        ttl_seconds=FORCE_FETCH_TTL_SECONDS if force_fetch else CLAIM_TTL_SECONDS,
        source_id=marker,
        value=CLAIM_IN_PROGRESS,
    )
    if claimed:
        return "claimed"
    current = await state_manager.get_value(integration_id, kind, source_id=marker)
    return CLAIM_DONE if current == CLAIM_DONE else CLAIM_IN_PROGRESS


RUN_DATASETS = "dataset_for_run"


async def _dataset_for_run(integration_id: str, run_id, metadata):
    """
    The dataset version the first try of this pull_events run used. A
    redelivered command builds the same claims with it even after the dataset
    updated, so work that already went out isn't started again; the next
    scheduled run picks up the update.
    """
    if not run_id:
        return metadata
    source_id = f"{metadata.dataset}.{run_id}"
    try:
        if await state_manager.set_if_absent(
            integration_id, RUN_DATASETS, ttl_seconds=DONE_TTL_SECONDS, source_id=source_id, value=metadata.json(),
        ):
            return metadata
        pinned = await state_manager.get_value(integration_id, RUN_DATASETS, source_id=source_id)
        return type(metadata).parse_raw(pinned) if pinned else metadata
    except Exception:
        logger.exception(f"Could not read the dataset version for run {run_id} of integration {integration_id}")
        return metadata


async def _keep_claim(integration_id: str, kind: str, marker: str, *, force_fetch: bool):
    """The work started: mark the claim done and keep it until the next dataset update."""
    try:
        await state_manager.set_value(
            integration_id, kind, CLAIM_DONE,
            ttl_seconds=FORCE_FETCH_TTL_SECONDS if force_fetch else DONE_TTL_SECONDS,
            source_id=marker,
        )
    except Exception:
        # The work went out. A claim left in progress holds the dataset's
        # progress back until it lapses; the work is then started again.
        logger.exception(f"Could not mark fan-out claim {marker} done for integration {integration_id}")


async def _release_marker(integration_id: str, action_id: str, marker: str):
    """Forget a claim whose work didn't start, so the retry starts it."""
    try:
        await state_manager.delete_state(integration_id, action_id, source_id=marker)
    except Exception:
        # The original failure is what the runner reports; a claim left behind
        # only holds this work back until its short TTL lapses.
        logger.exception(f"Could not release fan-out claim {marker} for integration {integration_id}")


def _alert_key(event: dict) -> str:
    return hashlib.sha1(json.dumps(event, sort_keys=True, default=str).encode()).hexdigest()


async def send_alerts_once(transformed_data, integration_id: str, action_id: str, *, sent_marker: str,
                           raise_transient: bool = False, still_current=None) -> dict:
    """
    Send the alerts not yet sent under `sent_marker`, in batches, recording each
    batch once Gundi accepts it. A retry (a redelivered sub-action, or a pending
    batch job polled again) then sends only what didn't go through. A lock per
    `sent_marker` keeps two runs from sending the same alerts at the same time.

    `still_current`, an async callable, is checked before each batch: once it
    returns False (the saved area was cleared or replaced), the rest isn't sent
    and the result carries "skipped": "stale_area".

    Returns {"sent", "already_sent"}, plus "error" when a batch was rejected,
    and "not_sent" when a batch Gundi accepted couldn't be recorded: the send
    stops there, since retrying it would send that batch twice.
    With `raise_transient` (a sub-action PubSub can redeliver), a transient
    Gundi failure or a send already in progress raises so the run is retried,
    and a rejected batch doesn't stop the batches after it. Without it (a
    pending batch job, polled again later), the first failed batch stops the
    send and is reported in "error".
    """
    token = await state_manager.acquire_lock(
        integration_id, SEND_LOCKS, ttl_seconds=SEND_LOCK_TTL_SECONDS, source_id=sent_marker,
    )
    if token is None:
        msg = f"Alerts for {sent_marker} were already being sent by another run"
        if raise_transient:
            raise AlertsBeingSent(msg)
        return {"sent": 0, "already_sent": 0, "error": msg}
    try:
        return await _send_alerts_locked(
            transformed_data, integration_id, action_id, sent_marker=sent_marker, token=token,
            raise_transient=raise_transient, still_current=still_current,
        )
    finally:
        try:
            await state_manager.release_lock(integration_id, SEND_LOCKS, token, source_id=sent_marker)
        except Exception:
            # The lock lapses on its own TTL; until then a retry waits.
            logger.exception(f"Could not release the send lock {sent_marker} for integration {integration_id}")


async def _send_alerts_locked(transformed_data, integration_id: str, action_id: str, *, sent_marker: str, token: str,
                              raise_transient: bool, still_current) -> dict:
    # Read inside the lock, so it includes everything a run that held it before sent.
    already = await state_manager.get_set_members(integration_id, SENT_ALERTS, source_id=sent_marker)
    unsent = {}
    for event in transformed_data:
        key = _alert_key(event)
        if key not in already:
            unsent.setdefault(key, event)
    keys = list(unsent)
    result = {"sent": 0, "already_sent": len(transformed_data) - len(keys)}
    errors = []
    for i in range(0, len(keys), SEND_BATCH_SIZE):
        if still_current is not None and not await still_current():
            result["skipped"] = "stale_area"
            break
        if i and not await state_manager.extend_lock(
            integration_id, SEND_LOCKS, token, ttl_seconds=SEND_LOCK_TTL_SECONDS, source_id=sent_marker,
        ):
            # The lock lapsed and another run may hold it now: stop, so the two
            # don't send the same batches.
            msg = f"The send lock for {sent_marker} lapsed while sending"
            if raise_transient:
                raise AlertsBeingSent(msg)
            errors.append(msg)
            break
        batch = keys[i:i + SEND_BATCH_SIZE]
        response = await handle_transformed_data(
            [unsent[k] for k in batch], integration_id, action_id, raise_transient=raise_transient,
        )
        if isinstance(response, dict) and "error" in response:
            errors.append(response["error"])
            if raise_transient:
                # A rejection (transient failures raised above): later batches can still go through.
                continue
            break
        try:
            await state_manager.add_to_set(
                integration_id, SENT_ALERTS, batch, ttl_seconds=SENT_ALERTS_TTL_SECONDS, source_id=sent_marker,
            )
        except Exception:
            # Gundi has the batch but there's no record of it. Stop here and
            # report it outside "error", so nothing retries the send: a retry, or
            # a later batch failing and retrying the run, would send it again.
            result["sent"] += len(batch)
            result["not_sent"] = len(keys) - i - len(batch)
            logger.exception(
                f"Could not record {len(batch)} alerts Gundi accepted for integration {integration_id}, "
                f"so the other {result['not_sent']} weren't sent",
                extra={"needs_attention": True, "integration_id": integration_id, "sent_marker": sent_marker},
            )
            break
        result["sent"] += len(batch)
    if errors:
        result["error"] = "; ".join(errors)
    return result


def generate_date_pairs(lower_date, upper_date, interval=10):
    """
    Split [lower_date, upper_date] into chunks of at most `interval` days, newest first.

    GNW queries are inclusive on both ends (`alert__date >= lower AND <= upper`), so
    each chunk ends the day before the next newer one starts: no day is queried twice.
    """
    while upper_date >= lower_date:
        chunk_lower = max(lower_date, upper_date - timedelta(days=interval - 1))
        yield chunk_lower, upper_date
        upper_date = chunk_lower - timedelta(days=1)


async def action_get_nasa_viirs_fire_alerts(integration: Integration, action_config: GetFireAlertsDatasetAndGeostoresConfig):
    auth_config = get_auth_config(integration)
    dataapi = DataAPI(
        **auth_config.data_api_credentials()
    )

    fire_dataset_metadata = None
    fire_alerts_actions_triggered = 0
    fire_alerts_actions_already_sent = 0
    fire_alerts_actions_in_progress = 0

    # Use the geostore ID from AOI data
    geostore_ids = [action_config.aoi_data.attributes.geostore]
    fire_action_id = action_get_nasa_viirs_fire_alerts.__name__.replace("action_", "")
    if not await _work_is_current(str(integration.id), geostore_ids[0], action_config.reset_generation):
        return _stale_area_result(str(integration.id), fire_action_id, geostore_ids[0])

    # The window pull_events chose: a redelivery after midnight queries the same
    # days, so its claims match the first run's.
    end_date = action_config.window_end or _next_midnight()
    start_date = end_date - timedelta(days=action_config.pull_events_config.fire_lookback_days)

    fire_dataset_metadata = await _dataset_for_run(
        str(integration.id), action_config.run_id,
        await dataapi.get_dataset_metadata(DATASET_NASA_VIIRS_FIRE_ALERTS),
    )
    fire_dataset_status = await state_manager.get_state(
        str(integration.id),
        "pull_events",
        DATASET_NASA_VIIRS_FIRE_ALERTS
    )

    if fire_dataset_status:
        logger.info(f"Saved fire dataset status: {fire_dataset_status}")
        try:
            fire_dataset_status = DatasetStatus.parse_obj(fire_dataset_status)
        except ValidationError:
            logger.exception(
                f"Invalid fire dataset status: {fire_dataset_status}. Setting it from metadata..."
            )
            fire_dataset_status = DatasetStatus(
                dataset=fire_dataset_metadata.dataset,
                version=fire_dataset_metadata.version,
            )
    else:
        fire_dataset_status = DatasetStatus(
            dataset=fire_dataset_metadata.dataset,
            version=fire_dataset_metadata.version,
        )

    # If I've saved a status for this dataset, compare 'updated_on' timestamp to avoid redundant queries.
    if not action_config.pull_events_config.force_fetch and fire_dataset_status.latest_updated_on >= fire_dataset_metadata.updated_on:
        msg = f"No updates reported for dataset '{DATASET_NASA_VIIRS_FIRE_ALERTS}' so skipping nasa_viirs_fire_alerts queries"
        logger.info(
            msg,
            extra={
                "integration_id": str(integration.id),
                "integration_login": auth_config.login,
                "dataset_updated_on": fire_dataset_metadata.updated_on.isoformat(),
            },
        )
        await log_action_activity(
            integration_id=integration.id,
            action_id=action_get_nasa_viirs_fire_alerts.__name__.replace("action_", ""),
            level=LogLevel.INFO,
            title=msg,
            data={"dataset_updated_on": fire_dataset_metadata.updated_on.isoformat()}
        )
        fire_dataset_metadata = None

    # Check if the dataset is valid to trigger sub-actions
    if fire_dataset_metadata:
        for geostore_id in geostore_ids:
            for lower, upper in generate_date_pairs(start_date, end_date, interval=7):
                # Claim the chunk before triggering it: a redelivered command finds
                # the claim and skips it instead of fetching and posting it again.
                force_fetch = action_config.pull_events_config.force_fetch
                marker = _fanout_marker(
                    fire_dataset_metadata, geostore_id, action_config.reset_generation, lower, upper,
                    force_fetch=force_fetch,
                )
                claim = await _claim(str(integration.id), FIRE_FANOUT_MARKERS, marker, force_fetch=force_fetch)
                if claim == CLAIM_DONE:
                    logger.info(
                        f"Fire alerts for {lower.date()} to {upper.date()} were already requested for this dataset update; skipping.",
                        extra={"integration_id": str(integration.id), "geostore_id": geostore_id},
                    )
                    fire_alerts_actions_already_sent += 1
                    continue
                if claim == CLAIM_IN_PROGRESS:
                    logger.info(
                        f"Fire alerts for {lower.date()} to {upper.date()} are being requested by another run; "
                        "a later run checks them again.",
                        extra={"integration_id": str(integration.id), "geostore_id": geostore_id},
                    )
                    fire_alerts_actions_in_progress += 1
                    continue
                # Trigger "get_nasa_viirs_fire_alerts" sub-action
                config = GetNasaVIIRSFireAlertsForGeostoreID(
                    integration_id=str(integration.id),
                    geostore_id=geostore_id,
                    date_range=(lower, upper),
                    lowest_confidence=action_config.pull_events_config.fire_alerts_lowest_confidence,
                    dataset=fire_dataset_metadata,
                    reset_generation=action_config.reset_generation,
                )

                try:
                    await trigger_action(
                        integration.id,
                        action_get_nasa_viirs_fire_alerts_for_geostore_and_date_range.__name__.replace("action_", ""),
                        config=config
                    )
                except Exception:
                    await _release_marker(str(integration.id), FIRE_FANOUT_MARKERS, marker)
                    raise
                await _keep_claim(str(integration.id), FIRE_FANOUT_MARKERS, marker, force_fetch=force_fetch)
                fire_alerts_actions_triggered += 1

        # Save status for fire dataset
        fire_dataset_status = DatasetStatus(
            dataset=fire_dataset_metadata.dataset,
            version=fire_dataset_metadata.version,
            latest_updated_on=fire_dataset_metadata.updated_on
        )

        # A chunk still in progress keeps the dataset unprocessed, so a later run
        # requests it if the run holding it stopped before it went out.
        if not fire_alerts_actions_in_progress and await _work_is_current(
            str(integration.id), geostore_ids[0], action_config.reset_generation
        ):
            await state_manager.set_state(
                str(integration.id),
                "pull_events",
                fire_dataset_status.dict(),
                source_id=DATASET_NASA_VIIRS_FIRE_ALERTS
            )

    # Set tiered quiet period based on outcome
    if fire_alerts_actions_in_progress > 0:
        # Check back soon, once a stopped run's claim has lapsed
        quiet_minutes = random.randint(30, 60)
    elif fire_alerts_actions_triggered > 0 or fire_alerts_actions_already_sent > 0:
        # Work was done - long quiet period to rate limit expensive queries
        quiet_minutes = random.randint(120, 240)
    else:
        # No updates - short quiet period for frequent cheap metadata checks
        quiet_minutes = random.randint(30, 60)

    if await _work_is_current(str(integration.id), geostore_ids[0], action_config.reset_generation):
        await state_manager.set_quiet_period(
            str(integration.id), "fire_alerts", timedelta(minutes=quiet_minutes)
        )

    return {
        "fire_alerts_actions_triggered": fire_alerts_actions_triggered,
        "fire_alerts_actions_already_sent": fire_alerts_actions_already_sent,
        "fire_alerts_actions_in_progress": fire_alerts_actions_in_progress,
        "quiet_period_minutes": quiet_minutes
    }


async def action_get_gfw_integrated_alerts(integration: Integration, action_config: GetIntegratedAlertsDatasetAndGeostoresConfig):
    auth_config = get_auth_config(integration)
    dataapi = DataAPI(
        **auth_config.data_api_credentials()
    )

    result = {
        "jobs_polled": 0,
        "jobs_completed": 0,
        "jobs_pending": 0,
        "jobs_failed": 0,
        "batch_jobs_created": 0,
        "batch_jobs_already_created": 0,
        "batch_jobs_in_progress": 0,
        "batch_jobs_not_created": 0,
        "total_alerts_processed": 0
    }

    # Derive action ID from function name
    action_id = action_get_gfw_integrated_alerts.__name__.replace("action_", "")

    current_geostore = action_config.aoi_data.attributes.geostore
    if not await _work_is_current(str(integration.id), current_geostore, action_config.reset_generation):
        return _stale_area_result(str(integration.id), action_id, current_geostore)

    # Step 1: Poll any pending jobs from previous runs
    pending_jobs = await state_manager.get_pending_jobs(str(integration.id), action_id)
    
    for job_data in pending_jobs:
        if job_data.get("geostore_id") != current_geostore or job_data.get("reset_generation", 0) != action_config.reset_generation:
            # Queued for an area this connection no longer uses: drop it unsent.
            await state_manager.remove_pending_job(str(integration.id), action_id, job_data.get("job_id"))
            continue
        result["jobs_polled"] += 1
        job_id = job_data.get("job_id")
        job_link = job_data.get("job_link")
        
        try:
            job_status = await dataapi.get_job_status(job_link)
            
            # Job is ready when status is success/partial_success AND download_link is available
            if job_status.status in ("success", "partial_success") and job_status.download_link:
                # Log warning for partial success
                if job_status.status == "partial_success":
                    msg = f"Batch job {job_id} completed with partial success"
                    logger.warning(
                        msg,
                        extra={
                            "integration_id": str(integration.id),
                            "job_id": job_id,
                            "failed_geometries_link": str(job_status.failed_geometries_link) if job_status.failed_geometries_link else None
                        }
                    )
                    await log_action_activity(
                        integration_id=integration.id,
                        action_id=action_id,
                        level=LogLevel.WARNING,
                        title=msg,
                        data={"job_id": job_id, "failed_geometries_link": str(job_status.failed_geometries_link) if job_status.failed_geometries_link else None}
                    )
                
                # Download and process results
                try:
                    alerts_data = await dataapi.download_job_results(str(job_status.download_link))
                    
                    if alerts_data:
                        # Parse and transform alerts
                        integrated_alerts = [IntegratedAlert.parse_obj(alert) for alert in alerts_data]
                        transformed_data = [transform_integrated_alert(alert) for alert in integrated_alerts]
                        
                        if not await _work_is_current(str(integration.id), current_geostore, action_config.reset_generation):
                            # Cleared while this job was downloading: drop it unsent.
                            await state_manager.remove_pending_job(str(integration.id), action_id, job_id)
                            return _stale_area_result(str(integration.id), action_id, current_geostore)
                        # Recorded per job: a job kept pending after a failed send
                        # re-sends only the alerts Gundi didn't take.
                        send_result = await send_alerts_once(
                            transformed_data,
                            str(integration.id),
                            action_id,
                            sent_marker=f"job.{job_id}",
                            still_current=lambda: _work_is_current(
                                str(integration.id), current_geostore, action_config.reset_generation
                            ),
                        )
                        if send_result.get("skipped") == "stale_area":
                            # Cleared while this job was sending: drop the rest unsent.
                            await state_manager.remove_pending_job(str(integration.id), action_id, job_id)
                            return _stale_area_result(str(integration.id), action_id, current_geostore)
                        if isinstance(send_result, dict) and "error" in send_result:
                            # Keep the job pending so the next poll re-downloads and
                            # re-sends it (bounded by the pending-job TTL); removing it
                            # here would drop this batch of alerts for good.
                            result["jobs_pending"] += 1
                            logger.warning(
                                f"Send to Gundi failed for job {job_id}; leaving it pending for retry",
                                extra={"integration_id": str(integration.id), "job_id": job_id},
                            )
                            # Remember why, so that if the download link expires before a
                            # retry succeeds the final failure names the Gundi error.
                            await state_manager.add_pending_job(
                                str(integration.id), action_id,
                                {**job_data, "last_send_error": send_result["error"]},
                            )
                            continue
                        result["total_alerts_processed"] += len(integrated_alerts)
                        logger.info(f"Processed {len(integrated_alerts)} integrated alerts from job {job_id}")

                    result["jobs_completed"] += 1
                    await state_manager.remove_pending_job(str(integration.id), action_id, job_id)
                    
                except DownloadLinkExpiredException as e:
                    last_send_error = job_data.get("last_send_error")
                    msg = f"Batch job {job_id} download link expired"
                    if last_send_error:
                        msg += f" after a failed send to Gundi: {last_send_error}"
                    logger.error(
                        msg,
                        extra={
                            "integration_id": str(integration.id),
                            "job_id": job_id,
                            "error": str(e),
                            "last_send_error": last_send_error,
                        }
                    )
                    await log_action_activity(
                        integration_id=integration.id,
                        action_id=action_id,
                        level=LogLevel.ERROR,
                        title=msg,
                        data={"job_id": job_id, "error": str(e), "last_send_error": last_send_error}
                    )
                    result["jobs_failed"] += 1
                    await state_manager.remove_pending_job(str(integration.id), action_id, job_id)
                
            elif job_status.status == "failed":
                msg = f"Batch job {job_id} failed"
                logger.error(
                    msg,
                    extra={
                        "integration_id": str(integration.id),
                        "job_id": job_id,
                        "message": job_status.message
                    }
                )
                await log_action_activity(
                    integration_id=integration.id,
                    action_id=action_id,
                    level=LogLevel.ERROR,
                    title=msg,
                    data={"job_id": job_id, "message": job_status.message}
                )
                result["jobs_failed"] += 1
                await state_manager.remove_pending_job(str(integration.id), action_id, job_id)
                
            else:
                # Job is still pending (status is "pending" OR status is success/partial_success but no download_link yet)
                result["jobs_pending"] += 1
                if job_status.status in ("success", "partial_success"):
                    logger.info(f"Job {job_id} status is {job_status.status} but download_link not ready yet")
                else:
                    logger.info(f"Job {job_id} still pending with progress: {job_status.progress}")
                
        except AuthenticationError:
            # Our own Gundi OAuth failure: not a per-job problem. Let the runner classify it.
            raise
        except Exception as e:
            logger.exception(f"Error polling job {job_id}: {e}")

    # Step 2: Check if dataset has been updated and create new batch query
    # Use the geostore ID from AOI data
    geostore_ids = [action_config.aoi_data.attributes.geostore]

    # The window pull_events chose: a redelivery after midnight queries the same
    # days, so its claim matches the first run's.
    end_date = action_config.window_end or _next_midnight()
    start_date = end_date - timedelta(days=action_config.pull_events_config.integrated_alerts_lookback_days)

    integrated_dataset_metadata = await _dataset_for_run(
        str(integration.id), action_config.run_id,
        await dataapi.get_dataset_metadata(DATASET_GFW_INTEGRATED_ALERTS),
    )
    integrated_dataset_status = await state_manager.get_state(
        str(integration.id),
        "pull_events",
        DATASET_GFW_INTEGRATED_ALERTS
    )

    if integrated_dataset_status:
        logger.info(f"Saved integrated dataset status: {integrated_dataset_status}")
        try:
            integrated_dataset_status = DatasetStatus.parse_obj(integrated_dataset_status)
        except ValidationError:
            logger.exception(
                f"Invalid integrated dataset status: {integrated_dataset_status}. Setting it from metadata..."
            )
            integrated_dataset_status = DatasetStatus(
                dataset=integrated_dataset_metadata.dataset,
                version=integrated_dataset_metadata.version,
            )
    else:
        integrated_dataset_status = DatasetStatus(
            dataset=integrated_dataset_metadata.dataset,
            version=integrated_dataset_metadata.version,
        )

    # Check if dataset has been updated
    dataset_updated = action_config.pull_events_config.force_fetch or integrated_dataset_status.latest_updated_on < integrated_dataset_metadata.updated_on

    if not dataset_updated:
        msg = f"No updates reported for dataset '{DATASET_GFW_INTEGRATED_ALERTS}' so skipping new batch query"
        logger.info(
            msg,
            extra={
                "integration_id": str(integration.id),
                "integration_login": auth_config.login,
                "dataset_updated_on": integrated_dataset_metadata.updated_on.isoformat(),
            },
        )
        await log_action_activity(
            integration_id=integration.id,
            action_id=action_id,
            level=LogLevel.INFO,
            title=msg,
            data={"dataset_updated_on": integrated_dataset_metadata.updated_on.isoformat()}
        )
    else:
        # Create batch query for the full lookback period
        for geostore_id in geostore_ids:
            # Claim the window before creating its batch job: a redelivered command
            # finds the claim and doesn't create a second job for the same data.
            force_fetch = action_config.pull_events_config.force_fetch
            marker = _fanout_marker(
                integrated_dataset_metadata, geostore_id, action_config.reset_generation, start_date, end_date,
                force_fetch=force_fetch,
            )
            claim = await _claim(str(integration.id), INTEGRATED_FANOUT_MARKERS, marker, force_fetch=force_fetch)
            if claim == CLAIM_DONE:
                logger.info(
                    f"A batch job for {start_date.date()} to {end_date.date()} was already created for this dataset update; skipping.",
                    extra={"integration_id": str(integration.id), "geostore_id": geostore_id},
                )
                result["batch_jobs_already_created"] += 1
                continue
            if claim == CLAIM_IN_PROGRESS:
                logger.info(
                    f"A batch job for {start_date.date()} to {end_date.date()} is being created by another run; "
                    "a later run checks it again.",
                    extra={"integration_id": str(integration.id), "geostore_id": geostore_id},
                )
                result["batch_jobs_in_progress"] += 1
                continue
            job_saved = False
            try:
                async with sema:
                    batch_result = await dataapi.query_batch_gfw_integrated_alerts(
                        geostore_id=geostore_id,
                        date_range=(start_date, end_date),
                        lowest_confidence=action_config.pull_events_config.integrated_alerts_lowest_confidence,
                        semaphore=sema
                    )
                
                if batch_result:
                    job_response = JobResponse.parse_obj(batch_result)
                    
                    # Store job in pending jobs cache
                    job_data = {
                        "job_id": job_response.data.job_id,
                        "job_link": str(job_response.data.job_link),
                        "geostore_id": geostore_id,
                        "reset_generation": action_config.reset_generation,
                        "date_range_start": start_date.isoformat(),
                        "date_range_end": end_date.isoformat(),
                        "created_at": datetime.now(tz=timezone.utc).isoformat()
                    }
                    await state_manager.add_pending_job(str(integration.id), action_id, job_data)
                    job_saved = True
                    await _keep_claim(str(integration.id), INTEGRATED_FANOUT_MARKERS, marker, force_fetch=force_fetch)
                    result["batch_jobs_created"] += 1
                    
                    logger.info(
                        f"Created batch job {job_response.data.job_id} for geostore {geostore_id}",
                        extra={
                            "integration_id": str(integration.id),
                            "job_id": job_response.data.job_id,
                            "geostore_id": geostore_id
                        }
                    )
                    
            except Exception as e:
                logger.exception(f"Error creating batch query for geostore {geostore_id}: {e}")
            finally:
                # No saved job means nothing will poll it (a job created but never
                # saved is never downloaded), so let the next run create one.
                if not job_saved:
                    result["batch_jobs_not_created"] += 1
                    await _release_marker(str(integration.id), INTEGRATED_FANOUT_MARKERS, marker)

        # Save status for integrated alerts dataset
        integrated_dataset_status = DatasetStatus(
            dataset=integrated_dataset_metadata.dataset,
            version=integrated_dataset_metadata.version,
            latest_updated_on=integrated_dataset_metadata.updated_on
        )

        # A job that wasn't created, or that another run is still creating, keeps
        # the dataset unprocessed, so a later run creates it.
        unresolved = result["batch_jobs_in_progress"] + result["batch_jobs_not_created"]
        if not unresolved and await _work_is_current(
            str(integration.id), current_geostore, action_config.reset_generation
        ):
            await state_manager.set_state(
                str(integration.id),
                "pull_events",
                integrated_dataset_status.dict(),
                source_id=DATASET_GFW_INTEGRATED_ALERTS
            )

    # Set tiered quiet period based on outcome
    if result["jobs_pending"] > 0:
        # Jobs still processing - very short quiet period to poll frequently
        quiet_minutes = 0
    elif result["batch_jobs_in_progress"] > 0 or result["batch_jobs_not_created"] > 0:
        # Check back soon, to create the job that isn't there yet
        quiet_minutes = random.randint(30, 60)
    elif result["batch_jobs_created"] > 0 or result["batch_jobs_already_created"] > 0 or result["jobs_completed"] > 0:
        # Work was done - long quiet period to rate limit expensive operations
        quiet_minutes = random.randint(240, 720)
    else:
        # No updates, no pending jobs - short quiet period for frequent cheap metadata checks
        quiet_minutes = random.randint(30, 60)

    if await _work_is_current(str(integration.id), current_geostore, action_config.reset_generation):
        await state_manager.set_quiet_period(
            str(integration.id), "integrated_alerts", timedelta(minutes=quiet_minutes)
        )
    
    result["quiet_period_minutes"] = quiet_minutes
    return result


# DEPRECATED: This function is kept for backwards compatibility with any pending sub-actions.
# New integrated alerts use the batch query approach in action_get_gfw_integrated_alerts.
async def action_get_gfw_integrated_alerts_for_date_range(
        integration:Integration,
        action_config: GetIntegratedAlertsForGeostoreID
):
    total_alerts = 0
    auth_config = get_auth_config(integration)
    dataapi = DataAPI(
        **auth_config.data_api_credentials()
    )

    integrated_alerts = await dataapi.get_gfw_integrated_alerts(
        geostore_id=action_config.geostore_id,
        date_range=(action_config.date_range[0], action_config.date_range[1]),
        lowest_confidence=action_config.lowest_confidence,
        semaphore=sema
    )

    if integrated_alerts and not await _work_is_current(str(integration.id), action_config.geostore_id, action_config.reset_generation):
        return _stale_area_result(str(integration.id), "get_gfw_integrated_alerts_for_date_range", action_config.geostore_id)
    if integrated_alerts:
        logger.info(f"Integrated alerts pulled with success.")
        transformed_data = [transform_integrated_alert(alert) for alert in integrated_alerts]
        send_result = await send_alerts_once(
            transformed_data,
            str(integration.id),
            "pull_events",
            sent_marker=_fanout_marker(
                action_config.dataset, action_config.geostore_id, action_config.reset_generation,
                action_config.date_range[0], action_config.date_range[1],
            ),
            raise_transient=True,
            still_current=lambda: _work_is_current(
                str(integration.id), action_config.geostore_id, action_config.reset_generation
            ),
        )
        if send_result.get("skipped") == "stale_area":
            return _stale_area_result(
                str(integration.id), "get_gfw_integrated_alerts_for_date_range", action_config.geostore_id
            )
        total_alerts += len(integrated_alerts)

    dataset_status = DatasetStatus(
        dataset=action_config.dataset.dataset,
        version=action_config.dataset.version,
        latest_updated_on=action_config.dataset.updated_on
    )

    result = {"dataset": DATASET_GFW_INTEGRATED_ALERTS, "response": dataset_status.dict(), "total_alerts": total_alerts}
    if integrated_alerts:
        result.update(send_result)
    return result

async def action_get_nasa_viirs_fire_alerts_for_geostore_and_date_range(
        integration: Integration,
        action_config: GetNasaVIIRSFireAlertsForGeostoreID
):
    total_alerts = 0
    auth_config = get_auth_config(integration)
    dataapi = DataAPI(
        **auth_config.data_api_credentials()
    )
    fire_alerts = await dataapi.get_nasa_viirs_fire_alerts(
        geostore_id=action_config.geostore_id,
        date_range=(action_config.date_range[0], action_config.date_range[1]),
        lowest_confidence=action_config.lowest_confidence,
        semaphore=sema
    )

    if fire_alerts and not await _work_is_current(str(integration.id), action_config.geostore_id, action_config.reset_generation):
        return _stale_area_result(str(integration.id), "get_nasa_viirs_fire_alerts_for_geostore_and_date_range", action_config.geostore_id)
    if fire_alerts:
        logger.info(f"Total fire alerts fetched: {len(fire_alerts)}")
        transformed_data = [transform_fire_alert(alert) for alert in fire_alerts]
        # A transient Gundi failure fails the run, and the redelivered run sends
        # only the alerts that didn't go through. A rejection is logged, not retried.
        send_result = await send_alerts_once(
            transformed_data,
            str(integration.id),
            "pull_events",
            sent_marker=_fanout_marker(
                action_config.dataset, action_config.geostore_id, action_config.reset_generation,
                action_config.date_range[0], action_config.date_range[1],
            ),
            raise_transient=True,
            still_current=lambda: _work_is_current(
                str(integration.id), action_config.geostore_id, action_config.reset_generation
            ),
        )
        if send_result.get("skipped") == "stale_area":
            return _stale_area_result(
                str(integration.id), "get_nasa_viirs_fire_alerts_for_geostore_and_date_range", action_config.geostore_id
            )
        total_alerts += len(fire_alerts)

    dataset_status = DatasetStatus(
        dataset=action_config.dataset.dataset,
        version=action_config.dataset.version,
        latest_updated_on=action_config.dataset.updated_on
    )

    result = {"dataset": DATASET_NASA_VIIRS_FIRE_ALERTS, "response": dataset_status.dict(), "total_alerts": total_alerts}
    if fire_alerts:
        result.update(send_result)
    return result




# --- Diagnostics: sample what GFW has vs. what this connection sends ----------

async def _feed_pipeline_state(integration_id, dataapi, *, dataset, quiet_period_key, pending_jobs_action_id=None, use_state=True):
    """Read the non-confidence reasons a feed may look empty: dataset freshness, quiet period, pending jobs."""
    state = {}
    errors = []
    try:
        metadata = await dataapi.get_dataset_metadata(dataset)
        if metadata is None:
            raise ValueError(f"GNW returned no metadata for dataset '{dataset}'")
        state["dataset_updated_on"] = metadata.updated_on.isoformat()
    except Exception as e:
        state["dataset_updated_on"] = None
        errors.append(f"dataset metadata unavailable: {e}")
    if not use_state:
        if errors:
            state["state_errors"] = errors
        return state
    try:
        saved = await state_manager.get_state(integration_id, "pull_events", dataset)
        state["last_processed_dataset_update"] = (
            DatasetStatus.parse_obj(saved).latest_updated_on.isoformat() if saved else None
        )
        state["quiet_period_active"] = bool(await state_manager.is_quiet_period(integration_id, quiet_period_key))
        if pending_jobs_action_id:
            state["pending_jobs"] = len(await state_manager.get_pending_jobs(integration_id, pending_jobs_action_id))
    except Exception as e:
        errors.append(f"integration state unavailable: {e}")
    if errors:
        state["state_errors"] = errors
    return state


async def _disabled_feed():
    return {"enabled": False}


async def _sample_feed(integration_id, dataapi, *, dataset, days, end_date, chunk_days, query,
                       confidence_of, confidence_order, lowest_confidence, sample_size,
                       quiet_period_key, pending_jobs_action_id=None, use_state=True):
    """Query one feed over `days` (no confidence filter), summarize it, and attach pipeline state."""
    feed = {"enabled": True, "dataset": dataset, "lookback_days": days}
    try:
        chunks = await asyncio.gather(*(
            query((lower, upper))
            for lower, upper in generate_date_pairs(end_date - timedelta(days=days), end_date, interval=chunk_days)
        ))
        # Chunks don't share a day; dedupe anyway so a repeated record is counted once.
        alerts = unique_alerts([a for chunk in chunks for a in chunk], confidence_of=confidence_of)
        feed.update(summarize_by_confidence(
            alerts,
            confidence_of=confidence_of,
            confidence_order=confidence_order,
            lowest_confidence=lowest_confidence,
            sample_size=sample_size,
        ))
    except Exception as e:
        logger.exception(f"sample_data: {dataset} query failed for {integration_id}: {e}")
        feed["error"] = str(e)
    feed.update(await _feed_pipeline_state(
        integration_id, dataapi,
        dataset=dataset,
        quiet_period_key=quiet_period_key,
        pending_jobs_action_id=pending_jobs_action_id,
        use_state=use_state,
    ))
    return feed


def _feed_message(label, feed):
    if not feed.get("enabled", True):
        return f"{label}: disabled"
    if "error" in feed:
        return f"{label}: query failed ({feed['error']})"
    return (
        f"{label}: {feed['available_total']} available in last {feed['lookback_days']} days, "
        f"{feed['sent_total']} pass '{feed['lowest_confidence']}'"
    )


async def sample_integration_data(
        integration: Integration,
        action_config: SampleDataConfig,
        dataapi: DataAPI = None,
        use_state: bool = True,
) -> dict:
    """
    Core of the sample_data diagnostic. Free of activity logging so the CLI can call it too.

    :param use_state: read Redis-backed state (AOI cache, quiet periods, pending jobs).
        Set False when running outside the service (e.g. the CLI) without Redis.
    """
    integration_id = str(integration.id)

    try:
        pull_config = get_pull_events_config(integration)
        auth_config = get_auth_config(integration)
    except (ConfigurationNotFound, ConfigurationValidationError) as e:
        return {"error": str(e)}

    try:
        dataapi = dataapi or DataAPI(**auth_config.data_api_credentials())
    except IntegrationConfigurationError as e:
        return {"error": str(e)}

    # Resolve the AOI the same way pull_events does: cache first, then the share link.
    aoi_data = None
    if use_state:
        try:
            cached = await state_manager.get_aoi_data(integration_id)
            if cached:
                aoi_data = AOIData.parse_obj(cached)
        except Exception as e:
            logger.warning(f"Could not read cached AOI data for {integration_id}: {e}")
    if not aoi_data:
        try:
            check = await check_share_link(dataapi, pull_config.gfw_share_link_url)
        except Exception as e:
            return {"error": f"Failed to fetch AOI data for {pull_config.gfw_share_link_url}: {e}"}
        if not check.valid:
            return {"error": check.message, "aoi_id": check.aoi_id}
        aoi_data = check.aoi_data

    geostore_id = aoi_data.attributes.geostore
    if not geostore_id:
        return {"error": f"No Geostore associated with AOI {aoi_data.id}.", "aoi_id": aoi_data.id}

    # Authenticate once before the feeds fan out: the client's auth header is
    # an async generator, and concurrent first calls would contend for it.
    try:
        await dataapi.get_a_valid_api_key()
    except Exception as e:
        return {"error": f"Could not authenticate with Global Nature Watch Data API: {e}", "aoi_id": aoi_data.id}

    # Match pull_events: whole days, ending at the next UTC midnight.
    end_date = (datetime.now(tz=timezone.utc) + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)

    result = {
        "aoi_id": aoi_data.id,
        "aoi_name": aoi_data.attributes.name,
        "geostore_id": geostore_id,
        "sampled_at": datetime.now(tz=timezone.utc).isoformat(),
    }

    async def fire_feed():
        return await _sample_feed(
            integration_id, dataapi,
            dataset=DATASET_NASA_VIIRS_FIRE_ALERTS,
            days=action_config.lookback_days or pull_config.fire_lookback_days,
            end_date=end_date,
            chunk_days=7,
            query=lambda date_range: dataapi.sample_alerts(
                dataset=DATASET_NASA_VIIRS_FIRE_ALERTS,
                geostore_id=geostore_id,
                date_range=date_range,
                semaphore=sema,
            ),
            confidence_of=fire_alert_confidence,
            confidence_order=NasaViirsFireAlertConfidenceEnumOrder,
            lowest_confidence=pull_config.fire_alerts_lowest_confidence,
            sample_size=action_config.sample_size,
            quiet_period_key="fire_alerts",
            use_state=use_state,
        )

    async def integrated_feed():
        return await _sample_feed(
            integration_id, dataapi,
            dataset=DATASET_GFW_INTEGRATED_ALERTS,
            days=action_config.lookback_days or pull_config.integrated_alerts_lookback_days,
            end_date=end_date,
            chunk_days=10,
            query=lambda date_range: dataapi.sample_alerts(
                dataset=DATASET_GFW_INTEGRATED_ALERTS,
                geostore_id=geostore_id,
                date_range=date_range,
                semaphore=sema,
            ),
            confidence_of=integrated_alert_confidence,
            confidence_order=IntegratedAlertsConfidenceEnumOrder,
            lowest_confidence=pull_config.integrated_alerts_lowest_confidence,
            sample_size=action_config.sample_size,
            quiet_period_key="integrated_alerts",
            pending_jobs_action_id=action_get_gfw_integrated_alerts.__name__.replace("action_", ""),
            use_state=use_state,
        )

    # Both feeds, and the date chunks within each, run concurrently; `sema`
    # inside the client still caps the requests in flight against GFW.
    result["fire_alerts"], result["integrated_alerts"] = await asyncio.gather(
        fire_feed() if pull_config.include_fire_alerts else _disabled_feed(),
        integrated_feed() if pull_config.include_integrated_alerts else _disabled_feed(),
    )

    result["message"] = ". ".join([
        _feed_message("Fire alerts", result["fire_alerts"]),
        _feed_message("Integrated alerts", result["integrated_alerts"]),
    ]) + "."
    return result


@action_title("Preview Alerts in the Area")
@activity_logger(on_completion=False)  # the entry below is the completion record
async def action_sample_data(integration: Integration, action_config: SampleDataConfig):
    """
    Diagnostic: show what GNW has in this connection's AOI and which records the
    current settings let through. Run it from the portal when a user reports missing data.
    """
    result = await sample_integration_data(integration, action_config)
    if "error" in result:
        level = LogLevel.ERROR
    elif any("error" in result.get(feed, {}) for feed in ("fire_alerts", "integrated_alerts")):
        level = LogLevel.WARNING
    else:
        level = LogLevel.INFO
    await log_action_activity(
        integration_id=integration.id,
        action_id=action_sample_data.__name__.replace("action_", ""),
        level=level,
        title=result.get("message") or result["error"],
        data=result,
    )
    return result


async def reset_saved_area(integration_id: str) -> dict:
    """
    Forget the saved area and everything tied to it: the cached area, the wait
    between queries for each feed, the last dataset update each feed has seen,
    and integrated-alert jobs still queued for it.
    """
    # First, so work already queued stops before it sends or saves anything.
    await state_manager.bump_reset_generation(integration_id)
    cleared = await state_manager.delete_aoi_data(integration_id)
    for feed in ("fire_alerts", "integrated_alerts"):
        await state_manager.set_quiet_period(integration_id, feed, 0)
    for dataset in (DATASET_NASA_VIIRS_FIRE_ALERTS, DATASET_GFW_INTEGRATED_ALERTS):
        await state_manager.delete_state(integration_id, "pull_events", source_id=dataset)
    jobs_action_id = action_get_gfw_integrated_alerts.__name__.replace("action_", "")
    pending_jobs = await state_manager.get_pending_jobs(integration_id, jobs_action_id)
    for job in pending_jobs:
        await state_manager.remove_pending_job(integration_id, jobs_action_id, job["job_id"])
    return {"cleared": cleared, "pending_jobs_removed": len(pending_jobs)}


@action_title("Check Share Link")
async def action_check_share_link(integration: Integration, action_config: CheckShareLinkConfig):
    """
    Say whether a share link points to a saved area this integration can watch,
    and what to do when it doesn't. Checks the given link, or the route's saved one.
    Runs on a route that isn't saved yet too, so the portal can check a link as it's typed.
    """
    share_link = action_config.gfw_share_link_url
    if not share_link:
        try:
            share_link = str(get_pull_events_config(integration).gfw_share_link_url)
        except (ConfigurationNotFound, ConfigurationValidationError):
            return {"valid": False, "message": "There's no share link to check yet. Paste the share link of an area saved under My Areas in Global Nature Watch."}
    try:
        auth_config = get_auth_config(integration)
    except ConfigurationNotFound:
        auth_config = AuthenticateConfig()  # not set up yet: the account Gundi provides
    try:
        dataapi = DataAPI(**auth_config.data_api_credentials())
    except IntegrationConfigurationError as e:
        return {"valid": False, "message": str(e)}
    check = await check_share_link(dataapi, share_link)
    return check.dict(exclude={"aoi_data"})


@action_title("Clear Saved Area of Interest")
@activity_logger(on_completion=False)  # the entry below is the completion record
async def action_clear_cache(integration: Integration, action_config: ClearCacheConfig):
    """
    Forget what this connection has saved about its area of interest, so the next
    run reads it again from the current share link and account and queries it
    straight away. Run it from the portal after changing either one.

    Clears the cached area (kept for 7 days), the wait between queries for each
    feed, the last dataset update each feed has seen, and integrated-alert jobs
    still queued for the old area.
    """
    reset = await reset_saved_area(str(integration.id))
    cleared = reset["cleared"]
    pending_jobs_removed = reset["pending_jobs_removed"]

    message = (
        "Cleared the saved area of interest. The next run reads it again from the share link"
        if cleared else
        "There was no saved area of interest to clear. The next run reads it from the share link"
    ) + " and fetches the alerts in the lookback days again."
    await log_action_activity(
        integration_id=integration.id,
        action_id=action_clear_cache.__name__.replace("action_", ""),
        level=LogLevel.INFO,
        title=message,
        data={"cleared": cleared, "pending_jobs_removed": pending_jobs_removed},
    )
    return {"cleared": cleared, "pending_jobs_removed": pending_jobs_removed, "message": message}
