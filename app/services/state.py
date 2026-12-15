import json
import logging
import uuid
import stamina
import redis.asyncio as redis
from datetime import timedelta
from app import settings
from .activity_logger import ephemeral_run
from .retry_policies import REDIS_RETRY

logger = logging.getLogger(__name__)


def _skip_on_ephemeral_run(op: str, integration_id: str, action_id: str) -> bool:
    """Ephemeral runs get a fresh synthetic integration id and no TTL on state
    keys, so any write would be a permanent orphan. Every mutating method
    no-ops behind this, with a log line: a handler that writes then reads in
    the same run sees {} and fails in a way that looks unrelated otherwise."""
    if not ephemeral_run.get():
        return False
    logger.debug(
        f"Skipping {op} for action '{action_id}' on ephemeral integration '{integration_id}': "
        "state is not persisted on the ephemeral path."
    )
    return True


class IntegrationStateManager:

    def __init__(self, **kwargs):
        host = kwargs.get("host", settings.REDIS_HOST)
        port = kwargs.get("port", settings.REDIS_PORT)
        db = kwargs.get("db", settings.REDIS_STATE_DB)
        self.db_client = redis.Redis(host=host, port=port, db=db)

    async def get_state(self, integration_id: str, action_id: str, source_id: str = "no-source") -> dict:
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                json_value = await self.db_client.get(f"integration_state.{integration_id}.{action_id}.{source_id}")
        value = json.loads(json_value) if json_value else {}
        return value

    async def set_state(self, integration_id: str, action_id: str, state: dict, source_id: str = "no-source"):
        if _skip_on_ephemeral_run("set_state", integration_id, action_id):
            return
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                await self.db_client.set(
                    f"integration_state.{integration_id}.{action_id}.{source_id}",
                    json.dumps(state, default=str)
                )

    async def set_if_absent(
        self, integration_id: str, action_id: str, *, ttl_seconds: int, source_id: str = "no-source",
        value: str = "1",
    ) -> bool:
        """Atomically set a key only if it does not already exist, with a TTL.

        Returns True if the key was set by this call (i.e. the caller is the
        first within the TTL window), or False if it already existed. Useful
        for rate-limiting/throttling repeated events: the first caller in each
        window gets True, the rest get False until the key expires. On the
        ephemeral path nothing is written and the answer is False, so a
        throttling caller treats the window as already taken.
        """
        if _skip_on_ephemeral_run("set_if_absent", integration_id, action_id):
            return False
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                was_set = await self.db_client.set(
                    f"integration_state.{integration_id}.{action_id}.{source_id}",
                    value,
                    ex=ttl_seconds,
                    nx=True,
                )
        return bool(was_set)

    async def set_value(
        self, integration_id: str, action_id: str, value: str, *, ttl_seconds: int, source_id: str = "no-source"
    ):
        """Set a plain string value with a TTL, replacing what was there."""
        if _skip_on_ephemeral_run("set_value", integration_id, action_id):
            return
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                await self.db_client.set(
                    f"integration_state.{integration_id}.{action_id}.{source_id}", value, ex=ttl_seconds
                )

    async def get_value(self, integration_id: str, action_id: str, source_id: str = "no-source"):
        """The plain string value of a key, or None when it is gone."""
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                value = await self.db_client.get(f"integration_state.{integration_id}.{action_id}.{source_id}")
        return value.decode() if isinstance(value, bytes) else value

    # A lock only its owner can extend or release: the value is a random token
    # and both checks compare it inside Redis, so a run whose lock lapsed can't
    # release or extend the lock another run took since.
    _EXTEND_IF_OWNER = (
        "if redis.call('get', KEYS[1]) == ARGV[1] then "
        "return redis.call('expire', KEYS[1], ARGV[2]) else return 0 end"
    )
    _RELEASE_IF_OWNER = (
        "if redis.call('get', KEYS[1]) == ARGV[1] then "
        "return redis.call('del', KEYS[1]) else return 0 end"
    )

    async def acquire_lock(
        self, integration_id: str, action_id: str, *, ttl_seconds: int, source_id: str = "no-source"
    ):
        """Take the lock and return its token, or None when another run holds it.
        Ephemeral runs write nothing and always get a token."""
        token = uuid.uuid4().hex
        if _skip_on_ephemeral_run("acquire_lock", integration_id, action_id):
            return token
        taken = await self.set_if_absent(
            integration_id, action_id, ttl_seconds=ttl_seconds, source_id=source_id, value=token,
        )
        return token if taken else None

    async def extend_lock(
        self, integration_id: str, action_id: str, token: str, *, ttl_seconds: int, source_id: str = "no-source"
    ) -> bool:
        """Restart the lock's TTL. False when the lock is no longer this token's."""
        if _skip_on_ephemeral_run("extend_lock", integration_id, action_id):
            return True
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                extended = await self.db_client.eval(
                    self._EXTEND_IF_OWNER, 1,
                    f"integration_state.{integration_id}.{action_id}.{source_id}", token, ttl_seconds,
                )
        return bool(extended)

    async def release_lock(self, integration_id: str, action_id: str, token: str, source_id: str = "no-source"):
        """Release the lock if this token still holds it."""
        if _skip_on_ephemeral_run("release_lock", integration_id, action_id):
            return
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                await self.db_client.eval(
                    self._RELEASE_IF_OWNER, 1, f"integration_state.{integration_id}.{action_id}.{source_id}", token,
                )

    async def delete_state(self, integration_id: str, action_id: str, source_id: str = "no-source"):
        if _skip_on_ephemeral_run("delete_state", integration_id, action_id):
            return
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                await self.db_client.delete(
                    f"integration_state.{integration_id}.{action_id}.{source_id}"
                )

    async def add_to_set(
        self, integration_id: str, action_id: str, members, *, ttl_seconds: int, source_id: str = "no-source"
    ):
        """Add members to a Redis set and (re)start its TTL, in one transaction."""
        members = list(members)
        if not members or _skip_on_ephemeral_run("add_to_set", integration_id, action_id):
            return
        key = f"integration_state.{integration_id}.{action_id}.{source_id}"
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                pipe = self.db_client.pipeline(transaction=True)
                pipe.sadd(key, *members)
                pipe.expire(key, ttl_seconds)
                await pipe.execute()

    async def get_set_members(self, integration_id: str, action_id: str, source_id: str = "no-source") -> set:
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                members = await self.db_client.smembers(f"integration_state.{integration_id}.{action_id}.{source_id}")
        return {m.decode() if isinstance(m, bytes) else m for m in members}

    async def set_quiet_period(self, integration_id: str, action_id:str, quiet_period: int | timedelta):
        if _skip_on_ephemeral_run("set_quiet_period", integration_id, action_id):
            return
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                if quiet_period: # handle both int and timedelta
                    await self.db_client.setex(
                        f"integration_state.{integration_id}.{action_id}.quiet_period", quiet_period, 1)
                else:
                    await self.db_client.delete(
                        f"integration_state.{integration_id}.{action_id}.quiet_period"
                    )

    async def is_quiet_period(self, integration_id: str, action_id: str):
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                val = await self.db_client.exists(
                    f"integration_state.{integration_id}.{action_id}.quiet_period",
                )
                return val

    # Default TTL for cached AOI data: 7 days
    DEFAULT_AOI_DATA_TTL_SECONDS = 86400 * 7

    async def set_aoi_data(self, integration_id: str, aoi_data: dict, ttl_seconds: int = None):
        """
        Cache AOI data for an integration.
        
        This provides resilience if the GFW API is temporarily unavailable.
        """
        if _skip_on_ephemeral_run("set_aoi_data", integration_id, "aoi_data"):
            return
        ttl = ttl_seconds or self.DEFAULT_AOI_DATA_TTL_SECONDS
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                await self.db_client.setex(
                    f"integration_state.{integration_id}.aoi_data",
                    ttl,
                    json.dumps(aoi_data, default=str)
                )

    async def get_aoi_data(self, integration_id: str) -> dict | None:
        """
        Retrieve cached AOI data for an integration.
        
        Returns None if no cached data exists.
        """
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                data = await self.db_client.get(f"integration_state.{integration_id}.aoi_data")
        if data:
            return json.loads(data)
        return None

    def _reset_generation_key(self, integration_id: str) -> str:
        return f"integration_state.{integration_id}.reset_generation"

    async def get_reset_generation(self, integration_id: str) -> int:
        """
        How many times Clear Saved Area of Interest ran for an integration. Queued
        work carries the value it was dispatched with and stops if it changed.
        """
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                value = await self.db_client.get(self._reset_generation_key(integration_id))
        return int(value) if value else 0

    async def bump_reset_generation(self, integration_id: str) -> int:
        """Start a new generation, so work queued before it is treated as stale."""
        if _skip_on_ephemeral_run("bump_reset_generation", integration_id, "reset_generation"):
            return 0
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                return int(await self.db_client.incr(self._reset_generation_key(integration_id)))

    async def delete_aoi_data(self, integration_id: str) -> bool:
        """
        Forget the cached AOI data for an integration, so the next run reads it
        again from the share link. Returns whether anything was cached.
        """
        if _skip_on_ephemeral_run("delete_aoi_data", integration_id, "aoi_data"):
            return False
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                deleted = await self.db_client.delete(f"integration_state.{integration_id}.aoi_data")
        return bool(deleted)

    # Default TTL for pending jobs: 24 hours
    # Jobs should complete well within this time, and expired jobs will be cleaned up automatically
    DEFAULT_JOB_TTL_SECONDS = 86400  # 24 hours

    def _pending_job_key(self, integration_id: str, action_id: str, job_id: str) -> str:
        """Get the Redis key for a pending job's data."""
        return f"integration_state.{integration_id}.{action_id}.pending_job.{job_id}"

    def _pending_jobs_set_key(self, integration_id: str, action_id: str) -> str:
        """Get the Redis key for the set of pending job IDs."""
        return f"integration_state.{integration_id}.{action_id}.pending_job_ids"

    async def add_pending_job(self, integration_id: str, action_id: str, job_data: dict, ttl_seconds: int = None):
        """
        Store a pending job in the cache.
        
        Stores job data in an individual key with TTL, and tracks the job ID in a set.
        job_data should include job_id, job_link, and any other relevant metadata.
        The job data will automatically expire after ttl_seconds (default 24 hours).
        """
        job_id = job_data.get("job_id")
        if not job_id:
            raise ValueError("job_data must include a 'job_id' field")
        if _skip_on_ephemeral_run("add_pending_job", integration_id, action_id):
            return
        
        ttl = ttl_seconds or self.DEFAULT_JOB_TTL_SECONDS
        job_key = self._pending_job_key(integration_id, action_id, job_id)
        set_key = self._pending_jobs_set_key(integration_id, action_id)
        
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                # Use a transactional pipeline so both operations succeed or fail together
                pipe = self.db_client.pipeline(transaction=True)
                # Store job data with TTL
                pipe.setex(
                    job_key,
                    ttl,
                    json.dumps(job_data, default=str)
                )
                # Add job ID to tracking set
                pipe.sadd(set_key, job_id)
                # Execute both commands atomically
                await pipe.execute()

    async def get_pending_jobs(self, integration_id: str, action_id: str) -> list:
        """
        Retrieve all pending jobs for an integration/action.
        
        Gets job IDs from the tracking set, then looks up each job's data.
        If a job's data has expired (key doesn't exist), removes it from the set.
        Returns a list of job_data dicts.
        """
        set_key = self._pending_jobs_set_key(integration_id, action_id)
        jobs = []
        expired_job_ids = []
        
        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                # Get all job IDs from the set
                job_ids = await self.db_client.smembers(set_key)
        
        if not job_ids:
            return []
        
        # Look up each job's data
        for job_id in job_ids:
            job_id_str = job_id.decode('utf8') if isinstance(job_id, bytes) else job_id
            job_key = self._pending_job_key(integration_id, action_id, job_id_str)
            
            async for attempt in stamina.retry_context(**REDIS_RETRY):
                with attempt:
                    job_data = await self.db_client.get(job_key)
            
            if job_data:
                jobs.append(json.loads(job_data))
            else:
                # Job data expired, mark for removal from set
                expired_job_ids.append(job_id_str)
        
        # Clean up expired job IDs from the set
        if expired_job_ids:
            async for attempt in stamina.retry_context(**REDIS_RETRY):
                with attempt:
                    await self.db_client.srem(set_key, *expired_job_ids)
        
        return jobs

    async def remove_pending_job(self, integration_id: str, action_id: str, job_id: str):
        """
        Remove a completed or failed job from the pending jobs cache.
        
        Deletes the job data key and removes the job ID from the tracking set.
        """
        if _skip_on_ephemeral_run("remove_pending_job", integration_id, action_id):
            return
        job_key = self._pending_job_key(integration_id, action_id, job_id)
        set_key = self._pending_jobs_set_key(integration_id, action_id)

        async for attempt in stamina.retry_context(**REDIS_RETRY):
            with attempt:
                pipeline = self.db_client.pipeline(transaction=True)
                pipeline.delete(job_key)
                pipeline.srem(set_key, job_id)
                await pipeline.execute()

    async def close(self):
        """
        Close the Redis connection gracefully.
        
        Should be called during application shutdown to prevent
        'Event loop is closed' errors.
        """
        await self.db_client.aclose()

    def __str__(self):
        return f"IntegrationStateManager(host={self.db_client.host}, port={self.db_client.port}, db={self.db_client.db})"

    def __repr__(self):
        return self.__str__()
