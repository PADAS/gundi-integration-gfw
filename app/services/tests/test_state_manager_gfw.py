"""
GFW-owned tests for the IntegrationStateManager methods this integration added
(quiet periods, AOI cache, pending jobs). Kept in a separate file so the
template-owned test_state_manager.py merges cleanly on upstream syncs.
"""
import asyncio
import json
from unittest.mock import AsyncMock, MagicMock

import pytest
import redis.asyncio as redis

from app.services import state as state_module
from app.services.activity_logger import ephemeral_run
from app.services.state import IntegrationStateManager


@pytest.fixture
def fast_redis_retry(mocker):
    mocker.patch.object(
        state_module, "REDIS_RETRY",
        {**state_module.REDIS_RETRY, "wait_initial": 0.05, "wait_max": 0.05, "wait_jitter": 0},
    )


class FlakyRedis:
    """A redis client whose every call raises RedisError once, then succeeds."""

    def __init__(self):
        self.failed_once = set()
        self.pipe = MagicMock()
        self.pipe.execute = self._call("execute", [True, 1])

    def _call(self, name, value):
        async def call(*args, **kwargs):
            if name not in self.failed_once:
                self.failed_once.add(name)
                raise redis.RedisError("blip")
            return value
        return call

    def __getattr__(self, name):
        values = {
            "get": json.dumps({"id": "aoi-1"}),
            "exists": 1,
            "setex": True,
            "delete": 1,
            "incr": 1,
            "smembers": {b"job-1"},
            "srem": 1,
        }
        if name == "pipeline":
            return lambda **kwargs: self.pipe
        if name in values:
            return self._call(name, values[name])
        raise AttributeError(name)


async def run_with_ticker(coro):
    """Run coro while counting how often the event loop got to schedule another task."""
    ticks = 0

    async def ticker():
        nonlocal ticks
        while True:
            ticks += 1
            await asyncio.sleep(0.005)

    task = asyncio.create_task(ticker())
    try:
        result = await coro
    finally:
        task.cancel()
    return result, ticks


GFW_METHODS = {
    "set_quiet_period": lambda m: m.set_quiet_period("int-1", "fire_alerts", 60),
    "is_quiet_period": lambda m: m.is_quiet_period("int-1", "fire_alerts"),
    "set_aoi_data": lambda m: m.set_aoi_data("int-1", {"id": "aoi-1"}),
    "get_aoi_data": lambda m: m.get_aoi_data("int-1"),
    "delete_aoi_data": lambda m: m.delete_aoi_data("int-1"),
    "bump_reset_generation": lambda m: m.bump_reset_generation("int-1"),
    "add_pending_job": lambda m: m.add_pending_job("int-1", "get_gfw_integrated_alerts", {"job_id": "job-1"}),
    "get_pending_jobs": lambda m: m.get_pending_jobs("int-1", "get_gfw_integrated_alerts"),
    "remove_pending_job": lambda m: m.remove_pending_job("int-1", "get_gfw_integrated_alerts", "job-1"),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("method", GFW_METHODS)
async def test_gfw_state_methods_retry_without_blocking_the_event_loop(fast_redis_retry, method):
    manager = IntegrationStateManager()
    manager.db_client = FlakyRedis()

    _, ticks = await run_with_ticker(GFW_METHODS[method](manager))

    assert ticks >= 2, f"{method}: retry back-off blocked the event loop"


@pytest.mark.asyncio
async def test_get_aoi_data_returns_cached_value_after_a_retry(fast_redis_retry):
    manager = IntegrationStateManager()
    manager.db_client = FlakyRedis()

    assert await manager.get_aoi_data("int-1") == {"id": "aoi-1"}


MUTATING_METHODS = ["set_quiet_period", "set_aoi_data", "delete_aoi_data", "bump_reset_generation", "add_pending_job", "remove_pending_job"]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", MUTATING_METHODS)
async def test_gfw_mutating_methods_noop_on_ephemeral_run(method):
    # Ephemeral runs use a synthetic integration id; any write is a permanent orphan.
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.pipeline = MagicMock()
    token = ephemeral_run.set(True)
    try:
        await GFW_METHODS[method](manager)
    finally:
        ephemeral_run.reset(token)

    assert manager.db_client.method_calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("deleted,expected", [(1, True), (0, False)])
async def test_delete_aoi_data_reports_whether_anything_was_cached(deleted, expected):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.delete = AsyncMock(return_value=deleted)

    assert await manager.delete_aoi_data("int-1") is expected
    manager.db_client.delete.assert_awaited_once_with("integration_state.int-1.aoi_data")


@pytest.mark.asyncio
async def test_reset_generation_starts_at_zero_and_counts_up():
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.get = AsyncMock(side_effect=[None, b"3"])
    manager.db_client.incr = AsyncMock(return_value=4)

    assert await manager.get_reset_generation("int-1") == 0
    assert await manager.get_reset_generation("int-1") == 3
    assert await manager.bump_reset_generation("int-1") == 4
    manager.db_client.incr.assert_awaited_once_with("integration_state.int-1.reset_generation")


@pytest.mark.asyncio
async def test_set_value_replaces_the_value_with_a_ttl(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.set = AsyncMock(return_value=True)

    await manager.set_value("int-1", "kind", "done", ttl_seconds=60, source_id="marker")

    manager.db_client.set.assert_awaited_once_with("integration_state.int-1.kind.marker", "done", ex=60)


@pytest.mark.asyncio
async def test_get_value_decodes_bytes_and_returns_none_when_gone(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.get = AsyncMock(side_effect=[b"done", None])

    assert await manager.get_value("int-1", "kind", source_id="marker") == "done"
    assert await manager.get_value("int-1", "kind", source_id="marker") is None


@pytest.mark.asyncio
async def test_set_if_absent_stores_the_given_value(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.set = AsyncMock(return_value=True)

    assert await manager.set_if_absent("int-1", "kind", ttl_seconds=60, source_id="m", value="in_progress") is True

    manager.db_client.set.assert_awaited_once_with("integration_state.int-1.kind.m", "in_progress", ex=60, nx=True)


@pytest.mark.asyncio
async def test_acquire_lock_returns_a_token_only_when_free(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.set = AsyncMock(side_effect=[True, None])

    token = await manager.acquire_lock("int-1", "sending_alerts", ttl_seconds=60, source_id="chunk")
    assert token
    assert await manager.acquire_lock("int-1", "sending_alerts", ttl_seconds=60, source_id="chunk") is None

    key, value = manager.db_client.set.await_args_list[0].args
    assert key == "integration_state.int-1.sending_alerts.chunk"
    assert value == token
    assert manager.db_client.set.await_args_list[0].kwargs == {"ex": 60, "nx": True}


@pytest.mark.asyncio
@pytest.mark.parametrize("owned, expected", [(1, True), (0, False)])
async def test_extend_lock_only_extends_the_owners_lock(mocker, owned, expected):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.eval = AsyncMock(return_value=owned)

    assert await manager.extend_lock("int-1", "sending_alerts", "tok", ttl_seconds=60, source_id="chunk") is expected

    script, numkeys, key, token, ttl = manager.db_client.eval.await_args.args
    assert "get" in script and "expire" in script
    assert (numkeys, key, token, ttl) == (1, "integration_state.int-1.sending_alerts.chunk", "tok", 60)


@pytest.mark.asyncio
async def test_release_lock_only_deletes_the_owners_lock(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.eval = AsyncMock(return_value=0)

    await manager.release_lock("int-1", "sending_alerts", "tok", source_id="chunk")

    script, numkeys, key, token = manager.db_client.eval.await_args.args
    assert "get" in script and "del" in script
    assert (numkeys, key, token) == (1, "integration_state.int-1.sending_alerts.chunk", "tok")


@pytest.mark.asyncio
async def test_add_to_set_adds_members_and_restarts_the_ttl_together(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    pipe = MagicMock()
    pipe.execute = AsyncMock(return_value=[2, True])
    manager.db_client.pipeline = MagicMock(return_value=pipe)

    await manager.add_to_set("int-1", "sent_alerts", ["a", "b"], ttl_seconds=120, source_id="chunk")

    manager.db_client.pipeline.assert_called_once_with(transaction=True)
    pipe.sadd.assert_called_once_with("integration_state.int-1.sent_alerts.chunk", "a", "b")
    pipe.expire.assert_called_once_with("integration_state.int-1.sent_alerts.chunk", 120)


@pytest.mark.asyncio
async def test_add_to_set_with_no_members_writes_nothing(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()

    await manager.add_to_set("int-1", "sent_alerts", [], ttl_seconds=120, source_id="chunk")

    manager.db_client.pipeline.assert_not_called()


@pytest.mark.asyncio
async def test_get_set_members_decodes_bytes(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    manager.db_client.smembers = AsyncMock(return_value={b"a", b"b"})

    assert await manager.get_set_members("int-1", "sent_alerts", source_id="chunk") == {"a", "b"}


@pytest.mark.asyncio
async def test_new_writes_noop_on_ephemeral_run(mocker):
    manager = IntegrationStateManager()
    manager.db_client = MagicMock()
    token = ephemeral_run.set(True)
    try:
        await manager.set_value("int-1", "kind", "done", ttl_seconds=60, source_id="m")
        await manager.add_to_set("int-1", "sent_alerts", ["a"], ttl_seconds=60, source_id="m")
        lock = await manager.acquire_lock("int-1", "sending_alerts", ttl_seconds=60, source_id="m")
        assert lock
        assert await manager.extend_lock("int-1", "sending_alerts", lock, ttl_seconds=60, source_id="m") is True
        await manager.release_lock("int-1", "sending_alerts", lock, source_id="m")
    finally:
        ephemeral_run.reset(token)

    manager.db_client.set.assert_not_called()
    manager.db_client.eval.assert_not_called()
    manager.db_client.pipeline.assert_not_called()
