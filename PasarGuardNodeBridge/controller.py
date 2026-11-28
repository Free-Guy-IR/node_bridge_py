import asyncio
import itertools
import logging
import math
import re
import ssl
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine, Iterable
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from enum import IntEnum
from json import JSONDecodeError
from typing import Any
from uuid import UUID

import aiohttp
from packaging.version import InvalidVersion, Version

from PasarGuardNodeBridge.aiohttp_compat import (
    BufferedResponse,
    BufferedStatusError,
    LazyClientSession,
    buffer_response,
    make_timeout,
)
from PasarGuardNodeBridge.common.service_pb2 import User
from PasarGuardNodeBridge.proxy import parse_proxy_url
from PasarGuardNodeBridge.storage import (
    ClaimedUser,
    LifecycleLease,
    LifecycleOperation,
    LifecycleStatus,
    NodeLifecycleCoordinatorProtocol,
    NodeLifecycleState,
    UserSyncStoreProtocol,
    get_default_lifecycle_coordinator,
    get_default_user_sync_store,
)
from PasarGuardNodeBridge.tls import TLSPolicy, TLSStatus, verification_error_detail

# Default timeout configuration (module-level constants)
DEFAULT_API_TIMEOUT = 10  # Default timeout for public API methods
DEFAULT_INTERNAL_TIMEOUT = 15  # Default timeout for internal gRPC/HTTP operations
# Maintenance calls block until node-serviced finishes the pg-node command (docker pulls, downloads).
# node-serviced allows 5 minutes for update/core_update/geofiles and 60 s for hard_reset, so wait a
# bit longer than that: the caller gets the real result and the lifecycle lease is held meanwhile.
MAINTENANCE_TIMEOUTS = {
    LifecycleOperation.UPDATE_NODE: 330,
    LifecycleOperation.UPDATE_CORE: 330,
    LifecycleOperation.UPDATE_GEOFILES: 330,
    LifecycleOperation.HARD_RESET: 90,
}
SYNC_USERS_PER_TIMEOUT_STEP = 100


class NodeAPIError(Exception):
    def __init__(self, code: int, detail: str) -> None:
        self.code = code
        self.detail = detail

    def __str__(self) -> str:
        return f"NodeAPIError(code={self.code}, detail={self.detail})"


class Health(IntEnum):
    NOT_CONNECTED = 0
    BROKEN = 1
    HEALTHY = 2
    INVALID = 3


class FailedUsers(list[User]):
    """Users a delta sync did not apply.

    ``rejected`` is set when the node received them and its backend refused to apply them: the node
    fails the whole batch for one user it cannot apply. Transport, timeout and "core not running"
    failures leave it unset.
    """

    def __init__(self, users: Iterable[User] = (), rejected: bool = False, detail: str = "") -> None:
        super().__init__(users)
        self.rejected = rejected
        self.detail = detail


_CORE_UNREACHABLE = re.compile(
    r"rpc error: code = (?:Unavailable|DeadlineExceeded) desc = "
    r"|dial tcp4? 127\.0\.0\.1:\d+: connect: connection refused$"
)


def core_unreachable(detail: str) -> bool:
    errors = [line.strip() for line in detail.replace("failed to update users:", "\n").splitlines() if line.strip()]
    return bool(errors) and all(_CORE_UNREACHABLE.match(error) for error in errors)


class _Delivery(list[User]):
    """Users to put back in the queue after a delivery (transport failures).

    ``isolated`` lists ``(user, node error)`` for each user the node rejected on its own; they leave
    the queue and are queued again after a backoff. ``deferred`` lists the users of a rejected batch
    that the round had no sends left to test; they leave the queue and are queued again at once, to be
    sent one by one if ``deferred_alone`` (the round found as many rejected users as accepted ones).
    """

    def __init__(
        self,
        failed: Iterable[User] = (),
        isolated: Iterable[tuple[User, str]] = (),
        deferred: Iterable[User] = (),
        deferred_alone: bool = False,
        groups=None,
        accepted=0,
        systemic=(),
        epoch=None,
    ) -> None:
        super().__init__(failed)
        self.isolated = list(isolated)
        self.deferred = list(deferred)
        self.deferred_alone = deferred_alone
        self.groups = dict(groups or {})
        self.accepted = accepted
        self.systemic = list(systemic)
        self.epoch = epoch


class _FencedRequeueError(Exception):
    pass


@dataclass(slots=True)
class _RejectedUser:
    """Backoff of a user the node rejected; the retry itself goes through the queue.

    ``queued_at`` is set while the user is back in the queue waiting for a claim. ``attempts`` stays 0
    for a user deferred before the node rejected it on its own; ``alone`` then says whether to send it
    on its own if its batch is rejected again (users rejected before always are).
    """

    user: User
    error: str
    since: float
    delay: float
    next_attempt: float = 0.0
    attempts: int = 0
    queued_at: float | None = None
    reported: bool = False
    alone: bool = False
    group: int | None = None
    token: str = ""
    rechecks: int = 0


class _SendTimes:
    def __init__(self, size: int = 8):
        self._recent: deque[float] = deque(maxlen=size)

    def record(self, seconds: float) -> None:
        self._recent.append(seconds)

    def estimate(self) -> float:
        return max(self._recent, default=0.0)


class FullSyncHold:
    """Ownership check for a renewable full-sync lease."""

    def __init__(self, owner: asyncio.Task[Any], until: float) -> None:
        self.owner = owner
        self.until = until
        self.lost = False

    def check(self) -> None:
        if self.lost or asyncio.get_running_loop().time() >= self.until:
            raise NodeAPIError(409, "Full user sync lease was lost")


class Controller:
    def __init__(
        self,
        api_key: str,
        service_url: str,
        name: str = "default",
        extra: dict[str, Any] | None = None,
        logger: logging.Logger | None = None,
        default_timeout: int = DEFAULT_API_TIMEOUT,
        internal_timeout: int = DEFAULT_INTERNAL_TIMEOUT,
        proxy: str | None = None,
        node_id: str | None = None,
        user_sync_store: UserSyncStoreProtocol | None = None,
        worker_id: str | None = None,
        sync_poll_interval: float = 1.0,
        sync_lease_seconds: float = 30.0,
        lifecycle_coordinator: NodeLifecycleCoordinatorProtocol | None = None,
        lifecycle_lease_seconds: float = 60.0,
        sync_batch_size: int = 100,
        sync_chunk_size: int = 100,
        user_sync_resolver: Callable[[str, list[str]], Awaitable[list[User]]] | None = None,
        *,
        server_ca: str | None = None,
        certificate_sha256: str | None = None,
    ) -> None:
        for option, value in (("sync_poll_interval", sync_poll_interval), ("sync_lease_seconds", sync_lease_seconds)):
            if not math.isfinite(value) or value <= 0:
                raise ValueError(f"{option} must be finite and positive")
        for option, value in (("sync_batch_size", sync_batch_size), ("sync_chunk_size", sync_chunk_size)):
            if not isinstance(value, int) or isinstance(value, bool) or value <= 0:
                raise ValueError(f"{option} must be a positive integer")
        self._sync_batch_size = sync_batch_size
        self._sync_chunk_size = sync_chunk_size
        self._user_sync_resolver = user_sync_resolver
        self._claim_generation = 0
        self._recovery_until = 0.0
        self.name = name
        self.node_id = node_id or service_url
        self.worker_id = worker_id or f"{self.node_id}:{id(self)}"
        if extra is None:
            extra = {}
        if logger is None:
            logger = logging.getLogger(self.name)
            logger.setLevel(logging.INFO)
            handler = logging.StreamHandler()
            handler.setFormatter(logging.Formatter("%(asctime)s - %(name)s - %(levelname)s - %(message)s"))
            logger.addHandler(handler)
        self.logger = logger

        # Timeout configuration
        self._default_timeout = default_timeout
        self._internal_timeout = internal_timeout
        try:
            self.api_key = UUID(api_key)
        except (ValueError, TypeError) as e:
            raise NodeAPIError(-2, f"Invalid API key format: {e!s}") from e

        try:
            self._tls_policy = TLSPolicy.resolve(server_ca, certificate_sha256)
            self.h2_ctx = self._tls_policy.context("h2")
            self.http1_ctx = self._tls_policy.context("http/1.1")
            self.ctx = self.h2_ctx
        except (ssl.SSLError, ValueError, TypeError) as e:
            raise NodeAPIError(-1, f"SSL initialization failed: {e!s}") from e

        try:
            self._proxy = parse_proxy_url(proxy)
        except ValueError as e:
            raise NodeAPIError(-6, f"Invalid proxy format: {e!s}") from e

        self._service_tls_status = TLSStatus()
        self._maintenance_tls_status = TLSStatus()

        self._health = Health.NOT_CONNECTED
        self._tasks: list[asyncio.Task[None]] = []
        self._node_version = ""
        self._core_version = ""
        self._extra = extra

        # Lazy worker sync mechanism
        self._user_sync_store = user_sync_store if user_sync_store is not None else get_default_user_sync_store()
        hold_contract = [
            method for method in ("hold_users", "retire_held") if callable(getattr(self._user_sync_store, method, None))
        ]
        if len(hold_contract) == 1:
            missing = "retire_held" if hold_contract == ["hold_users"] else "hold_users"
            self.logger.warning(
                f"[{self.name}] User sync store {type(self._user_sync_store).__name__} has {hold_contract[0]} "
                f"but not {missing}: rejected users are retried in {self._retry_mode()} mode, not held in the store"
            )
        self._sync_worker_task: asyncio.Task[None] | None = None
        self._work_available = asyncio.Event()
        self._worker_idle_timeout = 5.0  # seconds before worker exits
        self._sync_poll_interval = sync_poll_interval
        self._sync_lease_seconds = sync_lease_seconds
        self._lifecycle_coordinator = (
            lifecycle_coordinator if lifecycle_coordinator is not None else get_default_lifecycle_coordinator()
        )
        self._lifecycle_lease_seconds = lifecycle_lease_seconds
        self._lifecycle_heartbeat_tasks: dict[str, asyncio.Task[None] | None] = {}

        # Hard reset mechanism for critical failures
        self._hard_reset_event = asyncio.Event()
        self._user_sync_failure_count = 0
        self._hard_reset_threshold = 5
        self._failure_count_lock = asyncio.Lock()  # Only for incrementing counters

        # Users the node rejected, keyed by email, queued again after a backoff (one entry per user)
        self._sync_retries: dict[str, _RejectedUser] = {}
        self._updated_in_round: set[str] = set()
        self._sync_unretired: list[str] = []
        # First retry delay, doubled up to the cap; after the window an add is retried at the last delay.
        self._sync_retry_delays = (2.0, 60.0, 300.0)
        self._sync_retry_window = 600.0
        self._sync_hold_rechecks = (0.05, 0.25, 1.0, 5.0)
        self._sync_hold_merge = 1.0
        # Most sends a round spends on a rejected batch (enough to isolate one user among 128), and the
        # end of the current round, so isolation leaves the rest for the next round instead of overrunning.
        self._sync_isolation_calls = 16
        self._sync_round_end = math.inf
        self._sync_send_times = _SendTimes()
        self._sync_group_ids = itertools.count()
        self._sync_fresh_last = False
        self._sync_rejecting_since: float | None = None
        self._sync_rejected_users: set[str] = set()
        self._sync_node_accepted = False
        self._sync_connection_epoch = 0

        # Separate locks for different resources to reduce contention
        self._health_lock = asyncio.Lock()
        self._sync_worker_lock = asyncio.Lock()
        self._version_lock = asyncio.Lock()
        self._task_lock = asyncio.Lock()

        self._shutdown_event = asyncio.Event()

        self._json_client = LazyClientSession(
            ssl_context=self.http1_ctx,
            tls_policy=self._tls_policy,
            tls_status=self._maintenance_tls_status,
            headers={"Content-Type": "application/json", "x-api-key": api_key},
            base_url=service_url,
            timeout=make_timeout(default_timeout),
            connector_factory=None if self._proxy is None else self._proxy.aiohttp_connector_factory,
            proxy=None if self._proxy is None else self._proxy.aiohttp_proxy_url,
            proxy_auth=None if self._proxy is None else self._proxy.aiohttp_proxy_auth,
        )

    async def configure_tls(self, *, server_ca: str | None = None, certificate_sha256: str | None = None) -> None:
        """Replace verification fields and retire every existing transport/pool.

        Both fields describe the complete new configuration; omitted fields are cleared.
        Validation failures leave the current configuration and connections intact.
        """
        try:
            policy = TLSPolicy.resolve(server_ca, certificate_sha256)
            h2_ctx, http1_ctx = policy.context("h2"), policy.context("http/1.1")
        except (ssl.SSLError, ValueError, TypeError) as e:
            raise NodeAPIError(-1, f"SSL initialization failed: {e!s}") from e
        self._tls_policy = policy
        self.h2_ctx, self.http1_ctx, self.ctx = h2_ctx, http1_ctx, h2_ctx
        self._service_tls_status = TLSStatus()
        self._maintenance_tls_status = TLSStatus()
        old_sessions = []
        for client in (self._json_client, getattr(self, "_client", None)):
            if isinstance(client, LazyClientSession):
                status = self._maintenance_tls_status if client is self._json_client else self._service_tls_status
                old = client.replace_tls(http1_ctx, policy, status)
                if old is not None:
                    old_sessions.append(old)
        channel = getattr(self, "channel", None)
        if channel is not None:
            channel.close()
            channel._ssl = h2_ctx
            channel._tls_policy = policy
            channel._tls_status = self._service_tls_status
        for session in old_sessions:
            await session.close()

    def get_tls_status(self) -> dict[str, dict[str, Any]]:
        """Return separate service and maintenance TLS observations (UTC datetimes).

        Only fresh verified handshakes refresh observations. Reused connections
        can remain operational after the last observed certificate expires.
        """
        return {
            "service": self._service_tls_status.snapshot(),
            "maintenance": self._maintenance_tls_status.snapshot(),
        }

    async def set_health(self, health: Health) -> None:
        async with self._health_lock:
            # INVALID is permanent - once set, it cannot be changed (instance is being deleted)
            if self._health is Health.INVALID:
                return
            self._health = health

    async def get_health(self) -> Health:
        async with self._health_lock:
            return self._health

    def requires_hard_reset(self) -> bool:
        """Check if hard reset is required due to critical failures.

        This is a synchronous, non-blocking check using Event.is_set().
        """
        return self._hard_reset_event.is_set()

    def _stale(self, epoch: int | None) -> bool:
        return epoch is not None and epoch != self._sync_connection_epoch

    async def _increment_user_sync_failure(self, epoch: int | None = None) -> None:
        """Increment user sync failure counter and check if hard reset is needed."""
        async with self._failure_count_lock:
            if self._stale(epoch):
                return
            self._user_sync_failure_count += 1
            if self._user_sync_failure_count >= self._hard_reset_threshold and not self._hard_reset_event.is_set():
                self._hard_reset_event.set()
                self.logger.critical(
                    f"[{self.name}] HARD RESET REQUIRED: User sync failed {self._user_sync_failure_count} times in a row"
                )

    async def _reset_transport_failure_count(self, epoch: int | None = None):
        async with self._failure_count_lock:
            if not self._stale(epoch):
                self._user_sync_failure_count = 0

    async def _reset_user_sync_failure_count(self, epoch: int | None = None) -> None:
        """Reset user sync failure counter on successful sync and clear hard reset event."""
        async with self._failure_count_lock:
            if self._stale(epoch):
                return
            old_count = self._user_sync_failure_count
            self._user_sync_failure_count = 0
            self._sync_rejecting_since = None
            # Clear hard reset event if it was set
            if self._hard_reset_event.is_set():
                self._hard_reset_event.clear()
                if old_count > 0:
                    self.logger.info(
                        f"[{self.name}] User sync recovered after {old_count} failures, cleared hard reset event"
                    )

    def _count_systemic_rejection(self, emails: list[str], epoch: int | None = None) -> None:
        if self._sync_node_accepted or self._stale(epoch):
            return
        if self._sync_rejecting_since is None:
            self._sync_rejecting_since = asyncio.get_running_loop().time()
            self._sync_rejected_users = set()
        for email in emails:
            if len(self._sync_rejected_users) >= self._hard_reset_threshold:
                break
            self._sync_rejected_users.add(email)
        self._raise_systemic_hard_reset_if_due()

    def _systemic_hard_reset_due(self) -> float:
        if (
            self._sync_node_accepted
            or self._sync_rejecting_since is None
            or len(self._sync_rejected_users) < self._hard_reset_threshold
            or self._hard_reset_event.is_set()
        ):
            return math.inf
        backoff = sum(min(2.0**step, 30.0) for step in range(self._hard_reset_threshold - 1))
        return self._sync_rejecting_since + backoff

    def _raise_systemic_hard_reset_if_due(self) -> None:
        now = asyncio.get_running_loop().time()
        if now >= self._systemic_hard_reset_due():
            self._hard_reset_event.set()
            self.logger.critical(
                f"[{self.name}] HARD RESET REQUIRED: node rejected {len(self._sync_rejected_users)} or more new "
                f"users in {now - self._sync_rejecting_since:.0f} s; no start, full sync or update has delivered a user "
                f"to it since it connected"
            )

    async def update_user(self, user: User) -> None:
        """Queue a user for sync. Automatically deduplicates by email."""
        # A newer change replaces any rejected payload held for retry.
        await self._enqueue_replacing_retries([user])

        # Ensure worker is running to process the update
        await self._ensure_sync_worker_running()

    async def update_users(self, users: list[User]) -> None:
        """Queue multiple users for sync. Automatically deduplicates by email."""
        if not users:
            return

        await self._enqueue_replacing_retries(users)

        # Ensure worker is running to process the updates
        await self._ensure_sync_worker_running()

    async def _enqueue_replacing_retries(self, users: list[User]) -> None:
        emails = {user.email for user in users}
        self._updated_in_round.update(emails)
        replaced = [entry for email in emails if (entry := self._sync_retries.pop(email, None)) is not None]
        await self._user_sync_store.enqueue_users(self.node_id, users)
        lease = self._retry_mode() == "lease"
        if lease:
            self._updated_in_round.update(emails)
            replaced += [entry for email in emails if (entry := self._sync_retries.pop(email, None)) is not None]
        self._work_available.set()
        kept = [ClaimedUser(entry.token, entry.user) for entry in replaced if entry.queued_at is None]
        if kept and lease:
            with suppress(Exception):
                async with asyncio.timeout(self._internal_timeout):
                    await self._user_sync_store.requeue_users(self.node_id, kept)

    async def _try_recover_health_after_sync(
        self, was_broken: bool, was_invalid: bool
    ) -> tuple[float | None, float | None]:
        """
        Attempt to recover node health from BROKEN or INVALID to HEALTHY after successful sync.

        Args:
            was_broken: Whether the node was BROKEN before sync
            was_invalid: Whether the node was INVALID before sync

        Returns:
            Tuple of (retry_delay, sync_retry_delay) - (10.0, 1.0) if recovery succeeded,
            (None, None) if no recovery needed or recovery failed
        """
        if not (was_broken or was_invalid):
            return None, None  # No recovery needed

        current_health = await self.get_health()
        if current_health not in (Health.BROKEN, Health.INVALID):
            return None, None  # Already recovered

        try:
            # Verify node is actually healthy before updating
            await self.get_backend_stats()
            await self.set_health(Health.HEALTHY)
            health_status = "BROKEN" if was_broken else "INVALID"
            self.logger.info(f"[{self.name}] Sync succeeded while {health_status}, node health updated to HEALTHY")
            # Return reset delays
            return 10.0, 1.0
        except Exception as e:
            # Node still not responding, keep current health status
            error_type = type(e).__name__
            self.logger.debug(
                f"[{self.name}] Sync succeeded but health check failed, keeping {current_health.name} | "
                f"Error: {error_type} - {e!s}"
            )
            return None, None  # Keep current delays

    async def flush_pending_users(self) -> None:
        """Clear all pending users without syncing them."""
        self._sync_retries.clear()
        await self._user_sync_store.clear(self.node_id)

    async def node_version(self) -> str:
        async with self._version_lock:
            return self._node_version

    async def core_version(self) -> str:
        async with self._version_lock:
            return self._core_version

    async def get_versions(self) -> tuple[str, str]:
        """Get both node and core versions atomically.

        Returns:
            tuple[str, str]: (node_version, core_version)
        """
        async with self._version_lock:
            return self._node_version, self._core_version

    async def get_extra(self) -> dict[str, Any]:
        async with self._version_lock:
            return self._extra

    @staticmethod
    def _parse_version(version: str) -> Version | None:
        """Parse semver-like strings into a packaging Version for comparison."""
        if not version:
            return None

        # Drop build metadata first, then pre-release suffixes
        cleaned = version.split("+", 1)[0]
        cleaned = cleaned.split("-", 1)[0]

        try:
            return Version(cleaned)
        except InvalidVersion:
            return None

    @classmethod
    def _is_version_at_least(cls, version: str, minimum: str) -> bool:
        current = cls._parse_version(version)
        target = cls._parse_version(minimum)

        if current is None or target is None:
            return False

        return current >= target

    async def _supports_chunked_sync(self) -> tuple[bool, str]:
        """Check if the connected node supports chunked sync (>= v0.2.0)."""
        node_version = await self.node_version()
        return self._is_version_at_least(node_version, "0.2.0"), node_version

    async def _lifecycle_lease_still_held(self, lease: LifecycleLease, valid_until: float) -> bool:
        if asyncio.get_running_loop().time() >= valid_until:
            return False
        try:
            state = await self._lifecycle_coordinator.get_state(lease.node_id)
        except Exception as e:
            self.logger.warning(f"[{self.name}] Lifecycle lease state read failed | Error: {type(e).__name__} - {e!s}")
            return True
        return (
            state is not None
            and state.epoch == lease.epoch
            and state.owner == lease.worker_id
            and state.operation == lease.operation
        )

    async def _heartbeat_lifecycle_lease(self, lease: LifecycleLease, acquired_at: float) -> None:
        interval = max(self._lifecycle_lease_seconds / 3, 0.01)
        loop = asyncio.get_running_loop()
        valid_until = acquired_at + lease.lease_seconds
        try:
            while lease.token in self._lifecycle_heartbeat_tasks:
                await asyncio.sleep(interval)
                sent_at = loop.time()
                try:
                    renewed = await self._lifecycle_coordinator.heartbeat(lease)
                except Exception as e:
                    # Keep renewing: a transient store error must not let the lease lapse while a long
                    # operation (e.g. a node update that runs for minutes) is still in progress.
                    self.logger.warning(
                        f"[{self.name}] Lifecycle lease heartbeat failed | Error: {type(e).__name__} - {e!s}"
                    )
                    continue
                if renewed is False:  # coordinators that report it: the lease is gone, stop renewing
                    if await self._lifecycle_lease_still_held(lease, valid_until):
                        self.logger.warning(
                            f"[{self.name}] Lifecycle lease for {lease.operation} was not renewed but is still "
                            "held; renewing again"
                        )
                        continue
                    self.logger.warning(f"[{self.name}] Lifecycle lease for {lease.operation} was lost")
                    return
                if renewed is True:
                    valid_until = sent_at + lease.lease_seconds
        except asyncio.CancelledError:
            pass

    async def _acquire_lifecycle_lease(self, operation: LifecycleOperation) -> LifecycleLease:
        requested_at = asyncio.get_running_loop().time()
        lease = await self._lifecycle_coordinator.try_acquire(
            self.node_id, self.worker_id, operation, self._lifecycle_lease_seconds
        )
        if lease is None:
            raise NodeAPIError(409, f"Node lifecycle operation already in progress for {self.node_id}")
        self._lifecycle_heartbeat_tasks[lease.token] = None
        self._lifecycle_heartbeat_tasks[lease.token] = asyncio.create_task(
            self._heartbeat_lifecycle_lease(lease, requested_at)
        )
        return lease

    async def _release_lifecycle_lease(
        self,
        lease: LifecycleLease,
        observed: LifecycleStatus | None = None,
        desired: LifecycleStatus | None = None,
        node_version: str = "",
        core_version: str = "",
    ) -> None:
        heartbeat = self._lifecycle_heartbeat_tasks.pop(lease.token, None)
        if heartbeat is not None:
            heartbeat.cancel()
            await heartbeat

        if observed is None:
            await self._lifecycle_coordinator.release(lease)
            return

        state = NodeLifecycleState(
            desired=desired or observed,
            observed=observed,
            epoch=lease.epoch,
            operation=lease.operation,
            owner=lease.worker_id,
            node_version=node_version,
            core_version=core_version,
        )
        await self._lifecycle_coordinator.release(lease, state)

    async def get_lifecycle_state(self) -> NodeLifecycleState | None:
        return await self._lifecycle_coordinator.get_state(self.node_id)

    async def update_observed_lifecycle(self, observed: LifecycleStatus, expected_epoch: int | None = None) -> None:
        await self._lifecycle_coordinator.update_observed(self.node_id, observed, expected_epoch)

    async def connect(
        self, node_version: str, core_version: str, tasks: list[Callable[[], Coroutine[Any, Any, None]]] | None = None
    ) -> None:
        # Validate versions are not empty
        if not node_version or not core_version:
            raise NodeAPIError(-3, "Invalid version information from node")

        if tasks is None:
            tasks = []

        # Clear shutdown event first (no lock needed)
        self._shutdown_event.clear()

        # Reset hard reset event and failure counters
        async with self._failure_count_lock:
            self._hard_reset_event.clear()
            self._user_sync_failure_count = 0
            self._sync_rejecting_since = None
            self._sync_node_accepted = False
            self._sync_connection_epoch += 1

        # Cleanup tasks with task lock
        async with self._task_lock:
            await self._cleanup_tasks()

        # Set health and versions atomically to prevent race condition
        async with self._health_lock, self._version_lock:
            self._node_version = node_version
            self._core_version = core_version
            if self._health is Health.INVALID:
                raise NodeAPIError(code=-4, detail="Invalid node")
            self._health = Health.HEALTHY

        # Create new tasks
        async with self._task_lock:
            for t in tasks:
                task = asyncio.create_task(t())
                self._tasks.append(task)

        self._recovery_until = asyncio.get_running_loop().time() + self._sync_lease_seconds
        await self.wake_sync_worker()

    async def disconnect(self) -> None:
        # Set shutdown event (no lock needed)
        self._shutdown_event.set()

        # Cleanup tasks
        async with self._task_lock:
            await self._cleanup_tasks()

        # Stop this worker; shared queued work survives disconnect
        await self._cleanup_sync_worker()

        # Clear versions and set health atomically to prevent race condition
        async with self._health_lock:
            async with self._version_lock:
                self._node_version = ""
                self._core_version = ""
            # Set health after versions are cleared
            if self._health is not Health.INVALID:
                self._health = Health.NOT_CONNECTED

    async def _cleanup_tasks(self) -> None:
        """Clean up all background tasks properly - must be called with task_lock held"""
        if self._tasks:
            for task in self._tasks:
                if not task.done():
                    task.cancel()

            try:
                results = await asyncio.wait_for(asyncio.gather(*self._tasks, return_exceptions=True), timeout=5.0)
                # Log any exceptions from tasks
                for i, result in enumerate(results):
                    if isinstance(result, Exception) and not isinstance(result, asyncio.CancelledError):
                        error_type = type(result).__name__
                        self.logger.error(
                            f"[{self.name}] Task {i} raised exception during cleanup | Error: {error_type} - {result!s}"
                        )
            except TimeoutError:
                self.logger.warning(f"[{self.name}] Timeout waiting for {len(self._tasks)} tasks to cleanup")

            self._tasks.clear()

    async def _cleanup_sync_worker(self) -> None:
        """Stop this worker without deleting shared pending or leased work."""
        async with self._sync_worker_lock:
            task = self._sync_worker_task
            if task is not None and not task.done():
                task.cancel()
                with suppress(TimeoutError, asyncio.CancelledError):
                    await asyncio.wait_for(task, timeout=2.0)
            self._sync_worker_task = None

    def is_shutting_down(self) -> bool:
        return self._shutdown_event.is_set()

    async def wake_sync_worker(self) -> None:
        """Notify this controller of work, including work enqueued by another process."""
        self._work_available.set()
        await self._ensure_sync_worker_running()

    async def _ensure_sync_worker_running(self) -> None:
        async with self._sync_worker_lock:
            if not self.is_shutting_down() and (self._sync_worker_task is None or self._sync_worker_task.done()):
                self._sync_worker_task = asyncio.create_task(self._sync_worker())

    async def _fence_state(self) -> tuple[bool, int]:
        state = getattr(self._user_sync_store, "fence_state", None)
        return await state(self.node_id) if callable(state) else (False, 0)

    async def _claim_pending_users(self, limit: int | None = None) -> list[ClaimedUser]:
        active, generation = await self._fence_state()
        if active:
            self._work_available.set()
            return []
        self._claim_generation = generation
        # Consume before reading: an enqueue concurrent with an empty result must
        # retain its wake. Keep draining after any bounded non-empty claim.
        self._work_available.clear()
        try:
            claimed = await self._user_sync_store.claim_users(
                self.node_id,
                self.worker_id,
                limit=min(limit or self._sync_batch_size, self._sync_batch_size),
                lease_seconds=self._sync_lease_seconds,
            )
            if claimed:
                self._work_available.set()
            else:
                has_pending = getattr(self._user_sync_store, "has_pending", None)
                if callable(has_pending):
                    if await has_pending(self.node_id) and not self._keeps_claims():
                        self._work_available.set()
                elif asyncio.get_running_loop().time() < self._recovery_until:
                    # Legacy stores cannot report outstanding leases. Poll through
                    # the recovery window after reconnect or an uncertain claim.
                    self._work_available.set()
            return claimed
        except BaseException:
            self._work_available.set()
            raise

    async def _return_claims_to_a_snapshot(self, claimed_users: list[ClaimedUser]) -> bool:
        active, generation = await self._fence_state()
        if not active and generation == self._claim_generation:
            return False
        refresh = getattr(self._user_sync_store, "refresh_claimed", None)
        if callable(refresh):
            await refresh(self.node_id, claimed_users)
        else:
            await self._requeue_claimed_users(claimed_users)
        self._work_available.set()
        return True

    async def _ack_claimed_users(self, claimed_users: list[ClaimedUser]) -> None:
        if not claimed_users or await self._return_claims_to_a_snapshot(claimed_users):
            return
        unconfirmed = await self._user_sync_store.ack_users(self.node_id, [item.token for item in claimed_users])
        if unconfirmed:
            refresh = getattr(self._user_sync_store, "request_refresh", None)
            if not callable(refresh):
                raise RuntimeError("A store returning unconfirmed emails must implement request_refresh")
            await refresh(self.node_id, list(unconfirmed))
            self._work_available.set()

    async def _requeue_claimed_users(self, claimed_users: list[ClaimedUser]) -> None:
        if claimed_users:
            self._work_available.set()
            await self._user_sync_store.requeue_users(self.node_id, claimed_users)

    def _retry_mode(self) -> str:
        store = self._user_sync_store
        if callable(getattr(store, "hold_users", None)) and callable(getattr(store, "retire_held", None)):
            return "hold"
        if callable(getattr(store, "request_refresh", None)):
            return "refresh"
        return "lease"

    def _keeps_claims(self) -> bool:
        return self._retry_mode() == "lease" and any(
            entry.queued_at is None for entry in self._sync_retries.values()
        )

    async def _hold_claimed_users(self, claimed_users: list[ClaimedUser]):
        if not claimed_users or await self._return_claims_to_a_snapshot(claimed_users):
            return
        now = asyncio.get_running_loop().time()
        waits: list[tuple[float, ClaimedUser]] = []
        superseded = []
        for item in claimed_users:
            entry = self._sync_retries.get(item.user.email)
            if entry is None or entry.token != item.token:
                superseded.append(item.token)
                continue
            waits.append((max(entry.next_attempt - now, 0.0), item))
        if superseded:
            await self._user_sync_store.retire_held(self.node_id, superseded)
        groups: list[tuple[float, float, list[ClaimedUser]]] = []
        for wait, item in sorted(waits, key=lambda pair: pair[0]):
            if groups and wait - groups[-1][0] <= self._sync_hold_merge:
                first, _, items = groups[-1]
                groups[-1] = (first, wait, items + [item])
            else:
                groups.append((wait, wait, [item]))
        for _, delay, items in groups:
            await self._user_sync_store.hold_users(self.node_id, [item.token for item in items], delay)
            due = asyncio.get_running_loop().time() + delay
            for item in items:
                entry = self._sync_retries.get(item.user.email)
                if entry is not None and entry.token == item.token:
                    entry.next_attempt = max(entry.next_attempt, due)

    async def _deliver_claimed_users(self, claimed_users: list[ClaimedUser]) -> list[User]:
        users = [item.user for item in claimed_users]
        if self._user_sync_resolver is not None:
            current = {
                user.email: user
                for user in await self._user_sync_resolver(self.node_id, [user.email for user in users])
            }
            # Missing records cannot safely fall back to a stale queued payload.
            # Applications must return an explicit removal payload for deleted users.
            users = [current[user.email] for user in users]
        supports_chunked, _ = await self._supports_chunked_sync()
        if supports_chunked:
            return await self._sync_isolating_rejections(users)
        return await self._sync_batch_users(users)

    async def _sync_isolating_rejections(self, users: list[User]) -> _Delivery:
        """Deliver deltas so that a user the node rejects cannot hold back the others.

        The node fails a whole batch when its backend cannot apply one user in it. A rejected batch is
        split in halves until the rejected users are alone; everyone else is delivered and the rejected
        users are reported as ``isolated``. Users the node rejected on their own before are sent as one
        batch, then one by one if it is rejected again: splitting n users who are all rejected takes
        2n - 1 sends. Once a round has resolved someone, it stops after ``_sync_isolation_calls`` sends
        or when another send might not end within the round; the users not tested yet are reported as
        ``deferred``. A transport or availability failure is not split: the rest of the batch is
        returned to be retried as a whole.
        """
        epoch = self._sync_connection_epoch
        retry: list[User] = []
        isolated: list[tuple[User, str]] = []
        deferred: list[tuple[User, str]] = []
        groups: dict[str, tuple[int, bool]] = {}
        loop = asyncio.get_running_loop()
        # A send may take up to the internal timeout: none starts that could outlast the round.
        stop_at = self._sync_round_end - self._internal_timeout
        deadline = self._sync_round_end - min(0.5, self._sync_lease_seconds / 16)
        known = {email for email, entry in self._sync_retries.items() if entry.attempts}
        carried: dict[int, tuple[list[User], bool]] = {}
        for user in users:
            entry = self._sync_retries.get(user.email)
            if entry is not None and not entry.attempts and entry.group is not None:
                carried.setdefault(entry.group, ([], entry.alone))[0].append(user)
        grouped = {user.email for batch, _ in carried.values() for user in batch}
        # Users the node rejected before go in their own batch, so a repeat rejection does not split the rest.
        held = [user for user in users if user.email not in grouped and self._send_alone(user)]
        held.sort(key=lambda user: self._sync_retries[user.email].attempts > 0)
        rest = [user for user in users if user.email not in grouped and not self._send_alone(user)]
        # (batch, alone): alone sends the users of a rejected batch one by one instead of splitting it.
        waiting = [(held, True, False, False)] if held else []
        waiting += [(batch, alone, True, False) for _, (batch, alone) in sorted(carried.items())]
        fresh = [(rest, False, False, True)] if rest else []
        batches = fresh + waiting if self._sync_fresh_last else waiting + fresh
        sends, resolved, accepted, detail, waiting_sent = 0, False, 0, "", False
        while batches:
            now = loop.time()
            if (sends and now + self._sync_send_times.estimate() >= deadline) or (
                resolved and (sends >= self._sync_isolation_calls or now >= stop_at)
            ):
                break
            batch, alone, part, from_fresh = batches.pop()
            sends += 1
            waiting_sent = waiting_sent or not from_fresh
            started = loop.time()
            try:
                async with asyncio.timeout_at(deadline if sends > 1 and not math.isinf(deadline) else None) as cutoff:
                    failed = await self.sync_users_chunked(
                        batch, chunk_size=self._sync_chunk_size, flush_pending=False, timeout=self._internal_timeout
                    )
            except TimeoutError:
                if not cutoff.expired():
                    raise
                self._sync_send_times.record(loop.time() - started)
                batches.append((batch, alone, part, from_fresh))
                break
            self._sync_send_times.record(loop.time() - started)
            if not failed:
                resolved = True
                accepted += len(batch)
                continue
            if not getattr(failed, "rejected", False):
                retry += failed
                for remaining, *_ in batches:
                    retry += remaining
                batches = []
                break
            detail = failed.detail
            if len(batch) == 1:
                resolved = True
                isolated.append((batch[0], failed.detail))
            elif alone:
                batches += [([user], True, True, from_fresh) for user in reversed(batch)]
            else:
                middle = len(batch) // 2
                batches += [(batch[middle:], False, True, from_fresh), (batch[:middle], False, True, from_fresh)]
        # Where most users are rejected, sending one by one is cheaper than splitting again.
        deferred_alone = resolved and len(isolated) >= accepted
        for batch, alone, part, from_fresh in batches:
            group = next(self._sync_group_ids) if part and not deferred_alone else None
            if group is None:
                alone = deferred_alone and (part or not from_fresh)
            for user in batch:
                deferred.append((user, detail))
                groups[user.email] = (group, alone)
        if waiting:
            self._sync_fresh_last = not waiting_sent
        await self._mark_node_accepted(accepted > 0, epoch)
        stale = epoch != self._sync_connection_epoch
        systemic = (
            [] if self._sync_node_accepted or stale else [user.email for user, _ in isolated if user.email not in known]
        )
        return _Delivery(retry, isolated, deferred, deferred_alone, groups, accepted, systemic, epoch)

    def _send_alone(self, user: User) -> bool:
        entry = self._sync_retries.get(user.email)
        return entry is not None and (entry.attempts > 0 or entry.alone)

    def _hold_rejected_user(self, user: User, detail: str, token: str) -> None:
        """Keep a user the node rejected out of the queue until its next retry is due.

        A rejection can be transient (the node's core API restarting), so it is never final: retries
        back off from 2 s to 60 s, and after about 10 minutes an add is retried every 5 minutes. A
        removal stays at 60 s: holding it leaves a disabled or deleted user on the node.
        """
        now = asyncio.get_running_loop().time()
        entry = self._sync_retries.get(user.email)
        if entry is None:
            entry = _RejectedUser(user, detail, since=now, delay=self._sync_retry_delays[0])
            self._sync_retries[user.email] = entry
        if not entry.attempts:
            entry.since = now
            self.logger.warning(
                f"[{self.name}] Node rejected user {user.email}; retrying it with a backoff | Error: {detail}"
            )
        late = now - entry.since >= self._sync_retry_window
        if late and not entry.reported:
            entry.reported = True
            self.logger.error(
                f"[{self.name}] Node still rejects user {user.email} after {entry.attempts + 1} attempts in "
                f"{now - entry.since:.0f} s; retrying until it is accepted, the user changes or the node "
                f"gets a full sync | Last error: {detail}"
            )
        entry.user = user
        entry.error = detail
        entry.token = token
        entry.attempts += 1
        entry.queued_at = None
        entry.rechecks = 0
        entry.group = None
        entry.next_attempt = now + (self._sync_retry_delays[2] if late and user.inbounds else entry.delay)
        entry.delay = min(entry.delay * 2, self._sync_retry_delays[1])

    def _defer_untested_user(self, user: User, detail: str, alone: bool, group: int | None, token: str) -> None:
        """Keep a user of a rejected batch that the round had no sends left to test.

        Like a rejected user it goes back through the queue, but at the next round, with no attempt
        counted and nothing logged, so later users are not held back behind it.
        """
        now = asyncio.get_running_loop().time()
        entry = self._sync_retries.get(user.email)
        if entry is None:
            entry = _RejectedUser(user, detail, since=now, delay=self._sync_retry_delays[0])
            self._sync_retries[user.email] = entry
        entry.user = user
        entry.alone = alone
        entry.group = group
        entry.token = token
        entry.queued_at = None
        entry.rechecks = 0
        entry.next_attempt = now

    async def _mark_node_accepted(self, accepted: bool, epoch: int) -> None:
        if not accepted:
            return
        async with self._failure_count_lock:
            if epoch == self._sync_connection_epoch:
                self._sync_node_accepted = True

    async def _clear_rejected_users(self, accepted: bool = False, epoch: int | None = None) -> None:
        """The node was given a full user set: payloads held for retry are older, so forget them."""
        mode = self._retry_mode()
        if mode == "hold":
            tokens = [entry.token for entry in self._sync_retries.values()]
        else:
            tokens = [entry.token for entry in self._sync_retries.values() if entry.queued_at is None]
        self._sync_retries.clear()
        self._sync_rejecting_since = None
        await self._mark_node_accepted(accepted, self._sync_connection_epoch if epoch is None else epoch)
        if mode != "refresh":
            self._sync_unretired += tokens
        if self._sync_unretired:
            with suppress(Exception):
                await self._retire_unretired()
            self._work_available.set()

    async def _retire_unretired(self) -> None:
        tokens = list(self._sync_unretired)
        size = self._sync_batch_size
        for chunk in [tokens[start : start + size] for start in range(0, len(tokens), size)]:
            async with asyncio.timeout(self._internal_timeout):
                if self._retry_mode() == "hold":
                    await self._user_sync_store.retire_held(self.node_id, chunk)
                else:
                    await self._user_sync_store.ack_users(self.node_id, chunk)
            retired = set(chunk)
            self._sync_unretired = [token for token in self._sync_unretired if token not in retired]

    def _mark_claimed_back(self, claimed: list[ClaimedUser]) -> None:
        if not claimed or self._retry_mode() != "hold":
            return
        now = asyncio.get_running_loop().time()
        for item in claimed:
            entry = self._sync_retries.get(item.user.email)
            if entry is not None and entry.queued_at is None:
                entry.queued_at = now

    def _next_retry_at(self) -> float:
        held = [entry.next_attempt for entry in self._sync_retries.values() if entry.queued_at is None]
        return min(held, default=math.inf)

    def _next_wake_at(self) -> float:
        return min(self._next_retry_at(), self._systemic_hard_reset_due())

    def _sync_users_timeouts(self, user_count: int, timeout: int | None) -> tuple[float, float]:
        if timeout:
            return timeout, min(timeout, self._default_timeout)
        steps = math.ceil(user_count / SYNC_USERS_PER_TIMEOUT_STEP)
        return self._default_timeout + self._internal_timeout * steps, self._default_timeout

    def _sync_wait_timeout(self) -> float:
        """The worker's idle timeout, shortened to wake when the next rejected user is due."""
        due = self._next_wake_at() - asyncio.get_running_loop().time()
        return min(self._worker_idle_timeout, max(due, 0.0))

    async def _queue_due_rejected_users(self) -> None:
        """Put rejected users whose backoff is over back in the queue, so a claim delivers them.

        Going through the store keeps the claim lease, the full-sync fence and the revision checks:
        a newer change for the same user is never overwritten by the held payload.
        """
        now = asyncio.get_running_loop().time()
        # An entry whose user was never claimed back here was delivered by another worker (or retired by
        # a snapshot): forget it, a later rejection starts over.
        stale = [
            email
            for email, entry in self._sync_retries.items()
            if entry.queued_at is not None and now - entry.queued_at >= self._sync_retry_window
        ]
        for email in stale:
            del self._sync_retries[email]
        mode = self._retry_mode()
        waiting = [entry for entry in self._sync_retries.values() if entry.queued_at is None]
        due = [entry for entry in waiting if entry.next_attempt <= now]
        if mode == "hold":
            for entry in due:
                if entry.rechecks < len(self._sync_hold_rechecks):
                    entry.next_attempt = now + self._sync_hold_rechecks[entry.rechecks]
                    entry.rechecks += 1
                else:
                    entry.queued_at = now
            if due:
                self._work_available.set()
            return
        if not waiting:
            return
        fenced = (await self._fence_state())[0]
        if fenced and mode == "lease":
            due = waiting
        elif not due or fenced:
            return
        # Users deferred untested go first: unlike a retry, they may be users the node accepts.
        due.sort(key=lambda entry: entry.attempts > 0)
        size = self._sync_batch_size
        for chunk in [due[start : start + size] for start in range(0, len(due), size)] if fenced else [due[:size]]:
            try:
                async with asyncio.timeout(self._internal_timeout):
                    if mode == "refresh":
                        await self._user_sync_store.request_refresh(self.node_id, [entry.user.email for entry in chunk])
                    else:
                        await self._user_sync_store.requeue_users(
                            self.node_id, [ClaimedUser(entry.token, entry.user) for entry in chunk]
                        )
            except Exception as exc:
                if not fenced:
                    raise
                raise _FencedRequeueError(
                    f"returning kept claims to a full sync: {type(exc).__name__}: {exc!s}"
                ) from exc
            for entry in chunk:
                entry.queued_at = now
            self._work_available.set()

    async def _sync_worker(self) -> None:
        """Drain bounded batches, retaining wakes and retrying failures with backoff."""
        retry_delay = 1.0
        claimed: list[ClaimedUser] = []
        loop = asyncio.get_running_loop()
        try:
            while not self.is_shutting_down():
                try:
                    await asyncio.wait_for(self._work_available.wait(), timeout=self._sync_wait_timeout())
                except TimeoutError:
                    # No await between this check and task exit: an enqueue either
                    # keeps this worker alive or sees a completed task and starts one.
                    if not self._work_available.is_set() and self._next_wake_at() == math.inf:
                        return
                self._raise_systemic_hard_reset_if_due()
                round_epoch = self._sync_connection_epoch
                delivery_epoch = None
                try:
                    health = await self.get_health()
                    if health in (Health.NOT_CONNECTED, Health.INVALID):
                        return
                    if health == Health.BROKEN:
                        await asyncio.sleep(retry_delay)
                        retry_delay = min(retry_delay * 2, 30.0)
                        continue
                    if self._sync_unretired:
                        await self._retire_unretired()
                    if self._sync_retries:
                        await self._queue_due_rejected_users()
                    # Store latency, resolver, transport lock and all stream chunks
                    # share one deadline ending before another worker can own the lease.
                    budget = self._sync_lease_seconds - min(1.0, self._sync_lease_seconds / 4)
                    self._sync_round_end = loop.time() + budget
                    self._updated_in_round.clear()
                    async with asyncio.timeout_at(self._sync_round_end):
                        claimed = await self._claim_pending_users()
                        self._mark_claimed_back(claimed)
                        if claimed:
                            active, generation = await self._fence_state()
                            if active or generation != self._claim_generation:
                                # A snapshot began during the claim. Nothing has
                                # been sent, so defer without counting a failure.
                                await self._requeue_claimed_users(claimed)
                                claimed = []
                        failed = await self._deliver_claimed_users(claimed) if claimed else []
                        delivery_epoch = getattr(failed, "epoch", None)
                    if not claimed:
                        await asyncio.sleep(self._sync_poll_interval)
                        continue
                    # Users the node rejected on their own leave the queue (acked below)
                    # and are queued again after a backoff, so they cannot hold back later work.
                    # Users the round had no sends left to test are queued again at the next round.
                    isolated = getattr(failed, "isolated", ())
                    deferred = getattr(failed, "deferred", ())
                    mode = self._retry_mode()
                    tokens = {item.user.email: item.token for item in claimed}
                    for user, detail in isolated:
                        self._hold_rejected_user(user, detail, tokens[user.email])
                    for user, detail in deferred:
                        group, alone = failed.groups.get(user.email, (None, failed.deferred_alone))
                        self._defer_untested_user(user, detail, alone, group, tokens[user.email])
                    failed_emails = {user.email for user in failed}
                    kept = {user.email for user, _ in (*isolated, *deferred)}
                    if mode == "lease":
                        replaced = kept & self._updated_in_round
                        for email in replaced:
                            self._sync_retries.pop(email, None)
                        kept -= replaced
                        failed_emails |= replaced
                    if self._sync_retries:
                        for item in claimed:
                            if item.user.email not in failed_emails and item.user.email not in kept:
                                self._sync_retries.pop(item.user.email, None)
                    released = failed_emails if mode == "refresh" else failed_emails | kept
                    async with asyncio.timeout(self._internal_timeout):
                        await self._ack_claimed_users([item for item in claimed if item.user.email not in released])
                        if mode == "hold":
                            await self._hold_claimed_users([item for item in claimed if item.user.email in kept])
                        await self._requeue_claimed_users(
                            [item for item in claimed if item.user.email in failed_emails]
                        )
                    claimed = []
                    epoch = round_epoch if delivery_epoch is None else delivery_epoch
                    if failed:
                        await self._increment_user_sync_failure(epoch)
                        await asyncio.sleep(retry_delay)
                        retry_delay = min(retry_delay * 2, 30.0)
                    elif getattr(failed, "accepted", True):
                        await self._reset_user_sync_failure_count(epoch)
                        retry_delay = 1.0
                    else:
                        if isolated and not deferred:
                            await self._reset_transport_failure_count(epoch)
                            retry_delay = 1.0
                        if failed.systemic:
                            self._count_systemic_rejection(failed.systemic, epoch)
                except Exception as exc:
                    self.logger.warning(f"[{self.name}] User sync failed; retrying: {type(exc).__name__}: {exc!s}")
                    self._work_available.set()
                    self._recovery_until = loop.time() + self._sync_lease_seconds
                    with suppress(Exception):
                        async with asyncio.timeout(self._internal_timeout):
                            await self._requeue_claimed_users(claimed)
                    claimed = []
                    if not isinstance(exc, _FencedRequeueError):
                        await self._increment_user_sync_failure(
                            round_epoch if delivery_epoch is None else delivery_epoch
                        )
                    await asyncio.sleep(retry_delay)
                    retry_delay = min(retry_delay * 2, 30.0)
        finally:
            if claimed:
                # Cancellation releases owned claims; if storage is unavailable,
                # their leases retain the work for the next worker to recover.
                with suppress(Exception):
                    async with asyncio.timeout(self._internal_timeout):
                        await self._requeue_claimed_users(claimed)
            if self._sync_worker_task is asyncio.current_task():
                self._sync_worker_task = None

    async def full_sync_in_progress(self) -> bool:
        return (await self._fence_state())[0]

    async def _renew_full_sync(self, token: str, lease_seconds: float, held: FullSyncHold) -> None:
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(lease_seconds / 3)
            started = loop.time()
            try:
                async with asyncio.timeout_at(held.until):
                    renewed = await self._user_sync_store.renew_full_sync(self.node_id, token, lease_seconds)
                if renewed:
                    held.until = started + lease_seconds
                    continue
            except Exception as exc:
                # Fail closed when the store cannot confirm ownership. The owner
                # must stop before a competing snapshot can acquire this fence.
                self.logger.warning(f"[{self.name}] Full-sync lease renewal failed: {type(exc).__name__}")
            held.lost = True
            held.owner.cancel()
            return

    @asynccontextmanager
    async def full_sync_fence(self, lease_seconds: float = 120.0) -> AsyncIterator[FullSyncHold]:
        """Pause shared delta delivery while a fresh snapshot is read and applied.

        Requires SnapshotUserSyncStoreProtocol; no unsafe process-local fallback
        is used for an external store missing shared coordination.
        """
        if not math.isfinite(lease_seconds) or lease_seconds <= 0:
            raise ValueError("lease_seconds must be finite and positive")
        store = self._user_sync_store
        methods = (
            "begin_full_sync",
            "renew_full_sync",
            "end_full_sync",
            "fence_state",
            "capture_queued",
            "retire_captured",
        )
        if not all(callable(getattr(store, method, None)) for method in methods):
            raise NodeAPIError(-2, "Full snapshot coordination requires SnapshotUserSyncStoreProtocol")
        loop = asyncio.get_running_loop()
        started = loop.time()
        async with asyncio.timeout(lease_seconds):
            token = await store.begin_full_sync(self.node_id, self.worker_id, lease_seconds)
        if token is None:
            raise NodeAPIError(409, "A full user sync is already in progress for this node")
        held = FullSyncHold(asyncio.current_task(), started + lease_seconds)
        renewal = asyncio.create_task(self._renew_full_sync(token, lease_seconds, held))
        try:
            held.check()
            yield held
            held.check()
        except asyncio.CancelledError:
            if not held.lost:
                raise
            asyncio.current_task().uncancel()
            raise NodeAPIError(409, "Full user sync aborted after losing its lease") from None
        finally:
            renewal.cancel()
            with suppress(asyncio.CancelledError):
                await renewal
            with suppress(Exception):
                async with asyncio.timeout(self._internal_timeout):
                    await store.end_full_sync(self.node_id, token)
            await self.wake_sync_worker()

    async def capture_queued_work(self) -> dict[str, int]:
        """Under a full-sync fence, wait for deliveries and capture pending revisions."""
        if not await self.full_sync_in_progress():
            raise NodeAPIError(409, "Capture queued work inside full_sync_fence()")
        async with asyncio.timeout(self._sync_lease_seconds + 5):
            while True:
                captured, active = await self._user_sync_store.capture_queued(self.node_id)
                if not active:
                    return captured
                await asyncio.sleep(min(self._sync_poll_interval, 0.2))

    async def retire_queued_work(self, captured: dict[str, int]) -> None:
        """Retire only captured revisions after a successful authoritative snapshot."""
        await self._user_sync_store.retire_captured(self.node_id, captured)

    async def sync_users_from_source(
        self, load_users: Callable[[], Awaitable[list[User]]], timeout: int | None = None
    ) -> None:
        """Read a fresh full snapshot after quiescing deltas, then retire covered work."""
        async with self.full_sync_fence() as held:
            captured = await self.capture_queued_work()
            users = await load_users()
            held.check()
            await self.sync_users(users, flush_pending=False, timeout=timeout)
            held.check()
            await self.retire_queued_work(captured)

    async def _make_json_request(
        self,
        method: str,
        endpoint: str,
        timeout: int | None = None,
        json: dict[str, Any] | None = None,
    ) -> BufferedResponse:
        """Make an HTTP request to the node's REST API."""
        if timeout is None:
            timeout = self._default_timeout

        try:
            async with self._json_client.request(
                method=method, url=endpoint, json=json, timeout=make_timeout(timeout)
            ) as raw_response:
                response = await buffer_response(raw_response)
            response.raise_for_status()
            return response

        except BufferedStatusError as e:
            detail = ""
            try:
                data = e.response.json()
                if isinstance(data, dict):
                    detail = data.get("detail", "")
                else:
                    detail = str(data)
            except (JSONDecodeError, ValueError):
                detail = e.response.text

            raise NodeAPIError(code=e.response.status_code, detail=detail) from e

        except (TimeoutError, aiohttp.ClientError) as e:
            raise NodeAPIError(code=-5, detail=f"Request error: {verification_error_detail(e)}") from e

    async def check_connectivity(self) -> bool:
        """Check if the node service is reachable via its REST API."""
        try:
            response = await self._make_json_request(method="GET", endpoint="/", timeout=5)
            return response.status_code == 200
        except NodeAPIError as e:
            self.logger.error(f"[{self.name}] Connectivity check failed: {e!s}")
            return False

    async def _run_coordinated_update(
        self,
        operation: LifecycleOperation,
        endpoint: str,
        json: dict[str, Any] | None = None,
    ) -> BufferedResponse:
        if not (await self.check_connectivity()):
            raise NodeAPIError(code=503, detail="Node service is not reachable")

        lease = await self._acquire_lifecycle_lease(operation)
        try:
            return await self._make_json_request(
                method="POST", endpoint=endpoint, json=json, timeout=MAINTENANCE_TIMEOUTS[operation]
            )
        finally:
            await self._release_lifecycle_lease(lease)

    async def update_node(self) -> BufferedResponse:
        """Trigger a node update via the REST API."""
        return await self._run_coordinated_update(LifecycleOperation.UPDATE_NODE, "/node/update")

    async def update_core(self, json: dict) -> BufferedResponse:
        """Update the core with ``{"core_version": "latest"}`` or a release version."""
        return await self._run_coordinated_update(LifecycleOperation.UPDATE_CORE, "/node/core_update", json)

    async def update_geofiles(self, json: dict) -> BufferedResponse:
        """Update geofiles with ``{"region": "iran|russia|china"}``."""
        return await self._run_coordinated_update(LifecycleOperation.UPDATE_GEOFILES, "/node/geofiles", json)

    async def hard_reset(self) -> BufferedResponse:
        """Trigger a hard reset of the remote node service via the REST API.

        This posts to ``/node/hard_reset`` on the management API, which
        instructs ``node-serviced`` to run ``pg-node restart`` (or the configured
        application name). The node container is restarted, so the node will be
        unreachable until it comes back up.

        After the call succeeds the local health state is set to NOT_CONNECTED
        so any subsequent operation (e.g. ``start()``) knows it must reconnect.

        Raises:
            NodeAPIError: code 503 if the management API is unreachable.
            NodeAPIError: code 409 if another lifecycle operation is in-flight.
            NodeAPIError: code 500 if the restart command reports a failure.
        """
        response = await self._run_coordinated_update(LifecycleOperation.HARD_RESET, "/node/hard_reset")
        # The remote service has been restarted; clear local state.
        await self.disconnect()
        return response
