import asyncio
import itertools
import logging
import math
import random
import ssl
import time
import weakref
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from types import TracebackType
from typing import Any, NoReturn, Self, TypeVar, cast

from google.protobuf.message import Message
from grpclib.client import Channel, Handler, Stream, UnaryUnaryMethod
from grpclib.config import Configuration
from grpclib.const import Status
from grpclib.exceptions import GRPCError, StreamTerminatedError
from grpclib.protocol import H2Protocol
from python_socks.async_.asyncio import Proxy

from PasarGuardNodeBridge.abstract_node import PasarGuardNode
from PasarGuardNodeBridge.common import service_grpc
from PasarGuardNodeBridge.common import service_pb2 as service
from PasarGuardNodeBridge.controller import FailedUsers, Health, NodeAPIError, core_unreachable
from PasarGuardNodeBridge.log_stream import deliver_stream_error
from PasarGuardNodeBridge.storage import LifecycleOperation, LifecycleStatus
from PasarGuardNodeBridge.tls import TLSPolicy, TLSStatus, verification_error_detail
from PasarGuardNodeBridge.utils import format_host_for_url, grpc_to_http_status, normalize_host, progress_deadline

RequestT = TypeVar("RequestT", bound=Message)
ResponseT = TypeVar("ResponseT", bound=Message)

_SEQUENCE = itertools.count(1)


class _CountedStream:
    def __init__(self, channel: "RetirableChannel", stream: Stream):
        self._channel = channel
        self._stream = stream

    def __getattr__(self, name):
        return getattr(self._stream, name)

    async def __aenter__(self):
        self._channel._call_opened()
        try:
            return await self._stream.__aenter__()
        except BaseException:
            self._channel._call_closed()
            raise

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        try:
            return await self._stream.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            self._channel._call_closed()


class _AbortOnCloseProtocol(H2Protocol):
    last_received = 0
    received_at = 0.0

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        super().connection_made(transport)
        graceful_close = self.connection.close

        def close() -> None:
            graceful_close()
            cast(asyncio.Transport, transport).abort()

        self.connection.close = close

    def data_received(self, data: bytes) -> None:
        self.last_received = next(_SEQUENCE)
        self.received_at = time.monotonic()
        super().data_received(data)

    def ping(self) -> None:
        self.connection._connection.ping(bytes(8))
        self.connection.flush()


class RetirableChannel(Channel):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._open_calls = 0
        self._retired = False
        self._grace_timer: asyncio.TimerHandle | None = None
        self._ping_timer: asyncio.TimerHandle | None = None

    def _protocol_factory(self) -> H2Protocol:
        return _AbortOnCloseProtocol(Handler(), self._config, self._h2_config)

    def request(self, *args, **kwargs):
        return _CountedStream(self, super().request(*args, **kwargs))

    def _open_protocol(self) -> _AbortOnCloseProtocol | None:
        protocol = self._protocol
        if not self._connected or not isinstance(protocol, _AbortOnCloseProtocol) or protocol.connection.is_closing():
            return None
        return protocol

    def silent_since(self, mark: int) -> bool:
        protocol = self._open_protocol()
        return protocol is not None and protocol.last_received < mark

    def last_received_at(self) -> float:
        protocol = self._open_protocol()
        return 0.0 if protocol is None else protocol.received_at

    def retire(self, grace: float) -> None:
        self._retired = True
        self._grace_timer = asyncio.get_running_loop().call_later(grace, self.close)
        if not self._open_calls:
            self.close()

    def retire_unless_answered(self, grace: float, answer_within: float) -> None:
        self.retire(grace)
        protocol = self._open_protocol()
        if protocol is None:
            return
        if self._ping_timer is not None:
            self._ping_timer.cancel()
        asked = next(_SEQUENCE)
        protocol.ping()
        self._ping_timer = asyncio.get_running_loop().call_later(
            answer_within, self._close_if_unanswered, protocol, asked
        )

    def drop_unless_answered(self, answer_within: float) -> None:
        protocol = self._open_protocol()
        if protocol is None or self._ping_timer is not None:
            return
        asked = next(_SEQUENCE)
        protocol.ping()
        self._ping_timer = asyncio.get_running_loop().call_later(
            answer_within, self._drop_if_unanswered, protocol, asked
        )

    def _drop_if_unanswered(self, protocol: _AbortOnCloseProtocol, asked: int) -> None:
        self._ping_timer = None
        if self._protocol is protocol and self.silent_since(asked):
            protocol.processor.close("Connection lost: the node did not answer a ping")

    def _close_if_unanswered(self, protocol: _AbortOnCloseProtocol, asked: int) -> None:
        self._ping_timer = None
        if self._protocol is protocol and self.silent_since(asked):
            self.close()

    def close(self) -> None:
        self._retired = True
        for timer in (self._grace_timer, self._ping_timer):
            if timer is not None:
                timer.cancel()
        self._grace_timer = None
        self._ping_timer = None
        super().close()

    def _call_opened(self) -> None:
        self._open_calls += 1

    def _call_closed(self) -> None:
        self._open_calls -= 1
        if self._retired and not self._open_calls:
            self.close()


class _Transfer:
    def __init__(self, channel: object) -> None:
        self.channel = channel
        self.started = time.monotonic()

    def quiet_for(self) -> float:
        received = self.channel.last_received_at() if isinstance(self.channel, RetirableChannel) else 0.0
        return time.monotonic() - max(self.started, received)


class ProxiedChannel(RetirableChannel):
    def __init__(self, *args: Any, proxy_url: str, proxy_rdns: bool | None = None, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._proxy_url = proxy_url
        self._proxy_rdns = proxy_rdns

    async def _create_connection(self) -> H2Protocol:
        proxy = Proxy.from_url(self._proxy_url, rdns=self._proxy_rdns)
        sock = await proxy.connect(dest_host=self._host, dest_port=self._port)
        server_hostname = self._config.ssl_target_name_override or self._host
        try:
            _, protocol = await self._loop.create_connection(
                self._protocol_factory,
                sock=sock,
                ssl=self._ssl,
                server_hostname=(server_hostname if self._ssl is not None else None),
            )
        except BaseException:
            sock.close()
            raise
        return protocol


class VerifiedChannel(RetirableChannel):
    def __init__(self, *args: Any, tls_policy: TLSPolicy, tls_status: TLSStatus | None = None, **kwargs: Any) -> None:
        self._tls_policy = tls_policy
        self._tls_status = tls_status
        super().__init__(*args, **kwargs)

    async def _create_connection(self) -> H2Protocol:
        policy = self._tls_policy
        status = self._tls_status
        try:
            protocol = await super()._create_connection()
            if policy is not self._tls_policy:
                protocol.connection._transport.abort()
                raise ConnectionError("TLS verification configuration changed while connecting; reconnect required")
            policy.guard(protocol.connection._transport, self._host, status)
            return protocol
        except Exception as error:
            if status is not None:
                status.failed(error)
            raise


class VerifiedProxiedChannel(VerifiedChannel, ProxiedChannel):
    pass


CAPABILITIES_HEADER = "pg-capabilities"
KEEPALIVE_CAPABILITY = "keepalive-policy-v1"
CAPABILITY_PROBE_TIMEOUT = 5.0
KEEPALIVE_TIME = 10.0
KEEPALIVE_TIMEOUT = 10.0
RETIRED_CHANNEL_GRACE = 600.0
SILENT_CONNECTION_PING_TIMEOUT = 10.0


def parse_capabilities(value: str | bytes | None) -> frozenset[str]:
    if isinstance(value, bytes):
        value = value.decode("ascii", errors="replace")
    if not value:
        return frozenset()
    return frozenset(token.strip() for token in value.split(",") if token.strip())


class Node(PasarGuardNode):
    def __init__(
        self,
        address: str,
        port: int,
        api_port: int,
        api_key: str,
        name: str = "default",
        extra: dict[str, Any] | None = None,
        logger: logging.Logger | None = None,
        default_timeout: int = 10,
        internal_timeout: int = 15,
        max_message_size: int | None = None,
        proxy: str | None = None,
        *,
        server_ca: str | None = None,
        certificate_sha256: str | None = None,
        **kwargs: Any,
    ) -> None:
        self._retired_channels: weakref.WeakSet[RetirableChannel] = weakref.WeakSet()
        self._replacement: weakref.ref[RetirableChannel] | None = None
        host_for_url = format_host_for_url(address)
        service_url = f"https://{host_for_url}:{api_port}/"
        super().__init__(
            api_key,
            service_url,
            name,
            extra,
            logger,
            default_timeout,
            internal_timeout,
            proxy,
            server_ca=server_ca,
            certificate_sha256=certificate_sha256,
            **kwargs,
        )

        try:
            # Set HTTP/2 window sizes to 64MB to handle large node configurations
            # Default is 4MB which can be exceeded with many users or large configs
            # http2_connection_window_size and http2_stream_window_size control max message size
            if max_message_size is None:
                max_message_size = 64 * 1024 * 1024  # 64MB
            self._max_message_size = max_message_size
            if self._proxy is not None and not self._proxy.grpc_supported:
                raise NodeAPIError(-7, f"{self._proxy.scheme.upper()} proxies are not supported for gRPC transport")
            self._address = address
            self._port = port
            self._keepalive = False
            self._capabilities: frozenset[str] = frozenset()
            self.channel = self._make_channel(keepalive=False)
            self._client = service_grpc.NodeServiceStub(self.channel)
            self._metadata = {"x-api-key": api_key}
        except NodeAPIError:
            raise
        except Exception as e:
            raise NodeAPIError(-1, f"Channel initialization failed: {e!s}")

        self._node_lock = asyncio.Lock()

    def _make_channel(self, keepalive: bool) -> RetirableChannel:
        channel_class = VerifiedChannel if self._proxy is None else VerifiedProxiedChannel
        channel_kwargs = {} if self._proxy is None else {"proxy_url": self._proxy.url, "proxy_rdns": self._proxy.rdns}
        keepalive_settings = (
            {
                "_keepalive_time": KEEPALIVE_TIME,
                "_keepalive_timeout": KEEPALIVE_TIMEOUT,
                "_keepalive_permit_without_calls": True,
                "_http2_max_pings_without_data": 0,
                "_http2_min_sent_ping_interval_without_data": KEEPALIVE_TIME,
            }
            if keepalive
            else {"_keepalive_timeout": 10}
        )
        return channel_class(
            host=normalize_host(self._address),
            tls_policy=self._tls_policy,
            tls_status=self._service_tls_status,
            port=self._port,
            ssl=self.ctx,
            config=Configuration(
                http2_connection_window_size=self._max_message_size,
                http2_stream_window_size=self._max_message_size,
                **keepalive_settings,
            ),
            **channel_kwargs,
        )

    def _use_keepalive(self, wanted: bool) -> None:
        if wanted == self._keepalive:
            return
        retired = self.channel
        self.channel = self._make_channel(keepalive=wanted)
        self._client = service_grpc.NodeServiceStub(self.channel)
        self._keepalive = wanted
        self._retired_channels.add(retired)
        retired.retire(RETIRED_CHANNEL_GRACE)

    async def configure_tls(self, *, server_ca: str | None = None, certificate_sha256: str | None = None) -> None:
        await super().configure_tls(server_ca=server_ca, certificate_sha256=certificate_sha256)
        self._retired_channels.add(self.channel)
        self.channel = self._make_channel(keepalive=self._keepalive)
        self._client = service_grpc.NodeServiceStub(self.channel)

    def _recycle_silent_channel(self, channel: object, sent: int) -> None:
        if not isinstance(channel, RetirableChannel) or channel is not self.channel or channel._retired:
            return
        if not channel.silent_since(sent):
            return
        unproven = self._replacement is not None and self._replacement() is channel and not channel._calls_succeeded
        if unproven:
            channel.drop_unless_answered(SILENT_CONNECTION_PING_TIMEOUT)
            return
        self.channel = self._make_channel(keepalive=self._keepalive)
        self._client = service_grpc.NodeServiceStub(self.channel)
        self._replacement = weakref.ref(self.channel)
        self._retired_channels.add(channel)
        channel.retire_unless_answered(RETIRED_CHANNEL_GRACE, SILENT_CONNECTION_PING_TIMEOUT)
        self.logger.warning(
            f"[{self.name}] Nothing arrived from the node since a call that timed out was sent; "
            "the next calls use a new connection"
        )

    async def _probe_capabilities(self) -> frozenset[str]:
        try:
            async with (
                asyncio.timeout(min(CAPABILITY_PROBE_TIMEOUT, self._internal_timeout)),
                self._client.GetBaseInfo.open(metadata=self._metadata) as stream,
            ):
                await stream.send_message(service.Empty(), end=True)
                await stream.recv_message()
                await stream.recv_trailing_metadata()
                header = stream.initial_metadata.get(CAPABILITIES_HEADER) if stream.initial_metadata else None
                return parse_capabilities(header)
        except Exception as e:
            self.logger.debug(
                f"[{self.name}] Capability probe failed; assuming none | Error: {type(e).__name__} - {e!s}"
            )
            return frozenset()

    async def connect(self, node_version: str, core_version: str, tasks: list | None = None):
        self._capabilities = await self._probe_capabilities()
        self._use_keepalive(KEEPALIVE_CAPABILITY in self._capabilities)
        await super().connect(node_version, core_version, tasks)

    def _close_chan(self) -> None:
        """Close gRPC channel"""
        channels = list(getattr(self, "_retired_channels", ()))
        if hasattr(self, "channel"):
            channels.append(self.channel)
        for channel in channels:
            try:
                channel.close()
            except Exception as e:
                self.logger.debug(f"[{self.name}] Failed to close gRPC channel | Error: {type(e).__name__} - {e!s}")

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        await self.stop()
        self._close_chan()

    def __del__(self) -> None:
        self._close_chan()

    def _handle_error(self, error: BaseException) -> NoReturn:
        """Convert gRPC errors to NodeAPIError with HTTP status codes."""
        if isinstance(error, asyncio.TimeoutError):
            raise NodeAPIError(-1, "Request timed out")
        elif isinstance(error, ssl.SSLCertVerificationError):
            raise NodeAPIError(-2, verification_error_detail(error))
        elif isinstance(error, GRPCError):
            http_status = grpc_to_http_status(error.status)
            message = error.message or "Unknown gRPC error"
            raise NodeAPIError(http_status, message)
        elif isinstance(error, StreamTerminatedError):
            raise NodeAPIError(-1, f"Stream terminated: {error!s}")
        else:
            raise NodeAPIError(0, str(error))

    async def _handle_grpc_request(
        self,
        method: UnaryUnaryMethod[RequestT, ResponseT],
        request: RequestT,
        timeout: float | None = None,
        idle: float | None = None,
    ) -> ResponseT:
        """Handle a gRPC request and convert errors to NodeAPIError."""
        timeout = timeout or self._internal_timeout
        sent = next(_SEQUENCE)
        channel = getattr(method, "channel", None)
        try:
            if idle is None:
                return await asyncio.wait_for(method(request, metadata=self._metadata), timeout=timeout)
            async with progress_deadline(timeout, idle, _Transfer(channel).quiet_for):
                return await method(request, metadata=self._metadata)
        except Exception as e:
            if isinstance(e, TimeoutError):
                self._recycle_silent_channel(channel, sent)
            self._handle_error(e)

    async def start(
        self,
        config: str,
        backend_type: service.BackendType,
        users: list[service.User],
        keep_alive: int = 0,
        exclude_inbounds: list[str] | None = None,
        timeout: int | None = None,
    ) -> service.BaseInfoResponse | None:
        """Start the node with proper task management"""
        exclude_inbounds = exclude_inbounds or []
        timeout = timeout or self._default_timeout
        health = await self.get_health()
        if health is Health.INVALID:
            raise NodeAPIError(code=-4, detail="Invalid node")

        req = service.Backend(
            type=backend_type, config=config, users=users, keep_alive=keep_alive, exclude_inbounds=exclude_inbounds
        )

        lease = await self._acquire_lifecycle_lease(LifecycleOperation.START)
        try:
            async with self._node_lock:
                info: service.BaseInfoResponse = await self._handle_grpc_request(
                    method=self._client.Start,
                    request=req,
                    timeout=timeout,
                )

                if not info.started:
                    raise NodeAPIError(500, "Failed to start the node")

                try:
                    await self.connect(info.node_version, info.core_version)
                except Exception as e:
                    await self.disconnect()
                    self._handle_error(e)
                await self._clear_rejected_users(bool(users))

                await self._release_lifecycle_lease(
                    lease,
                    LifecycleStatus.HEALTHY,
                    desired=LifecycleStatus.HEALTHY,
                    node_version=info.node_version,
                    core_version=info.core_version,
                )
                return info
        except BaseException:
            await self._release_lifecycle_lease(lease, LifecycleStatus.BROKEN, desired=LifecycleStatus.HEALTHY)
            raise

    async def stop(self, timeout: int | None = None) -> None:
        """Stop the node with proper cleanup"""
        timeout = timeout or self._default_timeout
        try:
            if await self.get_health() is Health.NOT_CONNECTED:
                return

            lease = await self._acquire_lifecycle_lease(LifecycleOperation.STOP)
            try:
                async with self._node_lock:
                    await self.disconnect()

                    try:
                        await self._handle_grpc_request(
                            method=self._client.Stop,
                            request=service.Empty(),
                            timeout=timeout,
                        )
                    except Exception as e:
                        self.logger.debug(
                            f"[{self.name}] Best-effort Stop request failed | Error: {type(e).__name__} - {e!s}"
                        )
                    await self._release_lifecycle_lease(lease, LifecycleStatus.STOPPED, desired=LifecycleStatus.STOPPED)
            except BaseException:
                await self._release_lifecycle_lease(lease, LifecycleStatus.BROKEN, desired=LifecycleStatus.STOPPED)
                raise
        finally:
            await self._json_client.close()

    async def info(self, timeout: int | None = None) -> service.BaseInfoResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetBaseInfo,
            request=service.Empty(),
            timeout=timeout,
        )

    async def get_system_stats(self, timeout: int | None = None) -> service.SystemStatsResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetSystemStats,
            request=service.Empty(),
            timeout=timeout,
        )

    async def get_backend_stats(self, timeout: int | None = None) -> service.BackendStatsResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetBackendStats,
            request=service.Empty(),
            timeout=timeout,
        )

    async def get_stats(
        self, stat_type: service.StatType, reset: bool = True, name: str = "", timeout: int | None = None
    ) -> service.StatResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetStats,
            request=service.StatRequest(reset=reset, name=name, type=stat_type),
            timeout=timeout,
        )

    async def get_outbounds_latency(self, name: str = "", timeout: int | None = None) -> service.LatencyResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetOutboundsLatency,
            request=service.LatencyRequest(name=name),
            timeout=timeout,
        )

    async def get_user_online_stats(self, email: str, timeout: int | None = None) -> service.OnlineStatResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetUserOnlineStats,
            request=service.StatRequest(name=email),
            timeout=timeout,
        )

    async def get_user_online_ip_list(
        self, email: str, timeout: int | None = None
    ) -> service.StatsOnlineIpListResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetUserOnlineIpListStats,
            request=service.StatRequest(name=email),
            timeout=timeout,
        )

    async def sync_users(
        self, users: list[service.User], flush_pending: bool = False, timeout: int | None = None
    ) -> service.Empty | None:
        timeout, idle = self._sync_users_timeouts(len(users), timeout)
        if flush_pending:
            await self.flush_pending_users()

        epoch = self._sync_connection_epoch
        async with self._node_lock:
            response = await self._handle_grpc_request(
                method=self._client.SyncUsers,
                request=service.Users(users=users),
                timeout=timeout,
                idle=idle,
            )
        await self._clear_rejected_users(bool(users), epoch)
        return response

    async def sync_users_chunked(
        self,
        users: list[service.User],
        chunk_size: int = 100,
        flush_pending: bool = False,
        timeout: int | None = None,
    ) -> list[service.User]:
        """Send users via the client-streaming SyncUsersChunked RPC. Returns failed users."""
        if chunk_size <= 0:
            raise NodeAPIError(code=-2, detail="chunk_size must be positive")

        timeout = timeout or self._default_timeout
        if flush_pending:
            await self.flush_pending_users()

        chunk_count = max(1, math.ceil(len(users) / chunk_size))
        budget = timeout + self._internal_timeout * (chunk_count + 2)
        async with self._node_lock:
            method = self._client.SyncUsersChunked
            sent = next(_SEQUENCE)
            try:
                async with (
                    progress_deadline(budget, timeout, _Transfer(getattr(method, "channel", None)).quiet_for),
                    method.open(metadata=self._metadata) as stream,
                ):
                    if not users:
                        await asyncio.wait_for(
                            stream.send_message(service.UsersChunk(index=0, last=True)),
                            timeout=self._internal_timeout,
                        )
                    else:
                        total_users = len(users)
                        for index, start in enumerate(range(0, total_users, chunk_size)):
                            chunk_users = users[start : start + chunk_size]
                            is_last = start + chunk_size >= total_users
                            await asyncio.wait_for(
                                stream.send_message(service.UsersChunk(users=chunk_users, index=index, last=is_last)),
                                timeout=self._internal_timeout,
                            )

                    await stream.end()
                    await stream.recv_message()
                    return []
            except Exception as e:
                if isinstance(e, TimeoutError):
                    self._recycle_silent_channel(getattr(method, "channel", None), sent)
                error_type = type(e).__name__
                self.logger.warning(
                    f"[{self.name}] Chunked gRPC sync failed for {len(users)} user(s) | Error: {error_type} - {e!s}"
                )
                # The node answers INTERNAL "failed to update users" (or "user sync failed" on nodes that
                # hide the backend error) when its backend refused the batch; anything else (UNAVAILABLE,
                # a failed stream, a timeout) is a transport or availability error.
                rejected = (
                    isinstance(e, GRPCError)
                    and e.status is Status.INTERNAL
                    and (e.message or "").startswith(("failed to update users", "user sync failed"))
                    and not core_unreachable(e.message or "")
                )
                return FailedUsers(users, rejected=rejected, detail=e.message if rejected else str(e))

    async def list_routing_rules(self, timeout: int | None = None) -> service.RoutingRulesResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.ListRoutingRules,
            request=service.Empty(),
            timeout=timeout,
        )

    async def get_balancer_info(self, tag: str, timeout: int | None = None) -> service.BalancerInfoResponse | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.GetBalancerInfo,
            request=service.BalancerInfoRequest(tag=tag),
            timeout=timeout,
        )

    async def test_route(
        self,
        inbound_tag: str = "",
        network: str = "",
        target_ip: str = "",
        target_domain: str = "",
        target_port: int = 0,
        protocol: str = "",
        user: str = "",
        attributes: dict[str, str] | None = None,
        field_selectors: list[str] | None = None,
        publish_result: bool = False,
        timeout: int | None = None,
    ) -> service.RouteResult | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.TestRoute,
            request=service.TestRouteRequest(
                inbound_tag=inbound_tag,
                network=network,
                target_ip=target_ip,
                target_domain=target_domain,
                target_port=target_port,
                protocol=protocol,
                user=user,
                attributes=attributes or {},
                field_selectors=field_selectors or [],
                publish_result=publish_result,
            ),
            timeout=timeout,
        )

    async def add_backend(
        self,
        config: str,
        backend_type: service.BackendType,
        users: list[service.User],
        exclude_inbounds: list[str] = [],
        timeout: int | None = None,
    ) -> service.Empty | None:
        timeout = timeout or self._default_timeout
        if await self.get_health() is Health.INVALID:
            raise NodeAPIError(code=-4, detail="Invalid node")

        async with self._node_lock:
            return await self._handle_grpc_request(
                method=self._client.AddBackend,
                request=service.Backend(
                    type=backend_type,
                    config=config,
                    users=users,
                    exclude_inbounds=exclude_inbounds,
                ),
                timeout=timeout,
            )

    async def remove_backend(
        self, backend_type: service.BackendType, timeout: int | None = None
    ) -> service.Empty | None:
        timeout = timeout or self._default_timeout
        async with self._node_lock:
            return await self._handle_grpc_request(
                method=self._client.RemoveBackend,
                request=service.RemoveBackendRequest(type=backend_type),
                timeout=timeout,
            )

    async def list_backends(self, timeout: int | None = None) -> service.BackendList | None:
        timeout = timeout or self._default_timeout
        return await self._handle_grpc_request(
            method=self._client.ListBackends,
            request=service.Empty(),
            timeout=timeout,
        )

    async def add_routing_rule(
        self, rule: str, should_reset: bool = False, timeout: int | None = None
    ) -> service.Empty | None:
        timeout = timeout or self._default_timeout
        # Serialize state-changing routing calls under the node lock, like the other
        # mutating ops (start/stop/sync_users), so a rule change can't race a
        # concurrent core restart (read-only routing methods stay lock-free).
        async with self._node_lock:
            return await self._handle_grpc_request(
                method=self._client.AddRoutingRule,
                request=service.AddRoutingRuleRequest(rule=rule, should_reset=should_reset),
                timeout=timeout,
            )

    async def remove_routing_rule(self, rule_tag: str, timeout: int | None = None) -> service.Empty | None:
        timeout = timeout or self._default_timeout
        async with self._node_lock:
            return await self._handle_grpc_request(
                method=self._client.RemoveRoutingRule,
                request=service.RemoveRoutingRuleRequest(rule_tag=rule_tag),
                timeout=timeout,
            )

    async def override_balancer_target(
        self, balancer_tag: str, target: str, timeout: int | None = None
    ) -> service.Empty | None:
        timeout = timeout or self._default_timeout
        async with self._node_lock:
            return await self._handle_grpc_request(
                method=self._client.OverrideBalancerTarget,
                request=service.OverrideBalancerTargetRequest(balancer_tag=balancer_tag, target=target),
                timeout=timeout,
            )

    async def _sync_batch_users(self, users: list[service.User]) -> list[service.User]:
        """Sync users via gRPC SyncUser stream. Returns failed users."""
        failed = []
        budget = self._internal_timeout * (len(users) + 2)
        try:
            async with asyncio.timeout(budget), self._client.SyncUser.open(metadata=self._metadata) as stream:
                for user in users:
                    try:
                        await asyncio.wait_for(stream.send_message(user), timeout=self._internal_timeout)
                    except Exception as e:
                        error_type = type(e).__name__
                        self.logger.warning(
                            f"[{self.name}] Failed to sync user {user.email} | Error: {error_type} - {e!s}"
                        )
                        failed.append(user)
                await asyncio.wait_for(stream.end(), timeout=self._internal_timeout)
        except Exception as e:
            # Stream-level failure - all users failed
            error_type = type(e).__name__
            self.logger.error(f"[{self.name}] Stream failed | Error: {error_type} - {e!s}")
            return users
        return failed

    async def _check_node_health(self) -> None:
        """Health check task with proper cancellation handling"""
        health_check_interval = 10
        max_retries = 3
        retry_delay = 1.0
        retries = 0
        self.logger.debug(f"[{self.name}] Health check task started")

        try:
            while not self.is_shutting_down():
                last_health = await self.get_health()

                if last_health in (Health.NOT_CONNECTED, Health.INVALID):
                    self.logger.debug(f"[{self.name}] Health check task stopped due to node state: {last_health.name}")
                    return

                try:
                    await asyncio.wait_for(self.get_backend_stats(), timeout=10)
                    # Only update to HEALTHY if we were BROKEN or NOT_CONNECTED
                    if last_health in (Health.BROKEN, Health.NOT_CONNECTED):
                        self.logger.debug(f"[{self.name}] Node health is HEALTHY")
                        await self.set_health(Health.HEALTHY)
                    retries = 0
                    retry_delay = 1.0
                except Exception as e:
                    retries += 1
                    error_type = type(e).__name__
                    if retries >= max_retries:
                        if last_health != Health.BROKEN:
                            self.logger.error(
                                f"[{self.name}] Health check failed after {max_retries} retries, setting health to BROKEN | "
                                f"Error: {error_type} - {e!s}"
                            )
                            await self.set_health(Health.BROKEN)
                    else:
                        self.logger.warning(
                            f"[{self.name}] Health check failed, retry {retries}/{max_retries} in {retry_delay}s | "
                            f"Error: {error_type} - {e!s}"
                        )
                    await asyncio.sleep(random.uniform(max(1.0, retry_delay / 2), retry_delay))
                    retry_delay = min(retry_delay * 2, 60.0)
                    continue

                try:
                    await asyncio.wait_for(asyncio.sleep(health_check_interval), timeout=health_check_interval + 1)
                except TimeoutError:
                    continue

        except asyncio.CancelledError:
            self.logger.debug(f"[{self.name}] Health check task cancelled")
        except Exception as e:
            error_type = type(e).__name__
            self.logger.exception(f"[{self.name}] Unexpected error in health check task | Error: {error_type}")
            try:
                await self.set_health(Health.BROKEN)
            except Exception as e_set_health:
                error_type_set = type(e_set_health).__name__
                self.logger.exception(f"[{self.name}] Failed to set health to BROKEN | Error: {error_type_set}")
        finally:
            self.logger.debug(f"[{self.name}] Health check task finished")

    @asynccontextmanager
    async def stream_logs(self, max_queue_size: int = 1000) -> AsyncGenerator[asyncio.Queue[str | NodeAPIError], None]:
        """Context manager for streaming logs on-demand.

        Yields a queue that receives log messages in real-time.
        The stream is automatically closed when the context exits.

        IMPORTANT: When an error occurs during log streaming, a NodeAPIError instance
        is placed in the queue. You must check the type of each item received from
        the queue and raise it if it's an error.

        Args:
            max_queue_size: Maximum size of the log queue

        Yields:
            asyncio.Queue containing log messages (str) or NodeAPIError on failure

        Raises:
            NodeAPIError: If the stream fails to open or encounters errors during operation

        Example:
            try:
                async with node.stream_logs() as log_queue:
                    while True:
                        item = await log_queue.get()
                        # Check if we received an error
                        if isinstance(item, NodeAPIError):
                            raise item
                        # Process the log message
                        print(f"LOG: {item}")
            except NodeAPIError as e:
                print(f"Log stream failed: {e.code} - {e.detail}")
                # Reconnect or handle error
        """
        log_queue: asyncio.Queue[str | NodeAPIError] = asyncio.Queue(maxsize=max_queue_size)
        stream_task = None
        leaving = asyncio.Event()

        async def _receive_logs(stream: Stream[service.Empty, service.Log]) -> None:
            """Receive log messages and put them in the queue."""
            try:
                while True:
                    log = await stream.recv_message()
                    if log is None:
                        break

                    try:
                        await log_queue.put(log.detail)
                    except asyncio.QueueFull:
                        # Drop oldest log if queue is full
                        try:
                            log_queue.get_nowait()
                            await log_queue.put(log.detail)
                        except (asyncio.QueueEmpty, asyncio.QueueFull):
                            pass
                await stream.recv_trailing_metadata()
                ending = NodeAPIError(-1, "Log stream ended by the node")
            except asyncio.CancelledError:
                self.logger.debug(f"[{self.name}] Log stream receive task cancelled")
                raise
            except StreamTerminatedError as e:
                if leaving.is_set():
                    # Stream was cancelled intentionally, this is expected during cleanup
                    self.logger.debug(f"[{self.name}] Log stream terminated: {e!s}")
                    return
                ending = NodeAPIError(-1, f"Log stream terminated: {e!s}")
            except Exception as e:
                if leaving.is_set():
                    self.logger.debug(f"[{self.name}] Log stream closed | Error: {type(e).__name__} - {e!s}")
                    return
                # Convert exception to NodeAPIError and put directly into log queue
                # so user gets immediate notification when reading
                try:
                    self._handle_error(e)
                except NodeAPIError as api_error:
                    ending = api_error
            if leaving.is_set():
                return
            self.logger.warning(f"[{self.name}] Log stream ended | {ending.detail} (code {ending.code})")
            # Put error into log queue for immediate detection
            deliver_stream_error(log_queue, ending)

        try:
            self.logger.debug(f"[{self.name}] Opening on-demand log stream")
            async with self._client.GetLogs.open(metadata=self._metadata) as stream:
                await stream.send_message(service.Empty())
                self.logger.debug(f"[{self.name}] On-demand log stream opened successfully")

                # Start background task to receive logs
                stream_task = asyncio.create_task(_receive_logs(stream))

                try:
                    # Yield the queue to the caller
                    yield log_queue

                    # After context exits, check if background task failed
                    if stream_task.done():
                        exc = stream_task.exception()
                        if exc and not isinstance(exc, asyncio.CancelledError):
                            self._handle_error(exc)
                finally:
                    leaving.set()
                    # Cleanup: cancel the gRPC stream to unblock recv_message()
                    try:
                        await stream.cancel()
                    except Exception as e:
                        self.logger.debug(
                            f"[{self.name}] Failed to cancel gRPC stream | Error: {type(e).__name__} - {e!s}"
                        )

                    # Then cancel and wait for background task to finish
                    if stream_task and not stream_task.done():
                        stream_task.cancel()
                        try:
                            await asyncio.wait_for(stream_task, timeout=1.0)
                        except (TimeoutError, asyncio.CancelledError):
                            pass

        except NodeAPIError:
            # Already a NodeAPIError, re-raise as-is
            raise
        except Exception as e:
            error_type = type(e).__name__
            self.logger.error(f"[{self.name}] Failed to open log stream | Error: {error_type} - {e!s}")
            # Convert to NodeAPIError
            self._handle_error(e)
        finally:
            self.logger.debug(f"[{self.name}] On-demand log stream closed")
