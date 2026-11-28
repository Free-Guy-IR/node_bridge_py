import asyncio
import logging
import tempfile
import time
import unittest
import uuid

from aiohttp import web
from grpclib.config import Configuration
from grpclib.server import Server

from PasarGuardNodeBridge import NodeAPIError
from PasarGuardNodeBridge.common import service_pb2 as service
from PasarGuardNodeBridge.grpclib import Node as GrpcNode
from PasarGuardNodeBridge.rest import Node as RestNode
from PasarGuardNodeBridge.storage import InMemoryNodeLifecycleCoordinator, InMemoryUserSyncStore
from PasarGuardNodeBridge.utils import create_proxy, create_user
from tests.test_stalled_channel import GRPC_GO_INITIAL_WINDOW, NodeService, StallingRelay, UVLoopCase, uvloop
from tests.test_tls import certificate

USERS = 640
BOUND_USERS = 1000
ONE_CHUNK = 100
MANY_USERS = 4000
UPLINK_BYTES_PER_SECOND = 64 * 1024
NODE_TIMEOUT = 2
GRACE = 1.5
LARGE_WINDOW = 2 * 1024 * 1024
LARGE_WINDOW_USERS = 4150
LARGE_WINDOW_TIMEOUT = 3
LARGE_WINDOW_LINK_SECONDS = 4.2
LARGE_WINDOW_LINK_BYTES_PER_SECOND = LARGE_WINDOW / LARGE_WINDOW_LINK_SECONDS
GRPC_MESSAGE_PREFIX = 5
LINK_READ = 16384

logger = logging.getLogger("slow-link-sync-test")
logger.setLevel(logging.CRITICAL)


def realistic_users(count: int) -> list[service.User]:
    inbounds = [f"VLESS TCP REALITY {index}" for index in range(12)]
    return [
        create_user(
            str(100000 + index),
            create_proxy(
                vmess_id=str(uuid.uuid4()),
                vless_id=str(uuid.uuid4()),
                vless_flow="xtls-rprx-vision",
                trojan_password=uuid.uuid4().hex[:22],
                shadowsocks_password=uuid.uuid4().hex[:22],
                shadowsocks_method="chacha20-ietf-poly1305",
                hysteria2_password=uuid.uuid4().hex[:22],
            ),
            inbounds,
        )
        for index in range(count)
    ]


def node_arguments(port: int, server_ca: str, name: str) -> dict:
    return {
        "address": "127.0.0.1",
        "port": port,
        "api_port": port,
        "server_ca": server_ca,
        "api_key": str(uuid.uuid4()),
        "name": name,
        "node_id": f"{name}-{uuid.uuid4()}",
        "user_sync_store": InMemoryUserSyncStore(),
        "lifecycle_coordinator": InMemoryNodeLifecycleCoordinator(),
        "logger": logger,
        "default_timeout": NODE_TIMEOUT,
        "internal_timeout": NODE_TIMEOUT,
    }


def chunked_payload_bytes(users: list[service.User], chunk_size: int) -> int:
    return sum(
        GRPC_MESSAGE_PREFIX
        + len(
            service.UsersChunk(
                users=users[start : start + chunk_size], index=index, last=start + chunk_size >= len(users)
            ).SerializeToString()
        )
        for index, start in enumerate(range(0, len(users), chunk_size))
    )


class BufferedSlowLink:
    def __init__(self, upstream_port: int):
        self.upstream_port = upstream_port
        self.up_bytes_per_second: float | None = None
        self.writers = []
        self.server = None

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._relay, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _relay(self, client_reader, client_writer):
        upstream_reader, upstream_writer = await asyncio.open_connection("127.0.0.1", self.upstream_port)
        self.writers += [client_writer, upstream_writer]
        backlog = asyncio.Queue()
        await asyncio.gather(
            self._take(client_reader, backlog),
            self._deliver_paced(backlog, upstream_writer),
            self._deliver_at_once(upstream_reader, client_writer),
            return_exceptions=True,
        )

    async def _take(self, reader, backlog):
        loop = asyncio.get_running_loop()
        try:
            while data := await reader.read(LINK_READ):
                backlog.put_nowait((loop.time(), data))
        finally:
            backlog.put_nowait(None)

    async def _deliver_paced(self, backlog, writer):
        loop = asyncio.get_running_loop()
        due = 0.0
        while (item := await backlog.get()) is not None:
            arrived, data = item
            if self.up_bytes_per_second:
                due = max(due, arrived) + len(data) / self.up_bytes_per_second
                await asyncio.sleep(due - loop.time())
            writer.write(data)
            await writer.drain()
        writer.close()

    async def _deliver_at_once(self, reader, writer):
        while data := await reader.read(LINK_READ):
            writer.write(data)
            await writer.drain()
        writer.close()

    def close(self):
        for writer in self.writers:
            writer.close()
        self.server.close()


class SilentListener:
    def __init__(self):
        self.release = asyncio.Event()
        self.writers = []
        self.server = None

    async def start(self) -> int:
        self.server = await asyncio.start_server(self._hold, "127.0.0.1", 0)
        return self.server.sockets[0].getsockname()[1]

    async def _hold(self, reader, writer):
        self.writers.append(writer)
        await self.release.wait()

    def close(self):
        self.release.set()
        for writer in self.writers:
            writer.close()
        self.server.close()


class SlowLinkCase(unittest.IsolatedAsyncioTestCase):
    def assert_slower_than_the_default_timeout(self, users: list[service.User]):
        seconds = len(service.Users(users=users).SerializeToString()) / UPLINK_BYTES_PER_SECOND
        self.assertGreater(seconds, NODE_TIMEOUT * 2)

    async def assert_ends_near(self, sync, seconds: float):
        started = time.monotonic()
        with self.assertRaises(NodeAPIError) as ended:
            await asyncio.wait_for(sync, seconds * 3)
        self.assertEqual(ended.exception.code, -1, ended.exception.detail)
        self.assertLess(time.monotonic() - started, seconds + GRACE)


class FullSyncBounds:
    async def test_a_full_sync_to_a_node_that_never_answers_tls_ends_near_the_default_timeout(self):
        listener = SilentListener()
        node = self.make_node(await listener.start(), "silent-tls")
        try:
            await self.assert_ends_near(node.sync_users(realistic_users(BOUND_USERS)), NODE_TIMEOUT)
        finally:
            await self.close_node(node)
            listener.close()

    async def test_an_explicit_timeout_caps_a_full_sync_on_a_slow_link(self):
        await self.assert_ends_near(self.node.sync_users(self.users, timeout=1), 1)


class StalledFullSyncBounds:
    stalled_users = MANY_USERS

    async def test_a_full_sync_on_a_connection_that_stops_forwarding_ends_near_the_default_timeout(self):
        self.relay.up_bytes_per_second = None
        self.relay.stall()
        await self.assert_ends_near(self.node.sync_users(realistic_users(self.stalled_users)), NODE_TIMEOUT)

    async def test_a_full_sync_on_a_connection_that_stops_reading_ends_near_the_default_timeout(self):
        self.relay.up_bytes_per_second = None
        self.relay.hold()
        await self.assert_ends_near(self.node.sync_users(realistic_users(self.stalled_users)), NODE_TIMEOUT)

    async def test_a_chunked_sync_whose_reply_never_comes_ends_near_its_timeout(self):
        self.relay.up_bytes_per_second = None
        self.relay.stall()
        users = realistic_users(ONE_CHUNK)
        started = time.monotonic()
        failed = await asyncio.wait_for(self.node.sync_users_chunked(users, chunk_size=ONE_CHUNK), NODE_TIMEOUT * 3)
        self.assertLess(time.monotonic() - started, NODE_TIMEOUT + GRACE)
        self.assertEqual(len(failed), ONE_CHUNK)
        self.assertFalse(failed.rejected)


class GrpcSlowLinkSyncTests(StalledFullSyncBounds, FullSyncBounds, SlowLinkCase):
    def make_node(self, port: int, name: str) -> GrpcNode:
        return GrpcNode(**node_arguments(port, self.server_ca, name))

    async def close_node(self, node: GrpcNode):
        node._close_chan()
        await node._json_client.close()

    async def asyncSetUp(self):
        with tempfile.TemporaryDirectory() as directory:
            server_ssl, self.server_ca, _ = certificate(directory)
        self.service = NodeService()
        window = Configuration(
            http2_connection_window_size=GRPC_GO_INITIAL_WINDOW, http2_stream_window_size=GRPC_GO_INITIAL_WINDOW
        )
        self.server = Server([self.service], config=window)
        await self.server.start("127.0.0.1", 0, ssl=server_ssl)
        self.relay = StallingRelay(self.server._server.sockets[0].getsockname()[1])
        port = await self.relay.start()
        self.node = self.make_node(port, "slow-link-grpc")
        self.assertIsNotNone(await self.node.get_backend_stats(timeout=5))
        self.relay.up_bytes_per_second = UPLINK_BYTES_PER_SECOND
        self.users = realistic_users(USERS)
        self.assert_slower_than_the_default_timeout(self.users)

    async def asyncTearDown(self):
        await self.close_node(self.node)
        self.relay.close()
        self.server.close()
        try:
            await asyncio.wait_for(self.server.wait_closed(), 2)
        except TimeoutError:
            pass

    async def test_a_full_sync_with_the_default_timeout_reaches_a_live_node_on_a_slow_link(self):
        started = time.monotonic()
        await self.node.sync_users(self.users)
        self.assertGreater(time.monotonic() - started, NODE_TIMEOUT)
        self.assertEqual(len(self.service.synced_users[-1]), USERS)

    async def test_a_chunked_sync_with_the_default_timeout_reaches_a_live_node_on_a_slow_link(self):
        started = time.monotonic()
        failed = await self.node.sync_users_chunked(self.users, chunk_size=100)
        self.assertEqual(len(failed), 0)
        self.assertGreater(time.monotonic() - started, NODE_TIMEOUT)
        self.assertEqual(len(self.service.synced_users[-1]), USERS)


class RestSlowLinkSyncTests(StalledFullSyncBounds, FullSyncBounds, SlowLinkCase):
    stalled_users = BOUND_USERS

    def make_node(self, port: int, name: str) -> RestNode:
        return RestNode(**node_arguments(port, self.server_ca, name))

    async def close_node(self, node: RestNode):
        await node._client.close()
        await node._json_client.close()

    async def asyncSetUp(self):
        with tempfile.TemporaryDirectory() as directory:
            server_ssl, self.server_ca, _ = certificate(directory)
        self.synced = []

        async def sync(request):
            self.synced.append(len(service.Users.FromString(await request.read()).users))
            return web.Response(body=service.Empty().SerializeToString())

        async def backend_stats(request):
            return web.Response(body=service.BackendStatsResponse().SerializeToString())

        app = web.Application()
        app.router.add_put("/users/sync", sync)
        app.router.add_get("/stats/backend", backend_stats)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        site = web.TCPSite(self.runner, "127.0.0.1", 0, ssl_context=server_ssl)
        await site.start()
        self.relay = StallingRelay(site._server.sockets[0].getsockname()[1])
        port = await self.relay.start()
        self.node = self.make_node(port, "slow-link-rest")
        self.assertIsNotNone(await self.node.get_backend_stats(timeout=5))
        self.relay.up_bytes_per_second = UPLINK_BYTES_PER_SECOND
        self.users = realistic_users(USERS)
        self.assert_slower_than_the_default_timeout(self.users)

    async def asyncTearDown(self):
        await self.close_node(self.node)
        self.relay.close()
        await self.runner.cleanup()

    async def test_the_default_timeout_caps_a_full_sync_on_a_slow_link(self):
        await self.assert_ends_near(self.node.sync_users(self.users), NODE_TIMEOUT)
        self.assertEqual(self.synced, [])


class GrpcLargeWindowChunkedSyncTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        with tempfile.TemporaryDirectory() as directory:
            server_ssl, server_ca, _ = certificate(directory)
        self.service = NodeService()
        window = Configuration(http2_connection_window_size=LARGE_WINDOW, http2_stream_window_size=LARGE_WINDOW)
        self.server = Server([self.service], config=window)
        await self.server.start("127.0.0.1", 0, ssl=server_ssl)
        self.link = BufferedSlowLink(self.server._server.sockets[0].getsockname()[1])
        self.node = GrpcNode(**node_arguments(await self.link.start(), server_ca, "large-window-grpc"))
        self.assertIsNotNone(await self.node.get_backend_stats(timeout=5))

    async def asyncTearDown(self):
        self.node._close_chan()
        await self.node._json_client.close()
        self.link.close()
        self.server.close()
        try:
            await asyncio.wait_for(self.server.wait_closed(), 2)
        except TimeoutError:
            pass

    async def test_a_chunked_sync_that_fills_a_multi_megabyte_window_reaches_a_live_node_on_a_slow_link(self):
        users = realistic_users(LARGE_WINDOW_USERS)
        payload = chunked_payload_bytes(users, ONE_CHUNK)
        self.assertLess(payload, LARGE_WINDOW)
        self.assertGreater(payload / LARGE_WINDOW_LINK_BYTES_PER_SECOND, LARGE_WINDOW_TIMEOUT)
        self.assertLess(LARGE_WINDOW / 2 / LARGE_WINDOW_LINK_BYTES_PER_SECOND, LARGE_WINDOW_TIMEOUT)
        self.link.up_bytes_per_second = LARGE_WINDOW_LINK_BYTES_PER_SECOND
        started = time.monotonic()
        failed = await self.node.sync_users_chunked(users, chunk_size=ONE_CHUNK, timeout=LARGE_WINDOW_TIMEOUT)
        self.assertEqual(len(failed), 0, getattr(failed, "detail", ""))
        self.assertGreater(time.monotonic() - started, LARGE_WINDOW_TIMEOUT)
        self.assertEqual(len(self.service.synced_users[-1]), LARGE_WINDOW_USERS)


@unittest.skipIf(uvloop is None, "uvloop is unavailable on this platform")
class UVLoopGrpcSlowLinkSyncTests(UVLoopCase, GrpcSlowLinkSyncTests):
    pass


@unittest.skipIf(uvloop is None, "uvloop is unavailable on this platform")
class UVLoopRestSlowLinkSyncTests(UVLoopCase, RestSlowLinkSyncTests):
    pass


@unittest.skipIf(uvloop is None, "uvloop is unavailable on this platform")
class UVLoopGrpcLargeWindowChunkedSyncTests(UVLoopCase, GrpcLargeWindowChunkedSyncTests):
    pass


if __name__ == "__main__":
    unittest.main()
