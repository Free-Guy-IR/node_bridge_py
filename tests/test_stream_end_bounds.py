import asyncio
import socket
import sys
import tempfile
import time
import unittest
from contextlib import contextmanager
from unittest.mock import patch

import grpclib.client
from grpclib.config import Configuration
from grpclib.const import Cardinality, Handler
from grpclib.server import Server

from PasarGuardNodeBridge.common import service_pb2 as service
from PasarGuardNodeBridge.grpclib import Node as GrpcNode
from tests.test_slow_link_sync import GRACE, NODE_TIMEOUT, node_arguments, realistic_users
from tests.test_stalled_channel import NodeService, StallingRelay, UVLoopCase, uvloop
from tests.test_tls import certificate

WIDE_WINDOW = 4 * 1024 * 1024
SMALL_SOCKET_BUFFER = 4096
WIDE_SOCKET_BUFFER = 4 * 1024 * 1024
STALL_USERS = 4000
FEW_USERS = 5
ONE_CHUNK = 100
UPLINK_BYTES_PER_SECOND = 256 * 1024
QUEUE_LIMIT = 16 * 1024 * 1024
SETTLE = 0.3
STALL_WAIT = 10
TRAILER_TIMEOUT = 1


class StoppingRelay(StallingRelay):
    def stop(self):
        self.hold()
        for pair in self.pairs:
            for writer in pair.writers:
                writer.transport.pause_reading()

    def restart(self):
        for pair in self.pairs:
            for writer in pair.writers:
                if not writer.transport.is_closing():
                    writer.transport.resume_reading()
            pair.flowing.set()


class StreamEndService(NodeService):
    def __init__(self):
        super().__init__()
        self.withhold_trailers = False
        self.trailers = asyncio.Event()

    async def sync_users_chunked(self, stream):
        emails = [user.email async for chunk in stream for user in chunk.users]
        self.synced_users.append(emails)
        await stream.send_message(service.Empty())
        if self.withhold_trailers:
            await self.trailers.wait()

    async def sync_user(self, stream):
        self.synced_users.append([user.email async for user in stream])
        await stream.send_message(service.Empty())

    def __mapping__(self):
        mapping = super().__mapping__()
        mapping["/service.NodeService/SyncUser"] = Handler(
            self.sync_user, Cardinality.STREAM_UNARY, service.User, service.Empty
        )
        return mapping


class StreamEndBoundTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        with tempfile.TemporaryDirectory() as directory:
            server_ssl, server_ca, _ = certificate(directory)
        self.service = StreamEndService()
        window = Configuration(http2_connection_window_size=WIDE_WINDOW, http2_stream_window_size=WIDE_WINDOW)
        self.server = Server([self.service], config=window)
        await self.server.start("127.0.0.1", 0, ssl=server_ssl)
        self.relay = StoppingRelay(self.server._server.sockets[0].getsockname()[1])
        port = await self.relay.start()
        for listening in self.relay.server.sockets:
            listening.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, SMALL_SOCKET_BUFFER)
        self.node = GrpcNode(**node_arguments(port, server_ca, "stream-end"))
        self.assertIsNotNone(await self.node.get_backend_stats(timeout=5))
        self.paused_at_end = None
        self.paused_when_end_returned = None
        self.end_entered_at = None
        self.end_returned_at = None
        self.narrowed = []
        self.stalled_transport = None
        self.held_tls_writer = None

    async def asyncTearDown(self):
        self.service.trailers.set()
        self.node._close_chan()
        await self.node._json_client.close()
        self.relay.close()
        self.server.close()
        try:
            await asyncio.wait_for(self.server.wait_closed(), 2)
        except TimeoutError:
            pass

    def size_buffers(self, size: int):
        for transport, option in self.narrowed:
            if not transport.is_closing():
                transport.get_extra_info("socket").setsockopt(socket.SOL_SOCKET, option, size)

    def narrow_the_path(self):
        transport = self.node.channel._protocol.connection._transport
        transport.set_write_buffer_limits(high=QUEUE_LIMIT)
        self.narrowed = [(transport, socket.SO_SNDBUF)]
        self.narrowed += [(pair.writers[0].transport, socket.SO_RCVBUF) for pair in self.relay.pairs]
        self.size_buffers(SMALL_SOCKET_BUFFER)
        self.relay.up_bytes_per_second = UPLINK_BYTES_PER_SECOND

    def reopen_the_path(self):
        self.size_buffers(WIDE_SOCKET_BUFFER)
        if self.stalled_transport is not None and not self.stalled_transport.is_closing():
            if self.held_tls_writer is not None:
                self.held_tls_writer.resume_writing()
            self.stalled_transport.set_write_buffer_limits()
        self.relay.restart()
        self.relay.up_bytes_per_second = None

    def queue_a_ping(self, connection):
        connection._connection.ping(bytes(8))
        connection.flush()

    def hold_the_tls_writer(self, transport):
        self.held_tls_writer = transport._ssl_protocol
        self.held_tls_writer.pause_writing()

    @contextmanager
    def path_stops_at_end(self):
        original = grpclib.client.Stream.end

        async def end(stream):
            self.end_entered_at = time.monotonic()
            self.relay.stop()
            await asyncio.sleep(SETTLE)
            connection = stream._stream.connection
            self.stalled_transport = stream._stream._transport
            self.queue_a_ping(connection)
            if not self.stalled_transport.get_write_buffer_size():
                self.hold_the_tls_writer(self.stalled_transport)
                self.queue_a_ping(connection)
            self.stalled_transport.set_write_buffer_limits(high=1)
            self.paused_at_end = not connection.write_ready.is_set()
            try:
                return await original(stream)
            finally:
                self.end_returned_at = time.monotonic()
                self.paused_when_end_returned = not connection.write_ready.is_set()

        with patch.object(grpclib.client.Stream, "end", end):
            yield

    async def finish_within(self, call, seconds: float):
        started = time.monotonic()
        sync = asyncio.ensure_future(call)
        done, _ = await asyncio.wait({sync}, timeout=seconds)
        elapsed = time.monotonic() - started
        if not done:
            sync.cancel()
            await asyncio.gather(sync, return_exceptions=True)
        return sync, sync in done, elapsed

    async def assert_ends_at_the_end_bound(self, call):
        with self.path_stops_at_end():
            sync, finished, elapsed = await self.finish_within(call, STALL_WAIT)
        self.assertTrue(self.paused_at_end)
        if sys.platform != "win32":
            self.assertIsNone(self.held_tls_writer, "the socket buffers took the whole sync")
        self.assertTrue(finished, f"still waiting in end() after {elapsed:.1f}s")
        self.assertTrue(self.paused_when_end_returned)
        self.assertLess(self.end_returned_at - self.end_entered_at, NODE_TIMEOUT + GRACE)
        return sync.result()

    async def test_a_chunked_sync_whose_path_stops_at_end_ends_at_the_end_bound_and_frees_the_node(self):
        users = realistic_users(STALL_USERS)
        self.narrow_the_path()
        failed = await self.assert_ends_at_the_end_bound(self.node.sync_users_chunked(users, chunk_size=ONE_CHUNK))
        self.assertEqual(len(failed), STALL_USERS)
        self.assertFalse(failed.rejected)
        self.assertFalse(self.node._node_lock.locked())
        self.reopen_the_path()
        few = realistic_users(FEW_USERS)
        self.assertEqual(await asyncio.wait_for(self.node.sync_users_chunked(few, chunk_size=ONE_CHUNK), 10), [])
        self.assertEqual(self.service.synced_users[-1], [user.email for user in few])

    async def test_a_per_user_sync_whose_path_stops_at_end_ends_at_the_end_bound_and_frees_the_node(self):
        users = realistic_users(STALL_USERS)
        self.narrow_the_path()
        failed = await self.assert_ends_at_the_end_bound(self.node._sync_batch_users(users))
        self.assertEqual(len(failed), STALL_USERS)
        self.reopen_the_path()
        few = realistic_users(FEW_USERS)
        self.assertEqual(await asyncio.wait_for(self.node._sync_batch_users(few), 10), [])
        self.assertEqual(self.service.synced_users[-1], [user.email for user in few])

    async def test_a_chunked_sync_whose_reply_comes_without_trailers_ends_within_its_budget(self):
        self.node._internal_timeout = TRAILER_TIMEOUT
        self.service.withhold_trailers = True
        users = realistic_users(ONE_CHUNK)
        budget = TRAILER_TIMEOUT + TRAILER_TIMEOUT * (1 + 2)
        sync, finished, elapsed = await self.finish_within(
            self.node.sync_users_chunked(users, chunk_size=ONE_CHUNK, timeout=TRAILER_TIMEOUT), budget + GRACE
        )
        self.assertEqual(self.service.synced_users[-1], [user.email for user in users])
        self.assertTrue(finished, f"still waiting for the node's trailers after {elapsed:.1f}s")
        self.assertEqual(len(sync.result()), ONE_CHUNK)
        self.assertFalse(self.node._node_lock.locked())
        self.service.withhold_trailers = False
        self.service.trailers.set()
        few = realistic_users(FEW_USERS)
        self.assertEqual(await asyncio.wait_for(self.node.sync_users_chunked(few, chunk_size=ONE_CHUNK), 10), [])


@unittest.skipIf(uvloop is None, "uvloop is unavailable on this platform")
class UVLoopStreamEndBoundTests(UVLoopCase, StreamEndBoundTests):
    pass


if __name__ == "__main__":
    unittest.main()
