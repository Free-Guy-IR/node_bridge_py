import asyncio
import logging
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from aiohttp import web

from PasarGuardNodeBridge.aiohttp_compat import LazyClientSession, make_timeout
from PasarGuardNodeBridge.common import service_pb2 as service
from PasarGuardNodeBridge.controller import NodeAPIError
from PasarGuardNodeBridge.grpclib import Node as GrpcNode
from PasarGuardNodeBridge.rest import Node as RestNode
from PasarGuardNodeBridge.storage import InMemoryUserSyncStore

API_KEY = "00000000-0000-0000-0000-000000000000"

NODE_AND_CORE_VECTOR = bytes.fromhex(
    "0a0b0a0231321080ade20420070a170a0231331080dac40918c096b1022081a0958bf8848a03"
    "0a060a023134200910011889a0958bf8848a03"
)


NODE_AND_CORE_SCOPED_VECTOR = bytes.fromhex(
    "0a1f0a0231321080ade20420072a08766c6573732d696e2a08766d6573732d696e0a0b0a02313318c096b1022008"
)


def scoped_request():
    return service.SetUserSpeedsRequest(
        entries=[
            service.SpeedEntry(email="12", down_bps=10_000_000, revision=7, inbound_tags=["vless-in", "vmess-in"]),
            service.SpeedEntry(email="13", up_bps=5_000_000, revision=8),
        ],
    )


def shared_request():
    return service.SetUserSpeedsRequest(
        replace_all=True,
        snapshot_revision=1_733_000_000_000_009,
        entries=[
            service.SpeedEntry(email="12", down_bps=10_000_000, revision=7),
            service.SpeedEntry(email="13", down_bps=20_000_000, up_bps=5_000_000, revision=1_733_000_000_000_001),
            service.SpeedEntry(email="14", revision=9),
        ],
    )


def field_layout(message):
    return {field.name: field.number for field in message.DESCRIPTOR.fields}


class SpeedCapWireTests(unittest.TestCase):
    def test_the_request_bytes_match_the_node_and_core_vector(self):
        self.assertEqual(shared_request().SerializeToString(), NODE_AND_CORE_VECTOR)
        parsed = service.SetUserSpeedsRequest()
        parsed.ParseFromString(NODE_AND_CORE_VECTOR)
        self.assertEqual(parsed, shared_request())

    def test_the_scoped_request_bytes_match_the_node_and_core_vector(self):
        self.assertEqual(scoped_request().SerializeToString(), NODE_AND_CORE_SCOPED_VECTOR)
        parsed = service.SetUserSpeedsRequest()
        parsed.ParseFromString(NODE_AND_CORE_SCOPED_VECTOR)
        self.assertEqual(parsed, scoped_request())
        self.assertEqual(list(parsed.entries[0].inbound_tags), ["vless-in", "vmess-in"])
        self.assertEqual(list(parsed.entries[1].inbound_tags), [])

    def test_field_numbers_match_the_node_proto(self):
        self.assertEqual(
            field_layout(service.SpeedEntry),
            {"email": 1, "down_bps": 2, "up_bps": 3, "revision": 4, "inbound_tags": 5},
        )
        self.assertEqual(
            service.SpeedEntry.DESCRIPTOR.fields_by_name["inbound_tags"].label,
            service.SpeedEntry.DESCRIPTOR.fields_by_name["inbound_tags"].LABEL_REPEATED,
        )
        self.assertEqual(
            field_layout(service.SetUserSpeedsRequest), {"entries": 1, "replace_all": 2, "snapshot_revision": 3}
        )
        self.assertEqual(field_layout(service.SpeedRejection), {"email": 1, "backend": 2, "reason": 3})
        self.assertEqual(field_layout(service.SetUserSpeedsResponse), {"rejected": 1, "high_water": 2, "stale": 3})
        self.assertEqual(field_layout(service.BaseInfoResponse)["supports_speed_cap"], 8)

    def test_the_service_carries_set_user_speeds(self):
        method = service.DESCRIPTOR.services_by_name["NodeService"].methods_by_name["SetUserSpeeds"]
        self.assertEqual(method.input_type.full_name, "service.SetUserSpeedsRequest")
        self.assertEqual(method.output_type.full_name, "service.SetUserSpeedsResponse")


class SpeedCapTransportTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.received = []
        self.status = 200

        @web.middleware
        async def authenticate(request, handler):
            if request.headers.get("x-api-key") != API_KEY:
                return web.Response(status=401, text="invalid api key")
            return await handler(request)

        async def set_user_speeds(request):
            body = await request.read()
            parsed = service.SetUserSpeedsRequest()
            parsed.ParseFromString(body)
            self.received.append((request.method, request.path, parsed))
            if self.status != 200:
                return web.Response(status=self.status, text="the xray core does not support per-user speed caps")
            response = service.SetUserSpeedsResponse(high_water=57, stale=["13"])
            return web.Response(body=response.SerializeToString(), content_type="application/x-protobuf")

        app = web.Application(middlewares=[authenticate])
        app.router.add_put("/user/speeds", set_user_speeds)
        self.runner = web.AppRunner(app)
        await self.runner.setup()
        await web.TCPSite(self.runner, "127.0.0.1", 0).start()
        self.port = self.runner.addresses[0][1]
        self.nodes = []

    async def asyncTearDown(self):
        for node in self.nodes:
            await node._json_client.close()
            if isinstance(node, GrpcNode):
                node._close_chan()
            else:
                await node._client.close()
        await self.runner.cleanup()

    def make_node(self, node_class):
        with patch("ssl.SSLContext.load_verify_locations"):
            node = node_class(
                address="127.0.0.1",
                port=self.port,
                api_port=self.port,
                server_ca="test",
                api_key=API_KEY,
                node_id=f"speed-{len(self.nodes)}",
                user_sync_store=InMemoryUserSyncStore(),
                default_timeout=5,
                logger=logging.getLogger("speed-cap-test"),
            )
        self.nodes.append(node)
        return node

    def plain_rest_node(self):
        node = self.make_node(RestNode)
        node._client = LazyClientSession(
            ssl_context=None,
            headers={"Content-Type": "application/x-protobuf", "x-api-key": API_KEY},
            base_url=f"http://127.0.0.1:{self.port}/",
            timeout=make_timeout(None),
        )
        return node

    async def test_rest_puts_the_request_to_user_speeds(self):
        node = self.plain_rest_node()
        response = await node.set_user_speeds(shared_request())
        self.assertEqual(response.high_water, 57)
        self.assertEqual(list(response.stale), ["13"])
        self.assertEqual(self.received, [("PUT", "/user/speeds", shared_request())])

    async def test_rest_carries_the_scope_unchanged(self):
        node = self.plain_rest_node()
        await node.set_user_speeds(scoped_request())
        self.assertEqual(self.received, [("PUT", "/user/speeds", scoped_request())])

    async def test_rest_hands_the_panel_the_status_the_node_answered(self):
        node = self.plain_rest_node()
        self.status = 501
        with self.assertRaises(NodeAPIError) as raised:
            await node.set_user_speeds(shared_request())
        self.assertEqual(raised.exception.code, 501)

    async def test_grpc_calls_set_user_speeds_under_the_node_lock(self):
        node = self.make_node(GrpcNode)
        seen = []

        async def set_user_speeds(request, metadata=None):
            seen.append((request, node._node_lock.locked()))
            return service.SetUserSpeedsResponse(high_water=9)

        node._client = SimpleNamespace(SetUserSpeeds=set_user_speeds)
        response = await asyncio.wait_for(node.set_user_speeds(shared_request()), timeout=5)
        self.assertEqual(response.high_water, 9)
        self.assertEqual(seen, [(shared_request(), True)])

    async def test_grpc_carries_the_scope_unchanged(self):
        node = self.make_node(GrpcNode)
        seen = []

        async def set_user_speeds(request, metadata=None):
            seen.append(request)
            return service.SetUserSpeedsResponse()

        node._client = SimpleNamespace(SetUserSpeeds=set_user_speeds)
        await asyncio.wait_for(node.set_user_speeds(scoped_request()), timeout=5)
        self.assertEqual(seen, [scoped_request()])


if __name__ == "__main__":
    unittest.main()
