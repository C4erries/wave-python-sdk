from __future__ import annotations

import json
import socket
import socketserver
import sys
import threading
import unittest
from unittest import mock
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from wavemq import Header, Record, TopicExistsError, UnsupportedFeatureError, WaveMQClient, WaveMQConnectionError, WaveMQProtocolError  # noqa: E402
from wavemq.models import (  # noqa: E402
    CreateTopicResult,
    FetchCommittedResult,
    FetchResult,
    ListOffsetsResult,
    PartitionMetadata,
    PartitionRole,
    Record,
)
from wavemq.protocol import (  # noqa: E402
    API_KEY_COMMIT_OFFSET,
    API_KEY_CREATE_TOPIC,
    API_KEY_FETCH,
    API_KEY_FETCH_COMMITTED,
    API_KEY_LIST_OFFSETS,
    API_KEY_METADATA,
    API_KEY_PING,
    API_KEY_PRODUCE,
    API_KEY_PRODUCE_BY_KEY,
    VERSION_V0,
    VERSION_V1,
    decode_commit_offset_request,
    decode_create_topic_request,
    decode_fetch_committed_request,
    decode_fetch_request,
    decode_fetch_request_v1,
    decode_frame_with_version,
    decode_list_offsets_request,
    decode_metadata_request,
    decode_produce_by_key_request,
    decode_produce_request,
    encode_commit_offset_response,
    encode_create_topic_response,
    encode_fetch_committed_response,
    encode_fetch_response,
    encode_list_offsets_response,
    encode_metadata_response,
    encode_ping_response,
    encode_produce_by_key_response,
    encode_produce_response,
    encode_response_frame,
    encode_frame,
    decode_request_frame,
)


class FakeWaveMQServer:
    def __init__(self, handler):
        self._handler = handler
        self._stop = threading.Event()
        self._ready = threading.Event()
        self.error: BaseException | None = None
        self.request_versions: list[tuple[int, int]] = []
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(1)
        self._addr = self._sock.getsockname()
        self._thread.start()
        self._ready.wait(5)

    @property
    def broker(self) -> str:
        host, port = self._addr
        return f"{host}:{port}"

    def close(self) -> None:
        self._stop.set()
        try:
            self._sock.close()
        except OSError:
            pass
        self._thread.join(timeout=5)

    def assert_ok(self) -> None:
        if self.error is not None:
            raise self.error

    def _serve(self) -> None:
        self._ready.set()
        try:
            conn, _ = self._sock.accept()
        except OSError:
            return
        with conn:
            reader = conn.makefile("rb")
            while not self._stop.is_set():
                try:
                    api_key, version, correlation_id, payload = decode_frame_with_version(reader)
                except Exception:
                    break
                try:
                    self.request_versions.append((api_key, version))
                    response_api_key, response_payload = self._handler(api_key, payload)
                    conn.sendall(
                        encode_response_frame(
                            response_api_key,
                            correlation_id,
                            response_payload,
                            version=version,
                        )
                    )
                except BaseException as exc:  # pragma: no cover - stored for assertion
                    self.error = exc
                    break


class _ThreadingHTTPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    allow_reuse_address = True
    daemon_threads = True


class FakeWaveMQHTTPServer:
    def __init__(self) -> None:
        self.state = {
            "messages": [],
            "next_offset": 3,
            "metadata_calls": 0,
            "committed_offset": 4,
        }
        handler = self._make_handler()
        self._server = _ThreadingHTTPServer(("127.0.0.1", 0), handler)
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    @property
    def broker(self) -> str:
        host, port = self._server.server_address
        return f"http://{host}:{port}"

    def close(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5)

    def _make_handler(self):
        outer = self

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                if parsed.path == "/healthz":
                    self._write_text(200, "ok")
                    return
                if parsed.path == "/api/topics":
                    self._write_json(
                        200,
                        [
                            {"name": "demo", "partitions": 1, "replicationFactor": 1},
                        ],
                    )
                    return
                if parsed.path == "/api/topics/demo":
                    outer.state["metadata_calls"] += 1
                    self._write_json(200, self._topic_detail())
                    return
                if parsed.path == "/api/topics/demo/partitions/0/messages":
                    qs = parse_qs(parsed.query)
                    target = int(qs.get("offset", ["0"])[0])
                    limit = int(qs.get("limit", ["50"])[0])
                    records = [item for item in outer.state["messages"] if item["offset"] <= target]
                    if len(records) > limit:
                        records = records[-limit:]
                    self._write_json(200, list(reversed(records)))
                    return
                if parsed.path == "/api/consumers/g/topics/demo/partitions/0/offset":
                    self._write_json(
                        200,
                        {
                            "group": "g",
                            "topic": "demo",
                            "partition": 0,
                            "offset": outer.state["committed_offset"],
                        },
                    )
                    return
                self.send_error(404)

            def do_POST(self) -> None:  # noqa: N802
                parsed = urlparse(self.path)
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length) if length else b""
                data = json.loads(body.decode("utf-8") or "{}")
                if parsed.path == "/api/topics":
                    self._write_json(200, self._topic_detail())
                    return
                if parsed.path == "/api/topics/demo/partitions/0/messages":
                    offset = outer.state["next_offset"]
                    outer.state["next_offset"] += 1
                    content_type = data.get("contentType")
                    outer.state["messages"].append(
                        {
                            "partition": 0,
                            "offset": offset,
                            "key": data.get("key"),
                            "value": data.get("value"),
                            "contentType": content_type,
                            "timestamp": "2026-03-18T10:00:00Z",
                        }
                    )
                    self._write_json(200, {"partition": 0, "baseOffset": offset})
                    return
                if parsed.path == "/api/topics/demo/messages":
                    offset = outer.state["next_offset"]
                    outer.state["next_offset"] += 1
                    content_type = data.get("contentType")
                    outer.state["messages"].append(
                        {
                            "partition": 0,
                            "offset": offset,
                            "key": data.get("key"),
                            "value": data.get("value"),
                            "contentType": content_type,
                            "timestamp": "2026-03-18T10:00:00Z",
                        }
                    )
                    self._write_json(200, {"partition": 0, "baseOffset": offset})
                    return
                if parsed.path == "/api/consumers/g/topics/demo/partitions/0/offset":
                    outer.state["committed_offset"] = int(data["offset"])
                    self._write_json(
                        200,
                        {
                            "group": "g",
                            "topic": "demo",
                            "partition": 0,
                            "offset": outer.state["committed_offset"],
                        },
                    )
                    return
                self.send_error(404)

            def log_message(self, format: str, *args) -> None:  # noqa: A003
                return

            def _topic_detail(self) -> dict[str, object]:
                return {
                    "name": "demo",
                    "partitionCount": 1,
                    "replicationFactor": 1,
                    "partitions": [
                        {
                            "id": 0,
                            "leader": 1,
                            "role": "leader",
                            "highWatermark": outer.state["next_offset"] - 1,
                            "startOffset": 0,
                            "replicas": [1],
                            "isr": [1],
                            "leaderEpoch": 1,
                        }
                    ],
                }

            def _write_json(self, status: int, payload: object) -> None:
                encoded = json.dumps(payload).encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

            def _write_text(self, status: int, payload: str) -> None:
                encoded = payload.encode("utf-8")
                self.send_response(status)
                self.send_header("Content-Type", "text/plain; charset=utf-8")
                self.send_header("Content-Length", str(len(encoded)))
                self.end_headers()
                self.wfile.write(encoded)

        return Handler


class ClientTests(unittest.TestCase):
    def test_transport_selection(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        self.assertEqual("tcp", client.transport)
        client.close()
        http_client = WaveMQClient("127.0.0.1:8090", transport="http")
        self.assertEqual("http", http_client.transport)
        http_client.close()
        with self.assertRaises(ValueError):
            WaveMQClient("127.0.0.1:1", transport="ftp")

    def test_tcp_roundtrip_and_cache(self) -> None:
        metadata_calls = {"count": 0}
        partition_produce_calls = {"count": 0}

        def handler(api_key, payload):
            if api_key == API_KEY_PING:
                self.assertEqual(b"", payload)
                return api_key, encode_ping_response(0)
            if api_key == API_KEY_CREATE_TOPIC:
                self.assertEqual(("demo", 1, 1), decode_create_topic_request(payload))
                return api_key, encode_create_topic_response(0)
            if api_key == API_KEY_PRODUCE_BY_KEY:
                topic, key, records = decode_produce_by_key_request(payload)
                self.assertEqual("demo", topic)
                self.assertEqual(b"demo-key", key)
                self.assertEqual(1, len(records))
                self.assertEqual(b"hello", records[0].value)
                self.assertEqual("application/json", records[0].content_type)
                self.assertEqual(
                    (Header("content-type", b"application/json"),),
                    records[0].headers,
                )
                return api_key, encode_produce_by_key_response(0, 3, 0)
            if api_key == API_KEY_PRODUCE:
                topic, partition, records = decode_produce_request(payload)
                self.assertEqual("demo", topic)
                self.assertEqual(0, partition)
                self.assertEqual(1, len(records))
                self.assertEqual(b"demo-key", records[0].key)
                self.assertEqual(b"hello", records[0].value)
                partition_produce_calls["count"] += 1
                return api_key, encode_produce_response(3, 0)
            if api_key == API_KEY_FETCH:
                self.assertEqual(("demo", 0, 0, 1_048_576), decode_fetch_request(payload))
                records = (
                    Record(offset=3, value=b"hello"),
                    Record(offset=4, value=b"world"),
                )
                return api_key, encode_fetch_response(records, high_watermark=5, error=0)
            if api_key == API_KEY_METADATA:
                metadata_calls["count"] += 1
                self.assertEqual(("demo",), decode_metadata_request(payload))
                partition = PartitionMetadata(
                    topic="demo",
                    partition=0,
                    broker_id=1,
                    role=PartitionRole.LEADER,
                    leader_epoch=1,
                    start_offset=0,
                    high_watermark=5,
                    leader=1,
                    replicas=(1,),
                    isr=(1,),
                )
                return api_key, encode_metadata_response((partition,), 0)
            if api_key == API_KEY_LIST_OFFSETS:
                self.assertEqual(("demo", 0), decode_list_offsets_request(payload))
                return api_key, encode_list_offsets_response(0, 5, 0)
            if api_key == API_KEY_COMMIT_OFFSET:
                self.assertEqual(("g", "demo", 0, 4), decode_commit_offset_request(payload))
                return api_key, encode_commit_offset_response(0)
            if api_key == API_KEY_FETCH_COMMITTED:
                self.assertEqual(("g", "demo", 0), decode_fetch_committed_request(payload))
                return api_key, encode_fetch_committed_response(4, 0)
            raise AssertionError(f"unexpected api key {api_key}")

        server = FakeWaveMQServer(handler)
        try:
            with WaveMQClient(server.broker, metadata_ttl=60.0) as client:
                self.assertEqual("tcp", client.transport)
                self.assertGreaterEqual(client.ping().rtt_ms, 0.0)
                self.assertEqual(
                    "demo",
                    client.create_topic("demo", partitions=1, replication_factor=1).topic,
                )
                self.assertEqual(
                    3,
                    client.produce(
                        "demo",
                        [Record(key=b"demo-key", value=b"hello", content_type="application/json")],
                    ).base_offset,
                )
                explicit = client.produce_to_partition("demo", 0, [Record(key=b"demo-key", value=b"hello")])
                self.assertEqual(0, explicit.partition)
                self.assertEqual(1, partition_produce_calls["count"])
                fetched = client.fetch("demo", 0, 0)
                self.assertEqual(2, len(fetched.records))
                self.assertEqual(b"hello", fetched.records[0].value)
                self.assertEqual(5, fetched.high_watermark)
                metadata = client.metadata("demo")
                self.assertEqual(1, len(metadata.partitions))
                self.assertEqual(1, metadata.partitions[0].broker_id)
                self.assertEqual(0, client.list_offsets("demo", 0).earliest)
                self.assertEqual(5, client.list_offsets("demo", 0).latest)
                self.assertEqual(4, client.commit_offset("g", "demo", 0, 4).offset)
                self.assertEqual(4, client.fetch_committed("g", "demo", 0).offset)
                self.assertEqual(1, metadata_calls["count"])
                self.assertEqual(1, len(client.metadata("demo").partitions))
                self.assertEqual(1, metadata_calls["count"])
        finally:
            server.close()
            server.assert_ok()

    def test_tcp_high_level_helpers(self) -> None:
        state = {
            "commits": [],
            "fetch_offsets": [],
        }

        def handler(api_key, payload):
            if api_key == API_KEY_CREATE_TOPIC:
                self.assertEqual(("demo", 1, 1), decode_create_topic_request(payload))
                return api_key, encode_create_topic_response(5)
            if api_key == API_KEY_LIST_OFFSETS:
                self.assertEqual(("demo", 0), decode_list_offsets_request(payload))
                return api_key, encode_list_offsets_response(0, 1, 0)
            if api_key == API_KEY_FETCH:
                topic, partition, offset, max_bytes = decode_fetch_request(payload)
                self.assertEqual("demo", topic)
                self.assertEqual(0, partition)
                self.assertEqual(1_048_576, max_bytes)
                state["fetch_offsets"].append(offset)
                if offset == 0:
                    records = (
                        Record(offset=0, value=b"zero"),
                        Record(offset=1, value=b"one"),
                    )
                    return api_key, encode_fetch_response(records, high_watermark=1, error=0)
                if offset == 1:
                    records = (Record(offset=1, value=b"one"),)
                    return api_key, encode_fetch_response(records, high_watermark=1, error=0)
                if offset == 2:
                    return api_key, encode_fetch_response((), high_watermark=1, error=0)
                raise AssertionError(f"unexpected fetch offset {offset}")
            if api_key == API_KEY_COMMIT_OFFSET:
                state["commits"].append(decode_commit_offset_request(payload))
                return api_key, encode_commit_offset_response(0)
            raise AssertionError(f"unexpected api key {api_key}")

        server = FakeWaveMQServer(handler)
        try:
            with WaveMQClient(server.broker, metadata_ttl=60.0) as client:
                ensured = client.ensure_topic("demo", partitions=1, replication_factor=1)
                self.assertEqual("demo", ensured.topic)
                self.assertEqual(1, ensured.partitions)
                self.assertEqual(1, ensured.replication_factor)

                fetched = client.fetch_from_offset("demo", 0, 0)
                self.assertEqual([0, 1], [record.offset for record in fetched.records])

                latest = client.fetch_latest("demo", 0)
                self.assertEqual([1], [record.offset for record in latest.records])

                seen: list[int] = []
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=0,
                    on_record=lambda record: seen.append(record.offset),
                    poll_interval=0.0,
                    stop_when_caught_up=True,
                )
                self.assertEqual(2, len(result.records))
                self.assertEqual(0, result.start_offset)
                self.assertEqual(2, result.next_offset)
                self.assertEqual(1, result.high_watermark)
                self.assertEqual(1, result.committed_offset)
                self.assertEqual([0, 1], seen)
                self.assertEqual([("g", "demo", 0, 0), ("g", "demo", 0, 1)], state["commits"])
                self.assertEqual([0, 1, 0], state["fetch_offsets"])
        finally:
            server.close()
            server.assert_ok()

    def test_http_roundtrip_and_cache(self) -> None:
        server = FakeWaveMQHTTPServer()
        try:
            with WaveMQClient(server.broker, transport="http", metadata_ttl=60.0) as client:
                self.assertEqual("http", client.transport)
                self.assertGreaterEqual(client.ping().rtt_ms, 0.0)
                created = client.create_topic("demo", partitions=1, replication_factor=1)
                self.assertEqual("demo", created.topic)
                produced = client.produce(
                    "demo",
                    [Record(key=b"demo-key", value=b"hello", content_type="text/plain")],
                )
                self.assertEqual(3, produced.base_offset)
                self.assertEqual(0, produced.partition)
                fetched = client.fetch("demo", 0, offset=3)
                self.assertEqual(1, len(fetched.records))
                self.assertEqual(b"hello", fetched.records[0].value)
                self.assertEqual("text/plain", fetched.records[0].content_type)
                self.assertEqual(
                    (Header("content-type", b"text/plain"),),
                    fetched.records[0].headers,
                )
                self.assertEqual(3, fetched.high_watermark)
                metadata = client.metadata("demo")
                self.assertEqual(1, len(metadata.partitions))
                self.assertEqual(1, metadata.partitions[0].broker_id)
                metadata_calls = server.state["metadata_calls"]
                self.assertEqual(1, len(client.metadata("demo").partitions))
                self.assertEqual(metadata_calls, server.state["metadata_calls"])
                self.assertEqual(0, client.list_offsets("demo", 0).earliest)
                self.assertEqual(3, client.list_offsets("demo", 0).latest)
                self.assertEqual(5, client.commit_offset("g", "demo", 0, 5).offset)
                self.assertEqual(5, client.fetch_committed("g", "demo", 0).offset)
                self.assertEqual("text/plain", server.state["messages"][0]["contentType"])
        finally:
            server.close()

    def test_http_binary_content_type_forces_base64_request(self) -> None:
        server = FakeWaveMQHTTPServer()
        try:
            with WaveMQClient(server.broker, transport="http") as client:
                produced = client.produce(
                    "demo",
                    [Record(key=b"demo-key", value=bytes.fromhex("4029000000000000"), content_type="application/x.float64")],
                )
                self.assertEqual(3, produced.base_offset)
                self.assertEqual(0, produced.partition)
                self.assertEqual("application/x.float64", server.state["messages"][0]["contentType"])
                self.assertEqual("base64:QCkAAAAAAAA=", server.state["messages"][0]["value"])

                fetched = client.fetch("demo", 0, offset=3)
                self.assertEqual(1, len(fetched.records))
                self.assertEqual(bytes.fromhex("4029000000000000"), fetched.records[0].value)
                self.assertEqual("application/x.float64", fetched.records[0].content_type)
        finally:
            server.close()

    def test_http_rejects_non_content_type_headers(self) -> None:
        client = WaveMQClient("http://127.0.0.1:8090", transport="http")
        try:
            with self.assertRaises(UnsupportedFeatureError):
                client.produce(
                    "demo",
                    [Record(key=b"demo-key", value=b"hello", headers=(Header("x-test", b"1"),))],
                )
        finally:
            client.close()

    def test_content_type_conflict_rejected(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with self.assertRaises(ValueError):
                client.produce(
                    "demo",
                    [
                        Record(
                            key=b"demo-key",
                            value=b"hello",
                            headers=(Header("content-type", b"text/plain"),),
                            content_type="application/json",
                        )
                    ],
                )
        finally:
            client.close()

    def test_keyed_produce_requires_key(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with self.assertRaises(ValueError):
                client.produce("demo", [b"hello"])
        finally:
            client.close()

    def test_high_level_topic_and_fetch_helpers(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with mock.patch.object(
                client,
                "create_topic",
                return_value=CreateTopicResult(topic="demo", partitions=1, replication_factor=1),
            ) as create_topic:
                ensured = client.ensure_topic("demo")
                self.assertTrue(ensured.created)
                self.assertEqual("demo", ensured.topic)
                create_topic.assert_called_once_with("demo", partitions=1, replication_factor=1)

            with mock.patch.object(client, "create_topic", side_effect=TopicExistsError("exists")):
                ensured = client.ensure_topic("demo")
                self.assertFalse(ensured.created)

            expected_fetch = FetchResult(records=(Record(offset=7, value=b"value"),), high_watermark=7)
            with (
                mock.patch.object(client, "list_offsets", return_value=ListOffsetsResult(earliest=0, latest=7)) as list_offsets,
                mock.patch.object(client, "fetch", return_value=expected_fetch) as fetch,
            ):
                fetched = client.fetch_latest("demo", 0)
                self.assertEqual(expected_fetch, fetched)
                list_offsets.assert_called_once_with("demo", 0)
                fetch.assert_called_once_with("demo", 0, 7, max_bytes=1_048_576)
        finally:
            client.close()

    def test_resolve_consume_offset_prefers_committed_then_falls_back(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with mock.patch.object(
                client,
                "fetch_committed",
                return_value=FetchCommittedResult(offset=11),
            ) as fetch_committed:
                self.assertEqual(12, client.resolve_consume_offset("g", "demo", 0))
                fetch_committed.assert_called_once_with("g", "demo", 0)

            with (
                mock.patch.object(client, "fetch_committed", side_effect=TopicExistsError("missing commit")),
                mock.patch.object(client, "list_offsets", return_value=ListOffsetsResult(earliest=3, latest=9)),
            ):
                self.assertEqual(
                    3,
                    client.resolve_consume_offset("g", "demo", 0),
                )
                self.assertEqual(
                    10,
                    client.resolve_consume_offset("g", "demo", 0, start_from="latest"),
                )
                self.assertEqual(
                    3,
                    client.resolve_consume_offset("g", "demo", 0, start_from="earliest"),
                )
                self.assertEqual(
                    5,
                    client.resolve_consume_offset("g", "demo", 0, start_from="offset", start_offset=5),
                )
        finally:
            client.close()

    def test_consume_poll_commits_and_returns_next_offset(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        seen: list[int] = []
        try:
            fetched = FetchResult(
                records=(
                    Record(offset=5, value=b"a"),
                    Record(offset=6, value=b"b"),
                ),
                high_watermark=6,
            )
            with (
                mock.patch.object(client, "fetch", return_value=fetched) as fetch,
                mock.patch.object(client, "commit_offset") as commit_offset,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    max_messages=2,
                    poll_interval=0,
                    commit=True,
                    stop_when_caught_up=True,
                    on_record=lambda record: seen.append(record.offset),
                )

            fetch.assert_called_once_with("demo", 0, 5, max_bytes=1_048_576, max_wait_ms=0)
            self.assertEqual([5, 6], seen)
            self.assertEqual(2, len(result.records))
            self.assertEqual(5, result.start_offset)
            self.assertEqual(7, result.next_offset)
            self.assertEqual(6, result.high_watermark)
            self.assertEqual(6, result.committed_offset)
            self.assertEqual(
                [
                    mock.call("g", "demo", 0, 5),
                    mock.call("g", "demo", 0, 6),
                ],
                commit_offset.call_args_list,
            )
        finally:
            client.close()

    def test_tcp_fetch_long_poll_uses_v1_and_restores_socket_timeout(self) -> None:
        received_payloads: list[bytes] = []

        def handler(api_key, payload):
            if api_key == API_KEY_FETCH:
                received_payloads.append(payload)
                return api_key, encode_fetch_response((Record(offset=5, value=b"lp"),), high_watermark=5, error=0)
            raise AssertionError(f"unexpected api key {api_key}")

        server = FakeWaveMQServer(handler)
        recorded_timeouts: list[float] = []
        real_create_connection = socket.create_connection

        class _TimeoutSpySocket:
            def __init__(self, inner: socket.socket) -> None:
                self._inner = inner

            def settimeout(self, value: float) -> None:
                recorded_timeouts.append(value)
                self._inner.settimeout(value)

            def __getattr__(self, name: str):
                return getattr(self._inner, name)

        def spying_create_connection(*args, **kwargs):
            return _TimeoutSpySocket(real_create_connection(*args, **kwargs))

        try:
            with (
                mock.patch("wavemq.client.socket.create_connection", side_effect=spying_create_connection),
                WaveMQClient(server.broker, timeout=1.0) as client,
            ):
                fetched = client.fetch("demo", 0, 5, max_wait_ms=500)
                self.assertEqual([5], [record.offset for record in fetched.records])
                self.assertEqual(b"lp", fetched.records[0].value)
                self.assertEqual(5, fetched.high_watermark)
                self.assertEqual([(API_KEY_FETCH, VERSION_V1)], server.request_versions)
                self.assertEqual(("demo", 0, 5, 1_048_576, 500), decode_fetch_request_v1(received_payloads[0]))
                self.assertEqual([1.0, 2.5, 1.0], recorded_timeouts)

                # Zero max_wait_ms stays on v0 with 4-field payload and no timeout override.
                fetched_v0 = client.fetch("demo", 0, 5, max_wait_ms=0)
                self.assertEqual([5], [record.offset for record in fetched_v0.records])
                self.assertEqual([(API_KEY_FETCH, VERSION_V1), (API_KEY_FETCH, VERSION_V0)], server.request_versions)
                self.assertEqual(("demo", 0, 5, 1_048_576), decode_fetch_request(received_payloads[1]))
                self.assertEqual([1.0, 2.5, 1.0], recorded_timeouts)
        finally:
            server.close()
            server.assert_ok()

    def test_fetch_rejects_negative_max_wait_ms(self) -> None:
        for transport in ("tcp", "http"):
            client = WaveMQClient("127.0.0.1:1", transport=transport)
            try:
                with self.assertRaises(ValueError):
                    client.fetch("demo", 0, 0, max_wait_ms=-1)
            finally:
                client.close()

    def test_http_fetch_ignores_max_wait_ms(self) -> None:
        server = FakeWaveMQHTTPServer()
        try:
            with WaveMQClient(server.broker, transport="http", metadata_ttl=60.0) as client:
                produced = client.produce(
                    "demo",
                    [Record(key=b"demo-key", value=b"hello", content_type="text/plain")],
                )
                fetched = client.fetch("demo", 0, offset=produced.base_offset, max_wait_ms=500)
                self.assertEqual(1, len(fetched.records))
                self.assertEqual(b"hello", fetched.records[0].value)
        finally:
            server.close()

    def test_tcp_fetch_long_poll_handles_connection_error_during_timeout_restore(self) -> None:
        def handler(api_key, payload):
            raise ConnectionResetError("drop")

        server = FakeWaveMQServer(handler)
        try:
            with WaveMQClient(server.broker, timeout=1.0) as client:
                with self.assertRaises(WaveMQConnectionError):
                    client.fetch("demo", 0, 5, max_wait_ms=500)
        finally:
            server.close()

    def test_consume_poll_tcp_long_poll_forwards_max_wait_and_skips_sleep(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            responses = [
                FetchResult(records=(), high_watermark=4),
                FetchResult(records=(Record(offset=5, value=b"a"),), high_watermark=6),
                FetchResult(records=(Record(offset=6, value=b"b"),), high_watermark=6),
            ]
            with (
                mock.patch.object(client, "fetch", side_effect=responses) as fetch,
                mock.patch("wavemq.client.time.monotonic", side_effect=[0.0, 0.5, 0.5, 0.5]),
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    max_messages=2,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                )

            self.assertEqual([5, 6], [record.offset for record in result.records])
            self.assertEqual(7, result.next_offset)
            self.assertEqual(
                [
                    mock.call("demo", 0, 5, max_bytes=1_048_576, max_wait_ms=500),
                    mock.call("demo", 0, 5, max_bytes=1_048_576, max_wait_ms=500),
                    mock.call("demo", 0, 6, max_bytes=1_048_576, max_wait_ms=500),
                ],
                fetch.call_args_list,
            )
            sleep.assert_not_called()
        finally:
            client.close()

    def test_consume_poll_tcp_long_poll_stops_when_caught_up(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with (
                mock.patch.object(
                    client,
                    "fetch",
                    return_value=FetchResult(records=(), high_watermark=4),
                ) as fetch,
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                    stop_when_caught_up=True,
                )
            self.assertEqual((), result.records)
            self.assertEqual(5, result.next_offset)
            self.assertEqual(4, result.high_watermark)
            fetch.assert_called_once_with("demo", 0, 5, max_bytes=1_048_576, max_wait_ms=500)
            sleep.assert_not_called()

            with (
                mock.patch.object(
                    client,
                    "fetch",
                    return_value=FetchResult(records=(Record(offset=5, value=b"a"),), high_watermark=5),
                ) as fetch,
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                    stop_when_caught_up=True,
                )
            self.assertEqual([5], [record.offset for record in result.records])
            self.assertEqual(6, result.next_offset)
            fetch.assert_called_once_with("demo", 0, 5, max_bytes=1_048_576, max_wait_ms=500)
            sleep.assert_not_called()
        finally:
            client.close()

    def test_consume_poll_tcp_long_poll_sleeps_on_connection_error(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with (
                mock.patch.object(
                    client,
                    "fetch",
                    side_effect=[
                        WaveMQConnectionError("dropped"),
                        FetchResult(records=(), high_watermark=4),
                    ],
                ),
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                    stop_when_caught_up=True,
                )
            self.assertEqual((), result.records)
            sleep.assert_called_once_with(0.25)
        finally:
            client.close()

    def test_consume_poll_rejects_negative_max_wait_ms(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with self.assertRaises(ValueError):
                client.consume_poll("g", "demo", 0, next_offset=0, max_wait_ms=-1)
        finally:
            client.close()

    def test_tcp_clean_eof_closes_transport_and_raises_connection_error(self) -> None:
        connections = {"count": 0}
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        sock.listen(2)
        host, port = sock.getsockname()

        def serve() -> None:
            try:
                conn1, _ = sock.accept()
                connections["count"] += 1
                with conn1, conn1.makefile("rb") as reader:
                    decode_frame_with_version(reader)
                    # Clean TCP FIN with no response bytes.

                conn2, _ = sock.accept()
                connections["count"] += 1
                with conn2, conn2.makefile("rb") as reader:
                    api_key, version, correlation_id, _ = decode_frame_with_version(reader)
                    conn2.sendall(
                        encode_response_frame(api_key, correlation_id, encode_ping_response(0), version=version)
                    )
            except OSError:
                pass

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            with WaveMQClient(f"{host}:{port}", timeout=2.0) as client:
                with self.assertRaises(WaveMQConnectionError):
                    client.ping()
                self.assertGreaterEqual(client.ping().rtt_ms, 0.0)
                self.assertEqual(2, connections["count"])
        finally:
            sock.close()
            thread.join(timeout=5)

    def test_tcp_protocol_error_remains_protocol_error(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", 0))
        sock.listen(1)
        host, port = sock.getsockname()

        def serve() -> None:
            try:
                conn, _ = sock.accept()
                with conn, conn.makefile("rb") as reader:
                    decode_frame_with_version(reader)
                    bad_frame = bytearray(encode_frame(API_KEY_PING, 1, encode_ping_response(0)))
                    bad_frame[6:8] = (99).to_bytes(2, "big", signed=True)
                    conn.sendall(bytes(bad_frame))
            except OSError:
                pass

        thread = threading.Thread(target=serve, daemon=True)
        thread.start()
        try:
            with WaveMQClient(f"{host}:{port}", timeout=2.0) as client:
                with self.assertRaises(WaveMQProtocolError) as ctx:
                    client.ping()
                self.assertNotIsInstance(ctx.exception, WaveMQConnectionError)
        finally:
            sock.close()
            thread.join(timeout=5)

    def test_consume_poll_stops_when_caught_up_on_empty_partition(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            with (
                mock.patch.object(
                    client,
                    "fetch",
                    side_effect=[
                        FetchResult(records=(), high_watermark=-1),
                        AssertionError("consume_poll did not stop on empty partition"),
                    ],
                ) as fetch,
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=0,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                    stop_when_caught_up=True,
                )
            self.assertEqual((), result.records)
            self.assertEqual(0, result.next_offset)
            self.assertEqual(-1, result.high_watermark)
            fetch.assert_called_once_with("demo", 0, 0, max_bytes=1_048_576, max_wait_ms=500)
            sleep.assert_not_called()
        finally:
            client.close()

    def test_consume_poll_tcp_long_poll_sleeps_on_fast_empty_response(self) -> None:
        client = WaveMQClient("127.0.0.1:1")
        try:
            responses = [
                FetchResult(records=(), high_watermark=5),
                FetchResult(records=(Record(offset=5, value=b"a"),), high_watermark=5),
            ]
            # First empty fetch takes 0.05s (< poll_interval=0.25s) -> sleep(0.20).
            # Second fetch returns a record.
            with (
                mock.patch.object(client, "fetch", side_effect=responses),
                mock.patch("wavemq.client.time.monotonic", side_effect=[10.0, 10.05, 10.25]),
                mock.patch("wavemq.client.time.sleep") as sleep,
            ):
                result = client.consume_poll(
                    "g",
                    "demo",
                    0,
                    next_offset=5,
                    max_messages=1,
                    poll_interval=0.25,
                    max_wait_ms=500,
                    commit=False,
                )
            self.assertEqual([5], [record.offset for record in result.records])
            sleep.assert_called_once()
            self.assertAlmostEqual(0.20, sleep.call_args.args[0], places=6)
        finally:
            client.close()

    def test_tcp_settimeout_override_oserror_raises_connection_error_and_closes(self) -> None:
        closed = {"socket": False, "reader": False}
        timeout_calls: list[float] = []

        class _FakeReader:
            def close(self) -> None:
                closed["reader"] = True

        class _FakeSocket:
            def settimeout(self, value: float) -> None:
                timeout_calls.append(value)
                if value > 1.0:
                    raise OSError("settimeout failed")
                if len(timeout_calls) > 1:
                    raise OSError("restore failed")

            def makefile(self, mode: str) -> _FakeReader:
                return _FakeReader()

            def sendall(self, data: bytes) -> None:
                raise AssertionError("sendall should not be called after settimeout error")

            def close(self) -> None:
                closed["socket"] = True

        with (
            mock.patch("wavemq.client.socket.create_connection", return_value=_FakeSocket()),
            WaveMQClient("127.0.0.1:9999", timeout=1.0) as client,
        ):
            with self.assertRaises(WaveMQConnectionError):
                client.fetch("demo", 0, 0, max_wait_ms=500)
            self.assertTrue(closed["reader"])
            self.assertTrue(closed["socket"])
            self.assertEqual([1.0, 2.5, 1.0], timeout_calls)

    def test_tcp_close_waits_for_lock_during_request(self) -> None:
        client = WaveMQClient("127.0.0.1:9999", timeout=1.0)
        transport = client._transport
        close_done = threading.Event()

        def call_close() -> None:
            client.close()
            close_done.set()

        transport._lock.acquire()
        thread = threading.Thread(target=call_close, daemon=True)
        try:
            thread.start()
            self.assertFalse(
                close_done.wait(timeout=0.1),
                "close() must wait for _lock instead of racing request()",
            )
        finally:
            transport._lock.release()
            thread.join(timeout=5)
        self.assertTrue(close_done.is_set())


if __name__ == "__main__":
    unittest.main()
