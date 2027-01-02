from __future__ import annotations

import io
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from wavemq.errors import WaveMQProtocolError  # noqa: E402
from wavemq.models import Header, PartitionMetadata, PartitionRole, Record  # noqa: E402
from wavemq.protocol import (  # noqa: E402
    CURRENT_VERSION,
    SUPPORTED_VERSIONS,
    VERSION_V0,
    VERSION_V1,
    API_KEY_PRODUCE,
    API_KEY_PRODUCE_BY_KEY,
    decode_create_topic_request,
    decode_fetch_request,
    decode_fetch_request_v1,
    decode_frame,
    decode_frame_with_version,
    decode_metadata_request,
    decode_metadata_response,
    decode_produce_by_key_request,
    decode_produce_request,
    decode_record,
    encode_create_topic_request,
    encode_fetch_request,
    encode_frame,
    encode_metadata_request,
    encode_metadata_response,
    encode_produce_by_key_request,
    encode_produce_request,
    encode_record,
    encode_request_frame,
    encode_response_frame,
)


class ProtocolTests(unittest.TestCase):
    def test_frame_roundtrip(self) -> None:
        payload = b"hello"
        frame = encode_frame(API_KEY_PRODUCE, 42, payload)
        api_key, correlation_id, decoded = decode_frame(io.BytesIO(frame))
        self.assertEqual(API_KEY_PRODUCE, api_key)
        self.assertEqual(42, correlation_id)
        self.assertEqual(payload, decoded)

    def test_record_roundtrip(self) -> None:
        record = Record(
            offset=17,
            timestamp=datetime(2026, 3, 18, 9, 0, 1, 123456, tzinfo=timezone.utc),
            key=b"k",
            value=b"v",
            headers=(Header("h1", b"hv"), Header("h2", None)),
            content_type="application/x.float64",
        )
        payload = encode_record(record)
        decoded = decode_record(io.BytesIO(payload))
        self.assertEqual(record.offset, decoded.offset)
        self.assertEqual(record.key, decoded.key)
        self.assertEqual(record.value, decoded.value)
        self.assertEqual(
            (Header("h1", b"hv"), Header("h2", None), Header("content-type", b"application/x.float64")),
            decoded.headers,
        )
        self.assertEqual("application/x.float64", decoded.content_type)
        self.assertEqual(record.timestamp, decoded.timestamp)

    def test_record_roundtrip_rejects_conflicting_content_type(self) -> None:
        record = Record(
            key=b"k",
            value=b"v",
            headers=(Header("content-type", b"text/plain"),),
            content_type="application/json",
        )
        with self.assertRaises(ValueError):
            encode_record(record)

    def test_request_encoding_decoding(self) -> None:
        payload = encode_create_topic_request("demo", 3, 2)
        topic, partitions, replication_factor = decode_create_topic_request(payload)
        self.assertEqual(("demo", 3, 2), (topic, partitions, replication_factor))

        payload = encode_produce_request("demo", 1, (Record(value=b"a"), Record(value=b"b")))
        topic, partition, records = decode_produce_request(payload)
        self.assertEqual("demo", topic)
        self.assertEqual(1, partition)
        self.assertEqual(2, len(records))
        self.assertEqual(b"a", records[0].value)

        payload = encode_produce_by_key_request("demo", b"sensor-42", (Record(value=b"a"),))
        topic, key, records = decode_produce_by_key_request(payload)
        self.assertEqual("demo", topic)
        self.assertEqual(b"sensor-42", key)
        self.assertEqual(1, len(records))
        self.assertEqual(b"a", records[0].value)

        metadata_payload = encode_metadata_request(("demo", "other"))
        self.assertEqual(("demo", "other"), decode_metadata_request(metadata_payload))

    def test_metadata_response_roundtrip(self) -> None:
        partition = PartitionMetadata(
            topic="demo",
            partition=0,
            broker_id=1,
            role=PartitionRole.LEADER,
            leader_epoch=3,
            start_offset=0,
            high_watermark=2,
            leader=1,
            replicas=(1,),
            isr=(1,),
        )
        payload = encode_metadata_response((partition,), 0)
        decoded = decode_metadata_response(payload)
        self.assertEqual(0, decoded.error)
        self.assertEqual((partition,), decoded.partitions)

    def test_frame_v0_and_v1_roundtrip(self) -> None:
        self.assertEqual(VERSION_V0, CURRENT_VERSION)
        self.assertEqual((VERSION_V0, VERSION_V1), SUPPORTED_VERSIONS)
        for version in (VERSION_V0, VERSION_V1):
            for encoder in (encode_frame, encode_request_frame, encode_response_frame):
                frame = encoder(API_KEY_PRODUCE, 42, b"hello", version=version)
                api_key, decoded_version, correlation_id, payload = decode_frame_with_version(io.BytesIO(frame))
                self.assertEqual((API_KEY_PRODUCE, version, 42, b"hello"), (api_key, decoded_version, correlation_id, payload))
                self.assertEqual((API_KEY_PRODUCE, 42, b"hello"), decode_frame(io.BytesIO(frame)))

    def test_encode_frame_rejects_bad_version(self) -> None:
        for bad_version in (2, 99, -1):
            with self.assertRaises(WaveMQProtocolError):
                encode_frame(API_KEY_PRODUCE_BY_KEY, 1, b"", version=bad_version)
            with self.assertRaises(WaveMQProtocolError):
                encode_request_frame(API_KEY_PRODUCE_BY_KEY, 1, b"", version=bad_version)
            with self.assertRaises(WaveMQProtocolError):
                encode_response_frame(API_KEY_PRODUCE_BY_KEY, 1, b"", version=bad_version)

    def test_decode_frame_rejects_bad_version(self) -> None:
        for bad_version in (2, 99, -1):
            frame = bytearray(encode_frame(API_KEY_PRODUCE_BY_KEY, 1, b""))
            frame[6:8] = bad_version.to_bytes(2, "big", signed=True)
            with self.assertRaises(WaveMQProtocolError):
                decode_frame(io.BytesIO(bytes(frame)))
            with self.assertRaises(WaveMQProtocolError):
                decode_frame_with_version(io.BytesIO(bytes(frame)))

    def test_fetch_request_v0_and_v1_roundtrip(self) -> None:
        v0_default = encode_fetch_request("demo", 1, 10, 4096)
        v0_explicit = encode_fetch_request("demo", 1, 10, 4096, max_wait_ms=None)
        self.assertEqual(v0_default, v0_explicit)
        self.assertEqual(("demo", 1, 10, 4096), decode_fetch_request(v0_default))

        for max_wait_ms in (0, 500):
            v1_payload = encode_fetch_request("demo", 1, 10, 4096, max_wait_ms=max_wait_ms)
            self.assertEqual(len(v0_default) + 4, len(v1_payload))
            self.assertEqual(
                ("demo", 1, 10, 4096, max_wait_ms),
                decode_fetch_request_v1(v1_payload),
            )
            with self.assertRaises(WaveMQProtocolError):
                decode_fetch_request(v1_payload)

    def test_fetch_request_v1_rejects_negative_max_wait_ms(self) -> None:
        with self.assertRaises(ValueError):
            encode_fetch_request("demo", 1, 10, 4096, max_wait_ms=-1)

        v0_payload = encode_fetch_request("demo", 1, 10, 4096)
        bad_v1_payload = v0_payload + (-1).to_bytes(4, "big", signed=True)
        with self.assertRaises(WaveMQProtocolError):
            decode_fetch_request_v1(bad_v1_payload)


if __name__ == "__main__":
    unittest.main()
