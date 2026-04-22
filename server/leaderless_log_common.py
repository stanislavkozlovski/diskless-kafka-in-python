from __future__ import annotations

import json
import struct
from dataclasses import dataclass, field
from enum import Enum
from typing import Any
from urllib.parse import quote


BATCH_MAGIC = b"LLW1"
BATCH_SHARED_MAGIC = b"LLS1"
BATCH_ENCODING = "bytes-batch-v1"
DEFAULT_S3_REGION = "us-east-1"
PARTITION_DISCOVERY_INDEX = "leaderless-log-partitions"


@dataclass(frozen=True)
class S3ClientConfig:
    endpoint_url: str | None = None
    region_name: str = DEFAULT_S3_REGION
    access_key_id: str | None = None
    secret_access_key: str | None = None
    session_token: str | None = None


@dataclass(frozen=True)
class S3ObjectStoreConfig:
    bucket: str
    client: S3ClientConfig = field(default_factory=S3ClientConfig)

    def __post_init__(self) -> None:
        if self.bucket == "":
            raise ValueError("bucket must be non-empty")


def resolve_s3_client_config(
    config: S3ClientConfig | None = None,
    *,
    endpoint_url: str | None = None,
    region_name: str | None = None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
) -> S3ClientConfig:
    base = config or S3ClientConfig()
    return S3ClientConfig(
        endpoint_url=base.endpoint_url if endpoint_url is None else endpoint_url,
        region_name=base.region_name if region_name is None else region_name,
        access_key_id=base.access_key_id if access_key_id is None else access_key_id,
        secret_access_key=(
            base.secret_access_key if secret_access_key is None else secret_access_key
        ),
        session_token=base.session_token if session_token is None else session_token,
    )


def resolve_s3_object_store_config(
    bucket: str | None = None,
    config: S3ObjectStoreConfig | None = None,
    *,
    endpoint_url: str | None = None,
    region_name: str | None = None,
    access_key_id: str | None = None,
    secret_access_key: str | None = None,
    session_token: str | None = None,
) -> S3ObjectStoreConfig:
    if config is not None and bucket is not None and bucket != config.bucket:
        raise ValueError("bucket and config.bucket must match")
    if bucket is not None:
        resolved_bucket = bucket
    elif config is not None:
        resolved_bucket = config.bucket
    else:
        resolved_bucket = None
    if resolved_bucket is None:
        raise ValueError("bucket must be provided")
    return S3ObjectStoreConfig(
        bucket=resolved_bucket,
        client=resolve_s3_client_config(
            None if config is None else config.client,
            endpoint_url=endpoint_url,
            region_name=region_name,
            access_key_id=access_key_id,
            secret_access_key=secret_access_key,
            session_token=session_token,
        ),
    )


class LogState(str, Enum):
    OPEN = "OPEN"
    FENCED = "FENCED"


class EntryType(str, Enum):
    WAL = "WAL"
    COMPACTED = "COMPACTED"


@dataclass(frozen=True)
class TopicPartition:
    topic: str
    partition: int


@dataclass(frozen=True)
class TopicPartitionPaths:
    root: str
    control_key: str
    compaction_cursor_key: str
    compaction_key: str
    compactor_claim_key: str
    wal_prefix: str
    compacted_prefix: str
    index_prefix: str

    @classmethod
    def build(cls, root_prefix: str, tp: TopicPartition) -> "TopicPartitionPaths":
        root = f"{root_prefix.rstrip('/')}/{tp.topic}/partitions/{tp.partition}"
        return cls(
            root=root,
            control_key=f"{root}/meta/control",
            compaction_cursor_key=f"{root}/meta/compaction-cursor",
            compaction_key=f"{root}/meta/compaction",
            compactor_claim_key=f"{root}/meta/compactor-claim",
            wal_prefix=f"{root}/data/wal",
            compacted_prefix=f"{root}/data/compacted",
            index_prefix=f"{root}/index",
        )

    def wal_object_key(self, append_id: str) -> str:
        return f"{self.wal_prefix}/{append_id}"

    def compacted_object_key(self, compaction_id: str) -> str:
        return f"{self.compacted_prefix}/{compaction_id}"

    def index_key(self, end_offset: int) -> str:
        return f"{self.index_prefix}/{end_offset:020d}"


def partition_discovery_index_key(root_prefix: str, tp: TopicPartition) -> str:
    normalized_root = root_prefix.rstrip("/")
    encoded_topic = quote(tp.topic, safe="")
    return f"{normalized_root}/partition-controls/{encoded_topic}:{tp.partition:020d}"


def partition_discovery_scan_range(root_prefix: str) -> tuple[str, str]:
    prefix = f"{root_prefix.rstrip('/')}/partition-controls/"
    return prefix, f"{prefix}~"


def partition_discovery_secondary_indexes(
    root_prefix: str,
    tp: TopicPartition,
) -> dict[str, str]:
    return {PARTITION_DISCOVERY_INDEX: partition_discovery_index_key(root_prefix, tp)}


def shared_wal_s3_key(root_prefix: str, blob_id: str) -> str:
    normalized_root = root_prefix.rstrip("/")
    return f"{normalized_root}/wal-shared/{blob_id}"


@dataclass(frozen=True)
class WalIndexEntry:
    entry_type: EntryType
    msg_count: int
    data_key: str
    encoding: str
    created_at_ms: int
    byte_offset: int | None = None
    byte_length: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data = {
            "type": self.entry_type.value,
            "msg_count": self.msg_count,
            "data_key": self.data_key,
            "encoding": self.encoding,
            "created_at_ms": self.created_at_ms,
        }
        if self.byte_offset is not None:
            data["byte_offset"] = self.byte_offset
            data["byte_length"] = self.byte_length
        return data

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        error_type: type[Exception] = ValueError,
    ) -> "WalIndexEntry":
        msg_count = int(data["msg_count"])
        if msg_count <= 0:
            raise error_type("msg_count must be > 0")
        byte_offset = data.get("byte_offset")
        byte_length = data.get("byte_length")
        if (byte_offset is None) != (byte_length is None):
            raise error_type("byte_offset and byte_length must be set together")
        parsed_byte_offset = None if byte_offset is None else int(byte_offset)
        parsed_byte_length = None if byte_length is None else int(byte_length)
        if parsed_byte_offset is not None and parsed_byte_offset < 0:
            raise error_type("byte_offset must be >= 0")
        if parsed_byte_length is not None and parsed_byte_length <= 0:
            raise error_type("byte_length must be > 0")
        return cls(
            entry_type=EntryType(data["type"]),
            msg_count=msg_count,
            data_key=str(data["data_key"]),
            encoding=str(data["encoding"]),
            created_at_ms=int(data["created_at_ms"]),
            byte_offset=parsed_byte_offset,
            byte_length=parsed_byte_length,
        )


@dataclass(frozen=True)
class PendingAppend:
    append_id: str
    start_offset: int
    end_offset: int
    msg_count: int
    entry_type: EntryType
    data_key: str
    encoding: str
    created_at_ms: int
    byte_offset: int | None = None
    byte_length: int | None = None

    def to_dict(self) -> dict[str, Any]:
        data = {
            "append_id": self.append_id,
            "start_offset": self.start_offset,
            "end_offset": self.end_offset,
            "msg_count": self.msg_count,
            "entry_type": self.entry_type.value,
            "data_key": self.data_key,
            "encoding": self.encoding,
            "created_at_ms": self.created_at_ms,
        }
        if self.byte_offset is not None:
            data["byte_offset"] = self.byte_offset
            data["byte_length"] = self.byte_length
        return data

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        error_type: type[Exception] = ValueError,
    ) -> "PendingAppend":
        start_offset = int(data["start_offset"])
        end_offset = int(data["end_offset"])
        msg_count = int(data["msg_count"])
        if start_offset <= 0 or end_offset < start_offset:
            raise error_type("invalid pending offset range")
        if msg_count <= 0 or end_offset - start_offset + 1 != msg_count:
            raise error_type("pending msg_count does not match offsets")
        byte_offset = data.get("byte_offset")
        byte_length = data.get("byte_length")
        if (byte_offset is None) != (byte_length is None):
            raise error_type("byte_offset and byte_length must be set together")
        parsed_byte_offset = None if byte_offset is None else int(byte_offset)
        parsed_byte_length = None if byte_length is None else int(byte_length)
        if parsed_byte_offset is not None and parsed_byte_offset < 0:
            raise error_type("byte_offset must be >= 0")
        if parsed_byte_length is not None and parsed_byte_length <= 0:
            raise error_type("byte_length must be > 0")
        return cls(
            append_id=str(data["append_id"]),
            start_offset=start_offset,
            end_offset=end_offset,
            msg_count=msg_count,
            entry_type=EntryType(data["entry_type"]),
            data_key=str(data["data_key"]),
            encoding=str(data["encoding"]),
            created_at_ms=int(data["created_at_ms"]),
            byte_offset=parsed_byte_offset,
            byte_length=parsed_byte_length,
        )

    def to_index_entry(self) -> WalIndexEntry:
        return WalIndexEntry(
            entry_type=self.entry_type,
            msg_count=self.msg_count,
            data_key=self.data_key,
            encoding=self.encoding,
            created_at_ms=self.created_at_ms,
            byte_offset=self.byte_offset,
            byte_length=self.byte_length,
        )


@dataclass(frozen=True)
class ControlRecord:
    log_state: LogState
    sequence_counter: int
    pending: PendingAppend | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "log_state": self.log_state.value,
            "sequence_counter": self.sequence_counter,
            "pending": None if self.pending is None else self.pending.to_dict(),
        }

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        error_type: type[Exception] = ValueError,
    ) -> "ControlRecord":
        sequence_counter = int(data["sequence_counter"])
        if sequence_counter <= 0:
            raise error_type("sequence_counter must be >= 1")
        pending_data = data.get("pending")
        return cls(
            log_state=LogState(data["log_state"]),
            sequence_counter=sequence_counter,
            pending=(
                None
                if pending_data is None
                else PendingAppend.from_dict(pending_data, error_type=error_type)
            ),
        )


@dataclass(frozen=True)
class CompactionCursorRecord:
    offset: int

    def to_dict(self) -> dict[str, Any]:
        return {"offset": self.offset}

    @classmethod
    def from_dict(
        cls,
        data: dict[str, Any],
        *,
        error_type: type[Exception] = ValueError,
    ) -> "CompactionCursorRecord":
        offset = int(data["offset"])
        if offset <= 0:
            raise error_type("compaction cursor offset must be >= 1")
        return cls(offset=offset)


def normalize_payload(payload: bytes) -> bytes:
    if isinstance(payload, bytes):
        return payload
    raise TypeError("payload must be bytes")


def encode_batch_payloads(payloads: list[bytes]) -> tuple[bytes, str]:
    encoded = [normalize_payload(payload) for payload in payloads]
    header = struct.pack(">4sQ", BATCH_MAGIC, len(encoded))
    lengths = b"".join(struct.pack(">Q", len(item)) for item in encoded)
    body = b"".join(encoded)
    return header + lengths + body, BATCH_ENCODING


def decode_batch_layout(raw: bytes) -> tuple[int, list[int], memoryview]:
    if len(raw) < 12:
        raise ValueError("batch payload is too small")
    magic, record_count = struct.unpack(">4sQ", raw[:12])
    if magic != BATCH_MAGIC:
        raise ValueError("invalid batch payload magic")
    header_size = 12 + record_count * 8
    if len(raw) < header_size:
        raise ValueError("batch payload is truncated")
    lengths = [
        struct.unpack_from(">Q", raw, 12 + index * 8)[0]
        for index in range(record_count)
    ]
    return record_count, lengths, memoryview(raw)[header_size:]


def decode_batch_payloads(raw: bytes) -> list[bytes]:
    _, lengths, body = decode_batch_layout(raw)
    payloads: list[bytes] = []
    position = 0
    for length in lengths:
        next_position = position + length
        if next_position > len(body):
            raise ValueError("batch payload body is truncated")
        payloads.append(body[position:next_position].tobytes())
        position = next_position
    if position != len(body):
        raise ValueError("batch payload has trailing bytes")
    return payloads


def json_bytes(payload: Any) -> bytes:
    return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")


def json_loads(raw: bytes) -> dict[str, Any]:
    return json.loads(raw.decode("utf-8"))


def parse_s3_uri(uri: str) -> tuple[str, str]:
    prefix = "s3://"
    if not uri.startswith(prefix):
        raise ValueError(f"invalid S3 URI: {uri}")
    path = uri[len(prefix) :]
    bucket, sep, key = path.partition("/")
    if sep == "" or bucket == "" or key == "":
        raise ValueError(f"invalid S3 URI: {uri}")
    return bucket, key


__all__ = [
    "BATCH_ENCODING",
    "BATCH_MAGIC",
    "BATCH_SHARED_MAGIC",
    "CompactionCursorRecord",
    "ControlRecord",
    "DEFAULT_S3_REGION",
    "EntryType",
    "LogState",
    "PendingAppend",
    "S3ClientConfig",
    "S3ObjectStoreConfig",
    "TopicPartition",
    "TopicPartitionPaths",
    "WalIndexEntry",
    "decode_batch_layout",
    "decode_batch_payloads",
    "encode_batch_payloads",
    "json_bytes",
    "json_loads",
    "normalize_payload",
    "parse_s3_uri",
    "resolve_s3_client_config",
    "resolve_s3_object_store_config",
    "shared_wal_s3_key",
]
