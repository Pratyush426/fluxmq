```
FluxMQ Wire Protocol Specification
Status: Draft
Version: 1
Author: FluxMQ Contributors
```

---

## Abstract

This document specifies the FluxMQ Binary Wire Protocol (FMBWP), version 1. FMBWP is a
length-prefixed binary framing protocol carried over TCP streams between FluxMQ brokers and
clients, and between broker peers for replication. It defines frame structure, message types,
payload layouts for every operation, error codes, and versioning rules.

---

## 1. Motivation

### 1.1 Why Binary, Not Text?

Text protocols (HTTP/1.1 with JSON bodies, plain-text RESP) are human-readable and easy to
debug with `curl`. They fail for high-throughput data systems for three reasons:

1. **Parse cost**: A JSON parser must scan every byte searching for structural characters
   (`{`, `"`, `:`, `}`). A binary parser reads from fixed offsets — zero scanning.
2. **Wire bloat**: JSON repeats field names on every record. A message batch of 1000 records
   sends the string `"timestamp"` 1000 times. Binary sends 8 bytes per timestamp, no label.
3. **Streaming unsafety**: JSON objects must be fully received before parsing can begin.
   Binary length-prefix framing lets us validate and route a frame before reading its body.

### 1.2 Why Length-Prefix Framing, Not Delimiters?

Delimiter framing (newline, `\r\n`, sentinel `0x00`) breaks when the delimiter appears in
the payload — requiring escaping, which reintroduces scanning and size inflation. Length-prefix
framing carries a `PayloadLength` field in a fixed header. The reader reads the header, learns
the exact byte count, and reads precisely that many bytes. No scanning. No ambiguity.

This is the same approach used by Kafka (4-byte length prefix), gRPC (5-byte header with
1-byte compressed flag + 4-byte length), and the MySQL wire protocol.

### 1.3 Why Big-Endian (Network Byte Order)?

x86/x64 CPUs store integers in little-endian order (least significant byte first). ARM CPUs
can operate in either mode. A multi-vendor distributed system with no byte-order standard
produces silent data corruption when a little-endian broker receives an integer written by a
big-endian client.

RFC 1700 (IANA) defines "network byte order" as big-endian. Every IETF protocol (TCP, IP,
DNS, TLS) uses big-endian. Go's `encoding/binary.BigEndian` implements this. FMBWP follows
the standard.

### 1.4 Why Magic Bytes?

The two-byte magic value `0x46 0x4D` ("FM") at the start of every frame serves three
purposes:

1. **Garbage rejection**: A port scanner, misconfigured HTTP client, or TLS handshake probe
   will not begin with `FM`. The broker validates magic bytes first and drops the connection
   in microseconds — before any state is allocated.
2. **Protocol identification**: Network captures (Wireshark, tcpdump) can filter FluxMQ
   traffic by looking for `0x464D` at the start of TCP payloads. This enables custom
   dissectors and debugging tools.
3. **Misrouting detection**: In a multi-service deployment, accidentally routing FluxMQ
   traffic to a gRPC port (or vice versa) produces an immediate, diagnosable error rather
   than a silent hang.

### 1.5 Why a Header CRC32?

The header CRC32 covers bytes 0–11 (12 bytes: magic, version, type, correlationID,
payloadLength). It catches:

- **Malicious or buggy `PayloadLength`**: A client that sends `PayloadLength = 0xFFFFFFFF`
  (4 GB) with a corrupt CRC fails validation before the broker attempts to allocate 4 GB.
- **In-transit bit flips**: TCP's 16-bit checksum catches most corruption; CRC32 catches
  more (error detection probability: `1 - 1/2^32`).
- **Memory corruption**: Bit flips in server-side receive buffers (non-ECC RAM) can corrupt
  headers after the TCP checksum is verified. The CRC32 is computed fresh from the buffer.

The payload has its own CRC32 at the storage layer (per log record), providing two
independent integrity checks.

### 1.6 Why Correlation IDs?

A correlation ID is a client-assigned `uint32` that the broker echoes in every response. This
enables request multiplexing over a single TCP connection:

```
Client → Broker: PRODUCE  correlationID=1, topic=orders
Client → Broker: PRODUCE  correlationID=2, topic=payments
Client → Broker: FETCH    correlationID=3, topic=orders, offset=0

Broker → Client: ACK      correlationID=3  (fetch completed first)
Broker → Client: ACK      correlationID=1
Broker → Client: ACK      correlationID=2
```

Without correlation IDs, out-of-order responses cannot be matched to their requests. The
client would have no choice but to serialize all requests (one at a time), destroying
throughput. This is the same mechanism HTTP/2 uses (stream IDs) and how gRPC multiplexes
calls.

### 1.7 How TCP Fragmentation Breaks Naive Parsers

TCP is a byte stream, not a message stream. `conn.Write(frame)` may result in the frame being
split across multiple TCP segments by the kernel. `conn.Read(buf)` returns *some* bytes —
which may be a fragment of a header, multiple frames merged together, or exactly one frame.

A naive parser:
```go
// WRONG
buf := make([]byte, 4096)
n, _ := conn.Read(buf)   // may return 3 bytes of a 16-byte header
parseFrame(buf[:n])       // undefined behavior on incomplete data
```

The correct approach is `io.ReadFull(reader, buf)` which internally loops until exactly
`len(buf)` bytes are delivered or the connection closes. FMBWP mandates `io.ReadFull` for
all header and payload reads.

---

## 2. Definitions

| Term | Definition |
|------|------------|
| Frame | One complete protocol message: 16-byte header + variable payload |
| Header | Fixed 16-byte prefix present on every frame |
| Payload | Variable-length body, type-specific encoding |
| CorrelationID | Client-assigned uint32 echoed in every response |
| Broker | A FluxMQ server process that stores and routes messages |
| Client | A producer, consumer, or admin process connecting to a Broker |
| Partition | An ordered, immutable log owned by one broker |
| Offset | A monotonically increasing uint64 identifying a message position |
| ISR | In-Sync Replica — a follower within `replicaLagMs` of the leader |
| BE | Big-endian byte order |

---

## 3. Frame Format

Every frame begins with a 16-byte fixed header followed by a variable-length payload.

### 3.1 Header Layout

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   Magic[0]    |   Magic[1]    |    Version    |  MessageType  |
|    0x46       |    0x4D       |    0x01       |    (1 byte)   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     CorrelationID (uint32 BE)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                     PayloadLength (uint32 BE)                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    HeaderChecksum (uint32 BE)                  |
|              CRC32 of bytes [0..11] inclusive                  |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

| Offset | Size | Field | Description |
|--------|------|-------|-------------|
| 0 | 2 | Magic | `0x46 0x4D` ("FM") — protocol identifier |
| 2 | 1 | Version | Protocol version. Currently `0x01` |
| 3 | 1 | MessageType | Operation code. See §4 |
| 4 | 4 | CorrelationID | Client-assigned request ID (uint32 BE) |
| 8 | 4 | PayloadLength | Byte length of payload (uint32 BE). Max: 67,108,864 (64 MiB) |
| 12 | 4 | HeaderChecksum | CRC32/IEEE of bytes [0..11] (uint32 BE) |
| 16 | N | Payload | Message-type-specific body |

**Total minimum frame size**: 16 bytes (header only, payload empty).

---

## 4. Message Types

| Code | Name | Direction | Description |
|------|------|-----------|-------------|
| `0x01` | PRODUCE | Client→Broker | Publish a batch of messages |
| `0x02` | FETCH | Client→Broker | Consume messages from an offset |
| `0x03` | CREATE_TOPIC | Client→Broker | Create a new topic |
| `0x04` | DELETE_TOPIC | Client→Broker | Delete a topic and all its data |
| `0x05` | LIST_TOPICS | Client→Broker | Enumerate all topics |
| `0x06` | ACK | Broker→Client | Successful response |
| `0x07` | ERROR | Broker→Client | Error response |
| `0x08` | HEARTBEAT | Bidirectional | Keepalive ping |
| `0x09` | HEARTBEAT_ACK | Bidirectional | Keepalive pong |
| `0x0A` | JOIN_GROUP | Client→Broker | Join a consumer group |
| `0x0B` | LEAVE_GROUP | Client→Broker | Leave a consumer group |
| `0x0C` | SYNC_GROUP | Client→Broker | Get partition assignment |
| `0x0D` | COMMIT_OFFSET | Client→Broker | Persist consumer offset |
| `0x0E` | FETCH_OFFSET | Client→Broker | Get last committed offset |
| `0x0F` | REPLICATE | Broker→Broker | Internal replication stream |

---

## 5. Payload Layouts

### 5.1 PRODUCE (`0x01`)

```
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   TopicLength (uint16 BE)     |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+---...---+
|   Topic (UTF-8, TopicLength bytes)      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|        PartitionID (int32 BE)           |  -1 = auto-assign
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|   BatchCount (uint16 BE)                |  messages in this batch
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|  [For each message in batch:]           |
|    KeyLength   (uint32 BE)              |  0 = no key
|    Key         (KeyLength bytes)        |
|    ValueLength (uint32 BE)              |
|    Value       (ValueLength bytes)      |
|    Timestamp   (int64 BE, unix nanos)   |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

Constraints:
- `TopicLength` MUST be 1–255. Topic characters MUST match `[a-zA-Z0-9._-]`.
- `BatchCount` MUST be 1–10,000.
- `KeyLength + ValueLength` per message MUST NOT exceed 1,048,576 bytes (1 MiB).
- `PartitionID` of `-1` instructs the broker to select the partition (round-robin or by key hash).

### 5.2 FETCH (`0x02`)

```
| TopicLength  (uint16 BE)               |
| Topic        (TopicLength bytes)        |
| PartitionID  (int32 BE)                |
| StartOffset  (int64 BE)                |  -1=latest, -2=earliest
| MaxMessages  (uint32 BE)               |  max records to return
| MaxBytes     (uint32 BE)               |  max payload bytes
| WaitMs       (uint32 BE)               |  long-poll timeout ms
```

### 5.3 ACK (`0x06`) — Fetch Response

```
| MessageCount (uint32 BE)               |
| NextOffset   (int64 BE)                |  offset of next unread msg
| SuggestWaitMs(uint32 BE)               |  broker-suggested wait
| [For each message:]                    |
|   Offset     (int64 BE)                |
|   Timestamp  (int64 BE)                |
|   KeyLength  (uint32 BE)               |
|   Key        (KeyLength bytes)         |
|   ValueLength(uint32 BE)               |
|   Value      (ValueLength bytes)       |
```

For non-FETCH ACKs (PRODUCE, CREATE_TOPIC, etc.) the payload is:

```
| BaseOffset   (int64 BE)                |  first offset assigned (PRODUCE)
|                                        |  or 0 for non-produce ACKs
```

### 5.4 ERROR (`0x07`)

```
| ErrorCode    (uint8)                   |  see §6
| MessageLength(uint16 BE)               |
| Message      (UTF-8, MessageLength bytes)|
```

### 5.5 CREATE_TOPIC (`0x03`)

```
| TopicLength       (uint16 BE)          |
| Topic             (TopicLength bytes)  |
| NumPartitions     (uint16 BE)          |  1–1024
| ReplicationFactor (uint8)              |  1–7
```

### 5.6 DELETE_TOPIC (`0x04`)

```
| TopicLength  (uint16 BE)               |
| Topic        (TopicLength bytes)       |
```

### 5.7 LIST_TOPICS (`0x05`)

No payload. Broker responds with ACK where payload is:

```
| TopicCount   (uint16 BE)               |
| [For each topic:]                      |
|   NameLength (uint16 BE)               |
|   Name       (NameLength bytes)        |
|   Partitions (uint16 BE)               |
|   RepFactor  (uint8)                   |
```

### 5.8 HEARTBEAT / HEARTBEAT_ACK (`0x08` / `0x09`)

No payload. CorrelationID echoed in HEARTBEAT_ACK.

### 5.9 JOIN_GROUP (`0x0A`)

```
| GroupIDLength  (uint16 BE)             |
| GroupID        (GroupIDLength bytes)   |
| MemberIDLength (uint16 BE)             |  0 = new member (broker assigns)
| MemberID       (MemberIDLength bytes)  |
| TopicCount     (uint16 BE)             |
| [For each topic:]                      |
|   TopicLength  (uint16 BE)             |
|   Topic        (TopicLength bytes)     |
```

### 5.10 LEAVE_GROUP (`0x0B`)

```
| GroupIDLength  (uint16 BE)             |
| GroupID        (GroupIDLength bytes)   |
| MemberIDLength (uint16 BE)             |
| MemberID       (MemberIDLength bytes)  |
```

### 5.11 SYNC_GROUP (`0x0C`)

```
| GroupIDLength  (uint16 BE)             |
| GroupID        (GroupIDLength bytes)   |
| MemberIDLength (uint16 BE)             |
| MemberID       (MemberIDLength bytes)  |
| AssignmentCount(uint16 BE)             |  0 = follower (leader sends >0)
| [For each assignment (leader only):]   |
|   MemberIDLen  (uint16 BE)             |
|   MemberID     (MemberIDLen bytes)     |
|   PartitionCount(uint16 BE)            |
|   Partitions   (PartitionCount × int32 BE) |
```

### 5.12 COMMIT_OFFSET (`0x0D`)

```
| GroupIDLength  (uint16 BE)             |
| GroupID        (GroupIDLength bytes)   |
| TopicLength    (uint16 BE)             |
| Topic          (TopicLength bytes)     |
| PartitionID    (int32 BE)              |
| Offset         (int64 BE)              |
| Metadata       (uint16 BE length + bytes) | optional user metadata
```

### 5.13 FETCH_OFFSET (`0x0E`)

```
| GroupIDLength  (uint16 BE)             |
| GroupID        (GroupIDLength bytes)   |
| TopicLength    (uint16 BE)             |
| Topic          (TopicLength bytes)     |
| PartitionID    (int32 BE)              |
```

Response is ACK with payload:
```
| Offset         (int64 BE)              |  -1 if no committed offset
```

### 5.14 REPLICATE (`0x0F`) — Internal Only

```
| TopicLength    (uint16 BE)             |
| Topic          (TopicLength bytes)     |
| PartitionID    (int32 BE)              |
| FetchOffset    (int64 BE)              |  follower's current offset
| RecordCount    (uint32 BE)             |  0 = fetch request from follower
| [For each record (leader→follower):]   |
|   Offset       (int64 BE)              |
|   Timestamp    (int64 BE)              |
|   KeyLength    (uint32 BE)             |
|   Key          (KeyLength bytes)       |
|   ValueLength  (uint32 BE)             |
|   Value        (ValueLength bytes)     |
|   CRC32        (uint32 BE)             |  record-level checksum
```

---

## 6. Error Code Catalogue

| Code | Name | Meaning | Retryable? |
|------|------|---------|------------|
| `0x01` | ERR_UNKNOWN_TOPIC | Topic does not exist | No |
| `0x02` | ERR_PARTITION_NOT_FOUND | Partition ID out of range | No |
| `0x03` | ERR_INVALID_OFFSET | Offset is before log start or after end | No |
| `0x04` | ERR_MESSAGE_TOO_LARGE | Single message exceeds 1 MiB | No |
| `0x05` | ERR_TOPIC_EXISTS | CreateTopic called on existing topic | No |
| `0x06` | ERR_NOT_LEADER | This broker is not the partition leader | Yes (redirect) |
| `0x07` | ERR_BACKPRESSURE | Broker write queue full | Yes (backoff) |
| `0x08` | ERR_INVALID_FRAME | Magic/version/CRC mismatch | No (reconnect) |
| `0x09` | ERR_AUTH_FAILED | Authentication failure (future) | No |
| `0x0A` | ERR_INTERNAL | Unexpected broker-side error | Yes (backoff) |

---

## 7. Example Request/Response Flows

### 7.1 PRODUCE — Single Message

**Request** (client → broker, 16-byte header + payload):

```
Offset  Bytes           Value / Meaning
------  -----           ---------------
00      46 4D           Magic "FM"
02      01              Version 1
03      01              MessageType = PRODUCE
04      00 00 00 2A     CorrelationID = 42
08      00 00 00 1E     PayloadLength = 30 bytes
12      XX XX XX XX     HeaderChecksum (CRC32 of bytes 0–11)

-- Payload (30 bytes) --
16      00 06           TopicLength = 6
18      6F 72 64 65 72 73   "orders"
24      00 00 00 00     PartitionID = 0
28      00 01           BatchCount = 1
-- Message 0 --
30      00 00 00 03     KeyLength = 3
34      6B 65 79        "key"
38      00 00 00 05     ValueLength = 5
42      68 65 6C 6C 6F  "hello"
47      00 00 00 00  00 00 00 00   Timestamp (8 bytes, unix nanos)
```

**Response** (broker → client):

```
00      46 4D           Magic "FM"
02      01              Version 1
03      06              MessageType = ACK
04      00 00 00 2A     CorrelationID = 42  ← echoed back
08      00 00 00 08     PayloadLength = 8
12      XX XX XX XX     HeaderChecksum
-- Payload --
16      00 00 00 00  00 00 00 00   BaseOffset = 0 (first message in partition)
```

### 7.2 HEARTBEAT Flow

```
Client → Broker: [46 4D][01][08][correlationID=99][payloadLength=0][crc]
Broker → Client: [46 4D][01][09][correlationID=99][payloadLength=0][crc]
```

---

## 8. Versioning and Backwards Compatibility

- The `Version` byte at offset 2 identifies the protocol version.
- Brokers MUST reject frames where `Version > MaxSupportedVersion` with `ERR_INVALID_FRAME`.
- New message types MUST be added with codes > `0x0F`. Old brokers will return `ERR_INVALID_FRAME`.
- Payload fields MUST only be appended, never removed or reordered within a version.
- A version bump to `0x02` signals a breaking change to the header layout.

---

## 9. Security Considerations

- Magic byte validation MUST occur before any other processing to reject garbage early.
- `PayloadLength` MUST be validated against a configured maximum (default 64 MiB) before
  allocation to prevent memory exhaustion attacks.
- All string fields (topic names, group IDs) MUST be validated against an allowlist pattern.
  Rejecting early prevents path traversal in storage layer operations.
- Future versions SHOULD add a TLS framing layer below FMBWP.

---

## 10. Protocol Constants Summary

| Constant | Value | Meaning |
|----------|-------|---------|
| `MagicByte0` | `0x46` | 'F' |
| `MagicByte1` | `0x4D` | 'M' |
| `CurrentVersion` | `0x01` | Protocol version 1 |
| `HeaderSize` | `16` | Fixed header size in bytes |
| `MaxPayloadBytes` | `67108864` | 64 MiB — maximum payload |
| `MaxTopicNameLen` | `255` | Maximum topic name bytes |
| `MaxBatchCount` | `10000` | Maximum messages per PRODUCE |
| `MaxMessageBytes` | `1048576` | 1 MiB — max single message |
| `MaxPartitions` | `1024` | Maximum partitions per topic |
| `MaxReplicationFactor` | `7` | Maximum replica count |
