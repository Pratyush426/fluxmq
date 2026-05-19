[![FluxMQ CI](https://github.com/Pratyush426/fluxmq/actions/workflows/ci.yml/badge.svg)](https://github.com/Pratyush426/fluxmq/actions/workflows/ci.yml)
# FluxMQ

> A custom-built binary message broker written in Go to deeply understand the internals of distributed systems, operating systems, and network protocols.

FluxMQ is an educational implementation of a message queue inspired by Apache Kafka. I built this project from scratch to move beyond building CRUD APIs and dive into the low-level computer science concepts that power high-performance data infrastructure. 

It implements a custom TCP binary wire protocol, an append-only storage engine, and a decoupled concurrent architecture.

---

## 🧠 Core Engineering Focus

I designed FluxMQ specifically to apply and explore core Computer Science subjects in a practical, real-world context:

### 1. Computer Networks (Custom TCP Protocol)
Instead of relying on HTTP or gRPC, I built the **FluxMQ Binary Wire Protocol (FMBWP)** directly over raw TCP sockets.
* **Why Binary?** To eliminate the overhead of parsing text (like JSON) and avoid repeating field names in every message.
* **Length-Prefix Framing:** Bypasses TCP stream fragmentation issues by reading exact byte counts based on a 16-byte fixed header.
* **Big-Endian Serialization:** Adheres to network byte order standards to prevent silent data corruption across different CPU architectures.
* **Integrity:** Every header and storage record uses `CRC32/IEEE` checksums to detect in-transit network bit flips or memory corruption.

### 2. Operating Systems (Storage Engine & Concurrency)
I built a custom persistence layer to maximize disk I/O throughput.
* **Sequential Disk I/O:** Standard file writes are slow. FluxMQ utilizes the OS's `O_APPEND` flag to write strictly sequential, append-only logs (`.log` files), mimicking Kafka's high-throughput design.
* **Sparse Indexing:** To avoid scanning massive log files, the broker maintains separate `.index` files, enabling $O(\log N)$ binary searches to map message offsets to physical byte locations on disk.
* **Decoupled Concurrency:** Reading from and writing to TCP sockets synchronously caused deadlocks during early development. I solved this by spawning independent Reader and Writer goroutines per connection, managed entirely via Go channels to prevent head-of-line blocking.

### 3. System Design (Broker Architecture)
The architecture decouples the network transport layer from the storage layer.
* **Topics & Partitions:** Data is divided into topics, which are further divided into independent partitions to allow horizontal scaling of storage and consumers.
* **Partition Assignment:** The broker currently uses a Round-Robin assignment strategy for incoming batches to maximize load balancing, with the architecture built to easily support Key-Based Hashing for strict ordering in the future.

---

## 🏗️ Backend Architecture

Below is the architectural flow of how a single `PRODUCE` request moves from the network interface down to the physical disk.

```mermaid
flowchart TD
    subgraph Client
        P[Producer CLI]
    end

    subgraph FluxMQ Broker
        subgraph Network Layer
            TCP[Raw TCP Socket]
            R[Reader Goroutine]
            W[Writer Goroutine]
        end

        subgraph Protocol Layer
            Decoder[Frame Decoder]
            Validator[CRC32 Validator]
        end

        subgraph Dispatch Layer
            Router[Handler / Router]
            Registry[Topic Registry]
        end

        subgraph Storage Engine
            Lock[Mutex Lock]
            Log[Append-Only .log File]
            Index[Sparse .index File]
        end
    end

    %% Flow
    P -- "Binary Payload" --> TCP
    TCP --> R
    R --> Decoder
    Decoder --> Validator
    Validator -- "Valid Frame" --> Router
    Router -- "Topic Lookup" --> Registry
    Router -- "Write Request" --> Lock
    Lock --> Log
    Lock --> Index
    Log -- "ACK Offset" --> W
    W --> TCP
```

## 🛠️ Tech Stack

* **Language:** Go 1.22
* **Networking:** `net` standard library (Raw TCP Sockets)
* **Storage:** `os` (Direct File I/O), `encoding/binary`
* **Concurrency:** `goroutines`, `channels`, `sync.Mutex`

---

## 🏃 Getting Started

### Prerequisites
* Go 1.22 or higher

### 1. Start the Broker
Run the server on `localhost:9092`.
```bash
go build -o bin/broker.exe ./cmd/broker
./bin/broker.exe
```

### 2. Run the CLI Application
In a separate terminal, interact with the broker.

**Create a Topic (e.g., 3 partitions):**
```bash
go build -o bin/fluxmq-cli.exe ./cmd/fluxmq-cli
./bin/fluxmq-cli.exe create-topic --name "events" --partitions 3
```

**Produce a Message:**
```bash
./bin/fluxmq-cli.exe produce --topic "events" --key "user1" --message "logged_in"
```

**Consume a Message:**
```bash
./bin/fluxmq-cli.exe consume --topic "events" --partition 0
```

---

## 🧠 What I Learned & Known Limitations
This project was built strictly for educational purposes, and building it exposed me to several low-level challenges (like struct alignment causing "Poison Pill" bugs during binary packing). 

Because this is a solo learning project, I intentionally scoped it down:
1. **Single Node:** There is no RAFT consensus or Zookeeper integration. If the broker dies, it's down.
2. **Round-Robin Assignment:** Messages without explicit partition IDs are load-balanced round-robin, meaning strict per-key ordering is not currently guaranteed.
3. **No Consumer Groups:** Consumers must track their own offsets manually; there is no group coordinator to handle partition rebalancing.

**Next Steps:** If I continue developing this, implementing the `sendfile()` syscall for Zero-Copy reads and Key-Based Hashing for partition routing are next on the roadmap.
