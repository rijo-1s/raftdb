<div align="center">

# Rijo Varghese

### Software Engineer · From first design to production

**Rust · Python · C++ · Java**

Systems · Backend · Web · Infrastructure · Pune, India

[LinkedIn](https://linkedin.com/in/rijo-varghese-564a33271) · [Blog](https://hashnode.com/@rijo-1s)

</div>

Software engineer who takes a problem from idea to working, tested and deployed software, whatever layer it lives in. My work ranges from consensus and storage engines to web applications, APIs, AI-powered tools and Kubernetes. I learn what the job needs and see it through.

| **17x** | **1.9x** | **150 min** |
|:---:|:---:|:---:|
| write throughput from batching in RaftDB | throughput from Node.js clustering over one thread | longest chaos soak run on Kubernetes |

---

## Flagship system: [RaftDB](https://github.com/rijo-1s/raftdb)

A replicated, strongly consistent key-value store in Rust, with a purpose-built Raft implementation, write-ahead log, LSM storage engine and exactly-once client sessions.

```mermaid
flowchart LR
    C[Client] -->|gRPC| L[Leader]
    L -->|group commit| W[(WAL)]
    L -->|AppendEntries| F1[Follower]
    L -->|AppendEntries| F2[Follower]
    L -->|apply after majority| S[(Memory or LSM engine)]
```

| Area | What’s inside |
|---|---|
| **Consensus** | PreVote, CheckQuorum, snapshots, linearizable ReadIndex reads, membership changes |
| **Storage** | Crash-safe WAL, checksummed SSTables, Bloom filters, block cache, compaction |
| **Verification** | Chaos soak runs on Kubernetes (kind) in CI, fault injection, seeded crash simulation, linearizability checker, property tests |
| **Security** | TLS and mutual TLS, role-based authorization, audit log |
| **Operations** | Kubernetes StatefulSet, Prometheus metrics, Grafana dashboard, backup and restore |

**Performance:** group commit and batching raised throughput from 113 to 1,917 writes/s (about 17x) with 64 clients on a 3-node cluster running on one machine. [Method and full results](https://github.com/rijo-1s/raftdb#benchmarks)

---

## Selected engineering

| Project | Engineering focus |
|---|---|
| [throughput-lab](https://github.com/rijo-1s/throughput-lab) | HTTP throughput analysis isolating IPC overhead from CPU-bound work: 9,997 to 19,133 req/s at 50 connections on a 16-thread machine |
| [adserving-toy](https://github.com/rijo-1s/adserving-toy) | Ad-serving architecture in Go and gRPC: separate gateway and targeting services, frequency capping, second-price auctions, Prometheus metrics |
| [SmartDoc-AI](https://github.com/rijo-1s/SmartDoc-AI) | Document summarization pipeline: PDF text extraction and model inference with Django and Hugging Face |

---

## Technical writing

- **Why Hashing is the Key to Fast Lookups in Your App**
- **Efficient Memory Management in Large-Scale Systems**
- **The Role of Dynamic Programming in Optimizing Performance**
- **Greedy vs. Dynamic Programming: Picking the Right Strategy**
- **Building Scalable Software Architecture: Key Principles for the Long Run**

**[Read on Hashnode →](https://hashnode.com/@rijo-1s)**
