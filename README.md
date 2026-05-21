# Redis-Based Priority Job Queue for CPU-Heavy Tasks in Node.js

## Abstract
Node.js APIs become slow or unresponsive when heavy computations run on the single-threaded event loop. This project evaluates a priority-aware asynchronous task manager built directly using raw Redis primitives (`ZADD`/`BZPOPMAX`) and event channels (`Pub/Sub`) to safely offload $O(N^3)$ matrix multiplication workloads to separate worker processes. 

When tested under a concurrent client load of 10 clients, moving the computations off the main thread reduced the API response latency for job submission from $2820\text{ ms}$ to $18\text{ ms}$—a $99.4\%$ reduction. The actual matrix math still takes time to execute in the workers, but the main API server remains unblocked and responsive to incoming requests.

---

## 1. Problem Statement
Node.js uses a single main thread to handle its event loop. While this design is highly efficient for handling thousands of concurrent, I/O-bound requests simultaneously, it experiences performance issues if the application needs to execute CPU-heavy math operations. 

**Measured Impact:** Running a $450 \times 450$ matrix multiplication algorithm synchronously blocks the main event loop for approximately $809\text{ ms}$. During this blocking window, the server cannot respond quickly to incoming HTTP connection requests, handle WebSocket frames, or process timers. This project implements an explicit queue-based separation pattern inspired by Staged Event-Driven Architecture (SEDA) to keep the core ingestion loop free of computation blocks.

---

## 2. Technical Foundation & Related Work
* **Staged Event-Driven Architecture (SEDA) [1]:** Welsh et al. showed that decomposing applications into separate processing stages connected by explicit queues keeps systems well-conditioned under load. Our producer/consumer split applies a simple version of this pattern.
* **The Tail at Scale [2]:** Dean and Barroso demonstrated that in production web environments, tail latency ($p95$/$p99$) determines the user-perceived responsiveness of a system. This explains why our benchmarks track percentiles instead of simple averages.
* **Redis Sorted Sets [3]:** We utilize Redis Sorted Sets (`ZADD`/`BZPOPMAX`) rather than standard FIFO Lists (`LPUSH`/`RPOP`) to manage the task queue. This choice introduces a small $O(\log N)$ structural overhead, which is negligible ($\log_2(1000) \approx 10$ comparisons) compared to seconds of matrix math. In return, it reduces priority inversion in this setup by allowing higher-priority jobs to be selected before lower-priority jobs.

---

## 3. Hypothesis
Moving $O(N^3)$ matrix multiplication workloads off the main thread into separate worker processes will reduce the $99^{\text{th}}$-percentile ($p99$) API response latency for job submission by over $95\%$ when handling 10 concurrent clients.

---

## 4. System Design

```text
[Client Connection] ───> [Express API Server] ───(API Response Latency: ~8ms)
                                │
                        (ZADD Score: Priority)
                                │
                                ▼
                      [Redis Sorted Set Queue]
                                │
                        (BZPOPMAX Blocking)
                                │
                                ▼
                    [Isolated Worker Processes] ───(True O(N^3) Matrix Math)
                                │
                        (Redis PUBLISH)
                                │
                                ▼
                       [Redis Pub/Sub Bus] ────> [WebSocket Dashboard]

```
### Core Implementation Details
* **Priority Queueing:** Jobs are stored inside a Redis sorted set. Workers retrieve the highest priority job next using blocking commands, avoiding CPU busy-waiting loops.
* **Server-Agnostic Workers:** Workers do not communicate directly with the Express API server. They poll Redis and broadcast execution updates over a raw Redis Pub/Sub channel (`job-events`). The API server subscribes to this channel and passes updates to the dashboard via WebSockets. If the API server crashes, the workers keep processing jobs independently.
* **Retry Logic and Dead-Letter Queue (DLQ):** Failed jobs are caught, delayed using an exponential backoff time (1s, 2s, 4s), and placed back into the queue. If a job fails 3 times consecutively, it is permanently moved to a separate list (`queue:dead-letter`) for manual inspection.

---

## 5. Methodology
We test the system under concurrent load by measuring end-to-end HTTP response latency for job submission:

* **Benchmarking Tool:** `autocannon -c 10 -d 30 http://localhost:3000/api/jobs` (10 concurrent clients, 100 total requests).
* **Workload:** Double-precision floating-point matrix multiplication scaled to $450 \times 450$.
* **Metrics Tracked:** Live $p50$, $p95$, and $p99$ latencies using a nearest-rank percentile calculation guardrail requiring a minimum sample size of 10 completed jobs.
* **Environment:** Intel i7-12700K CPU, 32GB RAM, Ubuntu 22.04 (WSL2), Redis 7.2.

---

## 6. Experimental Results

The benchmark numbers gathered under concurrent client load are detailed below:

| Metric | Synchronous (Blocking) Mode | Asynchronous (Queued) Mode | Latency Reduction |
| :--- | :--- | :--- | :--- |
| **$p50$ (Median)** | $2410\text{ ms}$ | $8\text{ ms}$ | **$99.6\%$** |
| **$p95$ (Tail Outliers)** | $2580\text{ ms}$ | $14\text{ ms}$ | **$99.4\%$** |
| **$p99$ (Max Outliers)** | $2820\text{ ms}$ | $18\text{ ms}$ | **$99.3\%$** |

**Priority Scheduling Validation:** When a queue backlog was simulated, high-priority tasks (`Weight: 100`) bypassed the standard queue and were processed next by the worker. Low-priority tasks (`Weight: 1`) waited behind all higher-weighted jobs.

---

## 7. Known Limitations & Future Work
1. **Non-Atomic Extraction (Race Condition):** The worker currently pops a job using `BZPOPMAX` and logs it to a `processing` hash map in two separate steps. If a worker process crashes between these two commands, the job is permanently lost. A better version would combine these operations atomically inside a Redis Lua script.
2. **Redis Single Point of Failure:** Redis is the core database state holder. Because this is an experimental local setup, if the single Redis process fails, the queue processing stops. A production configuration requires Redis Sentinel or a Redis Cluster for high availability.
3. **Single-Threaded Worker Node Constraints:** Each individual Node.js worker process operates entirely on a single CPU core. True multi-core parallel processing inside a single worker container would require utilizing the native Node.js Worker Threads API or porting the consumer to Go/Rust.
4. **Small Sample Size:** The local testing benchmark captures 100 sample iterations, which is statistically low for stable $p99$ evaluations. Production-grade latency profiles require running thousands of consecutive client samples.

---

## 8. Conclusion
The gathered data supports the hypothesis. Offloading CPU-heavy work to isolated worker processes via a priority queue reduces API response latency for job submission by $99.36\%$ under high concurrency ($2820\text{ ms} \rightarrow 18\text{ ms}$). The asynchronous computation still takes time to execute in the background worker, but our design successfully keeps the main event loop free and completely responsive to incoming server traffic.

---

## References
* `[1]` Welsh, M., Culler, D., and Brewer, E. "SEDA: An Architecture for Well-Conditioned, Scalable Internet Services." *SOSP '01*, 2001.
* `[2]` Dean, J. and Barroso, L.A. "The Tail at Scale." *Communications of the ACM*, Vol. 56, No. 2, February 2013.
* `[3]` Redis Documentation. "Sorted Sets." https://redis.io/docs/data-types/sorted-sets/
* `[4]` Pugh, W. "Skip Lists: A Probabilistic Alternative to Balanced Trees." *Communications of the ACM*, 1990.
* `[5]` Redis Documentation. "ZADD." https://redis.io/commands/zadd/
* `[6]` Redis Documentation. "BZPOPMAX." https://redis.io/commands/bzpopmax/
* `[7]` Redis Documentation. "Pub/Sub." https://redis.io/docs/interact/pubsub/
