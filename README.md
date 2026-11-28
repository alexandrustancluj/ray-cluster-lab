# Distributed Systems Lab: Stateful Ray Actor, Ray Serve Gateway & Remote HTTP Worker

## Overview
In this laboratory, you will build and test a distributed voting system spanning **three isolated Google Colab virtual machines** connected over public HTTPS tunnels via **ngrok**. 

Rather than exposing internal Ray cluster ports (`6379`) to the public internet, this architecture splits execution across two backend VMs and one client VM:
* **Head + Worker 1 VM (`Head.ipynb`):** Runs a single-node Ray cluster hosting:
  1. The **centralized, stateful `BallotBox` actor** (the single authoritative tally in RAM).
  2. **Two Ray Serve HTTP gateway replicas** on port `8000`.
  3. **Worker 1 (Local Processing Path):** Handles even-numbered votes (`vote-000`, `vote-002`, ...) directly on the Head VM and records them in `BallotBox`.
* **Worker 2 VM (`Worker2.ipynb`):** Runs a standalone FastAPI microservice on port `8001` in a completely separate Colab VM. It receives odd-numbered votes (`vote-001`, `vote-003`, ...) forwarded by the Head gateway and calls back to the Head's `/internal/record` endpoint to update the central `BallotBox` actor.
* **Client VM (`Client.ipynb`):** Uses a `ThreadPoolExecutor(max_workers=10)` to fire 100 concurrent HTTP POST vote requests (`vote-000` to `vote-099`), verifying concurrency safety, 50/50 routing between **Worker 1 (Head VM)** and **Worker 2 (Remote VM)**, and **idempotent retry deduplication**.

```text
Client VM (10 threads)
       │
       ▼ (HTTPS via ngrok)
┌────────────────────────────────────────────────────────┐
│ Head + Worker 1 VM (Colab Runtime 1)                   │
│                                                        │
│  ┌──────────────────────────────────────────────────┐  │
│  │ Ray Serve Gateway (2 replicas, port 8000)        │  │
│  └───┬──────────────────────────────────────────┬───┘  │
│      │ Even IDs (0, 2, ...)                     │ Odd IDs (1, 3, ...)
│      ▼                                          │      │
│  [Worker 1: Local Path]                         │      │
│      │                                          │      │
│      ▼                                          │      │
│  ┌─────────────────────────┐                    │      │
│  │ BallotBox (Ray Actor)   │◄─── /internal/record ─────┼──┐
│  │ Single Source of Truth  │                    │      │  │
│  └─────────────────────────┘                    │      │  │
└─────────────────────────────────────────────────┼──────┘  │
                                                  │         │
                                  (HTTPS via ngrok)         │ (HTTPS callback)
                                                  ▼         │
                                    ┌───────────────────────┴──┐
                                    │ Worker 2 VM (Runtime 2)  │
                                    │ FastAPI (port 8001)      │
                                    └──────────────────────────┘
```

---

## Repository Contents
* `Head.ipynb` – **(VM 1: Head + Worker 1)** Starts Ray, deploys the detached `BallotBox` actor and 2-replica `VoteGateway` (Ray Serve), processes even-numbered votes locally as `Worker 1`, and exposes port `8000` via an ngrok HTTPS tunnel.
* `Worker2.ipynb` – **(VM 2: Remote Worker 2)** Runs an independent FastAPI worker (`worker2_app.py`) on port `8001` to process odd-numbered votes and exposes it via a second ngrok HTTPS tunnel.
* `Client.ipynb` – **(VM 3: Client)** Multi-threaded load and correctness test suite sending 100 votes, asserting zero lost updates, verifying distinct VM hostnames across `Worker 1` and `Worker 2`, and testing duplicate `vote_id` retries.

---

## Prerequisites
1. **Three separate Google Colab browser tabs/runtimes** (Head + Worker 1, Worker 2, and Client).
2. **ngrok Authtoken(s):**
   * Sign up at [ngrok.com](https://ngrok.com) and retrieve your authtoken from the [ngrok Dashboard](https://ngrok.com).
   * *Note:* Both `Head.ipynb` and `Worker2.ipynb` open an HTTP tunnel (`proto='http'`), which works under standard free ngrok accounts without requiring a TCP endpoint. If your free ngrok plan limits you to **1 online agent/tunnel per account**, either use a second free ngrok account for Worker 2 or pair up with a classmate.

---

## Lab Execution Order

Because the Head gateway and Worker 2 call each other over public HTTPS URLs, **follow this exact startup sequence** and keep all three Colab tabs open:

### Step 1: Start the Head + Worker 1 VM (`Head.ipynb` — Runtime 1)
1. Open `Head.ipynb` in Google Colab and run **Sections 1–5** to install Ray Serve, generate the random `LAB SECRET`, start the local Ray cluster, and deploy `VoteGateway` + `BallotBox`.
2. Copy the printed **`LAB SECRET`** (used to authenticate inter-service API calls).
3. Run **Section 6**, enter your first ngrok authtoken when prompted, and copy the printed **`HEAD_URL`** (`https://....ngrok-free.dev`).

### Step 2: Start Worker 2 (`Worker2.ipynb` — Runtime 2)
1. Open `Worker2.ipynb` in a **new** Colab runtime and run **Section 1**.
2. Run **Section 2** and paste the **`HEAD_URL`** and **`LAB SECRET`** from Step 1.
3. Run **Sections 3–4** to launch `worker2_app.py` locally on port `8001`.
4. Run **Section 5**, enter your second ngrok authtoken, and copy the printed **`WORKER2_URL`** (`https://....ngrok-free.dev`).
5. Run **Section 6** to confirm the public `/health` endpoint responds with HTTP `200`.

### Step 3: Link Worker 2 to the Head (`Head.ipynb` — Runtime 1)
1. Return to `Head.ipynb` and run **Section 7**, pasting the **`WORKER2_URL`** from Step 2.
2. Run **Section 8** to reset the `BallotBox` tally to zero and verify initial stats.

### Step 4: Run the Multi-Threaded Client (`Client.ipynb` — Runtime 3)
1. Open `Client.ipynb` in a **third** Colab runtime and run **Section 1**.
2. Run **Section 2** and paste **`HEAD_URL`** and **`LAB SECRET`**.
3. Run **Sections 3–6** to:
   * Reset the ballot box and submit 100 concurrent votes across 10 threads.
   * Verify that `BallotBox` recorded **100 unique votes** (`50` processed locally by `Worker 1` on the Head VM, `50` processed remotely by `Worker 2` on VM 2) with two distinct VM hostnames.
   * Confirm that re-sending an existing `vote_id` returns `"duplicate": true` without inflating the count.

### Step 5: Cleanup
Run the cleanup cells at the end of `Head.ipynb` (**Section 10**) and `Worker2.ipynb` (**Section 7**) to disconnect the ngrok tunnels and stop background processes.

---

## Additional Exercises

Extend the system and submit your modified notebooks, test outputs, and brief explanations for the following exercises:

### Exercise 1: Resilient Failure Handling & Fallback to Worker 1
* **Context:** Currently, if `Worker 2` crashes or its ngrok tunnel disconnects, odd-numbered votes fail with `HTTP 502 Bad Gateway` after retries.
* **Task:** Modify `VoteGateway.vote` in `Head.ipynb` so that if forwarding an odd-numbered vote to `Worker 2` raises an `httpx.HTTPError`, the gateway catches the error, logs a warning, and **falls back to processing the vote locally on Worker 1** via `self.box.record.remote(vote.choice, vote.vote_id, "Worker 1 (Fallback)")`.
* **Verification:** Stop `Worker 2` mid-run (or before running `Client.ipynb`), execute the 100-vote batch, and show that all 100 votes still succeed without data loss.

### Exercise 2: Asynchronous Actor Execution vs. Concurrency Race Conditions
* **Context:** By default, Ray executes synchronous actor methods (`BallotBox.record`) sequentially one at a time, preventing race conditions when `Worker 1` and `Worker 2` update `self.counts` concurrently.
* **Task:** Inspect `BallotBox` in `Head.ipynb`. Suppose we introduced an `await asyncio.sleep(0.05)` inside an `async def record(...)` method between checking `if vote_id in self.seen:` and `self.seen.add(vote_id)`.
* **Experiment & Explanation:** Explain what anomaly would occur if 10 concurrent client threads submitted duplicate `vote_id` payloads under an `async` actor method with an `await` yield point, and why synchronous actor execution prevents this without explicit `asyncio.Lock` primitives.

### Exercise 3: Dynamic Weighted Load Balancing Between Worker 1 and Worker 2
* **Context:** The current gateway hardcodes a 50/50 split between `Worker 1` and `Worker 2` using `index % 2 == 0`.
* **Task:** Add a new admin endpoint `POST /configure-weight` (protected by `x-lab-secret`) on `Head.ipynb` that stores a floating-point `worker2_ratio` (`0.0` to `1.0`) inside `BallotBox`. Update `/vote` to route requests probabilistically (`random.random() < ratio` to `Worker 2`, otherwise `Worker 1`) instead of checking parity.
* **Verification:** Configure `worker2_ratio = 0.8`, run a 100-vote batch from `Client.ipynb`, and verify via `/stats` that approximately 80% of votes are processed by `Worker 2` and 20% by `Worker 1`.
