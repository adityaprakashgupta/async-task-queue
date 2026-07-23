# Backend Wildcard Task — Asynchronous Task Queue System

This project is a highly concurrent, fault-tolerant asynchronous task queue system. It utilizes a decoupled producer-consumer architecture to process long-running tasks via Redis Streams, persisting state in PostgreSQL.

## 🚀 Features

* **Decoupled Architecture:** Axum (Producer) and Tokio (Consumer) operate independently.
* **Fault Tolerance:** Native task recovery using Redis Streams `XAUTOCLAIM`. Tasks are never permanently stuck in the `PROCESSING` state if a worker crashes.
* **Horizontal Scaling:** Dynamic consumer group identities allow seamless scaling of worker nodes without race conditions.
* **Ultra-Lightweight Deployment:** Multi-stage Docker build utilizing Alpine/`musl` to compile static binaries, resulting in an empty `scratch` runtime image (zero OS dependencies).
* **Interactive API Docs:** Dynamically generated OpenAPI 3.0 specification via `utoipa`, served via Swagger UI.

## 🛠 Tech Stack

* **Language:** Rust
* **Web Framework:** Axum
* **Async Runtime:** Tokio
* **Database:** PostgreSQL (via `sqlx`)
* **Queue/Message Broker:** Redis Streams (via `fred`)
* **Containerization:** Docker & Docker Compose

---

## 📦 Prerequisites

To run this project, you only need:

* [Docker](https://docs.docker.com/get-docker/) and Docker Compose
* [Python 3.x](https://www.python.org/downloads/) (Strictly for running the automated reliability test script)

---

## 🛠️ Quick Start & Setup Guide

**1. Clone the repository**

```bash
git clone https://github.com/adityaprakashgupta/async-task-queue.git
cd async_task_queue
```

**2. Ensure the offline SQLx metadata exists**
This project uses `sqlx` offline mode to compile inside Docker. Ensure the `.sqlx` directory is present in the root directory.

**3. Build and launch the cluster**
Run the following command to spin up PostgreSQL, Redis, the API server, and 3 horizontally scaled Worker instances. Database migrations are applied automatically on startup.

```bash
docker compose up --build --scale worker=3
```

**4. Access the Swagger UI**
Once the containers are running, navigate to:
**http://localhost:3000/swagger-ui**

---

## 📡 API Documentation

The interactive API documentation is available via the Swagger UI. Below is a quick reference:

**Base URL:** `http://localhost:3000`

### 1. Submit a Task

Submits a new data processing task to the queue.

* **Endpoint:** `/api/tasks`
* **Method:** `POST`
* **Content-Type:** `application/json`
* **Request Body:**
```json
{
  "payload": "Process this large text data block."
}
```


* **Success Response (202 Accepted):** Returns the UUID and a `QUEUED` status.

### 2. Check Task Status

Retrieves the real-time status and final result of a specific task.

* **Endpoint:** `/api/tasks/{id}`
* **Method:** `GET`
* **Success Response (200 OK):** Returns the task ID, current status (`QUEUED`, `PROCESSING`, `COMPLETED`, `FAILED`), and the JSON result if completed.

---

## 💥 Mandatory Reliability Test

The assignment requires verifying that the system can recover from unexpected worker crashes mid-execution. A Python script is provided to automate this test.

**1. Install the request library:**

```bash
pip install requests

```

**2. Run the test script:**
While your Docker stack is running, open a new terminal and execute:

```bash
python reliability_test.py

```

**What the script does:**

1. Submits 20 tasks concurrently.
2. Forcefully kills all worker containers mid-execution.
3. Waits for the Redis idle timeout (12 seconds) to expire.
4. Restarts the worker containers.
5. Polls the API to verify that the restarted workers use `XAUTOCLAIM` to recover the stalled tasks and successfully transition all 20 tasks to `COMPLETED`.

---

## 📝 Design Note (Architecture & Decisions)

**Queue Implementation Choice**
I utilized raw Redis Streams via the asynchronous `fred` crate. While simple Redis Lists (`LPUSH`/`BRPOP`) are easier to implement, they lack native reliability. Redis Streams provide Consumer Groups and a Pending Entries List (PEL). This architecture guarantees "at-least-once" delivery, which is strictly required for building fault-tolerant distributed systems. By generating dynamic consumer names (`worker_{uuid}`), the system seamlessly supports horizontal scaling without race conditions.

**Asynchronous Processing Flow**
The architecture enforces a strict decoupled producer-consumer pattern. The Axum API (Producer) handles HTTP requests, persists an initial `QUEUED` state to PostgreSQL, and executes an `XADD` command to append the task to the Redis stream. This allows the API to return a 202 Accepted response in milliseconds. Completely detached from the HTTP lifecycle, Tokio-driven worker instances (Consumers) use `XREADGROUP` to fetch tasks. They update the PostgreSQL state to `PROCESSING`, perform simulated I/O bound work asynchronously without blocking the Tokio runtime, persist the final result, and complete the lifecycle by executing an `XACK` to remove the message from the PEL.

**Fault Recovery Mechanism**
Application recovery is managed natively via Redis Stream's `XAUTOCLAIM` command. When a worker pulls a task, Redis tracks it in the PEL until an `XACK` is received. If a worker container crashes mid-process, the `XACK` is never sent, leaving the task orphaned. To solve this, the worker's initialization sequence sweeps the stream for messages idle for more than 10 seconds. It claims these stalled messages, resets their state, processes them, and successfully acknowledges them. This guarantees no task is permanently marooned in the `PROCESSING` state, passing the mandatory reliability tests.

**System Bottlenecks at 10× Volume**
At a 10× task volume, the PostgreSQL connection pool handling simultaneous state updates (Queued -> Processing -> Completed) and row-level write contention will become the primary bottleneck. Secondly, if the Redis stream is not regularly truncated using the `MAXLEN` argument during `XADD`, memory consumption on the Redis node will linearly increase until OOM (Out of Memory) limits are hit.

**Production Improvements**
For a production deployment, I would migrate orchestration from Docker Compose to Kubernetes, allowing horizontal pod auto-scaling based on queue depth. I would implement a Dead Letter Queue (DLQ) in Redis for poisoned tasks (tasks that repeatedly fail `XAUTOCLAIM` retries) to prevent them from endlessly looping. Finally, I would introduce Server-Sent Events (SSE) via Axum so clients receive real-time status pushes rather than relying on HTTP polling.