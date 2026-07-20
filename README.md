# Distributed Task Queue in Java

A lightweight, multithreaded task queue built from scratch in Java that simulates many of the core features found in production-grade message queue systems such as RabbitMQ, Amazon SQS, and Celery.

This project demonstrates concurrent programming, task scheduling, retry mechanisms, rate limiting, and system monitoring using Java's `java.util.concurrent` package.

---

## Features

- Priority-based task scheduling (HIGH / MEDIUM / LOW)
- Multiple worker threads for parallel task processing
- Automatic retry with exponential backoff
- Dead Letter Queue (DLQ) for permanently failed tasks
- Per-task-type rate limiting
- Thread-safe concurrent data structures
- Real-time metrics and monitoring
- Builder pattern for clean configuration
- Duplicate task detection

---

## Architecture

```
                    +--------------------+
                    |   Task Producer    |
                    +---------+----------+
                              |
                              |
                              v
                 +-------------------------+
                 | Priority Blocking Queue |
                 +-----------+-------------+
                             |
        +--------------------+--------------------+
        |                    |                    |
        v                    v                    v
   Worker Thread 1     Worker Thread 2     Worker Thread N
        |                    |                    |
        +--------------------+--------------------+
                             |
                     Rate Limiter
                             |
                             v
                     Task Processing
                             |
                 +-----------+-----------+
                 |                       |
                 v                       v
             Success                 Failure
                                         |
                                   Retry Available?
                                         |
                               +---------+---------+
                               |                   |
                              Yes                 No
                               |                   |
                               v                   v
                        Requeue Task         Dead Letter Queue
```

---

## Technologies Used

- Java 21
- java.util.concurrent
- PriorityBlockingQueue
- ConcurrentHashMap
- AtomicInteger
- ExecutorService
- ScheduledExecutorService

---

## Components

### Task

Represents an individual unit of work.

Each task contains:

- Unique ID
- Task Type
- Priority
- Payload
- Retry Count
- Status

---

### Task Queue

Responsible for

- Scheduling tasks
- Prioritizing execution
- Managing workers
- Handling retries
- Collecting metrics

---

### Worker Threads

Multiple worker threads continuously consume tasks from the queue and process them concurrently.

---

### Rate Limiter

Limits how many tasks of a specific type can execute per second.

Example:

```
Email Tasks : 2/sec
Payment Tasks : 1/sec
```

---

### Retry Mechanism

Failed tasks are retried automatically using exponential backoff.

```
Attempt 1
↓

Wait 1 second

↓

Attempt 2
↓

Wait 2 seconds

↓

Attempt 3
```

If all retries fail, the task is moved to the Dead Letter Queue.

---

### Dead Letter Queue

Stores tasks that exceed the maximum retry count.

Useful for:

- debugging
- auditing
- manual reprocessing

---

### Metrics

The system continuously tracks

- Submitted Tasks
- Completed Tasks
- Failed Tasks
- Retry Count
- Queue Size
- Average Processing Time

---

## Design Patterns

- Builder Pattern
- Producer-Consumer Pattern
- Thread Pool Pattern

---

## Thread Safety

The project uses Java's concurrent collections to safely support multiple worker threads.

Examples include:

- PriorityBlockingQueue
- ConcurrentHashMap
- AtomicInteger

No explicit synchronization is required for most shared resources.

---

## Example Configuration

```java
TaskQueue queue = new TaskQueue.Builder()
        .workers(4)
        .maxRetries(3)
        .rateLimit("email", 2)
        .rateLimit("payment", 1)
        .build();
```

---

## Sample Output

```
====================================
Distributed Task Queue Demo
====================================

Submitted Task: EMAIL (HIGH)
Submitted Task: PAYMENT (MEDIUM)
Submitted Task: REPORT (LOW)

Worker-1 processing EMAIL
Worker-2 processing PAYMENT
Worker-3 processing REPORT

Task Completed
Task Retried (Attempt 2)
Task moved to Dead Letter Queue

========== METRICS ==========
Submitted : 10
Completed : 8
Failed    : 1
Retried   : 3
DLQ Size  : 1
=============================
```

---

## Project Structure

```
src/
│
├── Main.java
├── Task.java
├── TaskQueue.java
├── TaskHandler.java
├── Priority.java
├── RateLimiter.java
├── Metrics.java
```

---

## Concepts Demonstrated

- Concurrent Programming
- Multithreading
- Thread Pools
- Blocking Queues
- Scheduling
- Retry Logic
- Rate Limiting
- Dead Letter Queues
- Builder Pattern
- Monitoring and Metrics

---

## Learning Outcomes

This project was built to gain hands-on experience with backend systems and distributed system concepts, including:

- Designing thread-safe applications
- Managing concurrent task execution
- Implementing retry strategies
- Scheduling prioritized workloads
- Building maintainable and extensible software using object-oriented design principles

---

## Future Improvements

- Persistent storage using PostgreSQL
- REST API with Spring Boot
- Web dashboard for monitoring
- Distributed workers
- Kafka/RabbitMQ integration
- Task persistence across restarts
- Cron-based scheduling
- Task cancellation support
- Task timeout handling
- Docker support

---
