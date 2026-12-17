# Deployment and operations

[简体中文](operations.md)

## Isolation and connections

Dedicate a Redis instance or deployment to the queue and set the eviction policy to `noeviction`. Estimate peak memory usage from the size of each job’s request, result, history, and progress data. Leave room for replication and append-only file (AOF) rewrites.

Each partition accepts up to 100,000 unfinished jobs by default. Enqueuing a new job in a full partition raises `QueueFull`. Monitor Redis capacity even with this limit in place. The default retention period of 86,400 seconds starts when a job reaches a terminal state. Queries for expired jobs raise `JobNotFound`. Active jobs do not expire under this policy.

```python
from runrill import Runrill

single = Runrill("redis://localhost:6379/0")
sentinel = Runrill(
    sentinels=[("sentinel-a", 26379), ("sentinel-b", 26379), ("sentinel-c", 26379)],
    service_name="jobs",
)
cluster = Runrill("redis://cluster-seed:6379/0", cluster=True)
```

- **Standalone.** Point the URL at the writable primary.
- **Sentinel.** Runrill discovers the primary by service name. The database, credentials, and TLS settings in the URL apply to data nodes. Configure the Sentinel discovery nodes separately with `sentinel_options`.
- **Cluster.** Use database 0. The application must be able to reach every address the cluster advertises.

Supply connection settings through a secrets manager or environment variables. Use `rediss://` for TLS connections to data nodes and configure the trusted certificate authority and client certificates in `redis_options`. For TLS to Sentinel nodes, set `ssl=True` and supply the corresponding certificates in `sentinel_options`. Keep certificate and hostname verification enabled.

Size the connection pool for concurrent Redis commands and peak heartbeat traffic. The defaults are 3 seconds to connect, 5 seconds per command, and 64 connections per pool. In Cluster mode the connection limit applies per node.

To reuse a configured `redis.asyncio` client, pass it as `client=`. Use `protocol=2`, UTF-8 encoding, byte responses (`decode_responses=False`), and reads from the primary. Runrill closes only the connections it creates. Create a separate application and event loop in each process. Stop the worker and scheduler before closing the application.

All processes serving the same logical queue must agree on `namespace`, `queue`, `partitions`, `retention`, and `max_pending`. Namespace and queue names must contain 1–64 ASCII letters, digits, underscores, or hyphens. Once Redis stores the queue configuration, you cannot change the partition count online. To migrate, stop new submissions, drain the queue including delayed and running jobs, and save the records needed for reconciliation. Then switch to a new namespace and verify the migration. Never delete the configuration key to force a change.

## Redis permissions

Limit queue access to trusted processes. Give each Redis user a dedicated ACL and restrict access to the appropriate key prefix, such as `~rr:{reports|default|*}:*`. Producers and workers share the scripts that manage job state. The following commands cover the basic job lifecycle on a standalone instance. Check the permissions needed for your topology and operations.

```text
PING EVAL TIME TYPE GET SET EXISTS HGET HSET HMGET HDEL HINCRBY
XGROUP CREATE / DELCONSUMER, XREADGROUP XACK XADD XDEL XLEN XPENDING XRANGE
ZADD ZCARD ZRANGEBYSCORE ZREVRANGEBYSCORE ZREM RPUSH LTRIM LRANGE PEXPIRE
```

Workers on `0.1.0rc2` also require `XAUTOCLAIM`. The `0.1.0` worker scans recovery candidates with `XPENDING` and `XRANGE`. Keep `XAUTOCLAIM` available while any old workers can run, including during rollback. Sentinel and Cluster discovery require additional commands. Selecting a nonzero database also requires `SELECT`. Test the full permission set in an isolated environment before deployment. A missing permission can cause a script to fail after it has already made changes.

Separate workloads by namespace. Your application is responsible for authenticating users and authorizing access. Prevent untrusted users from writing to Redis, loading local configuration modules, or redriving jobs. Runrill stores arguments, results, and progress as plaintext JSON. Keep credentials and personal information out of these fields and redact sensitive data in your application logs.

## Type annotations and task registration

For ordinary tasks, the enqueue signature preserves the handler’s arguments. If you annotate the first positional parameter with `TaskContext`, Runrill supplies it automatically. Omit that parameter when enqueuing the task.

If the first parameter has a broad type such as `object` or `Any`, use `@app.task(context=False)` to prevent type checkers from inferring a context parameter. If the context annotation is a type alias stored as a string, specify `context=True` explicitly. Runrill never evaluates annotation strings during registration.

## Command line and shutdown

Install your application module or pass its trusted absolute directory with `--app-dir`. The commands below assume that the `jobs` module exports the application as `app` and the scheduler as `scheduler`. Limit module-level code to configuration and task registration. Avoid starting processes on import. Keep Redis passwords out of command-line arguments.

```text
runrill worker jobs:app --processes 2 --concurrency 20 --lease 30 --shutdown-timeout 10
runrill scheduler jobs:scheduler
runrill status jobs:app JOB_ID
runrill dead jobs:app --partition 0 --limit 20 --offset 0
runrill redrive jobs:app JOB_ID --idempotency-key UNIQUE_REQUEST_ID --confirm
```

The concurrency limit applies to each worker process. The first command starts two processes with up to 20 concurrent jobs each.

Reduce incoming submissions before sending a stop signal. For unattended deployments, pass `--stop-file` with a path in a controlled directory. Create the file to request shutdown and remove it before restarting. If you embed a worker in your application, call `worker.stop()`, wait for `worker.run()` to return, then call `await app.aclose()`.

Once a worker stops taking new jobs, it waits up to 10 seconds by default for in-flight jobs to finish before requesting cancellation. Handlers should respond promptly to cancellation. Run CPU-intensive work in a separate execution environment. Suppressing `CancelledError` or blocking the event loop can delay timeouts, heartbeats, and shutdown. A process supervisor may need to terminate an unresponsive worker. Unacknowledged jobs with active leases become eligible for recovery after those leases expire.

## Rolling upgrades and rollback

Keep the Redis endpoint, queue configuration and handler signatures compatible. Test submissions, result reads, retries and recovery with both versions on an isolated queue before sharing production traffic. Start a replacement worker, verify a complete job and request shutdown of the old worker. Wait for its process to exit before removing its instance. Repeat one worker group at a time. Use the same sequence with the previous version to roll back. Keep old task handlers deployed until jobs that depend on them have drained, including delayed jobs and retries.

During a `0.1.0rc2` worker’s shutdown, a message delivered just before the stop can remain pending without an execution lease. Other workers can recover it after the pending entry reaches their recovery threshold. With the default worker settings this can be around 30 seconds plus polling and load delays. The `0.1.0` worker requeues unstarted deliveries during confirmed shutdown and leaves active attempts protected by their leases. It removes consumer records only for workers with a recorded exit, and only when they have no pending entries. A crash can still require lease-based recovery. Avoid manual consumer deletion while pending entries remain.

If the stored configuration, payload format or handler signatures are incompatible, pause producers and periodic scheduling, drain work and use a separate namespace. Keep the previous namespace available for queries and reconciliation. See [the deployment guide](https://github.com/cdkcyxws/runrill/wiki/Deployment).

## Recovery and reconciliation

- **Monitor each partition.** Track queue length, the earliest due time, pending entries in the consumer group, expired leases, and dead letters. Monitor Redis memory use and replication lag as well. Compare pending entries with execution leases before diagnosing a job as stalled. Consumer records can outlive the process that created them.
- **Distinguish lease recovery from retries.** Runrill can recover a job up to three times after its execution lease expires. A further expiry sends it to the dead-letter queue. The separate `max_retries` setting limits retries after handler failures or timeouts. Exponential backoff is capped at 86,400 seconds.
- **Review failures before redriving.** Check the cause and any external effects of the original attempt. Only failed jobs can be redriven. Use a fresh idempotency key and reuse it only when repeating the same redrive request. The original job remains queryable during its retention period. Call `parent_id()` on the new job to find the original. Read dead letters one page at a time per partition. There is no cross-partition transaction. Runrill stores only error category codes. Complete reconciliation before the records expire.
- **Handle missing replies.** If a Redis write may have succeeded but the reply was lost, look up the job or resubmit the same request with the same business idempotency key. Submitting again without a key may create multiple jobs. Deduplicate external effects such as payments, messages, and file writes by business ID. Use conditional updates or a transactional outbox where appropriate.
- **Preserve evidence of inconsistent state.** Redis serializes Lua state transitions within each partition. A runtime error does not roll back earlier changes. Avoid directly editing job keys, trimming streams indiscriminately, or clearing pending entries. If you find a damaged index, a key type conflict, or a write failure due to memory pressure, pause writes and preserve the current state. Check configuration, ACLs, and memory, then reconcile Redis with your application records. Damaged indexes can leave orphaned idempotency records that require manual review.
- **Plan for data loss.** Choose AOF, `fsync`, and backup policies based on how much data you can afford to lose. Rehearse recovery. Asynchronous replication or a rollback to an earlier persisted state can lose acknowledged writes or make old leases visible again. `WAIT` cannot eliminate this risk. If all Redis data is lost, your application must recover from independent records.
