import { randomUUID } from "node:crypto";
import { hostname } from "node:os";
import { createClientPool, type RedisClientPoolType, type RedisClientType } from "redis";
import { type Delivery } from "./delivery.js";
import { installAndHandshake, type InstallClient, type ModuleInfo } from "./install.js";
import { LockHandle, type HandleOwner } from "./handle.js";
import { KeyspaceSubscriber, type SubscriberConn } from "./keyspace.js";
import { BackendUnavailableError, LockLostError, RwLockError, WaitTimeoutError } from "./errors.js";
import {
  DEFAULTS,
  type AcquireOptions,
  type Fairness,
  type LockMode,
  type ResourceStatus,
  type RwLockConfig,
} from "./types.js";

// Self-wake tuning for the wait loop (SPEC §8.2). These bound the BLPOP block so a
// waiter re-evaluates at a crashed holder's lease boundary without ever busy-spinning.
const EPSILON_MS = 50; // wake just past a holder's lease boundary
const FLOOR_MS = 50; // never block for less than this (avoids tight loops / a 0 = infinite BLPOP)
const SIGNAL_POLL_MS = 250; // when a cancel signal is supplied, re-check at least this often
// Staleness cap: a boundary learned at enqueue goes stale when other waiters are
// granted after us (their new leases aren't pushed to us), so never sleep unbounded
// on one — re-derive it at least this often (SPEC §8.2).
const MAX_BLOCK_MS = 5_000;

// Accept any node-redis client; users' clients differ in module/script generics.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
type RedisClientLike = RedisClientType<any, any, any, any, any>;

/** Callback for the scoped API: receives the live lock (with `.signal`). */
export type LockScope<T> = (lock: LockHandle) => Promise<T> | T;

/** "rwlock:{<resource>}" — the cluster hash tag keeps every key on one slot. */
export function keyPrefix(resource: string): string {
  return `rwlock:{${resource}}`;
}

function newRequestId(): string {
  // Roughly time-sortable; a ULID/UUIDv7 would be ideal but is not required.
  return `${Date.now().toString(36)}-${randomUUID()}`;
}

// Default "who holds it" identity when the caller omits ownerId — like redlock's
// auto-generated owner, but human-meaningful (which process holds it) for inspect/logs.
// Sanitized so it can never contain the token separators ':' / '{' / '}'.
const DEFAULT_OWNER_ID = `${hostname().replace(/[:{}]/g, "_")}#${process.pid}`;

function abortError(signal: AbortSignal): Error {
  const reason = signal.reason as unknown;
  if (reason instanceof Error) return reason;
  const e = new Error("acquire aborted");
  e.name = "AbortError";
  return e;
}

interface GrantPayload {
  status: "GRANTED";
  token: string;
  fencing: number;
  lease_until_ms: number;
  mode: LockMode;
}

/**
 * Distributed read/write lock over Redis. Wraps an existing node-redis client; all
 * lock decisions live in the shared Lua, so this class is a thin transport layer.
 *
 * Provides the raw acquire/release/extend methods, the scoped front-door `withWriteLock`/
 * `withReadLock` (guaranteed release + cancellation + optional watchdog), and
 * AsyncDisposable handles for `await using`. Lua is delivered via Redis Functions
 * (FCALL) or EVALSHA, chosen by capability probe, with a cross-version handshake.
 * Observability and full multi-node Cluster client integration arrive later.
 */
export class RwLock {
  private readonly client: RedisClientLike;
  private delivery?: Delivery;
  private moduleInfo?: ModuleInfo;
  private readonly cfg: Required<RwLockConfig>;
  private ready?: Promise<void>;
  private serverTimeOffsetMs = 0;
  // Dedicated pool for blocking BLPOP waits so we never tie up the user's client (SPEC §15).
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  private blockingPool?: RedisClientPoolType<any, any, any, any, any>;
  private keyspace?: KeyspaceSubscriber;
  private blockingInUse = 0;
  private closed = false;
  private readonly owner: HandleOwner;

  constructor(client: RedisClientLike, config: RwLockConfig = {}) {
    this.client = client;
    this.cfg = { ...DEFAULTS, ...config };
    this.owner = {
      releaseToken: (resource, token) => this.releaseToken(resource, token),
      extendToken: (resource, token, leaseMs) => this.extendToken(resource, token, leaseMs),
      serverNow: () => this.serverNow(),
      extensionMarginMs: this.cfg.extensionMarginMs,
      defaultLeaseMs: this.cfg.defaultLeaseMs,
    };
  }

  /** Connectivity check, clock-offset learning, and blocking-pool setup — once, lazily. */
  private ensureReady(): Promise<void> {
    if (this.closed) return Promise.reject(new RwLockError("RwLock has been closed"));
    if (!this.ready) {
      this.ready = (async () => {
        const t = (await this.client.sendCommand(["TIME"])) as [string, string];
        const serverMs = Number(t[0]) * 1000 + Math.floor(Number(t[1]) / 1000);
        this.serverTimeOffsetMs = serverMs - Date.now();

        // Capability probe + cross-version handshake + Lua install (SPEC §16, §17).
        const installed = await installAndHandshake(this.client as unknown as InstallClient, {
          delivery: this.cfg.delivery,
          allowIncompatibleProtocol: this.cfg.allowIncompatibleProtocol,
          loadedAtMs: serverMs,
        });
        this.delivery = installed.delivery;
        this.moduleInfo = installed.info;

        // Assign before connect() so teardown can close it even if connect fails.
        const pool = createClientPool(this.client.options, {
          maximum: this.cfg.blockingPoolSize,
          acquireTimeout: this.cfg.maxWaitMs,
        });
        pool.on("error", () => {
          /* swallow: surfaced per-call as BackendUnavailableError */
        });
        this.blockingPool = pool;
        await pool.connect();

        // Optional recovery accelerator: subscribe to keyspace expiry events if the
        // server has them enabled (auto-detected; we never enable them ourselves).
        if (this.cfg.keyspaceEvents !== "off" && (await this.detectKeyspaceEvents())) {
          const sub = new KeyspaceSubscriber(
            () => this.client.duplicate() as unknown as SubscriberConn,
            async (resource) => {
              await this.del.run("expireAndGrant", [keyPrefix(resource)], [
                String(this.cfg.notifyKeyTtlMs),
              ]);
              this.cfg.onRecovery(resource);
            },
          );
          try {
            await sub.start(); // self-cleans its connection on failure
            this.keyspace = sub;
          } catch {
            /* degrade silently to the self-wake path */
          }
        }
      })().catch(async (err) => {
        await this.teardownTransport(); // don't leak a partially-created pool/subscriber
        this.ready = undefined; // allow a later retry
        if (err instanceof RwLockError) throw err; // handshake/capability errors pass through
        throw new BackendUnavailableError("failed to initialise against Redis", { cause: err });
      });
    }
    return this.ready;
  }

  /** The active delivery once initialised; throws a typed error if closed/uninitialised. */
  private get del(): Delivery {
    if (!this.delivery) throw new RwLockError("RwLock is closed or not initialised");
    return this.delivery;
  }

  /** Tear down owned connections (blocking pool + keyspace subscriber). */
  private async teardownTransport(): Promise<void> {
    const sub = this.keyspace;
    this.keyspace = undefined;
    if (sub) await sub.stop().catch(() => {});

    const pool = this.blockingPool;
    this.blockingPool = undefined;
    if (pool) {
      try {
        await pool.close();
      } catch {
        /* already closed */
      }
    }
  }

  /** Best-effort estimate of the Redis server clock; used only to size timeouts. */
  private serverNow(): number {
    return Date.now() + this.serverTimeOffsetMs;
  }

  /** Whether the keyspace-expiry subscriber is currently running. */
  get keyspaceActive(): boolean {
    return this.keyspace?.active ?? false;
  }

  /** Active Lua delivery mode once initialised ("functions" | "scripts"). */
  get deliveryMode(): "functions" | "scripts" | undefined {
    return this.delivery?.mode;
  }

  /** The installed module marker (protocol version, impl version, sha) once initialised. */
  get module(): ModuleInfo | undefined {
    return this.moduleInfo;
  }

  /** Number of blocking BLPOP connections currently in use (SPEC §15, §18 gauge). */
  get blockingConnectionsInUse(): number {
    return this.blockingInUse;
  }

  /** Read the server's notify-keyspace-events flags; true iff expired keyevents fire. */
  private async detectKeyspaceEvents(): Promise<boolean> {
    try {
      const reply = (await this.client.sendCommand(["CONFIG", "GET", "notify-keyspace-events"])) as unknown;
      let flags = "";
      if (Array.isArray(reply)) flags = String(reply[1] ?? "");
      else if (reply && typeof reply === "object") {
        flags = String((reply as Record<string, unknown>)["notify-keyspace-events"] ?? "");
      }
      // need keyevent notifications (E) and expired events (x, or A which includes x)
      return /E/.test(flags) && (/x/.test(flags) || /A/.test(flags));
    } catch {
      return false; // CONFIG denied (e.g. managed Redis) -> use the self-wake path
    }
  }

  /** Release the blocking pool and keyspace subscriber. Does NOT touch the user's client.
   *  Idempotent; after close() further acquire/release calls reject with RwLockError. */
  async close(): Promise<void> {
    this.closed = true;
    // Let an in-flight init finish assigning the pool/subscriber before we tear them
    // down, so a close() that races first-time init cannot orphan those connections.
    const pending = this.ready;
    this.ready = undefined;
    if (pending) {
      try {
        await pending;
      } catch {
        /* init failed; it already tore down its own partial state */
      }
    }
    await this.teardownTransport();
  }

  acquireWrite(resource: string, opts: AcquireOptions = {}): Promise<LockHandle> {
    return this.acquire(resource, "write", opts);
  }

  acquireRead(resource: string, opts: AcquireOptions = {}): Promise<LockHandle> {
    return this.acquire(resource, "read", opts);
  }

  // --- Scoped API: the documented front door (guaranteed release + cancellation). ---

  withWriteLock<T>(resource: string, fn: LockScope<T>): Promise<T>;
  withWriteLock<T>(resource: string, opts: AcquireOptions, fn: LockScope<T>): Promise<T>;
  withWriteLock<T>(resource: string, b: AcquireOptions | LockScope<T>, c?: LockScope<T>): Promise<T> {
    return this.withLock(resource, "write", b, c);
  }

  withReadLock<T>(resource: string, fn: LockScope<T>): Promise<T>;
  withReadLock<T>(resource: string, opts: AcquireOptions, fn: LockScope<T>): Promise<T>;
  withReadLock<T>(resource: string, b: AcquireOptions | LockScope<T>, c?: LockScope<T>): Promise<T> {
    return this.withLock(resource, "read", b, c);
  }

  private async withLock<T>(
    resource: string,
    mode: LockMode,
    b: AcquireOptions | LockScope<T>,
    c?: LockScope<T>,
  ): Promise<T> {
    const opts = typeof b === "function" ? {} : b;
    const fn = (typeof b === "function" ? b : c) as LockScope<T>;
    const lock = await this.acquire(resource, mode, opts);
    try {
      return await fn(lock);
    } finally {
      await lock.release().catch(() => {
        /* release is best-effort in the scope's finally; loss already surfaced via signal */
      });
    }
  }

  async acquire(resource: string, mode: LockMode, opts: AcquireOptions = {}): Promise<LockHandle> {
    const span = this.cfg.tracer.startSpan("rwlock.acquire", { resource, mode });
    const t0 = Date.now();
    try {
      const handle = await this.doAcquire(resource, mode, opts);
      this.cfg.metrics.observe("rwlock_wait_duration_ms", Date.now() - t0, { mode });
      this.cfg.metrics.increment("rwlock_acquire_total", { mode, result: "granted" });
      this.cfg.metrics.gauge("rwlock_fencing_token_current", handle.fencingToken, { resource });
      span.setAttribute("fencingToken", handle.fencingToken);
      span.setStatus(true);
      return handle;
    } catch (err) {
      if (err instanceof WaitTimeoutError) {
        this.cfg.metrics.increment("rwlock_acquire_total", { mode, result: "timeout" });
        this.cfg.metrics.increment("rwlock_timeouts_total", { mode });
      } else {
        this.cfg.metrics.increment("rwlock_acquire_total", { mode, result: "error" });
      }
      span.recordException(err);
      span.setStatus(false);
      throw err;
    } finally {
      span.end();
    }
  }

  private async doAcquire(resource: string, mode: LockMode, opts: AcquireOptions): Promise<LockHandle> {
    if (opts.signal?.aborted) throw abortError(opts.signal);
    await this.ensureReady();
    const o = this.resolveOptions(opts);
    const prefix = keyPrefix(resource);
    const requestId = newRequestId();

    let res: unknown[];
    try {
      res = (await this.del.run(
        "acquire",
        [prefix],
        [
          mode,
          String(o.leaseMs),
          String(o.waitMs),
          requestId,
          o.ownerId,
          o.fairness,
          String(o.maxReaderBatch),
          String(this.cfg.notifyKeyTtlMs),
          String(this.cfg.requestKeyTtlGraceMs),
        ],
      )) as unknown[];
    } catch (err) {
      throw new BackendUnavailableError(`acquire failed for ${resource}`, { cause: err });
    }

    if (String(res[0]) === "GRANTED") {
      return this.makeHandle(
        {
          resource,
          mode: String(res[4]) as LockMode,
          token: String(res[1]),
          fencingToken: Number(res[2]),
          leaseUntilMs: Number(res[3]),
        },
        o,
      );
    }

    // TIMEOUT -> try-lock fast path (waitMs 0, not grantable): nothing was enqueued.
    if (String(res[0]) === "TIMEOUT") {
      throw new WaitTimeoutError(`acquire timed out for ${resource}`);
    }

    // QUEUED -> block on the private mailbox.
    const notifyKey = String(res[2]);
    const waitDeadlineMs = Number(res[3]);
    const nextWakeMs = Number(res[4]);
    return this.waitForGrant(resource, prefix, requestId, notifyKey, waitDeadlineMs, nextWakeMs, o);
  }

  /** Read-only debug snapshot of a resource (SPEC §18). */
  async inspect(resource: string): Promise<ResourceStatus> {
    await this.ensureReady();
    let r: unknown[];
    try {
      r = (await this.del.run("inspect", [keyPrefix(resource)], [])) as unknown[];
    } catch (err) {
      throw new BackendUnavailableError(`inspect failed for ${resource}`, { cause: err });
    }
    const status: ResourceStatus = {
      mode: String(r[0]) as ResourceStatus["mode"],
      readerCount: Number(r[1]),
      writerActive: Number(r[2]) === 1,
      queueLength: Number(r[3]),
      queuedWriters: Number(r[4]),
      oldestWaitMs: Number(r[5]),
      nextExpiryMs: Number(r[6]),
    };
    this.cfg.metrics.gauge("rwlock_queue_length", status.queueLength, { resource });
    this.cfg.metrics.gauge("rwlock_queued_writers", status.queuedWriters, { resource });
    return status;
  }

  private async waitForGrant(
    resource: string,
    prefix: string,
    requestId: string,
    notifyKey: string,
    waitDeadlineMs: number,
    nextWakeMs: number,
    o: ResolvedOptions,
  ): Promise<LockHandle> {
    for (;;) {
      if (o.signal?.aborted) {
        await this.abortPending(prefix, requestId);
        throw abortError(o.signal);
      }
      const remaining = waitDeadlineMs - this.serverNow();
      if (remaining <= 0) {
        return this.finishTimeout(resource, prefix, requestId, notifyKey, o);
      }

      // Intended wake target: the soonest of our own deadline, the next interesting
      // boundary (a holder lease or a queued waiter's deadline — to catch a crash),
      // and the staleness cap. If a boundary exists but has already passed, wake
      // almost immediately (FLOOR_MS) to run maintenance — NOT the full wait.
      let targetMs = remaining;
      if (nextWakeMs > 0) {
        targetMs = Math.min(targetMs, Math.max(FLOOR_MS, nextWakeMs - this.serverNow() + EPSILON_MS));
      }
      targetMs = Math.max(FLOOR_MS, Math.min(targetMs, MAX_BLOCK_MS));
      const targetAt = this.serverNow() + targetMs;

      // A cancel signal is re-checked at least every SIGNAL_POLL_MS while blocked.
      let blockMs = targetMs;
      if (o.signal) blockMs = Math.min(blockMs, SIGNAL_POLL_MS);

      const pool = this.blockingPool;
      if (!pool) throw new RwLockError("RwLock was closed during a wait");
      let popped: { key: unknown; element: unknown } | null;
      this.cfg.metrics.gauge("rwlock_blocking_connections_in_use", ++this.blockingInUse);
      try {
        // A dedicated, pooled blocking connection (SPEC §15) — never the user's client.
        popped = await pool.execute((cli) => cli.blPop(notifyKey, blockMs / 1000));
      } catch (err) {
        throw new BackendUnavailableError(`wait failed for ${resource}`, { cause: err });
      } finally {
        this.cfg.metrics.gauge("rwlock_blocking_connections_in_use", --this.blockingInUse);
      }
      if (popped) {
        return this.handleFromPayload(resource, String(popped.element), o);
      }

      // Only run maintenance when the intended wake target was actually reached — a
      // holder may have crashed there, and expire_and_grant may push a grant into our
      // mailbox and refreshes the boundary. An early wake from a signal-poll slice
      // just re-blocks: running maintenance every SIGNAL_POLL_MS per waiter would be
      // exactly the polling this design exists to avoid.
      if (this.serverNow() < targetAt) continue;
      try {
        const r2 = (await this.del.run("expireAndGrant", [prefix], [
          String(this.cfg.notifyKeyTtlMs),
        ])) as unknown[];
        nextWakeMs = Number(r2[2]);
      } catch (err) {
        throw new BackendUnavailableError(`wait maintenance failed for ${resource}`, { cause: err });
      }
    }
  }

  /** Last-instant reconciliation when the wait deadline elapses (SPEC §8.4). */
  private async finishTimeout(
    resource: string,
    prefix: string,
    requestId: string,
    notifyKey: string,
    o: ResolvedOptions,
  ): Promise<LockHandle> {
    let drained: unknown;
    try {
      drained = await this.client.lPop(notifyKey); // granted at the buzzer?
    } catch (err) {
      throw new BackendUnavailableError(`wait drain failed for ${resource}`, { cause: err });
    }
    if (drained) {
      return this.handleFromPayload(resource, String(drained), o);
    }
    await this.abortPending(prefix, requestId);
    throw new WaitTimeoutError(`acquire timed out for ${resource}`);
  }

  /** Remove our queued request and reconcile a last-instant grant (CANCELLED/RECLAIMED/GONE). */
  private async abortPending(prefix: string, requestId: string): Promise<void> {
    try {
      await this.del.run("cancelWait", [prefix], [requestId, String(this.cfg.notifyKeyTtlMs)]);
    } catch (err) {
      throw new BackendUnavailableError(`cancel_wait failed`, { cause: err });
    }
  }

  private handleFromPayload(resource: string, payload: string, o: ResolvedOptions): LockHandle {
    const g = JSON.parse(payload) as GrantPayload;
    return this.makeHandle(
      {
        resource,
        mode: g.mode,
        token: g.token,
        fencingToken: g.fencing,
        leaseUntilMs: g.lease_until_ms,
      },
      o,
    );
  }

  private makeHandle(
    data: { resource: string; mode: LockMode; token: string; fencingToken: number; leaseUntilMs: number },
    o: ResolvedOptions,
  ): LockHandle {
    const acquiredAt = Date.now();
    const holdSpan = this.cfg.tracer.startSpan("rwlock.hold", {
      resource: data.resource,
      mode: data.mode,
      fencingToken: data.fencingToken,
    });
    const onSettle = (result: "released" | "lost"): void => {
      this.cfg.metrics.observe("rwlock_held_duration_ms", Date.now() - acquiredAt, { mode: data.mode });
      if (result === "released") {
        this.cfg.metrics.increment("rwlock_release_total", { result: "ok" });
      } else {
        this.cfg.metrics.increment("rwlock_lock_lost_total", { mode: data.mode });
      }
      holdSpan.setStatus(result === "released");
      holdSpan.end();
    };
    const handle = new LockHandle(this.owner, data, onSettle);
    if (o.watchdog) handle.startWatchdog(o.leaseMs);
    return handle;
  }

  /** Release a held lock. NOT_HELD is a benign no-op (the lease may have expired). */
  async release(handle: LockHandle): Promise<void> {
    await handle.release();
  }

  /** Renew a held lease. Throws LockLostError if the lock is no longer ours. */
  extend(handle: LockHandle, leaseMs?: number): Promise<LockHandle> {
    return handle.extend(leaseMs);
  }

  // --- HandleOwner primitives (script-level; used by LockHandle) ---

  private async releaseToken(resource: string, token: string): Promise<void> {
    await this.ensureReady();
    try {
      await this.del.run(
        "release",
        [keyPrefix(resource)],
        [token, String(this.cfg.notifyKeyTtlMs)],
      );
    } catch (err) {
      throw new BackendUnavailableError(`release failed for ${resource}`, { cause: err });
    }
  }

  private async extendToken(resource: string, token: string, leaseMs: number): Promise<number> {
    await this.ensureReady();
    const lease = this.clampLease(leaseMs);
    let res: unknown[];
    try {
      res = (await this.del.run("extend", [keyPrefix(resource)], [token, String(lease)])) as unknown[];
    } catch (err) {
      throw new BackendUnavailableError(`extend failed for ${resource}`, { cause: err });
    }
    if (String(res[0]) === "LOST") {
      this.cfg.metrics.increment("rwlock_extend_total", { result: "lost" });
      throw new LockLostError(`lock lost for ${resource}`);
    }
    this.cfg.metrics.increment("rwlock_extend_total", { result: "ok" });
    return Number(res[1]);
  }

  private clampLease(leaseMs: number): number {
    return Math.max(1, Math.min(this.cfg.maxLeaseMs, Math.floor(leaseMs)));
  }

  private resolveOptions(opts: AcquireOptions): ResolvedOptions {
    let ownerId = opts.ownerId ?? "";
    if (ownerId === "") {
      // Optional by default: fall back to a process identity (hostname#pid). Teams that
      // want to force an explicit owner can set requireOwnerId: true.
      if (this.cfg.requireOwnerId) {
        throw new TypeError("ownerId is required because requireOwnerId is enabled");
      }
      ownerId = DEFAULT_OWNER_ID;
    }
    return {
      leaseMs: this.clampLease(opts.leaseMs ?? this.cfg.defaultLeaseMs),
      waitMs: Math.max(0, Math.min(this.cfg.maxWaitMs, Math.floor(opts.waitMs ?? this.cfg.defaultWaitMs))),
      ownerId,
      fairness: opts.fairness ?? this.cfg.defaultFairness,
      maxReaderBatch: opts.maxReaderBatch ?? this.cfg.maxReaderBatch,
      watchdog: opts.watchdog ?? false,
      signal: opts.signal,
    };
  }
}

interface ResolvedOptions {
  leaseMs: number;
  waitMs: number;
  ownerId: string;
  fairness: Fairness;
  maxReaderBatch: number;
  watchdog: boolean;
  signal?: AbortSignal;
}
