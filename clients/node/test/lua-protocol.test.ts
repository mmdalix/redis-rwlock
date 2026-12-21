import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { SCRIPTS } from "../src/lua.generated.js";
import { startRedis, type RedisHarness } from "./redis-harness.js";

// Script-level regression tests (no client wait loop in between). The protocol-2
// blocks pin the v0.3.0 review fixes:
//   * every mutating script ends with a grant pass — acquire hands off to stranded
//     eligible waiters, release hands off even on NOT_HELD;
//   * wait_ms=0 try-lock returns TIMEOUT without enqueueing;
//   * malformed ARGV is rejected before any write.
// The protocol-3 block pins expiring counters (SPEC §4.7). Assertions read the
// waiters' mailboxes and keys directly, so they are exact and race-free.

let harness: RedisHarness;
// eslint-disable-next-line @typescript-eslint/no-explicit-any
let admin: any;
const P = "rwlock:{proto}";

beforeAll(async () => {
  harness = await startRedis();
  admin = await harness.newClient();
});
afterAll(async () => {
  await harness.stop();
});
beforeEach(async () => {
  await harness.flush();
});

async function run(script: keyof typeof SCRIPTS, args: string[]): Promise<unknown[]> {
  return (await admin.eval(SCRIPTS[script], { keys: [P], arguments: args })) as unknown[];
}

function acquireArgs(
  mode: string,
  leaseMs: number,
  waitMs: number,
  id: string,
  opts: { fairness?: string; maxReaderBatch?: number } = {},
): string[] {
  return [
    mode,
    String(leaseMs),
    String(waitMs),
    id,
    "owner",
    opts.fairness ?? "write_preferring",
    String(opts.maxReaderBatch ?? 1000),
    "60000",
    "60000",
  ];
}

async function mailbox(id: string): Promise<string[]> {
  return (await admin.lRange(`${P}:notify:${id}`, 0, -1)) as string[];
}

describe("protocol 2 — grant pass on every mutating script", () => {
  it("acquire hands off to a stranded batch-cap leftover reader", async () => {
    // W0 holds; R1+R2 queue with maxReaderBatch=1 (head's cap governs the batch).
    const [, w0] = await run("acquire", acquireArgs("write", 30_000, 0, "w0"));
    await run("acquire", acquireArgs("read", 30_000, 60_000, "r1", { maxReaderBatch: 1 }));
    await run("acquire", acquireArgs("read", 30_000, 60_000, "r2", { maxReaderBatch: 1 }));

    // Release grants only R1 (cap); R2 stays queued but eligible (readers hold).
    await run("release", [String(w0), "60000"]);
    expect(await mailbox("r1")).toHaveLength(1);
    expect(await mailbox("r2")).toHaveLength(0);

    // A new reader's acquire must hand off to R2 in the same atomic call — v1 left
    // R2 parked until an unrelated release/self-wake.
    const res = await run("acquire", acquireArgs("read", 30_000, 60_000, "r4"));
    expect(String(res[0])).toBe("GRANTED");
    expect(await mailbox("r2")).toHaveLength(1);
  });

  it("release hands off even when the caller's own lease already expired (NOT_HELD)", async () => {
    // A reader with a tiny lease; a writer queues behind it.
    const [, rTok] = await run("acquire", acquireArgs("read", 150, 0, "rA"));
    await run("acquire", acquireArgs("write", 30_000, 60_000, "wB"));
    await new Promise((r) => setTimeout(r, 250)); // rA's lease lapses

    // The release sweeps the expired reader (freeing capacity), reports NOT_HELD —
    // and must still run the grant pass: expired readers fire no keyspace event, so
    // skipping this hand-off (the v1 behavior) left wB to its self-wake.
    const res = await run("release", [String(rTok), "60000"]);
    expect(String(res[0])).toBe("NOT_HELD");
    expect(await mailbox("wB")).toHaveLength(1);
  });

  it("cancelling a queued writer unblocks readers queued behind it", async () => {
    await run("acquire", acquireArgs("read", 30_000, 0, "rH")); // reader holds
    await run("acquire", acquireArgs("write", 30_000, 60_000, "wQ"));
    await run("acquire", acquireArgs("read", 30_000, 60_000, "rQ"));
    expect(await mailbox("rQ")).toHaveLength(0); // blocked behind the queued writer

    const res = await run("cancelWait", ["wQ", "60000"]);
    expect(String(res[0])).toBe("CANCELLED");
    expect(await mailbox("rQ")).toHaveLength(1); // handed off in the same call
  });
});

describe("protocol 2 — try-lock fast path", () => {
  it("returns TIMEOUT without enqueueing when wait_ms=0 and not grantable", async () => {
    await run("acquire", acquireArgs("write", 30_000, 0, "w1"));
    const res = await run("acquire", acquireArgs("read", 30_000, 0, "t1"));
    expect(String(res[0])).toBe("TIMEOUT");
    expect(await admin.exists(`${P}:req:t1`)).toBe(0);
    expect(await admin.zCard(`${P}:rqueue`)).toBe(0);
    expect(await admin.zCard(`${P}:deadlines`)).toBe(0);
  });
});

describe("protocol 2 — ARGV validation before any write", () => {
  it("rejects an unknown mode (which would wedge the queue head in v1)", async () => {
    await expect(run("acquire", acquireArgs("banana", 30_000, 5_000, "x1"))).rejects.toThrow(
      /mode must be/,
    );
    expect(await admin.exists(`${P}:req:x1`)).toBe(0);
    expect(await admin.zCard(`${P}:wqueue`)).toBe(0);
    expect(await admin.zCard(`${P}:rqueue`)).toBe(0);
  });

  it("rejects an unknown fairness and non-numeric limits", async () => {
    await expect(
      run("acquire", acquireArgs("read", 30_000, 5_000, "x2", { fairness: "bogus" })),
    ).rejects.toThrow(/fairness must be/);
    await expect(
      run("acquire", ["read", "NaNms", "5000", "x3", "owner", "fifo", "1000", "60000", "60000"]),
    ).rejects.toThrow(/must be numbers/);
    await expect(run("release", ["sometoken", "notanumber"])).rejects.toThrow(/must be a number/);
  });
});

// Protocol 3: fence and seq are max(previous + 1, server ms) and expire once the
// clock has passed their value by the idle TTL — strictly increasing forever, yet a
// resource that goes idle leaves no counter keys behind (SPEC §4.7).
describe("protocol 3 — counters never go back, yet expire once idle", () => {
  const COUNTER_IDLE_TTL_MS = 3_600_000;

  async function serverMs(): Promise<number> {
    const [s, us] = (await admin.sendCommand(["TIME"])) as [string, string];
    return Number(s) * 1000 + Math.floor(Number(us) / 1000);
  }

  async function expiresAt(key: string): Promise<number> {
    return Number(await admin.sendCommand(["PEXPIRETIME", key]));
  }

  it("issues fencing at or above server time, keeping the key until the clock passes it", async () => {
    const before = await serverMs();
    const [status, token, fencing] = await run("acquire", acquireArgs("write", 30_000, 0, "w1"));
    expect(String(status)).toBe("GRANTED");
    expect(Number(fencing)).toBeGreaterThanOrEqual(before);
    // Exact in the token: Lua prints numbers with %.14g, and the value has 13 digits.
    expect(String(token)).toBe(`owner:w1:${fencing}`);
    expect(await expiresAt(`${P}:fence`)).toBeGreaterThanOrEqual(Number(fencing) + COUNTER_IDLE_TTL_MS);
  });

  it("counts past the clock within one grant pass and keeps the key until the clock catches up", async () => {
    const [, w0] = await run("acquire", acquireArgs("write", 30_000, 0, "w0"));
    const ids = ["r1", "r2", "r3", "r4", "r5"];
    for (const id of ids) await run("acquire", acquireArgs("read", 30_000, 60_000, id));
    await run("release", [String(w0), "60000"]); // one script grants all five, same `now`

    const fencings: number[] = [];
    for (const id of ids) {
      const [payload] = await mailbox(id);
      const grant = JSON.parse(String(payload)) as { fencing: number; token: string };
      expect(grant.token).toBe(`owner:${id}:${grant.fencing}`); // exact in the cjson payload too
      fencings.push(grant.fencing);
    }
    for (let i = 1; i < fencings.length; i++) expect(fencings[i]).toBeGreaterThan(fencings[i - 1]!);
    expect(await expiresAt(`${P}:fence`)).toBeGreaterThanOrEqual(fencings.at(-1)! + COUNTER_IDLE_TTL_MS);
  });

  it("moves a persistent pre-protocol-3 counter onto the clock and gives it a TTL", async () => {
    await admin.set(`${P}:fence`, "7");
    const before = await serverMs();
    const [, , fencing] = await run("acquire", acquireArgs("write", 30_000, 0, "w1"));
    expect(Number(fencing)).toBeGreaterThanOrEqual(before);
    expect(Number(await admin.pTTL(`${P}:fence`))).toBeGreaterThan(0);
  });

  it("gives the queue-order counter the same lifetime and keeps FIFO order", async () => {
    await run("acquire", acquireArgs("write", 30_000, 0, "w0"));
    await run("acquire", acquireArgs("write", 30_000, 60_000, "q1"));
    await run("acquire", acquireArgs("write", 30_000, 60_000, "q2"));
    const s1 = Number(await admin.zScore(`${P}:wqueue`, "q1"));
    const s2 = Number(await admin.zScore(`${P}:wqueue`, "q2"));
    expect(s2).toBeGreaterThan(s1);
    expect(await expiresAt(`${P}:seq`)).toBeGreaterThanOrEqual(s2 + COUNTER_IDLE_TTL_MS);
  });
});
