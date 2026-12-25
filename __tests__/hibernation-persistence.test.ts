// Copyright (c) 2025 Cloudflare, Inc.
// Licensed under the MIT license found in the LICENSE.txt file or at:
//     https://opensource.org/license/mit

import { describe, expect, it } from "vitest";
import {
  RpcTarget,
  RpcStub,
  newWebSocketRpcSession,
  __experimental_newHibernatableWebSocketRpcSession,
  __experimental_newWebCryptoSnapshotSecurity,
  type HibernatableSnapshotSecurity,
  type HibernatableWebSocketSession,
  type HibernatableWebSocketOptions,
  type HibernatableSessionStore,
  type HibernatableStoredSnapshot,
} from "../src/index.js";
import { createCborCodec } from "../src/codec/cbor/index.js";

interface EchoApi {
  echo(value: string): string;
}

class EchoTarget extends RpcTarget {
  echo(value: string): string {
    return value;
  }
}

class CountingSessionStore implements HibernatableSessionStore {
  readonly snapshots = new Map<string, HibernatableStoredSnapshot>();
  readonly saveCounts = new Map<string, number>();

  async load(sessionId: string): Promise<HibernatableStoredSnapshot | undefined> {
    return this.snapshots.get(sessionId);
  }

  async save(sessionId: string, snapshot: HibernatableStoredSnapshot): Promise<void> {
    const saved = structuredClone(snapshot);
    this.snapshots.set(sessionId, saved);
    this.saveCounts.set(sessionId, (this.saveCounts.get(sessionId) ?? 0) + 1);
  }

  async delete(sessionId: string): Promise<void> {
    this.snapshots.delete(sessionId);
  }

  count(sessionId: string): number {
    return this.saveCounts.get(sessionId) ?? 0;
  }
}

type Listener = (event: any) => void;

class FakeWebSocket {
  readonly sent: unknown[] = [];
  serializeAttachmentCount = 0;
  closeCount = 0;
  closeReason = "";
  readyState = globalThis.WebSocket?.OPEN ?? 1;

  private attachment: unknown;
  private peer?: FakeWebSocket;
  private listeners = new Map<string, Listener[]>();

  connect(peer: FakeWebSocket): void {
    this.peer = peer;
  }

  addEventListener(type: string, listener: Listener): void {
    const listeners = this.listeners.get(type) ?? [];
    listeners.push(listener);
    this.listeners.set(type, listeners);
  }

  send(message: unknown): void {
    this.sent.push(message);
    const delivered = message instanceof Uint8Array
      ? message.buffer.slice(message.byteOffset, message.byteOffset + message.byteLength)
      : message;
    queueMicrotask(() => {
      this.peer?.emit("message", { data: delivered });
    });
  }

  close(code = 1000, reason = ""): void {
    this.closeCount += 1;
    this.closeReason = reason;
    this.readyState = globalThis.WebSocket?.CLOSED ?? 3;
    this.emit("close", { code, reason, wasClean: true });
    this.peer?.emit("close", { code, reason, wasClean: true });
  }

  deserializeAttachment(): unknown {
    return this.attachment;
  }

  getAttachment(): unknown {
    return structuredClone(this.attachment);
  }

  serializeAttachment(value: unknown): void {
    this.serializeAttachmentCount += 1;
    this.attachment = structuredClone(value);
  }

  setAttachment(value: unknown): void {
    this.attachment = structuredClone(value);
  }

  private emit(type: string, event: any): void {
    for (const listener of this.listeners.get(type) ?? []) {
      listener(event);
    }
  }
}

function createFakeWebSocketPair(): { client: FakeWebSocket; server: FakeWebSocket } {
  const client = new FakeWebSocket();
  const server = new FakeWebSocket();
  client.connect(server);
  server.connect(client);
  return { client, server };
}

function makeTestSnapshotSecurity(secret: string): HibernatableSnapshotSecurity {
  const sealed = new Map<string, { plaintext: string; associatedData: string }>();
  let nextCiphertext = 0;

  return {
    fingerprint({ plaintext, associatedData }): string {
      const input = `${secret}\n${associatedData}\n${plaintext}`;
      let hash = 0;
      for (let i = 0; i < input.length; i++) {
        hash = Math.imul(hash ^ input.charCodeAt(i), 16777619);
      }
      return `fingerprint:${hash >>> 0}`;
    },
    seal({ plaintext, associatedData }) {
      const ciphertext = `ciphertext:${++nextCiphertext}`;
      sealed.set(ciphertext, { plaintext, associatedData });
      return {
        kind: "encrypted",
        alg: "test",
        nonce: `nonce:${nextCiphertext}`,
        ciphertext,
        fingerprint: this.fingerprint({ plaintext, associatedData }),
      } as const;
    },
    open({ envelope, associatedData }) {
      const entry = sealed.get(envelope.ciphertext);
      if (!entry || entry.associatedData !== associatedData) {
        throw new Error("invalid encrypted snapshot");
      }
      return entry.plaintext;
    },
    required: true,
  };
}

async function connectEchoSession(
    store = new CountingSessionStore(),
    options: Partial<HibernatableWebSocketOptions> = {}) {
  const { client, server } = createFakeWebSocketPair();
  const serverSession = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new EchoTarget(),
    { sessionStore: store, ...options },
  );
  if (!serverSession) throw new Error("failed to create hibernatable session");

  server.addEventListener("message", (event) => {
    serverSession.handleMessage(event.data);
  });

  return {
    api: newWebSocketRpcSession<EchoApi>(client as unknown as WebSocket),
    server,
    serverSession,
    store,
  };
}

async function connectInlineEchoSession(options: Partial<HibernatableWebSocketOptions> = {}) {
  const { client, server } = createFakeWebSocketPair();
  const serverSession = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new EchoTarget(),
    options,
  );
  if (!serverSession) throw new Error("failed to create hibernatable session");

  server.addEventListener("message", (event) => {
    serverSession.handleMessage(event.data);
  });

  return {
    api: newWebSocketRpcSession<EchoApi>(client as unknown as WebSocket),
    server,
    serverSession,
  };
}

describe("hibernatable WebSocket snapshot persistence", () => {
  it("does not persist an unchanged session-store snapshot or attachment after repeated activity", async () => {
    const { api, server, serverSession, store } = await connectEchoSession(
      undefined,
      {
        snapshotSecurity: makeTestSnapshotSecurity("secret"),
        snapshotSecurityAssociatedData: { userId: "one" },
      },
    );

    expect(store.count(serverSession.sessionId)).toBe(1);
    expect(server.serializeAttachmentCount).toBe(1);
    expect("ciphertext" in store.snapshots.get(serverSession.sessionId)!).toBe(true);

    expect(await api.echo("one")).toBe("one");
    expect(await api.echo("two")).toBe("two");
    expect(await api.echo("three")).toBe("three");

    expect(store.count(serverSession.sessionId)).toBe(1);
    expect(server.serializeAttachmentCount).toBe(1);
  });

  it("does not reserialize an unchanged inline snapshot attachment after repeated activity", async () => {
    const { api, server } = await connectInlineEchoSession({
      snapshotSecurity: makeTestSnapshotSecurity("secret"),
      snapshotSecurityAssociatedData: { userId: "one" },
    });

    expect(server.serializeAttachmentCount).toBe(1);
    expect(JSON.stringify(server.getAttachment())).not.toContain("exports");

    expect(await api.echo("one")).toBe("one");
    expect(await api.echo("two")).toBe("two");
    expect(await api.echo("three")).toBe("three");

    expect(server.serializeAttachmentCount).toBe(1);
  });

  it("keeps the unchanged-snapshot cache scoped to each connection", async () => {
    const store = new CountingSessionStore();
    const first = await connectEchoSession(store, {
      snapshotSecurity: makeTestSnapshotSecurity("secret"),
      snapshotSecurityAssociatedData: { userId: "one" },
    });
    const second = await connectEchoSession(store, {
      snapshotSecurity: makeTestSnapshotSecurity("secret"),
      snapshotSecurityAssociatedData: { userId: "two" },
    });

    expect(store.count(first.serverSession.sessionId)).toBe(1);
    expect(store.count(second.serverSession.sessionId)).toBe(1);
    expect(first.server.serializeAttachmentCount).toBe(1);
    expect(second.server.serializeAttachmentCount).toBe(1);

    expect(await first.api.echo("first")).toBe("first");
    expect(await first.api.echo("first again")).toBe("first again");
    expect(await second.api.echo("second")).toBe("second");

    expect(store.count(first.serverSession.sessionId)).toBe(1);
    expect(store.count(second.serverSession.sessionId)).toBe(1);
    expect(first.server.serializeAttachmentCount).toBe(1);
    expect(second.server.serializeAttachmentCount).toBe(1);
  });

  it("rejects a session-store snapshot whose encryption context does not match", async () => {
    const store = new CountingSessionStore();
    const snapshotSecurity = makeTestSnapshotSecurity("secret");
    const first = await connectEchoSession(store, {
      snapshotSecurity,
      snapshotSecurityAssociatedData: { userId: "one" },
    });
    const sessionId = first.serverSession.sessionId;
    expect(store.snapshots.has(sessionId)).toBe(true);

    const { server } = createFakeWebSocketPair();
    server.setAttachment(first.server.getAttachment());

    const restored = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket,
      new EchoTarget(),
      {
        sessionStore: store,
        sessionId,
        snapshotSecurity,
        snapshotSecurityAssociatedData: { userId: "two" },
      },
    );

    expect(restored).toBeUndefined();
    expect(server.closeCount).toBe(1);
    expect(server.closeReason).toBe("invalid snapshot");
    expect(store.snapshots.has(sessionId)).toBe(false);
  });

  it("does not fall back to plaintext when the session store entry is missing", async () => {
    const store = new CountingSessionStore();
    const snapshotSecurity = makeTestSnapshotSecurity("secret");
    const first = await connectEchoSession(store, {
      snapshotSecurity,
      snapshotSecurityAssociatedData: { userId: "one" },
    });
    const sessionId = first.serverSession.sessionId;
    const attachment = first.server.getAttachment();
    store.snapshots.delete(sessionId);

    const { server } = createFakeWebSocketPair();
    server.setAttachment(attachment);

    const restored = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket,
      new EchoTarget(),
      {
        sessionStore: store,
        sessionId,
        snapshotSecurity,
        snapshotSecurityAssociatedData: { userId: "one" },
      },
    );

    expect(restored).not.toBeUndefined();
    expect("ciphertext" in store.snapshots.get(sessionId)!).toBe(true);
  });
});

// ───────────────────────────────────────────────────────────────────────────
// importReplay binding: a call that BOTH captures a client capability AND
// returns a capability must survive hibernation.
//
// This is the scenario uncovered in the threejs-playground: `players(writer)`
// captured the writer (a subscription side effect) AND returned a `Subscription`
// handle whose disposal tears the subscription down. The importReplay used to
// re-run the call (re-establishing the subscription) and then DISPOSE the
// returned handle — undoing the very side effect it just restored. The fix
// records the export id of EVERY returned capability (`producesExportIds`) at
// resolve time — bare, or nested arbitrarily deep in objects/arrays, and however
// many — then on restore re-runs the call ONCE and rebinds each of those exports
// from the single result instead of disposing it.
// ───────────────────────────────────────────────────────────────────────────

interface UpdateSink {
  onUpdate(value: string): void;
}

/** Client-side callback that records what the server pushes to it. */
class RecordingSink extends RpcTarget {
  readonly received: string[] = [];
  onUpdate(value: string): void {
    this.received.push(value);
  }
}

/** Server-side handle whose disposal is DESTRUCTIVE — it removes the subscriber.
 *  This mirrors the portal `Subscription`: holding it = subscribed, disposing it
 *  = unsubscribed. It's exactly what importReplay used to wrongly dispose. */
class Subscription extends RpcTarget {
  #pings = 0;
  constructor(private readonly unsubscribe: () => void) {
    super();
  }
  ping(): number {
    return ++this.#pings;
  }
  [Symbol.dispose](): void {
    this.unsubscribe();
  }
}

/** A non-capturing returned capability (claim-like). Its in-memory state resets
 *  on a lazy provenance restore. */
class Counter extends RpcTarget {
  #n = 0;
  bump(): number {
    return ++this.#n;
  }
}

/** Server capability. Captures client callbacks (imported caps) and pushes to
 *  them. The `subscribers` set is in-memory: on a wake it starts empty and is
 *  re-populated purely by the importReplay re-running `subscribe`. */
class Hub extends RpcTarget {
  readonly subscribers = new Set<any>();
  /** Named channels, used by the multi / nested / role-based tests. Like
   *  `subscribers`, these are in-memory: empty on a wake, repopulated solely by
   *  importReplays re-running the issuing calls. */
  readonly topics = new Map<string, Set<any>>();

  /** Subscribe `sink` to a named topic and hand back a destructive-dispose
   *  handle (holding it = subscribed to that topic). Private, so it is not part
   *  of the RPC surface. */
  #subscribeTopic(topic: string, sink: any): Subscription {
    const held = sink.dup();
    let set = this.topics.get(topic);
    if (!set) {
      set = new Set();
      this.topics.set(topic, set);
    }
    set.add(held);
    return new Subscription(() => {
      if (set!.delete(held)) held[Symbol.dispose]();
    });
  }

  /** Push to one topic's subscribers, tagging the value with the topic so the
   *  sink can tell channels apart. */
  broadcastTopic(topic: string, value: string): void {
    for (const sub of this.topics.get(topic) ?? []) {
      sub.onUpdate(`${topic}:${value}`)[Symbol.dispose]();
    }
  }

  /** Returns SEVERAL capabilities from ONE capturing call: two topic
   *  subscriptions plus a non-capturing counter, in a flat object. */
  issueAll(sink: any): { alerts: Subscription; news: Subscription; counter: Counter } {
    return {
      alerts: this.#subscribeTopic("alerts", sink),
      news: this.#subscribeTopic("news", sink),
      counter: new Counter(),
    };
  }

  /** Returns capabilities buried several levels deep, inside both objects AND
   *  arrays — the worst case for navigating provenance on restore. */
  issueNested(sink: any): {
    rooms: { feed: Subscription }[];
    admin: { panel: { audit: Subscription } };
  } {
    return {
      rooms: [
        { feed: this.#subscribeTopic("room-0", sink) },
        { feed: this.#subscribeTopic("room-1", sink) },
      ],
      admin: { panel: { audit: this.#subscribeTopic("audit", sink) } },
    };
  }

  /** Issues DIFFERENT capability sets depending on the role — the
   *  security-sensitive case. guest → {read}; moderator → {read, kick};
   *  admin → {read, kick, shutdown}. On restore EXACTLY the issued caps must
   *  rebind: no MORE (that would grant authority the user never had) and no
   *  FEWER (that would silently drop a granted capability). The role is a literal
   *  argument, so it is baked into the replayed call expression. */
  login(role: "guest" | "moderator" | "admin", sink: any): Record<string, Subscription> {
    const caps: Record<string, Subscription> = {
      read: this.#subscribeTopic("read", sink),
    };
    if (role === "moderator" || role === "admin") {
      caps.kick = this.#subscribeTopic("kick", sink);
    }
    if (role === "admin") {
      caps.shutdown = this.#subscribeTopic("shutdown", sink);
    }
    return caps;
  }

  /** Captures NOTHING and returns a capability NESTED in an object. Not recorded
   *  in importReplays — restored lazily via export provenance (which records the
   *  path to the nested cap). Probes whether the lazy path navigates nesting. */
  claimNested(): { handle: Counter } {
    return { handle: new Counter() };
  }

  /** Captures the callback AND returns a destructive-dispose handle. */
  subscribe(sink: any): Subscription {
    const held = sink.dup();
    this.subscribers.add(held);
    return new Subscription(() => {
      if (this.subscribers.delete(held)) held[Symbol.dispose]();
    });
  }

  /** Captures the callback and returns NOTHING — the case that always worked. */
  subscribeVoid(sink: any): void {
    this.subscribers.add(sink.dup());
  }

  /** Captures the callback and returns the handle NESTED inside an object.
   *  The returned export id is captured at resolve time wherever it sits, so the
   *  importReplay rebinds it (and any siblings) on restore. */
  subscribeNested(sink: any): { handle: Subscription } {
    const held = sink.dup();
    this.subscribers.add(held);
    return {
      handle: new Subscription(() => {
        if (this.subscribers.delete(held)) held[Symbol.dispose]();
      }),
    };
  }

  broadcast(value: string): void {
    for (const sub of this.subscribers) {
      // Fire-and-forget: the push is sent; dispose just releases the result.
      sub.onUpdate(value)[Symbol.dispose]();
    }
  }
}

interface HubApi {
  subscribe(sink: RecordingSink): any;
  subscribeVoid(sink: RecordingSink): any;
  subscribeNested(sink: RecordingSink): any;
  claimNested(): any;
  broadcast(value: string): any;
  broadcastTopic(topic: string, value: string): any;
  issueAll(sink: RecordingSink): any;
  issueNested(sink: RecordingSink): any;
  login(role: "guest" | "moderator" | "admin", sink: RecordingSink): any;
}

/** Let queued microtask message deliveries (and any chained ones) fully drain. */
function flush(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 0));
}

/**
 * Observe an RPC rejection by awaiting the RpcPromise itself. Do not pass a
 * callable RpcPromise to `expect(...).rejects.toThrow("message")`: Vitest's
 * string `toThrow` path can invoke that proxy as a function and manufacture the
 * very `"'' is not a function"` failure the assertion was meant to observe.
 */
async function rpcRejectionMessage(value: PromiseLike<unknown>): Promise<string | undefined> {
  try {
    await value;
    return undefined;
  } catch (error) {
    return error instanceof Error ? error.message : String(error);
  }
}

/** Fresh store-backed (plaintext) Hub session + a connected client. */
async function connectHub() {
  const store = new CountingSessionStore();
  const { client, server } = createFakeWebSocketPair();
  const session = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new Hub(),
    { sessionStore: store },
  );
  if (!session) throw new Error("failed to create hibernatable Hub session");
  server.addEventListener("message", (e) => session.handleMessage(e.data));
  const api = newWebSocketRpcSession<HubApi>(client as unknown as WebSocket);
  return { store, client, server, session, api };
}

/**
 * Simulate a Durable Object hibernation wake: capture the live snapshot, then
 * recreate the server session from it on a FRESH socket reconnected to the SAME
 * client. The client socket never disconnects — exactly like the DO case, where
 * the WebSocket survives hibernation and only the server-side session is rebuilt.
 */
async function wake(client: FakeWebSocket, session: any, store: CountingSessionStore) {
  const sessionId: string = session.sessionId;
  // Stash the most current snapshot (with importReplays + producesExportIds).
  store.snapshots.set(sessionId, JSON.parse(JSON.stringify(session.__experimental_snapshot())));

  const newServer = new FakeWebSocket();
  client.connect(newServer);
  newServer.connect(client);
  const restored = await __experimental_newHibernatableWebSocketRpcSession(
    newServer as unknown as WebSocket,
    new Hub(),
    { sessionStore: store, sessionId },
  );
  if (!restored) throw new Error("failed to restore hibernatable Hub session");
  newServer.addEventListener("message", (e) => restored.handleMessage(e.data));
  return { newServer, session: restored };
}

describe("hibernatable importReplay rebinds returned capabilities", () => {
  it("compares repeated calls on eager and lazy restored capabilities", async () => {
    const eagerConnection = await connectHub();
    const eagerSink = new RecordingSink();
    const eagerHandle = await eagerConnection.api.subscribe(eagerSink);
    expect(await eagerHandle.ping()).toBe(1);
    expect(await eagerHandle.ping()).toBe(2);
    await wake(
      eagerConnection.client,
      eagerConnection.session,
      eagerConnection.store,
    );

    expect(await eagerHandle.ping()).toBe(1);
    expect(await eagerHandle.ping()).toBe(2);

    const lazyConnection = await connectHub();
    const lazyResult = await lazyConnection.api.claimNested();
    const lazyHandle = lazyResult.handle;
    expect(await lazyHandle.bump()).toBe(1);
    expect(await lazyHandle.bump()).toBe(2);
    await wake(
      lazyConnection.client,
      lazyConnection.session,
      lazyConnection.store,
    );

    expect(await lazyHandle.bump()).toBe(1);
    expect(await lazyHandle.bump()).toBe(2);
  });

  it("a capability-returning subscription keeps pushing after a wake", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const sub = await api.subscribe(sink); // hold the handle (pulls → producesExportId set)
    expect(sub).toBeDefined();
    await api.broadcast("before");
    await flush();
    expect(sink.received).toEqual(["before"]);

    await wake(client, session, store);

    await api.broadcast("after");
    await api.broadcast("after-again");
    await flush();
    // Pre-fix this was ["before"]: the importReplay re-established the subscription
    // and then disposed the returned Subscription, tearing it back down.
    expect(sink.received).toEqual(["before", "after", "after-again"]);
  });

  it("a void-returning subscription still survives a wake (regression guard)", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    await api.subscribeVoid(sink);
    await api.broadcast("before");
    await flush();
    expect(sink.received).toEqual(["before"]);

    await wake(client, session, store);

    await api.broadcast("after");
    await api.broadcast("after-again");
    await flush();
    expect(sink.received).toEqual(["before", "after", "after-again"]);
  });

  it("the returned handle still unsubscribes after a wake (no double-subscription)", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const sub = await api.subscribe(sink);
    await wake(client, session, store);

    await api.broadcast("one");
    await flush();
    expect(sink.received).toEqual(["one"]);

    // Disposing the restored handle must tear down exactly one subscription.
    sub[Symbol.dispose]();
    await flush();
    await api.broadcast("two");
    await flush();
    expect(sink.received).toEqual(["one"]); // "two" not delivered — unsubscribed
  });

  it("PROBE: a non-capturing NESTED capability return is reconstructed lazily after a wake", async () => {
    const { store, client, session, api } = await connectHub();
    const result = await api.claimNested(); // not captured → lazy provenance restore
    const handle = result.handle; // a nested cap (provenance records the path to it)
    expect(await handle.bump()).toBe(1);
    expect(await handle.bump()).toBe(2);

    await wake(client, session, store);

    // If the lazy getOrRestoreExportHook navigates provenance paths, using the
    // nested handle re-runs claimNested and reaches `.handle` → fresh Counter.
    expect(await handle.bump()).toBe(1);
  });
});

describe("hibernatable importReplay: nested / multiple / conditional capability returns", () => {
  it("a subscription whose handle is returned nested in an object keeps pushing after a wake", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const result = await api.subscribeNested(sink);
    const handle = result.handle; // hold the nested handle
    expect(handle).toBeDefined();
    await api.broadcast("before");
    await flush();
    expect(sink.received).toEqual(["before"]);

    await wake(client, session, store);

    await api.broadcast("after");
    await api.broadcast("after-again");
    await flush();
    expect(sink.received).toEqual(["before", "after", "after-again"]);
  });

  it("multiple capabilities returned from one call all survive a wake", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const bundle = await api.issueAll(sink); // { alerts, news, counter } — hold it
    expect(await bundle.counter.bump()).toBe(1);
    expect(await bundle.counter.bump()).toBe(2);
    await api.broadcastTopic("alerts", "a1");
    await api.broadcastTopic("news", "n1");
    await flush();
    expect(sink.received).toEqual(["alerts:a1", "news:n1"]);

    await wake(client, session, store);

    await api.broadcastTopic("alerts", "a2");
    await api.broadcastTopic("news", "n2");
    await flush();
    // Every returned capability rebound from the single re-run result.
    expect(sink.received).toEqual(["alerts:a1", "news:n1", "alerts:a2", "news:n2"]);
    // The non-capturing counter rebinds too — a fresh instance on the restored
    // Hub (a broken/disposed stub would throw here instead of returning 1).
    expect(await bundle.counter.bump()).toBe(1);
  });

  it("capabilities nested deep in objects AND arrays all survive a wake", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const tree = await api.issueNested(sink); // rooms[0..1].feed + admin.panel.audit
    expect(tree.rooms.length).toBe(2);
    for (const t of ["room-0", "room-1", "audit"]) await api.broadcastTopic(t, "x");
    await flush();
    expect(sink.received).toEqual(["room-0:x", "room-1:x", "audit:x"]);

    await wake(client, session, store);

    for (const t of ["room-0", "room-1", "audit"]) await api.broadcastTopic(t, "y");
    for (const t of ["room-0", "room-1", "audit"]) await api.broadcastTopic(t, "y2");
    await flush();
    expect(sink.received).toEqual([
      "room-0:x", "room-1:x", "audit:x",
      "room-0:y", "room-1:y", "audit:y",
      "room-0:y2", "room-1:y2", "audit:y2",
    ]);
  });

  it("disposing one of several restored capabilities leaves the others subscribed", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const tree = await api.issueNested(sink);
    await wake(client, session, store);

    // Each bound export must be independent: revoking room-0's feed must not
    // touch room-1 or audit (they are not aliases of one shared, disposed base).
    tree.rooms[0].feed[Symbol.dispose]();
    await flush();

    for (const t of ["room-0", "room-1", "audit"]) await api.broadcastTopic(t, "z");
    for (const t of ["room-0", "room-1", "audit"]) await api.broadcastTopic(t, "z2");
    await flush();
    expect(sink.received).toEqual([
      "room-1:z", "audit:z", "room-1:z2", "audit:z2",
    ]); // room-0 silent on both uses
  });
});

describe("hibernatable importReplay: conditional / role-based capability issuance", () => {
  const ALL_TOPICS = ["read", "kick", "shutdown"] as const;

  /** Log in with a role, wake, then probe which capabilities are still live by
   *  broadcasting on every topic and seeing which reach the sink. `caps` stays
   *  referenced for the whole critical section, so the issued handles are held. */
  async function grantedAfterWake(role: "guest" | "moderator" | "admin") {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const caps = await api.login(role, sink);
    await wake(client, session, store);

    for (const t of ALL_TOPICS) await api.broadcastTopic(t, "ping");
    for (const t of ALL_TOPICS) await api.broadcastTopic(t, "ping-again");
    await flush();
    const granted = ALL_TOPICS.filter((t) => sink.received.includes(`${t}:ping`));
    const grantedAgain = ALL_TOPICS.filter((t) =>
      sink.received.includes(`${t}:ping-again`));
    return { granted, grantedAgain, caps, store, client, session, api, sink };
  }

  it("a guest keeps ONLY its read capability after a wake (no privilege escalation)", async () => {
    const { granted, grantedAgain } = await grantedAfterWake("guest");
    expect(granted).toEqual(["read"]);
    expect(grantedAgain).toEqual(["read"]);
  });

  it("a moderator keeps read + kick after a wake", async () => {
    const { granted, grantedAgain } = await grantedAfterWake("moderator");
    expect(granted).toEqual(["read", "kick"]);
    expect(grantedAgain).toEqual(["read", "kick"]);
  });

  it("an admin keeps read + kick + shutdown after a wake", async () => {
    const { granted, grantedAgain } = await grantedAfterWake("admin");
    expect(granted).toEqual(["read", "kick", "shutdown"]);
    expect(grantedAgain).toEqual(["read", "kick", "shutdown"]);
  });

  it("revoking one role capability after a wake leaves the others intact", async () => {
    const { store, client, session, api } = await connectHub();
    const sink = new RecordingSink();

    const caps = await api.login("admin", sink);
    await wake(client, session, store);

    caps.kick[Symbol.dispose](); // revoke kick only
    await flush();

    for (const t of ALL_TOPICS) await api.broadcastTopic(t, "ping");
    for (const t of ALL_TOPICS) await api.broadcastTopic(t, "ping-again");
    await flush();
    const granted = ALL_TOPICS.filter((t) => sink.received.includes(`${t}:ping`));
    const grantedAgain = ALL_TOPICS.filter((t) =>
      sink.received.includes(`${t}:ping-again`));
    expect(granted).toEqual(["read", "shutdown"]); // kick gone, others intact
    expect(grantedAgain).toEqual(["read", "shutdown"]);
  });
});

// ───────────────────────────────────────────────────────────────────────────
// The built-in WebCrypto snapshot-security helper (lifted into the fork so
// consumers don't hand-roll AES-GCM). Sealing keyed from outside the snapshot
// store is the only thing that makes a forged/tampered snapshot unforgeable to
// a store-writer, so this is core to the fork.
// ───────────────────────────────────────────────────────────────────────────
describe("__experimental_newWebCryptoSnapshotSecurity", () => {
  const sec = __experimental_newWebCryptoSnapshotSecurity("a-high-entropy-secret");

  it("round-trips a sealed snapshot, and the plaintext is not on the wire", async () => {
    const env = await sec.seal({ plaintext: '{"secret":"hunter2"}', associatedData: "ctx" });
    expect(env.kind).toBe("encrypted");
    expect(env.alg).toBe("AES-GCM");
    expect(JSON.stringify(env)).not.toContain("hunter2"); // confidentiality
    expect(await sec.open({ envelope: env, associatedData: "ctx" })).toBe('{"secret":"hunter2"}');
  });

  it("rejects a tampered ciphertext (integrity)", async () => {
    const env = await sec.seal({ plaintext: "hello", associatedData: "ctx" });
    const flipped = (env.ciphertext[0] === "A" ? "B" : "A") + env.ciphertext.slice(1);
    await expect(sec.open({ envelope: { ...env, ciphertext: flipped }, associatedData: "ctx" }))
      .rejects.toThrow();
  });

  it("rejects an associatedData mismatch (context binding stops cross-session replay)", async () => {
    const env = await sec.seal({ plaintext: "hello", associatedData: "ctxA" });
    await expect(sec.open({ envelope: env, associatedData: "ctxB" })).rejects.toThrow();
  });

  it("defaults to required:true, and refuses an empty secret", () => {
    expect(sec.required).toBe(true);
    expect(__experimental_newWebCryptoSnapshotSecurity("x", { required: false }).required).toBe(false);
    expect(() => __experimental_newWebCryptoSnapshotSecurity("")).toThrow(/secret/i);
  });

  it("end-to-end: a session sealed with it survives a wake, and a tampered store entry is refused", async () => {
    const store = new CountingSessionStore();
    const { client, server } = createFakeWebSocketPair();
    const security = __experimental_newWebCryptoSnapshotSecurity("e2e-secret");
    const session = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket, new EchoTarget(),
      { sessionStore: store, snapshotSecurity: security, snapshotSecurityAssociatedData: { u: "1" } });
    if (!session) throw new Error("failed to create session");
    server.addEventListener("message", (e) => session.handleMessage(e.data));
    const api = newWebSocketRpcSession<EchoApi>(client as unknown as WebSocket);
    expect(await api.echo("hi")).toBe("hi");

    // The stored snapshot is an encrypted envelope, not plaintext.
    const stored = store.snapshots.get(session.sessionId) as any;
    expect(stored.kind).toBe("encrypted");

    // Tamper it; a fresh session restoring from the store must refuse it.
    stored.ciphertext = (stored.ciphertext[0] === "A" ? "B" : "A") + stored.ciphertext.slice(1);
    store.snapshots.set(session.sessionId, stored);
    const { server: server2 } = createFakeWebSocketPair();
    const restored = await __experimental_newHibernatableWebSocketRpcSession(
      server2 as unknown as WebSocket, new EchoTarget(),
      { sessionStore: store, sessionId: session.sessionId, snapshotSecurity: security, snapshotSecurityAssociatedData: { u: "1" } });
    expect(restored).toBeUndefined(); // tampered snapshot rejected, fail-closed
  });
});

// ───────────────────────────────────────────────────────────────────────────
// Lazy provenance through a returned child capability.
//
// These tests distinguish capability depth from structured-result traversal.
// The first, shallower matrix is deliberately all green. The second adds the
// wire-level wrapper used by brokered systems such as Room Service and contains
// the red sibling-restoration requirement discovered in the real application
// topology.
// ───────────────────────────────────────────────────────────────────────────

class LayeredParticipant extends RpcTarget {
  readonly messages: string[] = [];
  onMessage(message: string): void {
    this.messages.push(message);
  }
}

class LayeredMetrics {
  trackedBundleCalls = 0;
  fallibleBundleCalls = 0;
  delayedBundleCalls = 0;
  delayBundleResolution = false;
  delayedBundleGate = Promise.withResolvers<void>();
  disposedGrandchildren: string[] = [];
}

type ObservedTraceEvent = {
  source: string;
  phase: string;
  detail?: Record<string, unknown>;
};

type LayeredCodecOptions = {
  stateful: boolean;
  optimizeEnvelope?: boolean;
  structuredClone?: boolean;
};

const DEFAULT_LAYERED_CODEC: LayeredCodecOptions = {
  stateful: true,
  optimizeEnvelope: true,
  structuredClone: true,
};

class LayeredGrandchild extends RpcTarget {
  constructor(
      private readonly name: string,
      private readonly participant?: any,
      private readonly onDispose?: (name: string) => void) {
    super();
  }

  identify(): string {
    return this.name;
  }

  async notify(message: string): Promise<void> {
    await this.participant?.onMessage(message);
  }

  [Symbol.dispose](): void {
    this.onDispose?.(this.name);
  }
}

class ProjectCapability extends RpcTarget {
  constructor(private readonly id: string) { super(); }
  read(): string { return `project:${this.id}`; }
}

class DocumentDirectoryCapability extends RpcTarget {
  constructor(private readonly id: string) { super(); }
  list(): string[] { return [`document:${this.id}`]; }
}

class ActivityCapability extends RpcTarget {
  constructor(private readonly id: string) { super(); }
  latest(): string { return `activity:${this.id}`; }
}

class SideACapability extends RpcTarget {
  openProject(id: string): ProjectCapability {
    return new ProjectCapability(id);
  }

  openProjectRecord(id: string): { project: ProjectCapability } {
    return { project: new ProjectCapability(id) };
  }

  openProjectBundle(id: string): {
    project: ProjectCapability;
    documents: DocumentDirectoryCapability;
    activity: ActivityCapability;
  } {
    return {
      project: new ProjectCapability(id),
      documents: new DocumentDirectoryCapability(id),
      activity: new ActivityCapability(id),
    };
  }
}

class LayeredChild extends RpcTarget {
  constructor(private readonly metrics = new LayeredMetrics()) {
    super();
  }

  direct(name: string): LayeredGrandchild {
    return new LayeredGrandchild(name);
  }

  record(name: string): { grandchild: LayeredGrandchild } {
    return { grandchild: new LayeredGrandchild(name) };
  }

  bundle(name: string): {
    first: LayeredGrandchild;
    second: LayeredGrandchild;
  } {
    return {
      first: new LayeredGrandchild(`${name}:first`),
      second: new LayeredGrandchild(`${name}:second`),
    };
  }

  bilateralBundle(name: string, participant: any): {
    first: LayeredGrandchild;
    second: LayeredGrandchild;
  } {
    const held = participant.dup();
    return {
      first: new LayeredGrandchild(`${name}:first`, held),
      second: new LayeredGrandchild(`${name}:second`),
    };
  }

  trackedBundle(name: string): {
    first: LayeredGrandchild;
    second: LayeredGrandchild;
  } {
    const occurrence = ++this.metrics.trackedBundleCalls;
    const trackDisposal = (disposedName: string) => {
      this.metrics.disposedGrandchildren.push(disposedName);
    };
    return {
      first: new LayeredGrandchild(
        `${name}#${occurrence}:first`, undefined, trackDisposal),
      second: new LayeredGrandchild(
        `${name}#${occurrence}:second`, undefined, trackDisposal),
    };
  }

  fallibleBundle(name: string): {
    first: RpcStub<LayeredGrandchild>;
    second: RpcStub<LayeredGrandchild>;
  } {
    const occurrence = ++this.metrics.fallibleBundleCalls;
    const trackDisposal = (disposedName: string) => {
      this.metrics.disposedGrandchildren.push(disposedName);
    };
    const result = {
      first: new RpcStub(new LayeredGrandchild(
        `${name}#${occurrence}:first`, undefined, trackDisposal)),
      second: new RpcStub(new LayeredGrandchild(
        `${name}#${occurrence}:second`, undefined, trackDisposal)),
    };
    return result;
  }

  async delayedBundle(name: string): Promise<{
    first: RpcStub<LayeredGrandchild>;
    second: RpcStub<LayeredGrandchild>;
  }> {
    const occurrence = ++this.metrics.delayedBundleCalls;
    const trackDisposal = (disposedName: string) => {
      this.metrics.disposedGrandchildren.push(disposedName);
    };
    const result = {
      first: new RpcStub(new LayeredGrandchild(
        `${name}#${occurrence}:first`, undefined, trackDisposal)),
      second: new RpcStub(new LayeredGrandchild(
        `${name}#${occurrence}:second`, undefined, trackDisposal)),
    };
    if (this.metrics.delayBundleResolution) {
      await this.metrics.delayedBundleGate.promise;
    }
    return result;
  }

  async topLevelAsyncRecord(): Promise<{ status: string }> {
    await Promise.resolve();
    return { status: "ready" };
  }

  nestedPromiseOnly(): { settled: Promise<string> } {
    return { settled: Promise.resolve("ready") };
  }

  nestedPromiseWithRawTargets(): {
    first: LayeredGrandchild;
    settled: Promise<string>;
  } {
    return {
      first: new LayeredGrandchild("raw-target"),
      settled: Promise.resolve("ready"),
    };
  }

  nestedPromiseWithStubTargets(): {
    first: RpcStub<LayeredGrandchild>;
    settled: Promise<string>;
  } {
    return {
      first: new RpcStub(new LayeredGrandchild("stub-target")),
      settled: Promise.resolve("ready"),
    };
  }
}

class LayeredSurface extends RpcTarget {
  constructor(protected readonly metrics = new LayeredMetrics()) {
    super();
  }

  child(): LayeredChild {
    return new LayeredChild(this.metrics);
  }

  bundle(name: string): {
    first: LayeredGrandchild;
    second: LayeredGrandchild;
  } {
    return {
      first: new LayeredGrandchild(`${name}:first`),
      second: new LayeredGrandchild(`${name}:second`),
    };
  }
}

class LayeredApplication extends LayeredSurface {}

class LayeredRoot extends LayeredSurface {
  openNestedSideA(): SideACapability {
    return new SideACapability();
  }

  application(): LayeredApplication {
    return new LayeredApplication(this.metrics);
  }
}

async function connectLayered(
    traceEvents?: ObservedTraceEvent[],
    codecOptions: LayeredCodecOptions | false = DEFAULT_LAYERED_CODEC) {
  const store = new CountingSessionStore();
  const metrics = new LayeredMetrics();
  const { client, server } = createFakeWebSocketPair();
  const session = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new LayeredRoot(metrics),
    {
      sessionStore: store,
      ...(codecOptions ? { codec: createCborCodec(codecOptions) } : {}),
      __experimental_trace: (event) => traceEvents?.push(event),
    },
  );
  if (!session) throw new Error("failed to create layered session");
  server.addEventListener("message", (event) => session.handleMessage(event.data));
  const api = newWebSocketRpcSession<LayeredRoot>(
    client as unknown as WebSocket,
    undefined,
    {
      ...(codecOptions ? { codec: createCborCodec(codecOptions) } : {}),
    },
  );
  return { api, client, metrics, session, store };
}

async function wakeLayered(
    client: FakeWebSocket,
    session: any,
    store: CountingSessionStore,
    metrics = new LayeredMetrics(),
    traceEvents?: ObservedTraceEvent[],
    codecOptions: LayeredCodecOptions | false = DEFAULT_LAYERED_CODEC,
    transformSnapshot?: (snapshot: any) => void) {
  const sessionId: string = session.sessionId;
  const snapshot = structuredClone(session.__experimental_snapshot());
  transformSnapshot?.(snapshot);
  store.snapshots.set(sessionId, snapshot);

  const server = new FakeWebSocket();
  client.connect(server);
  server.connect(client);
  const restored = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new LayeredRoot(metrics),
    {
      sessionStore: store,
      sessionId,
      ...(codecOptions ? { codec: createCborCodec(codecOptions) } : {}),
      __experimental_trace: (event) => traceEvents?.push(event),
    },
  );
  if (!restored) throw new Error("failed to restore layered session");
  server.addEventListener("message", (event) => restored.handleMessage(event.data));
  return restored;
}

describe("current lazy-restoration mechanics (diagnostic baseline)", () => {
  it("defines the wire boundary for top-level and nested native promises", async () => {
    const { api } = await connectLayered();
    const child = await (await api.application()).child();

    expect(await child.topLevelAsyncRecord()).toEqual({ status: "ready" });
    expect(await rpcRejectionMessage(child.nestedPromiseOnly())).toBe(
      "Cannot serialize value: [object Promise]");
    expect(await rpcRejectionMessage(child.nestedPromiseWithRawTargets())).toBe(
      "Cannot serialize value: [object Promise]");
    expect(await rpcRejectionMessage(child.nestedPromiseWithStubTargets())).toBe(
      "Cannot serialize value: [object Promise]");
  });

  it("keeps lazily restored capabilities reusable across every wire codec", async () => {
    const configurations: Array<{
      name: string;
      codec: LayeredCodecOptions | false;
    }> = [
      { name: "json", codec: false },
      { name: "stateless-cbor", codec: {
        stateful: false, optimizeEnvelope: true, structuredClone: true,
      } },
      { name: "stateful-no-envelope", codec: {
        stateful: true, optimizeEnvelope: false, structuredClone: true,
      } },
      { name: "stateful-envelope", codec: DEFAULT_LAYERED_CODEC },
      { name: "stateful-non-structured-clone", codec: {
        stateful: true, optimizeEnvelope: true, structuredClone: false,
      } },
    ];

    for (const configuration of configurations) {
      const connection = await connectLayered(undefined, configuration.codec);
      const bundle = await connection.api.bundle(configuration.name);
      await wakeLayered(
        connection.client,
        connection.session,
        connection.store,
        connection.metrics,
        undefined,
        configuration.codec,
      );
      expect(await bundle.first.identify()).toBe(`${configuration.name}:first`);
      expect(await bundle.first.identify()).toBe(`${configuration.name}:first`);
    }
  });

  it("checks whether successive calls reuse the same incoming call-result slot", async () => {
    const traceEvents: ObservedTraceEvent[] = [];
    const { api } = await connectLayered(traceEvents);
    const application = await api.application();
    const child = await application.child();
    await child.trackedBundle("slot-a");
    await child.trackedBundle("slot-b");

    const incomingCallResultIds = traceEvents
      .filter(event => event.source === "rpc" && event.phase === "readLoop.push")
      .map(event => event.detail?.exportId)
      .filter((id): id is number => typeof id === "number");

    // This directly checks the reuse hypothesis. The application(), child(),
    // and two trackedBundle() calls each receive a distinct incoming slot.
    expect(incomingCallResultIds).toHaveLength(4);
    expect(new Set(incomingCallResultIds).size).toBe(4);
    expect(incomingCallResultIds.slice(-2)).toEqual([3, 4]);
  });

  it("shows exactly what provenance distinguishes two identical-looking calls", async () => {
    const { api, session } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    await child.trackedBundle("same-provenance");
    await child.trackedBundle("same-provenance");

    const trackedExports = session.__experimental_snapshot().exports.filter(
      (entry: any) => JSON.stringify(entry.provenance?.expr)
        .includes("same-provenance"));
    expect(trackedExports).toHaveLength(4);

    // All four retained capabilities have distinct export identities, but the
    // snapshot stores the same producing expression for both call occurrences.
    // This test describes the current data; it does not prescribe grouping.
    expect(new Set(trackedExports.map((entry: any) => entry.id)).size).toBe(4);
    expect(new Set(trackedExports.map((entry: any) =>
      JSON.stringify(entry.provenance.expr))).size).toBe(1);
  });

  it("binds sibling exports independently from one reconstructed result", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("hook-identity");

    const matching = (state: any) => state.exports.filter((entry: any) =>
      JSON.stringify(entry.provenance?.expr)?.includes("hook-identity") === true);
    const beforeWake = matching(session.__experimental_debugState());
    expect(beforeWake).toHaveLength(2);
    expect(new Set(beforeWake.map((entry: any) =>
      entry.hookIdentity?.hookObjectId)).size).toBe(2);

    const restored = await wakeLayered(client, session, store);
    const immediatelyAfterWake = matching(restored.__experimental_debugState());
    expect(immediatelyAfterWake.map((entry: any) => entry.hasHook)).toEqual([
      false,
      false,
    ]);

    expect(await bundle.first.identify()).toBe("hook-identity#1:first");
    expect(await bundle.first.identify()).toBe("hook-identity#1:first");
    const afterFirstUse = matching(restored.__experimental_debugState());
    expect(afterFirstUse.map((entry: any) => entry.hasHook)).toEqual([
      true,
      true,
    ]);
    expect(new Set(afterFirstUse.map((entry: any) =>
      entry.hookIdentity?.hookObjectId)).size).toBe(2);
    expect(afterFirstUse[0].hookIdentity?.hookObjectId).not.toBe(
      beforeWake[0].hookIdentity?.hookObjectId);
  });

  it("restores first then second sibling from one replay", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("forward-order");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("forward-order#2:first");
    expect(await bundle.first.identify()).toBe("forward-order#2:first");
    expect(metrics.trackedBundleCalls).toBe(2);
    expect(await bundle.second.identify()).toBe("forward-order#2:second");
    expect(await bundle.second.identify()).toBe("forward-order#2:second");
    expect(metrics.trackedBundleCalls).toBe(2);
  });

  it("restores second then first sibling from one replay", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("reverse-order");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.second.identify()).toBe("reverse-order#2:second");
    expect(await bundle.second.identify()).toBe("reverse-order#2:second");
    expect(await bundle.first.identify()).toBe("reverse-order#2:first");
    expect(await bundle.first.identify()).toBe("reverse-order#2:first");
    expect(metrics.trackedBundleCalls).toBe(2);
  });

  it("disposes each restored sibling only when its own stub is released", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("baseline-disposal");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("baseline-disposal#2:first");
    expect(await bundle.first.identify()).toBe("baseline-disposal#2:first");
    await flush();
    const replayDisposals = () => metrics.disposedGrandchildren.filter(
      name => name.startsWith("baseline-disposal#2:"));

    // Both exports are retained by the client and therefore remain live after
    // the temporary replay result has been cleaned up.
    expect(replayDisposals()).toEqual([]);

    bundle.first[Symbol.dispose]();
    await flush();
    expect(replayDisposals()).toEqual(["baseline-disposal#2:first"]);
    expect(await bundle.second.identify()).toBe(
      "baseline-disposal#2:second");

    bundle.second[Symbol.dispose]();
    await flush();
    expect(replayDisposals()).toEqual([
      "baseline-disposal#2:first",
      "baseline-disposal#2:second",
    ]);
  });

  it("cleans up every target when lazy result materialization rejects", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.fallibleBundle("failed-replay-disposal");
    expect(await bundle.first.identify()).toBe(
      "failed-replay-disposal#1:first");
    await wakeLayered(
      client,
      session,
      store,
      metrics,
      undefined,
      DEFAULT_LAYERED_CODEC,
      snapshot => {
        for (const exported of snapshot.exports) {
          if (JSON.stringify(exported.provenance?.expr)
              .includes("failed-replay-disposal")) {
            exported.provenance.instructions = [["invalid-map-op"]];
          }
        }
      },
    );

    expect(await rpcRejectionMessage(bundle.first.identify())).toBeDefined();
    await flush();

    // The failed replay created two targets. Neither was installed in an
    // export, so both must be released with the failed temporary result.
    expect(metrics.disposedGrandchildren.filter(
      name => name.startsWith("failed-replay-disposal#2:"))).toEqual([
      "failed-replay-disposal#2:first",
      "failed-replay-disposal#2:second",
    ]);
  });

  it("cleans up a pending lazy replay when every retained stub is released", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.delayedBundle("pending-release");
    expect(metrics.delayedBundleCalls).toBe(1);

    metrics.delayBundleResolution = true;
    await wakeLayered(client, session, store, metrics);

    const pendingUse = bundle.first.identify();
    await flush();
    expect(metrics.delayedBundleCalls).toBe(2);

    bundle.first[Symbol.dispose]();
    bundle.second[Symbol.dispose]();
    await flush();
    metrics.delayedBundleGate.resolve();
    await rpcRejectionMessage(pendingUse);
    await flush();

    expect(metrics.disposedGrandchildren.filter(
      name => name.startsWith("pending-release#2:"))).toEqual([
      "pending-release#2:first",
      "pending-release#2:second",
    ]);
  });

  it("keeps the reconstructed child reusable after a descendant replay", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("child-reuse-probe");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("child-reuse-probe#2:first");
    expect(await bundle.first.identify()).toBe("child-reuse-probe#2:first");
    expect(await (await child.direct("after-descendant")).identify()).toBe(
      "after-descendant");
    expect(await (await child.direct("after-descendant-again")).identify()).toBe(
      "after-descendant-again");
  });

  it("keeps the reconstructed application reusable", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("application-reuse-probe");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe(
      "application-reuse-probe#2:first");
    expect(await bundle.first.identify()).toBe(
      "application-reuse-probe#2:first");
    expect(await (await (await application.child()).direct("application-again")).identify()).toBe(
      "application-again");
    expect(await (await (await application.child()).direct("application-twice")).identify()).toBe(
      "application-twice");
  });

  it("checks that the wire root remains reusable after the descendant failure", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("root-reuse-control");
    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("root-reuse-control#2:first");
    expect(await bundle.first.identify()).toBe("root-reuse-control#2:first");
    const freshApplication = await api.application();
    const freshChild = await freshApplication.child();
    expect(await (await freshChild.direct("fresh-chain")).identify()).toBe(
      "fresh-chain");
  });

  it("keeps a lazily reconstructed child reusable without a bundle", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    await wakeLayered(client, session, store);

    const firstGrandchild = await child.direct("first-child-use");
    expect(await firstGrandchild.identify()).toBe("first-child-use");
    expect(await (await child.direct("second-child-use")).identify()).toBe(
      "second-child-use");
  });

  it("keeps a lazily reconstructed application reusable without deeper replay", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    await wakeLayered(client, session, store);

    const firstChild = await application.child();
    expect(await (await firstChild.direct("through-first-child")).identify()).toBe(
      "through-first-child");
    expect(await (await (await application.child()).direct("second-application-use")).identify()).toBe(
      "second-application-use");
  });

  it("checks whether one reconstructed terminal capability accepts two calls", async () => {
    const { api, client, session, store } = await connectLayered();
    const child = await api.child();
    const grandchild = await child.direct("terminal-twice");

    // Control: the original exported capability is ordinarily reusable.
    expect(await grandchild.identify()).toBe("terminal-twice");
    expect(await grandchild.identify()).toBe("terminal-twice");

    await wakeLayered(client, session, store);

    expect(await grandchild.identify()).toBe("terminal-twice");
    expect(await grandchild.identify()).toBe("terminal-twice");
  });

  it("checks the same two-call boundary for a root-returned bundled capability", async () => {
    const { api, client, session, store } = await connectLayered();
    const bundle = await api.bundle("root-terminal-twice");
    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("root-terminal-twice:first");
    expect(await bundle.first.identify()).toBe("root-terminal-twice:first");
    // The sibling has independent provenance and still gets its own first use.
    expect(await bundle.second.identify()).toBe("root-terminal-twice:second");
  });

  it("keeps one cached reconstructed hook valid and reuses it", async () => {
    const traceEvents: ObservedTraceEvent[] = [];
    const { api, client, session, store } = await connectLayered();
    const bundle = await api.bundle("cached-hook");
    const restored = await wakeLayered(
      client, session, store, new LayeredMetrics(), traceEvents);

    expect(await bundle.first.identify()).toBe("cached-hook:first");
    const afterFirst = restored.__experimental_debugState().exports.find(
      (entry: any) => JSON.stringify(entry.provenance?.expr)
        ?.includes("cached-hook") && entry.hasHook);
    expect(afterFirst).toBeDefined();

    expect(await bundle.first.identify()).toBe("cached-hook:first");
    const afterSecond = restored.__experimental_debugState().exports.find(
      (entry: any) => entry.id === afterFirst.id);
    expect(afterSecond.hasHook).toBe(true);
    expect(afterSecond.hookIdentity?.hookObjectId).toBe(
      afterFirst.hookIdentity?.hookObjectId);

    const restoresOfThisExport = traceEvents.filter(event =>
      event.source === "rpc" &&
      event.phase === "getOrRestoreExportHook.replay" &&
      event.detail?.exportId === afterFirst.id);
    expect(restoresOfThisExport).toHaveLength(1);
  });

  it("supports queued and later sequential calls on the same restored capability", async () => {
    const { api, client, session, store } = await connectLayered();
    const bundle = await api.bundle("concurrent-calls");
    await wakeLayered(client, session, store);

    const first = bundle.first.identify();
    const second = bundle.first.identify();
    expect(await Promise.all([first, second])).toEqual([
      "concurrent-calls:first",
      "concurrent-calls:first",
    ]);
    expect(await bundle.first.identify()).toBe("concurrent-calls:first");
    expect(await bundle.first.identify()).toBe("concurrent-calls:first");
  });
});

describe("lazy restoration of grandchildren returned by a child capability", () => {
  it("restores a grandchild returned directly by a child", async () => {
    const { api, client, session, store } = await connectLayered();
    const child = await api.child();
    const grandchild = await child.direct("direct");
    expect(await grandchild.identify()).toBe("direct");
    expect(await grandchild.identify()).toBe("direct");

    await wakeLayered(client, session, store);

    expect(await grandchild.identify()).toBe("direct");
    expect(await grandchild.identify()).toBe("direct");
  });

  it("restores bundled children returned directly by the root", async () => {
    const { api, client, session, store } = await connectLayered();
    const bundle = await api.bundle("root");

    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("root:first");
    expect(await bundle.first.identify()).toBe("root:first");
    expect(await bundle.second.identify()).toBe("root:second");
    expect(await bundle.second.identify()).toBe("root:second");
  });

  it("restores one record-wrapped grandchild returned by a child", async () => {
    const { api, client, session, store } = await connectLayered();
    const child = await api.child();
    const result = await child.record("record");
    expect(await result.grandchild.identify()).toBe("record");
    expect(await result.grandchild.identify()).toBe("record");

    await wakeLayered(client, session, store);

    // RED: lazy restoration maps into an asynchronously reconstructed child
    // result after the temporary base payload has already been disposed.
    expect(await result.grandchild.identify()).toBe("record");
    expect(await result.grandchild.identify()).toBe("record");
  });

  it("restores every bundled grandchild returned by a child", async () => {
    const { api, client, session, store } = await connectLayered();
    const child = await api.child();
    const bundle = await child.bundle("child");

    await wakeLayered(client, session, store);

    // RED: multiplicity is not required to trigger the defect, but both saved
    // field paths must ultimately be rebound independently.
    expect(await bundle.first.identify()).toBe("child:first");
    expect(await bundle.first.identify()).toBe("child:first");
    expect(await bundle.second.identify()).toBe("child:second");
    expect(await bundle.second.identify()).toBe("child:second");
  });

  it("restores bundled grandchildren when the child call is bilateral", async () => {
    const { api, client, session, store } = await connectLayered();
    const child = await api.child();
    const participant = new LayeredParticipant();
    const bundle = await child.bilateralBundle("bilateral", participant);
    await bundle.first.notify("before");
    expect(participant.messages).toEqual(["before"]);

    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("bilateral:first");
    expect(await bundle.first.identify()).toBe("bilateral:first");
    expect(await bundle.second.identify()).toBe("bilateral:second");
    expect(await bundle.second.identify()).toBe("bilateral:second");
    await bundle.first.notify("after");
    await bundle.first.notify("after-again");
    expect(participant.messages).toEqual(["before", "after", "after-again"]);
  });
});

describe("callback-free SideA grandchildren survive lazy restoration", () => {
  it("reuses an earlier record-wrapped grandchild after reconstructing its parent", async () => {
    const { api, client, session, store } = await connectLayered();
    const sideA = await api.openNestedSideA();
    const record = await sideA.openProjectRecord("original");

    await wakeLayered(client, session, store);

    const warmup = await sideA.openProject("parent-reconstruction");
    expect(await warmup.read()).toBe("project:parent-reconstruction");
    expect(await record.project.read()).toBe("project:original");
    expect(await record.project.read()).toBe("project:original");
  });

  it("independently and repeatedly uses every callback-free bundled grandchild", async () => {
    const { api, client, session, store } = await connectLayered();
    const sideA = await api.openNestedSideA();
    const bundle = await sideA.openProjectBundle("bundled");

    await wakeLayered(client, session, store);

    expect(await bundle.project.read()).toBe("project:bundled");
    expect(await bundle.project.read()).toBe("project:bundled");
    expect(await bundle.documents.list()).toEqual(["document:bundled"]);
    expect(await bundle.documents.list()).toEqual(["document:bundled"]);
    expect(await bundle.activity.latest()).toBe("activity:bundled");
    expect(await bundle.activity.latest()).toBe("activity:bundled");
  });
});

describe("lazy restoration through a returned application root and child", () => {
  it("restores a capability returned directly by the application child", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const grandchild = await child.direct("deep-direct");

    await wakeLayered(client, session, store);

    expect(await grandchild.identify()).toBe("deep-direct");
    expect(await grandchild.identify()).toBe("deep-direct");
  });

  it("restores bundled capabilities returned by the application root", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const bundle = await application.bundle("application");

    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("application:first");
    expect(await bundle.first.identify()).toBe("application:first");
    expect(await bundle.second.identify()).toBe("application:second");
    expect(await bundle.second.identify()).toBe("application:second");
  });

  it("restores one record-wrapped capability returned by the application child", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const result = await child.record("deep-record");
    expect(await result.grandchild.identify()).toBe("deep-record");
    expect(await result.grandchild.identify()).toBe("deep-record");

    await wakeLayered(client, session, store);

    // A single mapped field at this depth remains a passing control.
    expect(await result.grandchild.identify()).toBe("deep-record");
    expect(await result.grandchild.identify()).toBe("deep-record");
  });

  it("restores the first deep bundled capability when used independently", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.bundle("deep-first-only");

    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("deep-first-only:first");
    expect(await bundle.first.identify()).toBe("deep-first-only:first");
  });

  it("restores the second deep bundled capability when used independently", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.bundle("deep-second-only");

    await wakeLayered(client, session, store);

    expect(await bundle.second.identify()).toBe("deep-second-only:second");
    expect(await bundle.second.identify()).toBe("deep-second-only:second");
  });

  it("restores every bundled capability returned by the application child", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.bundle("deep-bundle");

    await wakeLayered(client, session, store);

    // RED: each field restores independently, but using the first sibling
    // disposes shared temporary state that the second sibling still needs.
    expect(await bundle.first.identify()).toBe("deep-bundle:first");
    expect(await bundle.first.identify()).toBe("deep-bundle:first");
    expect(await bundle.second.identify()).toBe("deep-bundle:second");
    expect(await bundle.second.identify()).toBe("deep-bundle:second");
  });

  it("restores the deep bundle when its child request is bilateral", async () => {
    const { api, client, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const participant = new LayeredParticipant();
    const bundle = await child.bilateralBundle("deep-bilateral", participant);
    await bundle.first.notify("before");
    expect(participant.messages).toEqual(["before"]);

    await wakeLayered(client, session, store);

    expect(await bundle.first.identify()).toBe("deep-bilateral:first");
    expect(await bundle.first.identify()).toBe("deep-bilateral:first");
    expect(await bundle.second.identify()).toBe("deep-bilateral:second");
    expect(await bundle.second.identify()).toBe("deep-bilateral:second");
    await bundle.first.notify("after");
    await bundle.first.notify("after-again");
    expect(participant.messages).toEqual(["before", "after", "after-again"]);
  });
});

describe("lazy restoration retains only live export families", () => {
  it("omits a sibling released before hibernation and restores only the retained sibling", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("released-before");
    expect(metrics.trackedBundleCalls).toBe(1);

    const exportsBeforeRelease = session.__experimental_snapshot().exports.length;
    bundle.second[Symbol.dispose]();
    await flush();
    const exportsAfterRelease = session.__experimental_snapshot().exports.length;
    expect(exportsAfterRelease).toBe(exportsBeforeRelease - 1);

    const restored = await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("released-before#2:first");
    expect(await bundle.first.identify()).toBe("released-before#2:first");
    expect(metrics.trackedBundleCalls).toBe(2);
    expect(restored.__experimental_snapshot().exports.length).toBe(exportsAfterRelease);
  });

  it("does not replay an entirely released family", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("fully-released");
    expect(metrics.trackedBundleCalls).toBe(1);

    const exportsBeforeRelease = session.__experimental_snapshot().exports.length;
    bundle.first[Symbol.dispose]();
    bundle.second[Symbol.dispose]();
    await flush();
    expect(session.__experimental_snapshot().exports.length).toBe(exportsBeforeRelease - 2);

    await wakeLayered(client, session, store, metrics);
    await flush();

    // No retained export requested the originating call, so waking alone must
    // not recreate the family or increment its method-call count.
    expect(metrics.trackedBundleCalls).toBe(1);
  });

  it("honors a sibling released after wake but before the family's first use", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("released-after-wake");

    const restored = await wakeLayered(client, session, store, metrics);
    const exportsBeforeRelease = restored.__experimental_snapshot().exports.length;
    bundle.second[Symbol.dispose]();
    await flush();
    expect(restored.__experimental_snapshot().exports.length).toBe(exportsBeforeRelease - 1);

    expect(await bundle.first.identify()).toBe("released-after-wake#2:first");
    expect(await bundle.first.identify()).toBe("released-after-wake#2:first");
    expect(metrics.trackedBundleCalls).toBe(2);
  });

  it("restores two distinct calls made through the same reconstructed child", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const firstCall = await child.trackedBundle("same-input");
    const secondCall = await child.trackedBundle("same-input");
    expect(metrics.trackedBundleCalls).toBe(2);

    await wakeLayered(client, session, store, metrics);

    expect(await firstCall.first.identify()).toBe("same-input#3:first");
    expect(await firstCall.first.identify()).toBe("same-input#3:first");
    expect(metrics.trackedBundleCalls).toBe(3);
    expect(await secondCall.first.identify()).toBe("same-input#4:first");
    expect(await secondCall.first.identify()).toBe("same-input#4:first");
    expect(metrics.trackedBundleCalls).toBe(4);

    firstCall.first[Symbol.dispose]();
    firstCall.second[Symbol.dispose]();
    await flush();
    expect(metrics.disposedGrandchildren.filter(
      name => name.startsWith("same-input#3:"))).toEqual([
      "same-input#3:first",
      "same-input#3:second",
    ]);
    expect(metrics.disposedGrandchildren.filter(
      name => name.startsWith("same-input#4:"))).toEqual([]);
    expect(await secondCall.second.identify()).toBe("same-input#4:second");

    secondCall.first[Symbol.dispose]();
    secondCall.second[Symbol.dispose]();
    await flush();
    expect(metrics.disposedGrandchildren.filter(
      name => name.startsWith("same-input#4:"))).toEqual([
      "same-input#4:first",
      "same-input#4:second",
    ]);
  });

  it("re-evaluates one retained family once rather than once per sibling", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("one-family");
    expect(metrics.trackedBundleCalls).toBe(1);

    await wakeLayered(client, session, store, metrics);

    expect(await bundle.first.identify()).toBe("one-family#2:first");
    expect(await bundle.first.identify()).toBe("one-family#2:first");
    expect(await bundle.second.identify()).toBe("one-family#2:second");
    expect(await bundle.second.identify()).toBe("one-family#2:second");
    expect(metrics.trackedBundleCalls).toBe(2);
  });

  it("preserves released-sibling selectivity across repeated hibernations", async () => {
    const { api, client, metrics, session, store } = await connectLayered();
    const application = await api.application();
    const child = await application.child();
    const bundle = await child.trackedBundle("repeated-wake");
    bundle.second[Symbol.dispose]();
    await flush();

    const firstRestore = await wakeLayered(client, session, store, metrics);
    expect(await bundle.first.identify()).toBe("repeated-wake#2:first");
    expect(await bundle.first.identify()).toBe("repeated-wake#2:first");
    const selectedExportCount = firstRestore.__experimental_snapshot().exports.length;

    const secondRestore = await wakeLayered(client, firstRestore, store, metrics);
    expect(await bundle.first.identify()).toBe("repeated-wake#3:first");
    expect(await bundle.first.identify()).toBe("repeated-wake#3:first");
    expect(secondRestore.__experimental_snapshot().exports.length).toBe(selectedExportCount);
    expect(metrics.trackedBundleCalls).toBe(3);

    bundle.first[Symbol.dispose]();
    await flush();
    expect(metrics.disposedGrandchildren.filter(
      name => name === "repeated-wake#3:first")).toHaveLength(1);
  });
});

// ═══════════════════════════════════════════════════════════════════════════
// BUG — FIXED via snapshot `positiveBases` (see below). Diagnosis kept for history.
// ═══════════════════════════════════════════════════════════════════════════
//
// SYMPTOM (production): the user-hub Durable Object closes the WebSocket with
// `1011 "stale session"` on a hibernation WAKE — e.g. saving an avatar wakes the
// hibernated DO, the wake restore fails, the socket closes.
//
// SHAPE that triggers it: a CAPTURING call made on a NESTED, PIPELINED
// capability. Concretely `cap.persona().avatar(writer)`:
//   1. `persona()` is a call RESULT → a transient POSITIVE export on the server.
//   2. `avatar(writer)` captures a client export (the writer) → capnweb records
//      an `importReplay` whose call BASE is `["pipeline", <positive persona
//      export>, ["avatar"], [writer]]`.
//   3. The snapshot serializer (`rpc.ts` `__experimental_snapshot`, the
//      `if (id >= 0) continue` guard) serializes ONLY NEGATIVE exports. Positive
//      call-result exports are dropped — they're meant to be transient.
//   4. On wake, `restoreFromSnapshot` evaluates each importReplay's expr. The
//      avatar replay's base references that dropped positive export →
//      `getExport(N)` returns undefined → serialize.ts throws "no such entry on
//      exports table: N" → caught in hibernation.ts → close `1011 stale session`.
//
// WHY THE EXISTING NESTED TESTS PASS (the suite above): every one of them makes
// the capturing call directly on the MAIN cap — `api.subscribe(sink)`,
// `api.subscribeNested(sink)`, `api.issueAll(sink)`, etc. Their base is import 0
// / export 0 (the bootstrap), which is ALWAYS present after restore. "Nested" in
// those tests means the RETURNED capability is nested in objects/arrays — NOT
// that the CALL is made on a nested (call-result) capability. None of them
// exercise a capturing call whose base is a pipelined positive export, which is
// exactly the gap.
//
// CONTROLS BELOW pinned the cause (pre-fix outcomes shown; all are green now):
//   REPRO (nested persona().avatar(writer), capturing)  → FAILED (positive base dropped)
//   A (hold persona+files only, no stream)               → OK     (no importReplay at all)
//   B (nested stream, NO dup)                             → FAILED (dup is NOT the cause —
//                                                                   the writer is still an arg, so the
//                                                                   importReplay + positive base still exist;
//                                                                   dup only shifts timing)
//   C (capturing stream FLAT on main, with dup)          → OK     (base = export 0)
//   D (nested, but AWAIT persona() first)                → OK     (base RESOLVES to a durable NEGATIVE
//                                                                   export, which IS snapshotted with provenance)
//
// TIMING CAVEAT: REPRO/B are timing-sensitive — they race `persona()` resolution
// against when the snapshot is captured (and leaked sessions from earlier tests
// perturb that timing in this file). The DETERMINISTIC signals are C and D
// (always green) plus the code path itself. When implementing the fix, make
// REPRO deterministically green and consider isolating/closing sessions between
// tests to remove the race.
//
// THE FIX (implemented — the "resolve at snapshot time" variant): when a replay
// is recorded, every positive pipeline base its expression references is noted
// in `replayBaseExprs` (id → the base's own originating push expression,
// transitively, deduplicated). The snapshot serializes these as
// `positiveBases`; restore re-evaluates them in ascending id order BEFORE the
// replays run, re-creating the transient entries the replays pipeline off.
// Bases the peer had already released (refcount 0) exist only for the duration
// of replay evaluation and are disposed immediately after; bases with an
// in-flight pull get the pull re-triggered. This covers both the
// resolved-before-snapshot and never-resolved cases, with no path bookkeeping.
// REPRO and control B below are green as a result; the rewrite-at-resolve-time
// alternative was not needed.
//
// APP-SIDE UNBLOCK already shipped: user-hub `await`s `cap.persona()` / `cap.files()`
// so the stream base is a negative export from the start (control D). That keeps
// production working; this capnweb fix removes the foot-gun so a *pipelined* base
// survives too.
// ═══════════════════════════════════════════════════════════════════════════
describe("held nested applet capabilities + avatar stream survive a wake", () => {
  class WriterTarget extends RpcTarget {
    readonly writes: string[] = [];
    begin() {}
    write(v: string) {
      this.writes.push(v);
    }
    commit() {}
  }
  class Subscription extends RpcTarget {
    constructor(private readonly teardown: () => void) {
      super();
    }
    [Symbol.dispose]() {
      this.teardown();
    }
    ping(): string {
      return "subscription";
    }
  }
  class PersonaTarget extends RpcTarget {
    ping(): string {
      return "persona";
    }
    // collection-sync stream(): dup the client writer (params are disposed on
    // return), hold the dup in the Subscription's teardown.
    avatar(writer: any): Subscription {
      const duped = writer.dup();
      return new Subscription(() => {
        duped[Symbol.dispose]();
      });
    }
  }
  class FilesTarget extends RpcTarget {
    ping(): string {
      return "files";
    }
  }
  class MainTarget extends RpcTarget {
    #persona?: PersonaTarget;
    #files?: FilesTarget;
    persona(): PersonaTarget {
      return (this.#persona ??= new PersonaTarget());
    }
    files(): FilesTarget {
      return (this.#files ??= new FilesTarget());
    }
  }
  // Variant where avatar does NOT dup the writer (isolates whether dup is the cause).
  class PersonaNoDupTarget extends RpcTarget {
    ping(): string {
      return "persona";
    }
    avatar(_writer: any): Subscription {
      return new Subscription(() => {});
    }
  }
  class MainNoDupTarget extends RpcTarget {
    #persona?: PersonaNoDupTarget;
    #files?: FilesTarget;
    persona() {
      return (this.#persona ??= new PersonaNoDupTarget());
    }
    files() {
      return (this.#files ??= new FilesTarget());
    }
  }
  // Variant where avatar is on the MAIN cap directly (isolates whether the
  // persona NESTING is the cause).
  class MainFlatTarget extends RpcTarget {
    #files?: FilesTarget;
    avatar(writer: any): Subscription {
      const duped = writer.dup();
      return new Subscription(() => duped[Symbol.dispose]());
    }
    files() {
      return (this.#files ??= new FilesTarget());
    }
  }

  class ReadTier extends RpcTarget {
    read(): string { return "read"; }
  }

  class EditorTier extends RpcTarget {
    write(): string { return "write"; }
    asRead(): ReadTier { return new ReadTier(); }
  }

  class DocumentAuthority extends RpcTarget {
    claimEditor(_documentId: string): EditorTier { return new EditorTier(); }
  }

  // Connect, run `exercise` (which retains stubs in `held`), snapshot, then WAKE
  // from the snapshot in a fresh server session. Returns the wake outcome.
  async function runWake(
    makeMain: () => RpcTarget,
    exercise: (api: any, held: unknown[]) => Promise<() => Promise<void>>,
  ): Promise<{ ok: boolean; reason: string }> {
    const store = new CountingSessionStore();
    const security = __experimental_newWebCryptoSnapshotSecurity("held-caps-secret");
    const assoc = { userId: "u1" };
    const { client, server } = createFakeWebSocketPair();
    const session = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket,
      makeMain(),
      {
        sessionStore: store,
        snapshotSecurity: security,
        snapshotSecurityAssociatedData: assoc,
      },
    );
    if (!session) throw new Error("failed to create session");
    server.addEventListener("message", (e) => session.handleMessage(e.data));
    const api = newWebSocketRpcSession<any>(client as unknown as WebSocket);
    const held: unknown[] = [];
    const verifyRetainedCapabilities = await exercise(api, held);
    await new Promise((r) => setTimeout(r, 0));
    await session.__experimental_flushPersistence();
    expect(store.snapshots.has(session.sessionId)).toBe(true);
    const server2 = new FakeWebSocket();
    client.connect(server2);
    server2.connect(client);
    const restored = await __experimental_newHibernatableWebSocketRpcSession(
      server2 as unknown as WebSocket,
      makeMain(),
      {
        sessionStore: store,
        sessionId: session.sessionId,
        snapshotSecurity: security,
        snapshotSecurityAssociatedData: assoc,
      },
    );
    if (restored) {
      server2.addEventListener("message", (e) => restored.handleMessage(e.data));
      await verifyRetainedCapabilities();
      await verifyRetainedCapabilities();
    }
    void held; // keep stubs referenced through the wake
    return { ok: !!restored, reason: server2.closeReason };
  }

  it("REPRO — nested persona().avatar(writer) with dup, persona+files+sub held", async () => {
    const r = await runWake(() => new MainTarget(), async (api, held) => {
      const persona = api.persona();
      const files = api.files();
      const subscription = await persona.avatar(new WriterTarget());
      held.push(persona, files, subscription);
      return async () => {
        expect(await persona.ping()).toBe("persona");
        expect(await files.ping()).toBe("files");
        expect(await subscription.ping()).toBe("subscription");
      };
    });
    console.log("[REPRO]", r.ok ? "OK" : `CLOSED "${r.reason}"`);
    expect(r.reason).not.toBe("stale session");
    expect(r.ok).toBe(true);
  });

  it("control A — hold persona + files only, NO avatar stream", async () => {
    const r = await runWake(() => new MainTarget(), async (api, held) => {
      const persona = api.persona();
      const files = api.files();
      held.push(persona, files);
      return async () => {
        expect(await persona.ping()).toBe("persona");
        expect(await files.ping()).toBe("files");
      };
    });
    console.log("[A no-stream]", r.ok ? "OK" : `CLOSED "${r.reason}"`);
  });

  it("control B — nested avatar stream WITHOUT writer.dup()", async () => {
    const r = await runWake(() => new MainNoDupTarget(), async (api, held) => {
      const persona = api.persona();
      const files = api.files();
      const subscription = await persona.avatar(new WriterTarget());
      held.push(persona, files, subscription);
      return async () => {
        expect(await persona.ping()).toBe("persona");
        expect(await files.ping()).toBe("files");
        expect(await subscription.ping()).toBe("subscription");
      };
    });
    console.log("[B no-dup]", r.ok ? "OK" : `CLOSED "${r.reason}"`);
  });

  it("control C — avatar stream WITH dup but NO persona nesting (flat on main)", async () => {
    const r = await runWake(() => new MainFlatTarget(), async (api, held) => {
      const files = api.files();
      const subscription = await api.avatar(new WriterTarget());
      held.push(files, subscription);
      return async () => {
        expect(await files.ping()).toBe("files");
        expect(await subscription.ping()).toBe("subscription");
      };
    });
    console.log("[C flat-dup]", r.ok ? "OK" : `CLOSED "${r.reason}"`);
  });

  it("control D — nested+dup but AWAIT persona() first (base resolves to a NEGATIVE export)", async () => {
    const r = await runWake(() => new MainTarget(), async (api, held) => {
      const persona = await api.persona(); // AWAIT → persona settles to a negative export
      const files = api.files();
      const subscription = await persona.avatar(new WriterTarget());
      held.push(persona, files, subscription);
      return async () => {
        expect(await persona.ping()).toBe("persona");
        expect(await files.ping()).toBe("files");
        expect(await subscription.ping()).toBe("subscription");
      };
    });
    console.log("[D await-persona]", r.ok ? "OK" : `CLOSED "${r.reason}"`);
  });

  it("starts a new child call from the original un-awaited result after wake", async () => {
    const r = await runWake(() => new MainTarget(), async (api, held) => {
      const persona = api.persona();
      held.push(persona);
      return async () => {
        const subscription = await persona.avatar(new WriterTarget());
        expect(await subscription.ping()).toBe("subscription");
        subscription[Symbol.dispose]();
      };
    });
    expect(r.ok).toBe(true);
  });

  // Known limitation: the child's lazy provenance still references its transient
  // positive parent export after that parent has been materialized and released.
  it.fails("restores a callback-free child derived through promise pipelining", async () => {
    const r = await runWake(() => new DocumentAuthority(), async (api, held) => {
      const editor = api.claimEditor("doc");
      const reader = await editor.asRead();
      held.push(editor, reader);
      return async () => {
        expect(await reader.read()).toBe("read");
      };
    });
    expect(r.ok).toBe(true);
  });

  it.fails("reuses the original pipelined parent and its callback-free derived child", async () => {
    const r = await runWake(() => new DocumentAuthority(), async (api, held) => {
      const editor = api.claimEditor("doc");
      const reader = await editor.asRead();
      held.push(editor, reader);
      return async () => {
        expect(await editor.write()).toBe("write");
        expect(await reader.read()).toBe("read");
      };
    });
    expect(r.ok).toBe(true);
  });
});

describe("pre-snapshot materialization of peer-held positive results", () => {
  class MaterializationMetrics {
    calls = 0;
    disposed: string[] = [];
  }

  class MaterializedCapability extends RpcTarget {
    constructor(
      private readonly name: string,
      private readonly metrics: MaterializationMetrics,
    ) {
      super();
    }

    identify(): string {
      return this.name;
    }

    [Symbol.dispose](): void {
      this.metrics.disposed.push(this.name);
    }
  }

  class MaterializationRoot extends RpcTarget {
    constructor(private readonly metrics: MaterializationMetrics) {
      super();
    }

    open(name: string): MaterializedCapability {
      const occurrence = ++this.metrics.calls;
      return new MaterializedCapability(`${name}#${occurrence}`, this.metrics);
    }

    fail(message: string): never {
      ++this.metrics.calls;
      throw new Error(message);
    }
  }

  async function connectMaterialization(metrics: MaterializationMetrics) {
    const store = new CountingSessionStore();
    const { client, server } = createFakeWebSocketPair();
    const session = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket,
      new MaterializationRoot(metrics),
      { sessionStore: store },
    );
    if (!session) throw new Error("failed to create materialization session");
    server.addEventListener("message", event => session.handleMessage(event.data));
    const api = newWebSocketRpcSession<MaterializationRoot>(
      client as unknown as WebSocket);
    return { api, client, session, store };
  }

  async function wakeMaterialization(
    client: FakeWebSocket,
    session: HibernatableWebSocketSession,
    store: CountingSessionStore,
    metrics: MaterializationMetrics,
  ) {
    await flush();
    await session.__experimental_flushPersistence();
    const server = new FakeWebSocket();
    client.connect(server);
    server.connect(client);
    const restored = await __experimental_newHibernatableWebSocketRpcSession(
      server as unknown as WebSocket,
      new MaterializationRoot(metrics),
      { sessionStore: store, sessionId: session.sessionId },
    );
    if (!restored) throw new Error("failed to restore materialization session");
    server.addEventListener("message", event => restored.handleMessage(event.data));
    return restored;
  }

  it("converts untouched call results into selective lazy exports", async () => {
    const metrics = new MaterializationMetrics();
    const { api, client, session, store } = await connectMaterialization(metrics);
    const first = api.open("first");
    const second = api.open("second");

    await flush();
    await session.__experimental_flushPersistence();
    const snapshot = session.__experimental_snapshot();
    expect(snapshot.positiveBases ?? []).toEqual([]);
    expect(snapshot.exports).toHaveLength(2);
    expect(snapshot.exports.every(entry => entry.id < 0 && !!entry.provenance)).toBe(true);

    await wakeMaterialization(client, session, store, metrics);
    expect(await first.identify()).toBe("first#3");
    expect(await first.identify()).toBe("first#3");
    expect(await second.identify()).toBe("second#4");
    expect(await second.identify()).toBe("second#4");
  });

  it("keeps independently materialized results distinct and disposes each once", async () => {
    const metrics = new MaterializationMetrics();
    const { api, client, session, store } = await connectMaterialization(metrics);
    const first = api.open("first");
    const second = api.open("second");

    await wakeMaterialization(client, session, store, metrics);
    expect(await first.identify()).toBe("first#3");
    expect(await second.identify()).toBe("second#4");

    first[Symbol.dispose]();
    await flush();
    expect(metrics.disposed.filter(name => name === "first#3")).toHaveLength(1);
    expect(metrics.disposed.filter(name => name === "second#4")).toHaveLength(0);
    expect(await second.identify()).toBe("second#4");

    second[Symbol.dispose]();
    await flush();
    expect(metrics.disposed.filter(name => name === "second#4")).toHaveLength(1);
  });

  it("does not materialize or replay a positive result released before persistence", async () => {
    const metrics = new MaterializationMetrics();
    const { api, client, session, store } = await connectMaterialization(metrics);
    const released = api.open("released");
    const retained = api.open("retained");
    released[Symbol.dispose]();
    await flush();

    await session.__experimental_flushPersistence();
    const snapshot = session.__experimental_snapshot();
    expect(snapshot.positiveBases ?? []).toEqual([]);
    expect(snapshot.exports).toHaveLength(1);
    expect(metrics.disposed.filter(name => name === "released#1")).toHaveLength(1);

    await wakeMaterialization(client, session, store, metrics);
    expect(await retained.identify()).toBe("retained#3");
    expect(await retained.identify()).toBe("retained#3");
    expect(metrics.calls).toBe(3);

    retained[Symbol.dispose]();
    await flush();
    expect(metrics.disposed.filter(name => name === "retained#3")).toHaveLength(1);
  });

  it("removes a materialized result released before hibernation and never replays it", async () => {
    const metrics = new MaterializationMetrics();
    const { api, client, session, store } = await connectMaterialization(metrics);
    const capability = api.open("released-after-materialization");

    await flush();
    await session.__experimental_flushPersistence();
    expect(session.__experimental_snapshot().exports).toHaveLength(1);

    capability[Symbol.dispose]();
    await flush();
    await session.__experimental_flushPersistence();
    expect(session.__experimental_snapshot().exports).toEqual([]);
    expect(metrics.disposed).toEqual(["released-after-materialization#1"]);

    await wakeMaterialization(client, session, store, metrics);
    expect(metrics.calls).toBe(1);
    expect(metrics.disposed).toEqual(["released-after-materialization#1"]);
  });

  it("persists no export or positive base when materialization rejects", async () => {
    const metrics = new MaterializationMetrics();
    const { api, session } = await connectMaterialization(metrics);
    const failure = api.fail("materialization rejected");

    await flush();
    await session.__experimental_flushPersistence();
    expect(await rpcRejectionMessage(failure)).toBe("materialization rejected");
    expect(session.__experimental_snapshot().exports).toEqual([]);
    expect(session.__experimental_snapshot().positiveBases ?? []).toEqual([]);
    expect(metrics.calls).toBe(1);
    expect(metrics.disposed).toEqual([]);
  });
});

// Regression coverage for the replay cleanup ported from aicolab-portal.
class ReplayCleanupRoot extends RpcTarget {
  callback?: RpcStub<LayeredParticipant>;
  disposedLeases = 0;
  claims = 0;

  child(): ReplayCleanupChild { return new ReplayCleanupChild(); }

  claim(callback: RpcStub<LayeredParticipant>): ReplayCleanupLease {
    this.claims++;
    this.callback = callback.dup();
    return new ReplayCleanupLease(() => this.disposedLeases++);
  }

  async notify(value: string): Promise<void> {
    await this.callback?.onMessage(value);
  }

  [Symbol.dispose](): void { this.callback?.[Symbol.dispose](); }
}

class ReplayCleanupChild extends RpcTarget {
  listen(_callback: RpcStub<LayeredParticipant>): void {}
}

class ReplayCleanupLease extends RpcTarget {
  constructor(private readonly onDispose: () => void) { super(); }
  ping(): string { return "alive"; }
  [Symbol.dispose](): void { this.onDispose(); }
}

async function connectReplayCleanup() {
  const store = new CountingSessionStore();
  const root = new ReplayCleanupRoot();
  const { client, server } = createFakeWebSocketPair();
  const session = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket, root, { sessionStore: store });
  if (!session) throw new Error("failed to create replay cleanup session");
  server.addEventListener("message", event => session.handleMessage(event.data));
  const api = newWebSocketRpcSession<ReplayCleanupRoot>(client as unknown as WebSocket);
  return { store, root, client, session, api };
}

async function restoreReplayCleanup(
    connection: Awaited<ReturnType<typeof connectReplayCleanup>>,
    transform?: (snapshot: ReturnType<HibernatableWebSocketSession["__experimental_snapshot"]>) => void) {
  const snapshot = structuredClone(connection.session.__experimental_snapshot());
  transform?.(snapshot);
  connection.store.snapshots.set(connection.session.sessionId, snapshot);
  const server = new FakeWebSocket();
  connection.client.connect(server);
  server.connect(connection.client);
  const root = new ReplayCleanupRoot();
  const session = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket, root,
    { sessionStore: connection.store, sessionId: connection.session.sessionId });
  if (session) server.addEventListener("message", event => session.handleMessage(event.data));
  return { root, session, server };
}

describe("hibernation replay cleanup", () => {
  it("prunes calls based on a released negative export and still wakes successfully", async () => {
    const connection = await connectReplayCleanup();
    try {
      const child = await connection.api.child();
      await child.listen(new LayeredParticipant());
      expect(connection.session.__experimental_snapshot().importReplays).toHaveLength(1);
      child[Symbol.dispose]();
      await flush();
      expect(connection.session.__experimental_snapshot().importReplays ?? []).toEqual([]);
      const restored = await restoreReplayCleanup(connection);
      expect(restored.session).toBeDefined();
      const fresh = await connection.api.child();
      await fresh.listen(new LayeredParticipant());
      fresh[Symbol.dispose]();
    } finally { connection.api[Symbol.dispose](); }
  });

  it("drops missing bases from old snapshots while retaining valid callback replays", async () => {
    const connection = await connectReplayCleanup();
    try {
      const callback = new LayeredParticipant();
      const lease = await connection.api.claim(callback);
      const restored = await restoreReplayCleanup(connection, snapshot => {
        snapshot.importReplays!.unshift({ expr: ["pipeline", -999, ["listen"], []] });
      });
      expect(restored.session).toBeDefined();
      expect(restored.session!.__experimental_snapshot().importReplays).toHaveLength(1);
      await connection.api.notify("after-wake");
      expect(callback.messages).toEqual(["after-wake"]);
      expect(await lease.ping()).toBe("alive");
      lease[Symbol.dispose]();
    } finally { connection.api[Symbol.dispose](); }
  });

  it("keeps an independently retained callback after all returned exports are released", async () => {
    const connection = await connectReplayCleanup();
    try {
      const callback = new LayeredParticipant();
      const lease = await connection.api.claim(callback);
      lease[Symbol.dispose]();
      await flush();
      const snapshot = connection.session.__experimental_snapshot();
      expect(snapshot.exports).toEqual([]);
      expect(snapshot.importReplays).toHaveLength(1);
      expect(snapshot.importReplays![0].producesExportIds?.length).toBeGreaterThan(0);
      const restored = await restoreReplayCleanup(connection);
      expect(restored.session).toBeDefined();
      await connection.api.notify("still-registered");
      expect(restored.root.claims).toBe(1);
      expect(callback.messages).toEqual(["still-registered"]);
    } finally { connection.api[Symbol.dispose](); }
  });

  it("disposes earlier replay results when a later replay aborts restoration", async () => {
    const connection = await connectReplayCleanup();
    try {
      const lease = await connection.api.claim(new LayeredParticipant());
      const restored = await restoreReplayCleanup(connection, snapshot => {
        // The root base exists, but an argument references a missing export.
        // This must fail AFTER the preceding valid claim was replayed.
        snapshot.importReplays!.push({
          expr: ["pipeline", 0, ["claim"], [["import", -999]]],
        });
      });
      expect(restored.session).toBeUndefined();
      await flush();
      expect(restored.root.claims).toBe(1);
      expect(restored.root.disposedLeases).toBe(1);
      expect(restored.server.closeCount).toBeGreaterThan(0);
      expect(connection.store.snapshots.has(connection.session.sessionId)).toBe(false);
      lease[Symbol.dispose]();
    } finally { connection.api[Symbol.dispose](); }
  });
});

// =======================================================================================
// Capabilities held inside Set / Map values
//
// Sets and Maps have no properties, so export provenance addresses their entries by iteration
// position (`containerPath` in the snapshot) rather than by property path.

class ContainerMetrics {
  readonly calls = new Map<string, number>();
  readonly disposed: string[] = [];
  count(method: string): number {
    return this.calls.get(method) ?? 0;
  }
}

class Token extends RpcTarget {
  #uses = 0;
  constructor(private readonly name: string, private readonly metrics: ContainerMetrics) {
    super();
  }
  identify(): string {
    return this.name;
  }
  use(): number {
    return ++this.#uses;
  }
  [Symbol.dispose](): void {
    this.metrics.disposed.push(this.name);
  }
}

class ContainerRoot extends RpcTarget {
  readonly topics = new Map<string, Set<any>>();

  constructor(private readonly metrics: ContainerMetrics) {
    super();
  }

  #called(method: string): void {
    this.metrics.calls.set(method, this.metrics.count(method) + 1);
  }

  #token(name: string): Token {
    return new Token(name, this.metrics);
  }

  #subscribe(topic: string, sink: any): Subscription {
    const held = sink.dup();
    let set = this.topics.get(topic);
    if (!set) {
      set = new Set();
      this.topics.set(topic, set);
    }
    set.add(held);
    return new Subscription(() => {
      if (set!.delete(held)) held[Symbol.dispose]();
    });
  }

  tokenSet(prefix: string): Set<Token> {
    this.#called("tokenSet");
    return new Set([this.#token(`${prefix}:a`), this.#token(`${prefix}:b`), this.#token(`${prefix}:c`)]);
  }

  /** Primitives and plain values ahead of the capabilities, so a position that
   *  counted only capabilities (or only exports) would land on the wrong entry. */
  mixedSet(): Set<unknown> {
    this.#called("mixedSet");
    return new Set<unknown>([
      "x", 7, null, this.#token("bare"), { deep: this.#token("in-object") },
      [1, this.#token("in-array")], new Date(5),
    ]);
  }

  tokenMap(): Map<unknown, Token> {
    this.#called("tokenMap");
    return new Map<unknown, Token>([
      ["first", this.#token("first")], [3, this.#token("three")], ["last", this.#token("last")],
    ]);
  }

  /** Keys that are not strings or numbers cannot be looked up by value on restore. */
  structuredKeyMap(): Map<unknown, unknown> {
    this.#called("structuredKeyMap");
    return new Map<unknown, unknown>([
      [{ id: 1 }, this.#token("object-key")],
      [[1, 2], { nested: this.#token("array-key") }],
      [new Date(9), this.#token("date-key")],
    ]);
  }

  capabilityKeyMap(): Map<unknown, unknown> {
    this.#called("capabilityKeyMap");
    return new Map<unknown, unknown>([
      [this.#token("key-0"), "label"],
      [this.#token("key-1"), this.#token("value-1")],
    ]);
  }

  deep(): unknown {
    this.#called("deep");
    return {
      plain: this.#token("plain"),
      groups: [
        "skip",
        new Map<string, unknown>([
          ["g0", new Set([this.#token("g0:a"), this.#token("g0:b")])],
          ["g1", { list: [new Set<unknown>(["pad", this.#token("g1:a")])] }],
        ]),
      ],
      index: new Set([new Map([["k", new Set([this.#token("set-map-set")])]])]),
    };
  }

  subscribeSet(sink: any): Set<Subscription> {
    this.#called("subscribeSet");
    return new Set([this.#subscribe("s0", sink), this.#subscribe("s1", sink), this.#subscribe("s2", sink)]);
  }

  subscribeMap(sink: any): Map<string, Subscription> {
    this.#called("subscribeMap");
    return new Map([["m0", this.#subscribe("m0", sink)], ["m1", this.#subscribe("m1", sink)]]);
  }

  /** Callbacks arriving INSIDE a Set / Map argument. */
  registerSinks(sinks: Set<any>, byTopic: Map<string, any>): void {
    this.#called("registerSinks");
    for (const sink of sinks) this.#subscribe("all", sink);
    for (const [topic, sink] of byTopic) this.#subscribe(topic, sink);
  }

  broadcastTopic(topic: string, value: string): void {
    for (const sub of this.topics.get(topic) ?? []) {
      sub.onUpdate(`${topic}:${value}`)[Symbol.dispose]();
    }
  }

  noContainers(): { handle: Token } {
    return { handle: this.#token("no-container") };
  }
}

async function connectContainers(codecOptions: LayeredCodecOptions | false = false) {
  const store = new CountingSessionStore();
  const metrics = new ContainerMetrics();
  const { client, server } = createFakeWebSocketPair();
  const session = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new ContainerRoot(metrics),
    { sessionStore: store, ...(codecOptions ? { codec: createCborCodec(codecOptions) } : {}) },
  );
  if (!session) throw new Error("failed to create container session");
  server.addEventListener("message", (event) => session.handleMessage(event.data));
  const api: any = newWebSocketRpcSession<any>(
    client as unknown as WebSocket, undefined,
    { ...(codecOptions ? { codec: createCborCodec(codecOptions) } : {}) });
  return { api, client, metrics, session: session as any, store, codecOptions };
}

type ContainerConnection = Awaited<ReturnType<typeof connectContainers>>;

/** Hibernate and wake the server half. Updates `connection.session` so a test can
 *  wake repeatedly. The snapshot goes through JSON, as real storage would. */
async function wakeContainers(
    connection: ContainerConnection,
    transformSnapshot?: (snapshot: any) => void) {
  const sessionId: string = connection.session.sessionId;
  const live = connection.session.__experimental_snapshot();
  const snapshot = connection.codecOptions
    ? structuredClone(live) : JSON.parse(JSON.stringify(live));
  transformSnapshot?.(snapshot);
  connection.store.snapshots.set(sessionId, snapshot);

  const server = new FakeWebSocket();
  connection.client.connect(server);
  server.connect(connection.client);
  const restored = await __experimental_newHibernatableWebSocketRpcSession(
    server as unknown as WebSocket,
    new ContainerRoot(connection.metrics),
    {
      sessionStore: connection.store,
      sessionId,
      ...(connection.codecOptions ? { codec: createCborCodec(connection.codecOptions) } : {}),
    },
  );
  if (!restored) throw new Error("failed to restore container session");
  server.addEventListener("message", (event) => restored.handleMessage(event.data));
  connection.session = restored;
  return snapshot;
}

function containerPaths(snapshot: any): unknown[] {
  return snapshot.exports.map((exp: any) => exp.provenance?.containerPath);
}

describe("capabilities inside Set and Map values survive a wake (lazy restoration)", () => {
  it("restores every element of a Set returned directly by a call", async () => {
    const connection = await connectContainers();
    const tokens = [...await connection.api.tokenSet("p")] as any[];
    expect(tokens).toHaveLength(3);
    expect(await tokens[1].use()).toBe(1);
    expect(await tokens[1].use()).toBe(2);

    const snapshot = await wakeContainers(connection);
    expect(snapshot.version).toBe(4);
    expect(containerPaths(snapshot)).toEqual([[["set", 0]], [["set", 1]], [["set", 2]]]);

    // Each handle reaches ITS OWN element of the re-created Set, in any order of use.
    expect(await tokens[2].identify()).toBe("p:c");
    expect(await tokens[0].identify()).toBe("p:a");
    expect(await tokens[1].identify()).toBe("p:b");
    // A fresh instance on the woken server, and a stable one across calls.
    expect(await tokens[1].use()).toBe(1);
    expect(await tokens[1].use()).toBe(2);
    // The whole family was rebuilt from ONE re-evaluation of the call.
    expect(connection.metrics.count("tokenSet")).toBe(2);
  });

  it("counts positions over every element, not just the capabilities", async () => {
    const connection = await connectContainers();
    const elements = [...await connection.api.mixedSet()] as any[];
    expect(elements.slice(0, 3)).toEqual(["x", 7, null]);

    const snapshot = await wakeContainers(connection);
    expect(containerPaths(snapshot)).toEqual([
      [["set", 3]], [["set", 4], "deep"], [["set", 5], 1],
    ]);
    expect(await elements[3].identify()).toBe("bare");
    expect(await elements[4].deep.identify()).toBe("in-object");
    expect(await elements[5][1].identify()).toBe("in-array");
    expect(connection.metrics.count("mixedSet")).toBe(2);
  });

  it("restores Map values under string and number keys", async () => {
    const connection = await connectContainers();
    const map = await connection.api.tokenMap() as Map<unknown, any>;
    expect([...map.keys()]).toEqual(["first", 3, "last"]);

    const snapshot = await wakeContainers(connection);
    expect(containerPaths(snapshot)).toEqual([
      [["mapValue", 0]], [["mapValue", 1]], [["mapValue", 2]],
    ]);
    expect(await map.get("last").identify()).toBe("last");
    expect(await map.get(3).identify()).toBe("three");
    expect(await map.get("first").identify()).toBe("first");
    expect(await map.get("first").use()).toBe(1);
  });

  it("restores Map values under object, array and Date keys", async () => {
    const connection = await connectContainers();
    const entries = [...await connection.api.structuredKeyMap()] as [unknown, any][];
    expect(entries[0][0]).toEqual({ id: 1 });
    expect(entries[1][0]).toEqual([1, 2]);

    await wakeContainers(connection);
    expect(await entries[2][1].identify()).toBe("date-key");
    expect(await entries[1][1].nested.identify()).toBe("array-key");
    expect(await entries[0][1].identify()).toBe("object-key");
  });

  it("restores capabilities used as Map keys, alongside capability values", async () => {
    const connection = await connectContainers();
    const entries = [...await connection.api.capabilityKeyMap()] as [any, any][];
    expect(entries[0][1]).toBe("label");

    const snapshot = await wakeContainers(connection);
    expect(containerPaths(snapshot)).toEqual([
      [["mapKey", 0]], [["mapKey", 1]], [["mapValue", 1]],
    ]);
    expect(await entries[1][1].identify()).toBe("value-1");
    expect(await entries[1][0].identify()).toBe("key-1");
    expect(await entries[0][0].identify()).toBe("key-0");
    expect(connection.metrics.count("capabilityKeyMap")).toBe(2);
  });

  it("navigates Sets and Maps nested in each other and in objects and arrays", async () => {
    const connection = await connectContainers();
    const result = await connection.api.deep();
    const groups = result.groups[1] as Map<string, any>;
    const g0 = [...groups.get("g0")] as any[];
    const g1 = [...groups.get("g1").list[0]] as any[];
    const innermost = [...[...[...result.index][0].values()][0]] as any[];

    const snapshot = await wakeContainers(connection);
    expect(containerPaths(snapshot)).toEqual([
      undefined,  // `plain` needs no container addressing and keeps its instruction form
      ["groups", 1, ["mapValue", 0], ["set", 0]],
      ["groups", 1, ["mapValue", 0], ["set", 1]],
      ["groups", 1, ["mapValue", 1], "list", 0, ["set", 1]],
      ["index", ["set", 0], ["mapValue", 0], ["set", 0]],
    ]);
    expect(snapshot.exports[0].provenance.instructions).toBeDefined();

    expect(await innermost[0].identify()).toBe("set-map-set");
    expect(await g1[1].identify()).toBe("g1:a");
    expect(await g0[1].identify()).toBe("g0:b");
    expect(await g0[0].identify()).toBe("g0:a");
    expect(await result.plain.identify()).toBe("plain");
    expect(connection.metrics.count("deep")).toBe(2);
  });

  it("keeps working across repeated hibernations", async () => {
    const connection = await connectContainers();
    const tokens = [...await connection.api.tokenSet("r")] as any[];
    const map = await connection.api.tokenMap() as Map<unknown, any>;

    for (let round = 0; round < 3; round++) {
      const snapshot = await wakeContainers(connection);
      expect(snapshot.version).toBe(4);
      expect(snapshot.exports).toHaveLength(6);
      expect(await tokens[2].identify()).toBe("r:c");
      expect(await tokens[0].use()).toBe(1);
      expect(await map.get(3).identify()).toBe("three");
    }
    // A wake with nothing used in between must not lose the handles either.
    await wakeContainers(connection);
    await wakeContainers(connection);
    expect(await tokens[1].identify()).toBe("r:b");
    expect(await map.get("last").identify()).toBe("last");
  });

  it("omits an entry released before hibernation and restores the rest by position", async () => {
    const connection = await connectContainers();
    const tokens = [...await connection.api.tokenSet("s")] as any[];
    tokens[0][Symbol.dispose]();
    await flush();
    expect(connection.metrics.disposed).toEqual(["s:a"]);

    const snapshot = await wakeContainers(connection);
    // Positions still refer to the ORIGINAL layout: the survivors are elements 1 and 2.
    expect(containerPaths(snapshot)).toEqual([[["set", 1]], [["set", 2]]]);
    expect(await tokens[1].identify()).toBe("s:b");
    expect(await tokens[2].identify()).toBe("s:c");
  });

  it("disposes each restored entry exactly once, when its own stub is released", async () => {
    const connection = await connectContainers();
    const tokens = [...await connection.api.tokenSet("d")] as any[];
    const map = await connection.api.tokenMap() as Map<unknown, any>;
    await wakeContainers(connection);
    expect(await tokens[0].identify()).toBe("d:a");
    expect(await map.get("first").identify()).toBe("first");
    await flush();
    const before = connection.metrics.disposed.length;

    tokens[1][Symbol.dispose]();
    await flush();
    expect(connection.metrics.disposed.slice(before)).toEqual(["d:b"]);
    expect(await tokens[0].use()).toBe(1);
    expect(await tokens[2].identify()).toBe("d:c");

    map.get(3)[Symbol.dispose]();
    await flush();
    expect(connection.metrics.disposed.slice(before)).toEqual(["d:b", "three"]);
    expect(await map.get("last").identify()).toBe("last");

    tokens[0][Symbol.dispose]();
    tokens[2][Symbol.dispose]();
    map.get("first")[Symbol.dispose]();
    map.get("last")[Symbol.dispose]();
    await flush();
    expect([...connection.metrics.disposed.slice(before)].sort()).toEqual(
      ["d:a", "d:b", "d:c", "first", "last", "three"]);
    expect(connection.session.__experimental_snapshot().exports).toEqual([]);
  });

  it("works with every wire codec", async () => {
    const configurations: Array<LayeredCodecOptions | false> = [
      false,
      { stateful: false, optimizeEnvelope: true, structuredClone: true },
      { stateful: true, optimizeEnvelope: false, structuredClone: true },
      DEFAULT_LAYERED_CODEC,
      { stateful: true, optimizeEnvelope: true, structuredClone: false },
      { stateful: false, optimizeEnvelope: false, structuredClone: false },
    ];
    for (const codec of configurations) {
      const connection = await connectContainers(codec);
      const tokens = [...await connection.api.tokenSet("c")] as any[];
      const result = await connection.api.deep();
      const g1 = [...(result.groups[1] as Map<string, any>).get("g1").list[0]] as any[];
      const keyed = [...await connection.api.capabilityKeyMap()] as [any, any][];

      const snapshot = await wakeContainers(connection);
      expect(snapshot.version).toBe(4);
      expect(await tokens[2].identify()).toBe("c:c");
      expect(await g1[1].identify()).toBe("g1:a");
      expect(await keyed[1][0].identify()).toBe("key-1");

      await wakeContainers(connection);
      expect(await tokens[0].identify()).toBe("c:a");
      expect(await keyed[1][1].use()).toBe(1);
    }
  });
});

describe("capability-capturing calls that return or receive Sets and Maps (eager replay)", () => {
  it("subscriptions returned in a Set keep pushing, and each is revocable on its own", async () => {
    const connection = await connectContainers();
    const sink = new RecordingSink();
    const subs = [...await connection.api.subscribeSet(sink)] as any[];
    for (const topic of ["s0", "s1", "s2"]) await connection.api.broadcastTopic(topic, "x");
    await flush();
    expect(sink.received).toEqual(["s0:x", "s1:x", "s2:x"]);

    const snapshot = await wakeContainers(connection);
    expect(snapshot.importReplays).toHaveLength(1);
    expect(snapshot.importReplays[0].producesExportIds).toHaveLength(3);

    for (const topic of ["s0", "s1", "s2"]) await connection.api.broadcastTopic(topic, "y");
    await flush();
    expect(sink.received.slice(3)).toEqual(["s0:y", "s1:y", "s2:y"]);
    expect(connection.metrics.count("subscribeSet")).toBe(2);
    expect(await subs[1].ping()).toBe(1);

    subs[1][Symbol.dispose]();
    await flush();
    for (const topic of ["s0", "s1", "s2"]) await connection.api.broadcastTopic(topic, "z");
    await flush();
    expect(sink.received.slice(6)).toEqual(["s0:z", "s2:z"]);
  });

  it("subscriptions returned as Map values keep pushing across two wakes", async () => {
    const connection = await connectContainers();
    const sink = new RecordingSink();
    const subs = await connection.api.subscribeMap(sink) as Map<string, any>;

    await wakeContainers(connection);
    await connection.api.broadcastTopic("m0", "a");
    await connection.api.broadcastTopic("m1", "a");
    await flush();
    expect(sink.received).toEqual(["m0:a", "m1:a"]);

    subs.get("m0")[Symbol.dispose]();
    await flush();
    await wakeContainers(connection);
    await connection.api.broadcastTopic("m0", "b");
    await connection.api.broadcastTopic("m1", "b");
    await flush();
    expect(sink.received.slice(2)).toEqual(["m1:b"]);
    expect(await subs.get("m1").ping()).toBe(1);
  });

  it("callbacks passed inside Set and Map arguments are re-registered after a wake", async () => {
    const connection = await connectContainers();
    const a = new RecordingSink();
    const b = new RecordingSink();
    const keyed = new RecordingSink();
    await connection.api.registerSinks(new Set([a, b]), new Map([["only", keyed]]));
    await connection.api.broadcastTopic("all", "1");
    await connection.api.broadcastTopic("only", "1");
    await flush();
    expect([a.received, b.received, keyed.received]).toEqual([["all:1"], ["all:1"], ["only:1"]]);

    const snapshot = await wakeContainers(connection);
    expect(snapshot.importReplays).toHaveLength(1);
    await connection.api.broadcastTopic("all", "2");
    await connection.api.broadcastTopic("only", "2");
    await flush();
    expect([a.received, b.received, keyed.received]).toEqual([
      ["all:1", "all:2"], ["all:1", "all:2"], ["only:1", "only:2"],
    ]);
    expect(connection.metrics.count("registerSinks")).toBe(2);
  });
});

describe("Set / Map provenance: snapshot format and boundaries", () => {
  it("leaves snapshots without container provenance at their existing version", async () => {
    const connection = await connectContainers();
    const result = await connection.api.noContainers();
    // Sets and Maps that carry no capabilities do not change the snapshot either.
    const released = [...await connection.api.structuredKeyMap()] as [unknown, any][];
    // Release every capability that call returned: nothing container-held is left exported.
    released[0][1][Symbol.dispose]();
    released[1][1].nested[Symbol.dispose]();
    released[2][1][Symbol.dispose]();
    await flush();

    const snapshot = await wakeContainers(connection);
    expect(snapshot.version).toBe(2);
    expect(containerPaths(snapshot)).toEqual([undefined]);
    expect(await result.handle.identify()).toBe("no-container");
  });

  it("produces a snapshot that survives JSON storage unchanged", async () => {
    const connection = await connectContainers();
    const result = await connection.api.deep();
    const live = connection.session.__experimental_snapshot();
    expect(JSON.parse(JSON.stringify(live))).toEqual(live);
    expect(result.plain).toBeDefined();
  });

  it("refuses a snapshot whose containerPath is malformed instead of binding something else", async () => {
    for (const bad of [[["bogus", 0]], [["set", -1]], [["set", 1.5]], [["set"]], [{ set: 0 }], "x"]) {
      const connection = await connectContainers();
      const tokens = [...await connection.api.tokenSet("m")] as any[];
      await wakeContainers(connection, (snapshot) => {
        snapshot.exports[0].provenance.containerPath = bad;
      });
      expect(await rpcRejectionMessage(tokens[0].identify())).toMatch(/containerPath/);
    }
  });

  it("fails the call, rather than reaching a neighbour, when the position no longer exists", async () => {
    const connection = await connectContainers();
    const tokens = [...await connection.api.tokenSet("o")] as any[];
    await wakeContainers(connection, (snapshot) => {
      snapshot.exports[0].provenance.containerPath = [["set", 9]];
      snapshot.exports[1].provenance.containerPath = [["mapValue", 1]];  // wrong container kind
    });
    expect(await rpcRejectionMessage(tokens[0].identify())).toBeDefined();
    expect(await rpcRejectionMessage(tokens[1].identify())).toBeDefined();
    expect(await tokens[2].identify()).toBe("o:c");
  });

  it("does not let a peer pipeline into a Set or Map entry over the wire", async () => {
    const connection = await connectContainers();
    // Positional addressing is internal to restoration; the public protocol is unchanged.
    expect(await rpcRejectionMessage(connection.api.tokenSet("w")[0].identify())).toBeDefined();
    expect(await rpcRejectionMessage(connection.api.tokenMap()[0][1].identify())).toBeDefined();
    expect(await rpcRejectionMessage(connection.api.tokenMap().first.identify())).toBeDefined();
    expect(await connection.api.tokenSet("w")[0]).toBeUndefined();
  });
});
