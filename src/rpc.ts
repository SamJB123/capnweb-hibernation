// Copyright (c) 2025 Cloudflare, Inc.
// Licensed under the MIT license found in the LICENSE.txt file or at:
//     https://opensource.org/license/mit

import {
  StubHook,
  RpcPayload,
  RpcStub,
  RpcPromise,
  PromiseStubHook,
  PropertyPath,
  ProvenancePath,
  ContainerEntryRef,
  hasContainerEntryRef,
  PayloadStubHook,
  ErrorStubHook,
  RpcTarget,
  unwrapStubAndPath,
  streamImpl,
  mapImpl,
  __experimental_debugStubHookIdentity,
} from "./core.js";
import { Devaluator, Evaluator, ExportId, ImportId, Exporter, Importer, serialize,
         EncodingLevel, RpcLimits, DEFAULT_LIMITS } from "./serialize.js";
import { __experimental_recordInputPath } from "./map.js";
import type {
  RpcSessionCodecState,
  RpcSessionExportProvenance,
  RpcSessionImportReplay,
  RpcSessionProvenanceSegment,
  RpcSessionSnapshot,
  RpcSessionSnapshotPositiveBase,
} from "./hibernation.js";

/**
 * Interface for a string-based RPC transport. This is the default transport type — no
 * `encodingLevel` field is needed. Messages are JSON strings. Implement this interface if the
 * built-in transports (e.g. for HTTP batch and WebSocket) don't meet your needs.
 */
export interface RpcTransport {
  /**
   * The encoding level this transport works with. For this interface it is always "string";
   * it may be omitted. (See `RpcTransportWithCustomEncoding` for the other levels.)
   */
  readonly encodingLevel?: "string";

  /**
   * Sends a message to the other end. May optionally return a promise; if the promise rejects,
   * the session is aborted.
   */
  send(message: string): void | Promise<void>;

  /**
   * Receives a message sent by the other end.
   *
   * If and when the transport becomes disconnected, this will reject. The thrown error will be
   * propagated to all outstanding calls and future calls on any stubs associated with the session.
   * If there are no outstanding calls (and none are made in the future), then the error does not
   * propagate anywhere -- this is considered a "clean" shutdown.
   */
  receive(): Promise<string>;

  /**
   * Indicates that the RPC system has suffered an error that prevents the session from continuing.
   * The transport should ideally try to send any queued messages if it can, and then close the
   * connection. (It's not strictly necessary to deliver queued messages, but the last message sent
   * before abort() is called is often an "abort" message, which communicates the error to the
   * peer, so if that is dropped, the peer may have less information about what happened.)
   */
  abort?(reason: any): void;
}

/**
 * Interface for a transport that receives partially encoded JS values instead of JSON strings.
 * The selected `encodingLevel` describes what the transport can assume about message values.
 */
export interface RpcTransportWithCustomEncoding {
  /**
   * The encoding level this transport works with.
   *
   * - "jsonCompatible": JSON-compatible JS value tree; transport handles final serialization.
   * - "jsonCompatibleWithBytes": Like "jsonCompatible" but Uint8Array values are left raw.
   * - "structuredClonable": Structured-clonable native values pass through where possible.
   */
  readonly encodingLevel: "jsonCompatible" | "jsonCompatibleWithBytes" | "structuredClonable";

  /**
   * Encodes and sends a message to the other end. Returns the encoded byte size if known.
   * If the size is unavailable, return void; Cap'n Web will estimate stream message sizes for
   * flow control. Send errors should be propagated via `receive()` rejecting.
   */
  send(message: unknown): number | void;

  /**
   * Receives and decodes a message sent by the other end.
   *
   * If and when the transport becomes disconnected, this will reject. The thrown error will be
   * propagated to all outstanding calls and future calls on any stubs associated with the session.
   * If there are no outstanding calls (and none are made in the future), then the error does not
   * propagate anywhere -- this is considered a "clean" shutdown.
   */
  receive(): Promise<unknown>;

  /**
   * Indicates that the RPC system has suffered an error that prevents the session from continuing.
   * The transport should ideally try to send any queued messages if it can, and then close the
   * connection. (It's not strictly necessary to deliver queued messages, but the last message sent
   * before abort() is called is often an "abort" message, which communicates the error to the
   * peer, so if that is dropped, the peer may have less information about what happened.)
   */
  abort?(reason: any): void;

  /**
   * OPTIONAL (hibernation fork). A transport with per-session accumulated state (e.g. a codec
   * transport wrapping a stateful CBOR codec) implements these so its state rides inside the
   * session's hibernation snapshot and survives a wake in sync with the peer. `snapshotState`
   * returning undefined means "nothing to snapshot" (the snapshot stays at version 2).
   * `restoreState` must throw if the snapshotted state is not compatible with this transport
   * (e.g. codec id mismatch).
   */
  snapshotState?(): RpcSessionCodecState | undefined;
  restoreState?(state: RpcSessionCodecState): void;
}

/** Any supported transport type. */
export type AnyRpcTransport = RpcTransport | RpcTransportWithCustomEncoding;

const ESTIMATED_OBJECT_OVERHEAD = 16;
const ESTIMATED_ENTRY_OVERHEAD = 8;
const ESTIMATED_BINARY_OVERHEAD = 16;
const MAX_ESTIMATE_DEPTH = 64;

function estimateStringSize(value: string): number {
  // Bias high. UTF-8 uses up to 3 bytes for BMP code points, and surrogate pairs are 4 bytes for
  // 2 UTF-16 code units.
  return 2 + value.length * 3;
}

function estimateEncodedSize(value: unknown, seen?: WeakSet<object>, depth: number = 0): number {
  if (depth >= MAX_ESTIMATE_DEPTH) return ESTIMATED_ENTRY_OVERHEAD;

  switch (typeof value) {
    case "string":
      return estimateStringSize(value);
    case "number":
      return 16;
    case "bigint":
      return 16;
    case "boolean":
      return 8;
    case "undefined":
      return 16;
    case "object": {
      if (value === null) return 8;
      if (ArrayBuffer.isView(value)) return ESTIMATED_BINARY_OVERHEAD + value.byteLength;
      if (value instanceof ArrayBuffer) return ESTIMATED_BINARY_OVERHEAD + value.byteLength;
      if (typeof Blob !== "undefined" && value instanceof Blob) {
        return ESTIMATED_BINARY_OVERHEAD + value.size;
      }
      if (value instanceof Date) return 16;
      if (value instanceof RegExp) {
        return ESTIMATED_OBJECT_OVERHEAD + estimateStringSize(value.source) +
            estimateStringSize(value.flags);
      }

      // `seen` is only ever added to, never removed, so it dedupes by object identity across the
      // entire traversal rather than just along the current path. This is intentional: it keeps the
      // estimate safe against cyclic graphs (which would otherwise recurse forever). The trade-off
      // is that a value reachable via two different paths (shared but acyclic) is counted in full
      // the first time and only as ESTIMATED_ENTRY_OVERHEAD afterward, so shared substructure
      // under-counts slightly. That's acceptable here — this is a flow-control estimate, not an
      // exact serialized size, and it otherwise biases high.
      seen ??= new WeakSet();
      if (seen.has(value)) return ESTIMATED_ENTRY_OVERHEAD;
      seen.add(value);

      if (value instanceof Array) {
        let size = ESTIMATED_OBJECT_OVERHEAD;
        for (let item of value) {
          size += ESTIMATED_ENTRY_OVERHEAD + estimateEncodedSize(item, seen, depth + 1);
        }
        return size;
      }

      if (value instanceof Error) {
        let size = ESTIMATED_OBJECT_OVERHEAD + estimateStringSize(value.name) +
            estimateStringSize(value.message) + estimateStringSize(value.stack ?? "");
        for (let key of Object.keys(value)) {
          size += ESTIMATED_ENTRY_OVERHEAD + estimateStringSize(key) +
              estimateEncodedSize((value as any)[key], seen, depth + 1);
        }
        return size;
      }

      let size = ESTIMATED_OBJECT_OVERHEAD;
      for (let key of Object.keys(value)) {
        size += ESTIMATED_ENTRY_OVERHEAD + estimateStringSize(key) +
            estimateEncodedSize((value as Record<string, unknown>)[key], seen, depth + 1);
      }
      return size;
    }
    default:
      return 16;
  }
}

// Entry on the exports table.
type ExportTableEntry = {
  hook?: StubHook,
  refcount: number,
  provenance?: RpcSessionExportProvenance,
  // Transient origin expression for positive exports. This is not snapshotted, but it is used
  // while resolving a positive export so any negative exports found in its result can inherit
  // provenance from the originating call.
  sourceExpr?: unknown,
  pull?: Promise<void>,

  // If true, the export should be automatically released (with refcount 1) after its "resolve"
  // or "reject" message is sent. This is set for exports created by ["stream"] messages.
  autoRelease?: boolean,

  // If this export was created by a ["pipe"] message, this holds the ReadableStream end of the
  // pipe. It is consumed (and set to undefined) when a ["readable", importId] expression
  // references this export.
  pipeReadable?: ReadableStream,

  // For a positive export created by a ["push"] whose call captured an imported
  // capability: a reference to the importReplay record recorded for that call.
  // When the call's result resolves, the export id of EVERY returned capability
  // (bare or nested, however many) is appended to this record's
  // `producesExportIds` so that, on restore, the replay re-evaluates the call
  // once and binds each of those exports from the single result instead of
  // disposing it. Transient (not snapshotted) — the link only needs to survive
  // until the result resolves and the ids are captured.
  replayRecord?: RpcSessionImportReplay,
};

// A callback registered with onRpcBroken() on an unresolved import. `index` is its slot in
// `session.onBrokenCallbacks`, kept so that the import owning the registration can delete it.
type OnBrokenRegistration = {callback: (error: any) => void, index: number};

// Entry on the imports table.
class ImportTableEntry {
  // `pulling` is true if the peer will resolve this import without being sent a "pull" message.
  constructor(public session: RpcSessionImpl, public importId: number,
              private pulling: boolean) {}

  public localRefcount: number = 0;
  public remoteRefcount: number = 1;

  private activePull?: PromiseWithResolvers<void>;
  public resolution?: StubHook;

  // List of registrations in session.onBrokenCallbacks which are callbacks registered on this
  // import. Initialized on first use (so `undefined` is the same as an empty list).
  private onBrokenRegistrations?: OnBrokenRegistration[];

  resolve(resolution: StubHook) {
    // TODO: Need embargo handling here? PayloadStubHook needs to be wrapped in a
    // PromiseStubHook awaiting the embargo I suppose. Previous notes on embargoes:
    // - Resolve message specifies last call that was received before the resolve. The introducer is
    //   responsible for any embargoes up to that point.
    // - Any further calls forwarded by the introducer after that point MUST immediately resolve to
    //   a forwarded call. The caller is responsible for ensuring the last of these is handed off
    //   before direct calls can be delivered.

    if (this.localRefcount == 0) {
      // Already disposed (canceled), so ignore the resolution and don't send a redundant release.
      resolution.dispose();
      return;
    }

    this.resolution = resolution;
    this.sendRelease();

    if (this.onBrokenRegistrations) {
      // Delete all our callback registrations from this session and re-register them on the
      // target stub.
      for (let {callback, index} of this.onBrokenRegistrations) {
        let endIndex = this.session.onBrokenCallbacks.length;
        resolution.onBroken(callback);
        let moved = this.session.onBrokenCallbacks[endIndex];
        if (moved?.callback === callback) {
          // Oh, calling onBroken() just registered the callback back on this connection again.
          // But when the connection dies, we want all the callbacks to be called in the order in
          // which they were registered. So we don't want this one pushed to the back of the line
          // here. So, let's move the newly-added registration into the original's slot, updating
          // its index so that its new owner can still unregister it.
          // TODO: This is quite hacky, think about whether this is really the right answer.
          moved.index = index;
          this.session.onBrokenCallbacks[index] = moved;
          delete this.session.onBrokenCallbacks[endIndex];
        } else {
          // The callback is now registered elsewhere, so delete it from our session.
          delete this.session.onBrokenCallbacks[index];
        }
      }
      this.onBrokenRegistrations = undefined;
    }

    if (this.activePull) {
      this.activePull.resolve();
      this.activePull = undefined;
    }
  }

  async awaitResolution(): Promise<RpcPayload> {
    if (!this.activePull) {
      if (!this.pulling) this.session.sendPull(this.importId);
      this.activePull = Promise.withResolvers<void>();
    }
    await this.activePull.promise;
    return this.resolution!.pull();
  }

  dispose() {
    if (this.resolution) {
      this.resolution.dispose();
    } else {
      // No stub can observe this import anymore. Unregister its callbacks, or the session would
      // retain them and call them when it ends. (Unless it is ending right now: then they are
      // still owed a call.)
      if (this.onBrokenRegistrations && !this.session.aborting) {
        for (let {index} of this.onBrokenRegistrations) {
          delete this.session.onBrokenCallbacks[index];
        }
      }
      this.abort(new Error("RPC was canceled because the RpcPromise was disposed."));
      this.sendRelease();
    }
  }

  abort(error: any) {
    if (!this.resolution) {
      this.resolution = new ErrorStubHook(error);

      if (this.activePull) {
        this.activePull.reject(error);
        this.activePull = undefined;
      }

      // Either the RpcSession itself has called all our callbacks or dispose() has unregistered
      // them, so we don't need to track the registrations anymore.
      this.onBrokenRegistrations = undefined;
    }
  }

  onBroken(callback: (error: any) => void): void {
    if (this.resolution) {
      this.resolution.onBroken(callback);
    } else {
      let registration = {callback, index: this.session.onBrokenCallbacks.length};
      this.session.onBrokenCallbacks.push(registration);

      if (!this.onBrokenRegistrations) this.onBrokenRegistrations = [];
      this.onBrokenRegistrations.push(registration);
    }
  }

  private sendRelease() {
    if (this.remoteRefcount > 0) {
      this.session.sendRelease(this.importId, this.remoteRefcount);
      this.remoteRefcount = 0;
    }
  }

  __experimental_debugState() {
    return {
      id: this.importId,
      localRefcount: this.localRefcount,
      remoteRefcount: this.remoteRefcount,
      hasResolution: !!this.resolution,
      resolutionType: this.resolution?.constructor?.name ?? null,
      hasActivePull: !!this.activePull,
    };
  }
};

class RpcImportHook extends StubHook {
  public entry?: ImportTableEntry;  // undefined when we're disposed

  // `pulling` is true if we already expect that this import is going to be resolved later, and
  // null if this import is not allowed to be pulled (i.e. it's a stub not a promise).
  constructor(public isPromise: boolean, entry: ImportTableEntry) {
    super();
    ++entry.localRefcount;
    this.entry = entry;
  }

  collectPath(path: PropertyPath): RpcImportHook {
    return this;
  }

  getEntry(): ImportTableEntry {
    if (this.entry) {
      return this.entry;
    } else {
      // Shouldn't get here in practice since the holding stub should have replaced the hook when
      // disposed.
      throw new Error("This RpcImportHook was already disposed.");
    }
  }

  // Like getEntry(), but for use in methods that take ownership of args or captures: if the
  // entry is gone, there is no callee left to consume them, so dispose them before throwing.
  private getEntryTakingOwnership(disposeOwned: () => void): ImportTableEntry {
    try {
      return this.getEntry();
    } catch (err) {
      disposeOwned();
      throw err;
    }
  }

  // -------------------------------------------------------------------------------------
  // implements StubHook

  call(path: PropertyPath, args: RpcPayload): StubHook {
    let entry = this.getEntryTakingOwnership(() => args.dispose());
    if (entry.resolution) {
      return entry.resolution.call(path, args);
    } else {
      return entry.session.sendCall(entry.importId, path, args);
    }
  }

  stream(path: PropertyPath, args: RpcPayload): {promise: Promise<void>, size?: number} {
    let entry = this.getEntryTakingOwnership(() => args.dispose());
    if (entry.resolution) {
      return entry.resolution.stream(path, args);
    } else {
      return entry.session.sendStream(entry.importId, path, args);
    }
  }

  oneway(path: PropertyPath, args: RpcPayload): void {
    let entry = this.getEntryTakingOwnership(() => args.dispose());
    if (entry.resolution) {
      // Already resolved (locally or to another hook): no wire message of our own to send.
      entry.resolution.oneway(path, args);
    } else {
      entry.session.sendOneway(entry.importId, path, args);
    }
  }

  map(path: PropertyPath, captures: StubHook[], instructions: unknown[]): StubHook {
    let entry = this.getEntryTakingOwnership(() => {
      for (let cap of captures) {
        cap.dispose();
      }
    });
    if (entry.resolution) {
      return entry.resolution.map(path, captures, instructions);
    } else {
      return entry.session.sendMap(entry.importId, path, captures, instructions);
    }
  }

  get(path: PropertyPath): StubHook {
    let entry = this.getEntry();
    if (entry.resolution) {
      return entry.resolution.get(path);
    } else if (hasContainerEntryRef(path)) {
      // Internal Set/Map addressing (hibernation provenance) has no wire representation.
      return new ErrorStubHook(new Error(
          "Can't address a Set or Map entry of a value held by the remote peer."));
    } else {
      return entry.session.sendCall(entry.importId, path);
    }
  }

  dup(): RpcImportHook {
    return new RpcImportHook(false, this.getEntry());
  }

  pull(): RpcPayload | Promise<RpcPayload> {
    let entry = this.getEntry();

    if (!this.isPromise) {
      throw new Error("Can't pull this hook because it's not a promise hook.");
    }

    if (entry.resolution) {
      return entry.resolution.pull();
    }

    return entry.awaitResolution();
  }

  ignoreUnhandledRejections(): void {
    // We don't actually have to do anything here because this method only has to ignore rejections
    // if pull() is *not* called, and if pull() is not called then we won't generate any rejections
    // anyway.
  }

  dispose(): void {
    let entry = this.entry;
    this.entry = undefined;
    if (entry) {
      if (--entry.localRefcount === 0) {
        entry.dispose();
      }
    }
  }

  onBroken(callback: (error: any) => void): void {
    if (this.entry) {
      this.entry.onBroken(callback);
    }
  }

  __experimental_debugIdentity() {
    return {
      hookType: this.constructor?.name ?? null,
      isPromise: this.isPromise,
      entry: this.entry?.__experimental_debugState() ?? null,
    };
  }
}

export function __experimental_getImportIdForRpcValue(value: unknown): number | undefined {
  if (!(value instanceof RpcStub) && !(value instanceof RpcPromise)) {
    return undefined;
  }

  const { hook, pathIfPromise } = unwrapStubAndPath(value);
  if (pathIfPromise && pathIfPromise.length > 0) {
    return undefined;
  }
  if (!(hook instanceof RpcImportHook)) {
    return undefined;
  }

  return hook.getEntry().importId;
}

class RpcMainHook extends RpcImportHook {
  private session?: RpcSessionImpl;

  constructor(entry: ImportTableEntry) {
    super(false, entry);
    this.session = entry.session;
  }

  dispose(): void {
    if (this.session) {
      let session = this.session;
      this.session = undefined;
      session.shutdown();
    }
  }
}

/**
 * Options to customize behavior of an RPC session. All functions which start a session should
 * optionally accept this.
 */
export type RpcSessionOptions = {
  /**
   * If provided, this function will be called whenever an `Error` object is serialized (for any
   * reason, not just because it was thrown). This can be used to log errors, and also to redact
   * them.
   *
   * If `onSendError` returns an Error object, than object will be substituted in place of the
   * original. If it has a stack property, the stack will be sent to the client.
   *
   * If `onSendError` doesn't return anything (or is not provided at all), the default behavior is
   * to serialize the error with the stack omitted.
   */
  onSendError?: (error: Error) => Error | void;

  /**
   * EXPERIMENTAL: Restore a session from a previously-captured snapshot.
   */
  __experimental_restoreSnapshot?: RpcSessionSnapshot;

  /**
   * EXPERIMENTAL: Low-level trace hook for observing session message flow.
   */
  __experimental_trace?: (event: RpcTraceEvent) => void;

  /**
   * Overrides for the resource limits enforced while deserializing messages from the peer. Any
   * field left unset falls back to `DEFAULT_LIMITS`. These guard against resource-exhaustion
   * attacks from untrusted peers; see `RpcLimits` for the meaning and defaults of each field.
   *
   * Limits are a purely local, receiver-side decision -- the protocol has no negotiation step, so
   * the peer never learns these values. A message that exceeds a limit is rejected, aborting the
   * session.
   */
  limits?: Partial<RpcLimits>;
};

export type RpcTraceEvent = {
  source: "rpc";
  phase: string;
  detail?: Record<string, unknown>;
};

export type RpcSessionDebugState = {
  nextExportId: number;
  abortReason: string | null;
  pullCount: number;
  exports: Array<{
    id: number;
    refcount: number;
    hasHook: boolean;
    hookType: string | null;
    hookIdentity: Record<string, unknown> | null;
    provenance: RpcSessionExportProvenance | null;
    hasPull: boolean;
    autoRelease: boolean;
    hasPipeReadable: boolean;
  }>;
  imports: Array<{
    id: number;
    localRefcount: number;
    remoteRefcount: number;
    hasResolution: boolean;
    resolutionType: string | null;
    hasActivePull: boolean;
  }>;
};

function cloneRpcExpr<T>(value: T): T {
  // At non-"string" encoding levels the expression may contain native values (BigInt, Date,
  // ArrayBuffer, ...) that a JSON round-trip cannot represent.
  if (typeof structuredClone === "function") {
    return structuredClone(value);
  }
  return JSON.parse(JSON.stringify(value));
}

// Converts a provenance path to and from its snapshot (JSON) form. See ContainerEntryRef.
function encodeContainerPath(path: ProvenancePath): RpcSessionProvenanceSegment[] {
  return path.map((part): RpcSessionProvenanceSegment => {
    if (part instanceof ContainerEntryRef) {
      return [part.part === "element" ? "set" : part.part === "key" ? "mapKey" : "mapValue",
              part.index];
    }
    return part;
  });
}

function decodeContainerPath(segments: unknown): ProvenancePath {
  if (!(segments instanceof Array)) {
    throw new TypeError("Invalid snapshot: export provenance containerPath must be an array.");
  }
  return segments.map((segment: unknown): string | number | ContainerEntryRef => {
    if (typeof segment === "string" || typeof segment === "number") {
      return segment;
    }
    if (segment instanceof Array && segment.length === 2 &&
        Number.isInteger(segment[1]) && segment[1] >= 0) {
      switch (segment[0]) {
        case "set": return new ContainerEntryRef(segment[1], "element");
        case "mapKey": return new ContainerEntryRef(segment[1], "key");
        case "mapValue": return new ContainerEntryRef(segment[1], "value");
      }
    }
    throw new TypeError("Invalid snapshot: unrecognized export provenance containerPath segment.");
  });
}

function cloneImportReplay(replay: RpcSessionImportReplay): RpcSessionImportReplay {
  return {
    expr: cloneRpcExpr(replay.expr),
    ...(replay.producesExportIds ? { producesExportIds: [...replay.producesExportIds] } : {}),
  };
}

class RpcSessionImpl implements Importer, Exporter {
  private exports: Array<ExportTableEntry> = [];
  private reverseExports: Map<StubHook, ExportId> = new Map();
  private imports: Array<ImportTableEntry> = [];
  private importReplays: RpcSessionImportReplay[] = [];
  // For every positive (call-result) export referenced as a pipeline base by a replay
  // expression: the push expression that created it. Kept in a separate map because the export
  // table entry may be released (peer got its resolution) long before a snapshot is taken, while
  // the replay still needs the base re-established on restore.
  private replayBaseExprs: Map<number, unknown> = new Map();
  private abortReason?: any;
  private cancelReadLoop?: (error: any) => void;

  // We assign positive numbers to imports we initiate, and negative numbers to exports we
  // initiate. So the next import ID is just `imports.length`, but the next export ID needs
  // to be tracked explicitly.
  private nextExportId = -1;

  // If set, call this when all incoming calls are complete.
  private onBatchDone?: Omit<PromiseWithResolvers<void>, "promise">;

  // How many promises is our peer expecting us to resolve?
  private pullCount = 0;
  private currentNegativeExportProvenanceExpr?: unknown;
  // Existing positive export id of the call result currently being devaluated.
  // Persisted on returned negative exports so lazy restoration can rebind all
  // still-live siblings from that exact invocation in one evaluation.
  private currentNegativeExportProducerId?: ExportId;
  // While resolving a replay-recorded call's result, the replay record being
  // populated. Every negative export created during that resolve (each returned
  // capability, however deeply nested) records its id here, so restore knows the
  // full set to re-bind. Sibling of `currentNegativeExportProvenanceExpr`.
  private currentResolveReplay?: RpcSessionImportReplay;

  // Sparse array of onBrokenCallback registrations, in the order they were registered. Items may
  // be deleted from the middle (hence leaving the array sparse).
  onBrokenCallbacks: OnBrokenRegistration[] = [];

  // Set once abort() begins. From then on the callbacks above are all going to be called, so
  // disposing an import no longer unregisters its callbacks.
  aborting = false;

  // Encoding level from the transport (defaults to "string")
  private encodingLevel: EncodingLevel;

  // Resource limits enforced on incoming messages, resolved once from the defaults plus any
  // per-session overrides.
  private limits: RpcLimits;

  constructor(private transport: AnyRpcTransport, mainHook: StubHook,
      private options: RpcSessionOptions) {
    // `RpcTransport` has no `encodingLevel` field, so its presence is what marks a custom-encoding
    // transport. Read it defensively: treat a present-but-`undefined` value (e.g. an uninitialized
    // class field) as the default string level rather than mis-routing it down the custom-encoding
    // path, and reject any other unrecognized value (e.g. a stale pre-rename level name) loudly
    // instead of silently corrupting the wire.
    let level: EncodingLevel = "string";
    if ('encodingLevel' in transport) {
      let raw = transport.encodingLevel as unknown;
      if (raw !== undefined) {
        if (raw !== "string" && raw !== "jsonCompatible" &&
            raw !== "jsonCompatibleWithBytes" && raw !== "structuredClonable") {
          throw new TypeError(`Unknown transport encodingLevel: ${String(raw)}`);
        }
        level = raw;
      }
    }
    this.encodingLevel = level;

    this.limits = { ...DEFAULT_LIMITS, ...options.limits };

    // Export zero is automatically the bootstrap object.
    this.exports.push({hook: mainHook, refcount: 1});

    // Import zero is the other side's bootstrap object.
    this.imports.push(new ImportTableEntry(this, 0, false));

    const snapshot = options.__experimental_restoreSnapshot;
    if (snapshot) {
      try {
        this.restoreFromSnapshot(snapshot);
      } catch (err) {
        // Earlier replays may already have dispatched application calls. Dispose
        // their export hooks, including pending results, before abandoning this
        // half-built session. Otherwise registrations can survive a failed wake.
        this.abort(err, false);
        throw err;
      }
    }

    this.readLoop().catch(err => this.abort(err));
  }

  private trace(phase: string, detail?: Record<string, unknown>) {
    try {
      this.options.__experimental_trace?.({
        source: "rpc",
        phase,
        ...(detail ? { detail } : {}),
      });
    } catch (_err) {
      // Ignore trace hook failures.
    }
  }

  // For a newly-recorded replay, remember how to re-create every positive (call-result) export
  // its expression references — transitively, since a base's own source expression may itself
  // pipeline off an earlier call result. Positive exports are dropped from snapshots (they're
  // normally transient), so a replay that pipelines off one needs the base's originating
  // expression re-evaluated on restore before the replay can run.
  private recordReplayBaseExprs(expr: unknown) {
    let ids = new Set<number>();
    collectPositiveExportBaseIds(expr, ids);
    for (let id of ids) {
      if (this.replayBaseExprs.has(id)) continue;
      let src = this.exports[id]?.sourceExpr;
      if (src === undefined) {
        // No originating expression (e.g. a pipe export) — the base can't be re-established on
        // restore. Leave a trace; the replay will fail on wake exactly as it did before this
        // mechanism existed.
        this.trace("recordReplayBaseExprs.unrestorable", { exportId: id });
        continue;
      }
      this.replayBaseExprs.set(id, src);
      this.recordReplayBaseExprs(src);
    }
  }

  private evaluateWithCurrentProvenance(expr: unknown): RpcPayload {
    const previousExpr = this.currentNegativeExportProvenanceExpr;
    this.currentNegativeExportProvenanceExpr = expr;
    try {
      return new Evaluator(this, this.encodingLevel).evaluate(expr);
    } finally {
      this.currentNegativeExportProvenanceExpr = previousExpr;
    }
  }

  // Should only be called once immediately after construction.
  getMainImport(): RpcImportHook {
    return new RpcMainHook(this.imports[0]);
  }

  shutdown(): void {
    // TODO(someday): Should we add some sort of "clean shutdown" mechanism? This gets the job
    //   done just fine for the moment.
    this.abort(new Error("RPC session was shut down by disposing the main stub"), false);
  }

  // Builds the provenance for a new negative export found at `path` inside the result of the
  // call currently being resolved (`currentNegativeExportProvenanceExpr`).
  private makeNegativeExportProvenance(path: ProvenancePath | undefined): RpcSessionExportProvenance {
    let origin = {
      expr: cloneRpcExpr(this.currentNegativeExportProvenanceExpr),
      ...(this.currentNegativeExportProducerId !== undefined ? {
        producerExportId: this.currentNegativeExportProducerId,
      } : {}),
    };
    if (path && hasContainerEntryRef(path)) {
      // The capability sits inside a Set or Map, which map instructions cannot navigate.
      return { ...origin, containerPath: encodeContainerPath(path) };
    }
    let mapProgram = __experimental_recordInputPath(<PropertyPath>(path ?? []));
    return {
      ...origin,
      captures: mapProgram.captures,
      instructions: mapProgram.instructions,
    };
  }

  exportStub(hook: StubHook, path?: ProvenancePath): ExportId {
    if (this.abortReason) throw this.abortReason;

    let existingExportId = this.reverseExports.get(hook);
    if (existingExportId !== undefined) {
      ++this.exports[existingExportId].refcount;
      this.trace("exportStub.reuse", { exportId: existingExportId, refcount: this.exports[existingExportId].refcount });
      return existingExportId;
    } else {
      let exportId = this.nextExportId--;
      this.exports[exportId] = {
        hook,
        refcount: 1,
        ...(this.currentNegativeExportProvenanceExpr !== undefined ? {
          provenance: this.makeNegativeExportProvenance(path),
        } : {}),
      };
      this.reverseExports.set(hook, exportId);
      if (this.currentResolveReplay) {
        (this.currentResolveReplay.producesExportIds ??= []).push(exportId);
      }
      this.trace("exportStub.new", { exportId, hookType: hook.constructor?.name ?? null });
      // TODO: Use onBroken().
      return exportId;
    }
  }

  exportPromise(hook: StubHook, path?: ProvenancePath): ExportId {
    if (this.abortReason) throw this.abortReason;

    // Promises always use a new ID because otherwise the recipient could miss the resolution.
    let exportId = this.nextExportId--;
    this.exports[exportId] = {
      hook,
      refcount: 1,
      ...(this.currentNegativeExportProvenanceExpr !== undefined ? {
        provenance: this.makeNegativeExportProvenance(path),
      } : {}),
    };
    this.reverseExports.set(hook, exportId);
    if (this.currentResolveReplay) {
      (this.currentResolveReplay.producesExportIds ??= []).push(exportId);
    }
    this.trace("exportPromise.new", { exportId, hookType: hook.constructor?.name ?? null });

    // Automatically start resolving any promises we send.
    this.ensureResolvingExport(exportId);
    return exportId;
  }

  unexport(ids: Array<ExportId>): void {
    for (let id of ids) {
      this.releaseExport(id, 1);
    }
  }

  private releaseExport(exportId: ExportId, refcount: number) {
    let entry = this.exports[exportId];
    if (!entry) {
      this.trace("releaseExport.missing", { exportId, refcount });
      return;
    }
    if (entry.refcount < refcount) {
      throw new Error(`refcount would go negative: ${entry.refcount} < ${refcount}`);
    }
    entry.refcount -= refcount;
    this.trace("releaseExport", { exportId, refcount, remainingRefcount: entry.refcount });
    if (entry.refcount === 0) {
      delete this.exports[exportId];
      if (entry.hook) {
        this.reverseExports.delete(entry.hook);
        entry.hook.dispose();
      }
      // A released negative export cannot serve as a replay base on the next
      // wake. Positive call-result bases have separate reconstruction metadata.
      // Do not prune by producesExportIds: a call may retain a callback
      // independently of every returned handle, even after those handles die.
      if (exportId < 0 && this.importReplays.length > 0) {
        const before = this.importReplays.length;
        this.importReplays = this.importReplays.filter(
          replay => pipelineBaseId(replay.expr) !== exportId);
        if (this.importReplays.length !== before) {
          this.trace("releaseExport.pruneImportReplays", {
            exportId,
            pruned: before - this.importReplays.length,
          });
        }
      }
    }
  }

  private replacePositiveExport(exportId: ExportId, entry: ExportTableEntry) {
    if (exportId < 0) {
      throw new Error(`Positive export slot expected, got ${exportId}`);
    }

    let previous = this.exports[exportId];
    if (previous?.hook) {
      this.reverseExports.delete(previous.hook);
      previous.hook.dispose();
    }

    this.exports[exportId] = entry;
  }

  onSendError(error: Error): Error | void {
    if (this.options.onSendError) {
      return this.options.onSendError(error);
    }
  }

  private ensureResolvingExport(exportId: ExportId) {
    let exp = this.exports[exportId];
    if (!exp) {
      this.trace("ensureResolvingExport.missing", { exportId });
      return;
    }
    if (!exp.pull) {
      this.trace("ensureResolvingExport.start", {
        exportId,
        hasHook: !!exp.hook,
        hasProvenance: !!exp.provenance,
      });
      let resolve = async () => {
        let hook = this.getOrRestoreExportHook(exportId);
        this.trace("ensureResolvingExport.hookReady", {
          exportId,
          hookType: hook.constructor?.name ?? null,
        });
        for (;;) {
          let payload = await hook.pull();
          if (payload.value instanceof RpcStub) {
            let {hook: inner, pathIfPromise} = unwrapStubAndPath(payload.value);
            if (pathIfPromise && pathIfPromise.length == 0) {
              if (this.getImport(hook) === undefined) {
                // Optimization: The resolution is just another promise, and it is not a promise
                // pointing back to the peer. So if we send a resolve message, it's just going to
                // resolve to another new promise export, which is just going to have to wait for
                // another resolve message later. This intermediate resolve message gives the peer
                // no useful information, so let's skip it and just wait for the chained
                // resolution.
                hook = inner;
                continue;
              }
            }
          }

          return payload;
        }
      };

      let autoRelease = exp.autoRelease;

      ++this.pullCount;
      exp.pull = resolve().then(
        payload => {
          // If the peer already released this export, it isn't waiting for a resolution.
          if (this.exports[exportId] !== exp) return;

          const previousExpr = this.currentNegativeExportProvenanceExpr;
          const previousProducerId = this.currentNegativeExportProducerId;
          const previousReplay = this.currentResolveReplay;
          this.currentNegativeExportProvenanceExpr = exp.provenance?.expr ?? exp.sourceExpr;
          this.currentNegativeExportProducerId = exportId;
          // If this call was replay-recorded, every negative export created while
          // devaluing its result (each returned capability, however deeply nested)
          // registers its id on the replay record via exportStub/exportPromise —
          // so restore can re-bind ALL of them from one re-evaluation instead of
          // disposing the result (which would run the capabilities' disposers and
          // undo the side effect the replay just re-established).
          this.currentResolveReplay = exp.replayRecord;
          // We don't transfer ownership of stubs in the payload since the payload
          // belongs to the hook which sticks around to handle pipelined requests.
          let value: unknown;
          try {
            value = Devaluator.devaluate(payload.value, undefined, this, payload, this.encodingLevel);
          } finally {
            this.currentNegativeExportProvenanceExpr = previousExpr;
            this.currentNegativeExportProducerId = previousProducerId;
            this.currentResolveReplay = previousReplay;
          }
          this.trace("ensureResolvingExport.resolve", { exportId, valueType: typeof payload.value });
          this.send(["resolve", exportId, value]);
          if (autoRelease) this.releaseExport(exportId, 1);
        },
        error => {
          if (this.exports[exportId] !== exp) return;
          this.trace("ensureResolvingExport.reject", {
            exportId,
            error: error instanceof Error ? error.message : String(error),
          });
          this.send(["reject", exportId, Devaluator.devaluate(error, undefined, this, undefined, this.encodingLevel)]);
          if (autoRelease) this.releaseExport(exportId, 1);
        }
      ).catch(
        error => {
          // If serialization failed, report the serialization error, which should
          // itself always be serializable.
          try {
            this.trace("ensureResolvingExport.rejectSerialization", {
              exportId,
              error: error instanceof Error ? error.message : String(error),
            });
            this.send(["reject", exportId, Devaluator.devaluate(error, undefined, this, undefined, this.encodingLevel)]);
            if (autoRelease) this.releaseExport(exportId, 1);
          } catch (error2) {
            // TODO: Shouldn't happen, now what?
            this.abort(error2);
          }
        }
      ).finally(() => {
        if (--this.pullCount === 0) {
          if (this.onBatchDone) {
            this.onBatchDone.resolve();
          }
        }
      });
    }
  }

  getImport(hook: StubHook): ImportId | undefined {
    // A settled entry has already released its import (resolve() calls sendRelease()), so its
    // importId no longer names anything on the peer. Fall through to exporting the resolution,
    // the way dispose(), abort() and onBroken() all branch on `resolution`.
    if (hook instanceof RpcImportHook && hook.entry && hook.entry.session === this &&
        !hook.entry.resolution) {
      return hook.entry.importId;
    } else {
      return undefined;
    }
  }

  importStub(idx: ImportId): RpcImportHook {
    if (this.abortReason) throw this.abortReason;

    let entry = this.imports[idx];
    if (!entry) {
      entry = new ImportTableEntry(this, idx, false);
      this.imports[idx] = entry;
    }
    return new RpcImportHook(/*isPromise=*/false, entry);
  }

  importPromise(idx: ImportId): StubHook {
    if (this.abortReason) throw this.abortReason;

    if (this.imports[idx]) {
      // Can't reuse an existing ID for a promise!
      return new ErrorStubHook(new Error(
          "Bug in RPC system: The peer sent a promise reusing an existing export ID."));
    }

    // Create an already-pulling hook.
    let entry = new ImportTableEntry(this, idx, true);
    this.imports[idx] = entry;
    return new RpcImportHook(/*isPromise=*/true, entry);
  }

  getExport(idx: ExportId): StubHook | undefined {
    let entry = this.exports[idx];
    if (!entry) return undefined;
    return this.getOrRestoreExportHook(idx);
  }

  async __experimental_materializeLivePositiveExports(): Promise<void> {
    for (let i in this.exports) {
      const id = Number(i);
      const entry = this.exports[i];
      if (id > 0 && entry?.refcount > 0 && !entry.pull) {
        this.ensureResolvingExport(id);
      }
    }
    await this.drain();
  }

  __experimental_snapshot(): RpcSessionSnapshot {
    const imports = [] as NonNullable<RpcSessionSnapshot["imports"]>;
    for (let i in this.imports) {
      let id = Number(i);
      if (id === 0) continue;
      if (id > 0) continue;  // Positive imports are transient call results — not needed after hibernation.

      let entry = this.imports[i];
      if (!entry) continue;
      if (entry.resolution) continue;

      imports.push({
        id,
        remoteRefcount: entry.remoteRefcount,
      });
    }

    const exports = [] as RpcSessionSnapshot["exports"];
    for (let i in this.exports) {
      let id = Number(i);
      if (id >= 0) continue;

      let entry = this.exports[i];
      if (!entry) continue;

      if (!entry.provenance) {
        console.error(
            `[capnweb] Export ${id} is not hibernatable (hook type: ${entry.hook?.constructor?.name ?? "none"}). ` +
            `It will be lost on hibernation. It needs intrinsic provenance.`);
        continue;
      }

      exports.push({
        id,
        refcount: entry.refcount,
        provenance: entry.provenance,
        ...(entry.pull ? {pulling: true} : {}),
      });
    }

    // Positive call-result exports that replay expressions pipeline off. Serialized in ascending
    // id order (= original creation order), so a chained base can reference an earlier one.
    const positiveBases = [...this.replayBaseExprs.entries()]
        .sort(([a], [b]) => a - b)
        .map(([id, expr]): RpcSessionSnapshotPositiveBase => {
          let entry = this.exports[id];
          return {
            id,
            refcount: entry?.refcount ?? 0,
            expr,
            ...(entry?.pull ? { pulling: true } : {}),
          };
        });

    // Capture stateful transport/codec state (e.g. CBOR structure tables) so it survives
    // hibernation in sync with the peer. Stateless setups (the JSON default, stateless CBOR)
    // return undefined here, leaving the snapshot at version 2.
    const codec = (this.transport as RpcTransportWithCustomEncoding).snapshotState?.();

    // Provenance that crosses a Set or Map uses a form older builds would not understand (they
    // would bind the whole call result in place of the capability), so mark the snapshot with a
    // version they refuse. Snapshots without one keep their existing version.
    const usesContainerPaths = exports.some(exp => exp.provenance?.containerPath !== undefined);

    return {
      version: usesContainerPaths ? 4 : codec ? 3 : 2,
      nextExportId: this.nextExportId,
      exports,
      ...(imports.length > 0 ? {imports} : {}),
      ...(this.importReplays.length > 0 ? { importReplays: this.importReplays } : {}),
      ...(positiveBases.length > 0 ? { positiveBases } : {}),
      ...(codec ? { codec } : {}),
    };
  }

  getPipeReadable(exportId: ExportId): ReadableStream {
    let entry = this.exports[exportId];
    if (!entry || !entry.pipeReadable) {
      throw new Error(`Export ${exportId} is not a pipe or its readable end was already consumed.`);
    }
    let readable = entry.pipeReadable;
    entry.pipeReadable = undefined;
    return readable;
  }

  getLimits(): RpcLimits {
    return this.limits;
  }

  createPipe(readable: ReadableStream, readableHook: StubHook): ImportId {
    if (this.abortReason) throw this.abortReason;

    let importId = this.imports.length;
    // The pipe import is not a promise -- it's immediately usable as a writable stream.
    let entry = new ImportTableEntry(this, importId, false);
    this.imports.push(entry);
    this.send(["pipe", importId]);

    // Create a proxy WritableStream from the import hook and pump the ReadableStream into it.
    let hook = new RpcImportHook(/*isPromise=*/false, entry);
    let writable = streamImpl.createWritableStreamFromHook(hook);
    readable.pipeTo(writable).catch(() => {
      // Errors are handled by the writable stream's error handling -- either the write fails
      // and the writable side reports it, or the readable side errors and pipeTo aborts the
      // writable side. Either way, the hook's disposal will handle cleanup.
    }).finally(() => readableHook.dispose());

    return importId;
  }

  // Serializes and sends a message. Returns the byte length reported by the transport, or
  // undefined if the transport doesn't report size.
  private send(msg: any): number | undefined {
    if (this.abortReason !== undefined) {
      // Ignore sends after we've aborted.
      return 0;
    }

    if (this.encodingLevel === "string") {
      let msgText: string;
      try {
        msgText = JSON.stringify(msg);
      } catch (err) {
        // If JSON stringification failed, there's something wrong with the devaluator, as it
        // should not allow non-JSONable values to be injected in the first place.
        try { this.abort(err); } catch (err2) {}
        throw err;
      }

      this.trace("send", {
        kind: msg instanceof Array ? msg[0] : typeof msg,
        byteLength: msgText.length,
      });

      try {
        let sent = (this.transport as RpcTransport).send(msgText) as Promise<void> | undefined;
        if (sent !== undefined && typeof sent.catch === "function") {
          // If send fails, abort the connection, but don't try to send an abort message since
          // that'll probably also fail.
          sent.catch(err => this.abort(err, false));
        }
      } catch (err) {
        // The transport threw synchronously. Treat it like an async send failure: abort the
        // session (without trying to send an abort message over the broken transport), but
        // defer to a microtask so the caller finishes its own bookkeeping first, matching the
        // timing of a rejected promise from an async transport.
        queueMicrotask(() => this.abort(err, false));
      }
      return msgText.length;
    } else {
      // Custom encoding transport encodes and returns the actual encoded size, or void if size
      // is unavailable (e.g. structured clone).
      this.trace("send", { kind: msg instanceof Array ? msg[0] : typeof msg });
      try {
        let size = (this.transport as RpcTransportWithCustomEncoding).send(msg);
        if (typeof size === "number") {
          return size;
        }
        // Defend against transports that return something other than a number, e.g. an
        // accidentally-async `send()` returning a promise: treat the size as unknown, and
        // observe any returned thenable so a rejection aborts the session rather than going
        // unhandled. (The documented contract is to report errors via `receive()`.)
        let thenable = size as unknown;
        if (thenable && typeof (thenable as PromiseLike<unknown>).then === "function") {
          Promise.resolve(thenable).catch(err => this.abort(err, false));
        }
        return undefined;
      } catch (err) {
        // Same as the synchronous failure case above.
        queueMicrotask(() => this.abort(err, false));
        return undefined;
      }
    }
  }

  sendCall(id: ImportId, path: PropertyPath, args?: RpcPayload): RpcImportHook {
    if (this.abortReason) {
      args?.dispose();
      throw this.abortReason;
    }

    let value: Array<any> = ["pipeline", id, path];
    if (args) {
      let devalue: unknown;
      try {
        devalue = Devaluator.devaluate(args.value, undefined, this, args, this.encodingLevel);
      } catch (err) {
        // Disposing the partially-serialized payload is safe: any hooks already exported were
        // dups of the payload's hooks, and the Devaluator rolls back its own export-table entries
        // before rethrowing.
        args.dispose();
        throw err;
      }

      // HACK: Since the args is an array, devaluator will wrap in a second array. Need to unwrap.
      // TODO: Clean this up somehow.
      value.push((<Array<unknown>>devalue)[0]);
    }
    // Allocate the import entry AFTER devaluate succeeds. Computing importId from
    // `this.imports.length` here (not before devaluate) is required because
    // Devaluator may itself push into `this.imports` (e.g. via createPipe for a
    // ReadableStream arg). If devaluate or send throws, no entry is pushed and
    // there is nothing to clean up.
    const importId = this.imports.length;
    this.send(["push", importId, value]);

    // A payload parsed off the wire, or deep-copied to wait on a promise, still owns its hooks:
    // the message only carries dups of them or cites their import IDs. Dispose them once the
    // message is sent, since that can release an import the message cites. For params straight
    // from the app, which don't own their stubs, this does nothing.
    args?.dispose();

    const entry = new ImportTableEntry(this, importId, false);
    this.imports.push(entry);
    this.trace("sendCall", { importId, targetImportId: id, pathLength: path.length, hasArgs: !!args });
    return new RpcImportHook(/*isPromise=*/true, entry);
  }

  // Emit one ["oneway", Expression] frame. No import entry is allocated and no reply will ever
  // arrive, so nothing is retained on either session (see StubHook.oneway).
  sendOneway(id: ImportId, path: PropertyPath, args: RpcPayload): void {
    if (this.abortReason) {
      args.dispose();
      throw this.abortReason;
    }

    let value: Array<any> = ["pipeline", id, path];
    let devalue: unknown;
    try {
      devalue = Devaluator.devaluate(args.value, undefined, this, args, this.encodingLevel);
    } catch (err) {
      // Same reasoning as sendCall(): the Devaluator rolls back its own export-table entries.
      args.dispose();
      throw err;
    }

    // HACK: Since the args is an array, devaluator will wrap in a second array. Need to unwrap.
    value.push((<Array<unknown>>devalue)[0]);

    this.send(["oneway", value]);
    args.dispose();  // only after sending, as in sendCall()
    this.trace("sendOneway", { targetImportId: id, pathLength: path.length });
  }

  sendStream(id: ImportId, path: PropertyPath, args: RpcPayload)
      : {promise: Promise<void>, size: number} {
    if (this.abortReason) {
      args.dispose();
      throw this.abortReason;
    }

    let value: Array<any> = ["pipeline", id, path];
    let devalue: unknown;
    try {
      devalue = Devaluator.devaluate(args.value, undefined, this, args, this.encodingLevel);
    } catch (err) {
      // Disposing the partially-serialized payload is safe for the same reasons as in sendCall().
      args.dispose();
      throw err;
    }

    // HACK: Since the args is an array, devaluator will wrap in a second array. Need to unwrap.
    // TODO: Clean this up somehow.
    value.push((<Array<unknown>>devalue)[0]);

    // Allocate the import entry AFTER devaluate succeeds. See sendCall for rationale.
    const importId = this.imports.length;
    let msg = ["stream", importId, value];
    let size = this.send(msg);
    args.dispose();  // only after sending, as in sendCall()
    if (size === undefined) {
      size = estimateEncodedSize(msg);
    }

    // Create the import entry in "already pulling" state (pulling=true), since stream messages
    // are automatically pulled. Set remoteRefcount to 0 so that resolve() won't send a release
    // message — the server implicitly releases the export after sending the resolve. Set
    // localRefcount to 1 so that resolve() doesn't treat this as already-disposed.
    let entry = new ImportTableEntry(this, importId, /*pulling=*/true);
    entry.remoteRefcount = 0;
    entry.localRefcount = 1;
    this.imports.push(entry);
    this.trace("sendStream", { importId, targetImportId: id, pathLength: path.length, size });

    // Await the resolution, then dispose the result payload and clean up the import table entry.
    // (Normally, sendRelease() cleans up the import table, but since remoteRefcount is 0, we
    // need to do it manually.)
    let promise = entry.awaitResolution().then(
      p => { p.dispose(); delete this.imports[importId]; },
      err => { delete this.imports[importId]; throw err; }
    );

    return { promise, size };
  }

  sendMap(id: ImportId, path: PropertyPath, captures: StubHook[], instructions: unknown[])
      : RpcImportHook {
    if (this.abortReason) {
      for (let cap of captures) {
        cap.dispose();
      }
      throw this.abortReason;
    }

    // Note: This loop cannot throw synchronously after the abortReason check above. getImport()
    // never throws, and exportStub()'s only throw is its own abortReason check — but aborts are
    // always deferred to a microtask, so abortReason cannot become set partway through this loop.
    // (Don't add a dispose() rollback here: exportStub() stores the hook itself, not a dup, in
    // the export table, so disposing exported captures would corrupt the table.)
    let devaluedCaptures = captures.map(hook => {
      let importId = this.getImport(hook);
      if (importId !== undefined) {
        return ["import", importId];
      } else {
        return ["export", this.exportStub(hook)];
      }
    });

    let value = ["remap", id, path, devaluedCaptures, instructions];
    // Allocate the import entry AFTER captures + send succeed. See sendCall for rationale.
    const importId = this.imports.length;
    this.send(["push", importId, value]);
    const entry = new ImportTableEntry(this, importId, false);
    this.imports.push(entry);
    this.trace("sendMap", { importId, targetImportId: id, pathLength: path.length, captureCount: captures.length });
    return new RpcImportHook(/*isPromise=*/true, entry);
  }

  sendPull(id: ImportId) {
    if (this.abortReason) throw this.abortReason;

    this.send(["pull", id]);
    this.trace("sendPull", { importId: id });
  }

  sendRelease(id: ImportId, remoteRefcount: number) {
    if (this.abortReason) return;

    this.send(["release", id, remoteRefcount]);
    this.trace("sendRelease", { importId: id, remoteRefcount });
    delete this.imports[id];
  }

  abort(error: any, trySendAbortMessage: boolean = true) {
    // Don't double-abort.
    if (this.abortReason !== undefined) return;

    // App code called below (onSendError, the transport, and the callbacks themselves) may dispose
    // stubs, which must not unregister callbacks not yet called.
    this.aborting = true;

    this.cancelReadLoop?.(error);
    this.cancelReadLoop = undefined;

    if (trySendAbortMessage) {
      try {
        let abortMsg = ["abort", Devaluator.devaluate(error, undefined, this, undefined, this.encodingLevel)];
        if (this.encodingLevel === "string") {
          let sent = (this.transport as RpcTransport)
              .send(JSON.stringify(abortMsg)) as Promise<void> | undefined;
          if (sent !== undefined && typeof sent.catch === "function") {
            sent.catch(err => {});
          }
        } else {
          let result = (this.transport as RpcTransportWithCustomEncoding).send(abortMsg) as unknown;
          if (result && typeof (result as PromiseLike<unknown>).then === "function") {
            Promise.resolve(result).catch(err => {});
          }
        }
      } catch (err) {
        // ignore, probably the whole reason we're aborting is because the transport is broken
      }
    }

    if (error === undefined) {
      // Shouldn't happen, but if it does, avoid setting `abortReason` to `undefined`.
      error = "undefined";
    }

    this.abortReason = error;
    this.trace("abort", {
      error: error instanceof Error ? error.message : String(error),
      trySendAbortMessage,
    });
    if (this.onBatchDone) {
      this.onBatchDone.reject(error);
    }

    if (this.transport.abort) {
      // Call transport's abort handler, but guard against buggy app code.
      try {
        this.transport.abort(error);
      } catch (err) {
        // Treat as unhandled rejection.
        Promise.resolve(err);
      }
    }

    // WATCH OUT: these are sparse arrays. `for/let/of` will iterate only positive indexes
    // including deleted indexes -- bad. We need to use `for/let/in` instead.
    for (let i in this.onBrokenCallbacks) {
      try {
        this.onBrokenCallbacks[i].callback(error);
      } catch (err) {
        // Treat as unhandled rejection.
        Promise.resolve(err);
      }
    }
    // Every callback has been called, so stop retaining them.
    this.onBrokenCallbacks = [];

    for (let i in this.imports) {
      this.imports[i].abort(error);
    }
    for (let i in this.exports) {
      this.exports[i].hook?.dispose();
    }
  }

  private async readLoop() {
    while (!this.abortReason) {
      // Each receive needs its own abort promise so Promise.race() doesn't keep old reads.
      let readCanceled = Promise.withResolvers<never>();
      this.cancelReadLoop = readCanceled.reject;

      let raw: unknown;

      try {
        raw = await Promise.race([this.transport.receive(), readCanceled.promise]);
      } finally {
        if (this.cancelReadLoop === readCanceled.reject) {
          this.cancelReadLoop = undefined;
        }
      }

      // Bound a single string message before parsing it. At this point the transport has already
      // buffered the complete message; true byte-level / pre-read enforcement belongs in the
      // transport/socket. This backstop still prevents oversized messages from reaching JSON.parse
      // and downstream deserialization work, and a throw here propagates out of readLoop and aborts
      // the session. Only "string"-level transports hand us a measurable wire string; richer
      // encoding levels deliver an already-decoded value, so the size cap does not apply.
      if (this.encodingLevel === "string" &&
          (raw as string).length > this.limits.maxMessageSize) {
        throw new TypeError(
            `Incoming message exceeds maximum size of ${this.limits.maxMessageSize} UTF-16 code ` +
            `units.`);
      }

      if (this.abortReason) break;  // check again before processing
      // Only parse JSON at "string" level; otherwise message is already an object
      let msg = this.encodingLevel === "string" ? JSON.parse(raw as string) : raw;

      this.trace("receive", {
        kind: msg instanceof Array ? msg[0] : typeof msg,
        length: msg instanceof Array ? msg.length : null,
      });

      if (msg instanceof Array) {
        switch (msg[0]) {
          case "oneway":  // ["oneway", Expression]
            // Evaluating the expression performs the call. The sender allocated no import for
            // the result, so there is nothing to resolve: drop the payload right away. Any
            // capability the arguments carried is released by the disposal like any other.
            if (msg.length > 1) {
              let hook = new PayloadStubHook(this.evaluateWithCurrentProvenance(msg[1]));
              hook.ignoreUnhandledRejections();
              hook.dispose();
              this.trace("readLoop.oneway", {});
              continue;
            }
            break;

          case "push":  // ["push", ImportId, Expression]
            if (msg.length > 2 && typeof msg[1] === "number") {
              let exportId = msg[1];
              // Capture the source expression BEFORE evaluation. evaluate() mutates the
              // expression in place — replacing wire tokens like ["export", N] with live
              // RpcStub proxies. Cloning afterwards via JSON.stringify would invoke
              // .toJSON on those proxies, generating spurious RPC pipeline calls.
              let sourceExpr = cloneRpcExpr(msg[2]);
              let replayRecord: RpcSessionImportReplay | undefined;
              if (containsImportedCapabilityReference(msg[2])) {
                replayRecord = { expr: sourceExpr };
                this.importReplays.push(replayRecord);
                // If this capturing call pipelines off transient call results, remember how to
                // re-create those bases on restore.
                this.recordReplayBaseExprs(sourceExpr);
                this.trace("readLoop.push.recordImportReplay", {
                  exportId,
                  replayCount: this.importReplays.length,
                });
              }
              let payload = this.evaluateWithCurrentProvenance(msg[2]);
              let hook = new PayloadStubHook(payload);

              // It's possible for a rejection to occur before the client gets a chance to send
              // a "pull" message or to use the promise in a pipeline. We don't want that to be
              // treated as an unhandled rejection on our end.
              hook.ignoreUnhandledRejections();

              this.replacePositiveExport(exportId, {
                hook,
                refcount: 1,
                sourceExpr,
                // Link the call-result slot to its replay record so that, when the
                // result resolves to a returned capability, we can record that
                // capability's export id on the record (see ensureResolvingExport).
                ...(replayRecord ? { replayRecord } : {}),
              });
              this.trace("readLoop.push", { exportId, hookType: hook.constructor?.name ?? null });
              continue;
            }
            break;

          case "stream": {  // ["stream", ImportId, Expression]
            // Like "push", but:
            // - Promise pipelining on the result is not supported.
            // - The export is automatically considered "pulled".
            // - Once the "resolve" is sent, the export is implicitly released.
            if (msg.length > 2 && typeof msg[1] === "number") {
              let exportId = msg[1];
              // Same as "push": capture sourceExpr BEFORE evaluate mutates msg[2].
              let sourceExpr = cloneRpcExpr(msg[2]);
              let payload = this.evaluateWithCurrentProvenance(msg[2]);
              let hook = new PayloadStubHook(payload);
              hook.ignoreUnhandledRejections();

              this.replacePositiveExport(exportId, {
                hook,
                refcount: 1,
                sourceExpr,
                autoRelease: true,
              });
              this.trace("readLoop.stream", { exportId, hookType: hook.constructor?.name ?? null });

              // Automatically pull since stream messages are always pulled.
              this.ensureResolvingExport(exportId);
              continue;
            }
            break;
          }

          case "pipe": {  // ["pipe", ImportId]
            // Create a TransformStream. The writable end becomes the export (so the sender can
            // write/close/abort it). The readable end is stashed for later retrieval via
            // ["readable", importId].
            if (msg.length > 1 && typeof msg[1] === "number") {
              let exportId = msg[1];
              let { readable, writable } = new TransformStream();
              let hook = streamImpl.createWritableStreamHook(writable);
              this.replacePositiveExport(exportId, { hook, refcount: 1, pipeReadable: readable });
              this.trace("readLoop.pipe", { exportId });
              continue;
            }
            break;
          }

          case "pull": {  // ["pull", ImportId]
            let exportId = msg[1];
            if (typeof exportId == "number") {
              this.trace("readLoop.pull", { exportId });
              this.ensureResolvingExport(exportId);
              continue;
            }
            break;
          }

          case "resolve":   // ["resolve", ExportId, Expression]
          case "reject": {  // ["reject", ExportId, Expression]
            let importId = msg[1];
            if (typeof importId == "number" && msg.length > 2) {
              this.trace(`readLoop.${msg[0]}`, { importId });
              let imp = this.imports[importId];
              if (imp) {
                if (msg[0] == "resolve") {
                  imp.resolve(new PayloadStubHook(new Evaluator(this, this.encodingLevel).evaluate(msg[2])));
                } else {
                  // HACK: We expect errors are always simple values (no stubs) so we can just
                  //   pull the value out of the payload.
                  let payload = new Evaluator(this, this.encodingLevel).evaluate(msg[2]);
                  payload.dispose();  // just in case -- should be no-op
                  imp.resolve(new ErrorStubHook(payload.value));
                }
              } else {
                // Import ID is not found on the table. Probably we released it already, in which
                // case we do not care about the resolution, so whatever.

                if (msg[0] == "resolve") {
                  // We need to evaluate the resolution and immediately dispose it so that we
                  // release any stubs it contains.
                  new Evaluator(this, this.encodingLevel).evaluate(msg[2]).dispose();
                }
              }
              continue;
            }
            break;
          }

          case "release": {
            let exportId = msg[1];
            let refcount = msg[2];
            if (typeof exportId == "number" && typeof refcount == "number") {
              this.trace("readLoop.release", { exportId, refcount });
              this.releaseExport(exportId, refcount);
              continue;
            }
            break;
          }

          case "abort": {
            this.trace("readLoop.abort");
            let payload = new Evaluator(this, this.encodingLevel).evaluate(msg[1]);
            payload.dispose();  // just in case -- should be no-op
            this.abort(payload.value, false);
            break;
          }
        }
      }

      throw new Error(`bad RPC message: ${JSON.stringify(msg)}`);
    }
  }

  async drain(): Promise<void> {
    if (this.abortReason) {
      throw this.abortReason;
    }

    if (this.pullCount > 0) {
      let {promise, resolve, reject} = Promise.withResolvers<void>();
      this.onBatchDone = {resolve, reject};
      await promise;
    }
  }

  getStats(): {imports: number, exports: number} {
    let result = {imports: 0, exports: 0};
    // We can't just use `.length` because the arrays can be sparse and can have negative indexes.
    for (let i in this.imports) {
      ++result.imports;
    }
    for (let i in this.exports) {
      ++result.exports;
    }
    return result;
  }

  __experimental_debugState(): RpcSessionDebugState {
    const exports: RpcSessionDebugState["exports"] = [];
    for (let i in this.exports) {
      const id = Number(i);
      const entry = this.exports[i];
      if (!entry) continue;
      exports.push({
        id,
        refcount: entry.refcount,
        hasHook: !!entry.hook,
        hookType: entry.hook?.constructor?.name ?? null,
        hookIdentity: entry.hook ? __experimental_debugStubHookIdentity(entry.hook) : null,
        provenance: entry.provenance ?? null,
        hasPull: !!entry.pull,
        autoRelease: !!entry.autoRelease,
        hasPipeReadable: !!entry.pipeReadable,
      });
    }

    const imports: RpcSessionDebugState["imports"] = [];
    for (let i in this.imports) {
      const entry = this.imports[i];
      if (!entry) continue;
      imports.push(entry.__experimental_debugState());
    }

    return {
      nextExportId: this.nextExportId,
      abortReason: this.abortReason ? String(this.abortReason) : null,
      pullCount: this.pullCount,
      exports,
      imports,
    };
  }

  /**
   * Derive an independent hook for a restored export from a pre-evaluated call
   * result `base`, navigating by the export's provenance (map instructions, a
   * property path, or the bare result). Does NOT consume `base`: the map/get/dup
   * paths all deep-copy or pipeline, so ONE evaluated result can serve any number
   * of exports a single call produced (the caller disposes `base` once afterward).
   */
  private deriveExportHookFromBase(provenance: RpcSessionExportProvenance, base: StubHook): StubHook {
    if (provenance.containerPath) {
      // The capability sits inside a Set or Map. get() follows the path through local values
      // (deep-copying or dup()ing what it finds, so `base` is not consumed) and forwards across
      // any promise in the way, exactly as it does for a plain property path.
      return base.get(<PropertyPath><unknown>decodeContainerPath(provenance.containerPath));
    } else if (provenance.instructions) {
      const captures = (provenance.captures ?? []).map(captureExpr => {
        const capturePayload = new Evaluator(this).evaluate(cloneRpcExpr(captureExpr));
        const captureValue = capturePayload.value;
        if (!(captureValue instanceof RpcStub)) {
          capturePayload.dispose();
          throw new Error("Map provenance capture did not evaluate to an RpcStub.");
        }

        const {hook: captureHook, pathIfPromise} = unwrapStubAndPath(captureValue);
        capturePayload.dispose();

        if (pathIfPromise && pathIfPromise.length > 0) {
          return captureHook.get(pathIfPromise);
        } else if (pathIfPromise) {
          return captureHook.get([]);
        } else {
          return captureHook.dup();
        }
      });
      // `base.map` unwraps any root promise itself (followPath) and applyMap
      // deep-copies a plain value, so this never consumes `base`.
      return base.map([], captures, cloneRpcExpr(provenance.instructions));
    } else if (provenance.path && provenance.path.length > 0) {
      return base.get(provenance.path);
    } else {
      return base.dup();
    }
  }

  /**
   * Evaluate a lazy-restoration expression and collapse any nested promise-hook
   * chain into one independently owned payload before callers derive exports
   * from it. This is deliberately separate from deriveExportHookFromBase(),
   * which is also used by eager import replay.
   */
  private evaluateLazyRestorationBase(expr: unknown): StubHook {
    const evaluated = new PayloadStubHook(
      new Evaluator(this, this.encodingLevel).evaluate(cloneRpcExpr(expr)));

    const materialized = Promise.resolve(evaluated.pull()).then(async payload => {
      try {
        const value = await payload.deliverResolve();
        return new PayloadStubHook(
          RpcPayload.deepCopyFrom(value, undefined, payload));
      } finally {
        evaluated.dispose();
      }
    }, error => {
      evaluated.dispose();
      throw error;
    });

    return new PromiseStubHook(materialized);
  }

  private getOrRestoreExportHook(exportId: ExportId): StubHook {
    const entry = this.exports[exportId];
    if (!entry) {
      throw new Error(`no such export ID: ${exportId}`);
    }

    if (!entry.hook) {
      if (entry.provenance) {
        const base = this.evaluateLazyRestorationBase(entry.provenance.expr);
        try {
          const producerExportId = entry.provenance.producerExportId;
          const exportsToBind = producerExportId === undefined
            ? [[exportId, entry] as const]
            : Object.keys(this.exports)
                .map(Number)
                .map(id => [id, this.exports[id]] as const)
                .filter((candidate): candidate is readonly [number, ExportTableEntry] =>
                  !!candidate[1] &&
                  !candidate[1].hook &&
                  candidate[1].provenance?.producerExportId === producerExportId);

          for (const [siblingExportId, siblingEntry] of exportsToBind) {
            const provenance = siblingEntry.provenance;
            if (!provenance) continue;
            siblingEntry.hook = this.deriveExportHookFromBase(provenance, base);
            this.reverseExports.set(siblingEntry.hook, siblingExportId);
            this.trace("getOrRestoreExportHook.replay", {
              exportId: siblingExportId,
              producerExportId,
              pathLength: provenance.path?.length ?? 0,
              instructionCount: provenance.instructions?.length ?? 0,
              hookType: siblingEntry.hook.constructor?.name ?? null,
            });
          }
        } finally {
          base.dispose();
        }
        if (!entry.hook) {
          throw new Error(`Export ${exportId} was not rebound from its producer call result.`);
        }
      } else {
        throw new Error(`Export ${exportId} can't be restored after hibernation because it has no provenance.`);
      }
    }

    return entry.hook;
  }

  private restoreFromSnapshot(snapshot: RpcSessionSnapshot) {
    if (snapshot.version !== 1 && snapshot.version !== 2 && snapshot.version !== 3 &&
        snapshot.version !== 4) {
      throw new Error(`Unsupported RPC session snapshot version: ${snapshot.version}`);
    }

    // Restore stateful transport/codec state first, before any message is decoded. The
    // transport's restoreState() validates compatibility (e.g. codec id mismatch) and throws.
    if (snapshot.codec) {
      const transport = this.transport as RpcTransportWithCustomEncoding;
      if (!transport.restoreState) {
        throw new Error(
            `Snapshot contains codec state (codec "${snapshot.codec.id}") but this session's ` +
            `transport does not support restoreState(). Configure the session with the same ` +
            `codec the snapshot was made with.`);
      }
      transport.restoreState(snapshot.codec);
      this.trace("restoreFromSnapshot.codec", { id: snapshot.codec.id });
    }

    this.nextExportId = snapshot.nextExportId;
    const pendingPulls: ExportId[] = [];
    this.trace("restoreFromSnapshot.begin", {
      nextExportId: snapshot.nextExportId,
      exportCount: snapshot.exports.length,
      importCount: snapshot.imports?.length ?? 0,
    });

    for (let exp of snapshot.exports) {
      this.exports[exp.id] = {
        refcount: exp.refcount,
        ...(exp.provenance ? { provenance: exp.provenance } : {}),
      };
      this.trace("restoreFromSnapshot.export", {
        exportId: exp.id,
        refcount: exp.refcount,
        hasProvenance: !!exp.provenance,
        pulling: !!exp.pulling,
      });
      if (exp.pulling) {
        pendingPulls.push(exp.id);
      }
    }

    if (snapshot.imports) {
      for (let imp of snapshot.imports) {
        let entry = new ImportTableEntry(this, imp.id, false);
        entry.remoteRefcount = imp.remoteRefcount;
        this.imports[imp.id] = entry;
        this.trace("restoreFromSnapshot.import", {
          importId: imp.id,
          remoteRefcount: imp.remoteRefcount,
        });
      }
    }

    // Re-establish positive (call-result) exports that replay expressions pipeline off. These
    // were transient at snapshot time; re-evaluating their originating push expressions (in
    // ascending id order, so chained bases resolve) re-creates the entries the replays below
    // need. Bases the peer had already released (refcount 0) exist only for the replays' sake
    // and are torn down again once the replays have run.
    const transientBases: ExportId[] = [];
    if (snapshot.positiveBases && snapshot.positiveBases.length > 0) {
      for (let base of [...snapshot.positiveBases].sort((a, b) => a.id - b.id)) {
        const expr = cloneRpcExpr(base.expr);
        this.replayBaseExprs.set(base.id, expr);  // keep restorable across the NEXT hibernation
        if (this.exports[base.id]) continue;
        this.trace("restoreFromSnapshot.positiveBase", {
          exportId: base.id,
          refcount: base.refcount,
          pulling: !!base.pulling,
        });
        const payload = this.evaluateWithCurrentProvenance(cloneRpcExpr(base.expr));
        const hook = new PayloadStubHook(payload);
        hook.ignoreUnhandledRejections();
        this.exports[base.id] = { hook, refcount: base.refcount, sourceExpr: expr };
        this.reverseExports.set(hook, base.id);
        if (base.refcount <= 0) {
          transientBases.push(base.id);
        } else if (base.pulling) {
          pendingPulls.push(base.id);
        }
      }
    }

    if (snapshot.importReplays && snapshot.importReplays.length > 0) {
      // Older snapshots can contain replays whose base was already released.
      // Exports and positive bases have been restored above; skip missing bases
      // rather than letting one obsolete replay abort the whole session.
      this.importReplays = snapshot.importReplays.map(cloneImportReplay).filter(replay => {
        const baseId = pipelineBaseId(replay.expr);
        if (baseId === undefined || this.exports[baseId]) return true;
        this.trace("restoreFromSnapshot.importReplay.droppedMissingBase", { baseId });
        return false;
      });
      for (let replay of this.importReplays) {
        const producesExportIds = replay.producesExportIds ?? [];
        this.trace("restoreFromSnapshot.importReplay.begin", {
          producesExportCount: producesExportIds.length,
        });
        // Re-evaluating the call re-establishes its server-side side effects
        // (e.g. re-subscribing). This runs synchronously, before any inbound
        // message is processed. We evaluate ONCE and bind every capability the
        // call returned (bare or nested, however many) from this single result —
        // each via its own export provenance — instead of disposing it. Disposing
        // would run the returned capabilities' disposers and undo the very side
        // effect this replay just re-established.
        const base = new PayloadStubHook(new Evaluator(this, this.encodingLevel).evaluate(cloneRpcExpr(replay.expr)));
        try {
          for (const producesExportId of producesExportIds) {
            const entry = this.exports[producesExportId];
            // Skip if the peer already released it, or it was somehow bound
            // already — the side effect is re-established regardless.
            if (!entry || entry.hook || !entry.provenance) continue;
            entry.hook = this.deriveExportHookFromBase(entry.provenance, base);
            this.reverseExports.set(entry.hook, producesExportId);
            this.trace("restoreFromSnapshot.importReplay.bind", { exportId: producesExportId });
          }
        } finally {
          // Dispose the shared evaluated result once. Each bound export holds an
          // independent (deep-copied / pipelined) hook, so the capabilities the
          // peer still imports survive via refcount; a void/fully-released result
          // is simply discarded here as before. The lazy getOrRestoreExportHook
          // then finds bound exports already present and skips re-running.
          base.dispose();
        }
      }
    }

    // Peer-released bases only existed for the replays above; drop them again. This mirrors the
    // disposal that happened in the original session when the peer sent its release.
    for (let id of transientBases) {
      let entry = this.exports[id];
      if (!entry) continue;
      delete this.exports[id];
      if (entry.hook) {
        this.reverseExports.delete(entry.hook);
        entry.hook.dispose();
      }
      this.trace("restoreFromSnapshot.positiveBase.release", { exportId: id });
    }

    if (pendingPulls.length > 0) {
      queueMicrotask(() => {
        for (let id of pendingPulls) {
          this.ensureResolvingExport(id);
        }
      });
    }
  }

  __experimental_getImportedStub(importId: number): RpcStub {
    const entry = this.imports[importId];
    if (!entry) {
      throw new Error(`no such import ID: ${importId}`);
    }
    return new RpcStub(new RpcImportHook(false, entry));
  }
}

// The export-table base of a replay expression, if it has one.
function pipelineBaseId(expr: unknown): number | undefined {
  return expr instanceof Array && expr.length >= 2 &&
    (expr[0] === "pipeline" || expr[0] === "import" || expr[0] === "remap") &&
    typeof expr[1] === "number" ? expr[1] : undefined;
}

// Collects the ids of positive (call-result) exports that `value` references as pipeline /
// import / remap bases. Those entries must exist on the exports table for the expression to be
// re-evaluated on restore. (Negative bases are durable exports, snapshotted with provenance;
// id 0 is the bootstrap, always present.)
function collectPositiveExportBaseIds(value: unknown, out: Set<number>): void {
  if (value instanceof Array) {
    if (value.length >= 2 &&
        (value[0] === "pipeline" || value[0] === "import" || value[0] === "remap") &&
        typeof value[1] === "number" && value[1] > 0) {
      out.add(value[1]);
    }
    for (let nested of value) {
      collectPositiveExportBaseIds(nested, out);
    }
  } else if (value && typeof value === "object") {
    for (let nested of Object.values(value as Record<string, unknown>)) {
      collectPositiveExportBaseIds(nested, out);
    }
  }
}

function containsImportedCapabilityReference(value: unknown): boolean {
  if (!(value instanceof Array)) {
    if (value && typeof value === "object") {
      for (let nested of Object.values(value as Record<string, unknown>)) {
        if (containsImportedCapabilityReference(nested)) {
          return true;
        }
      }
    }
    return false;
  }

  if (value.length > 0 && (value[0] === "export" || value[0] === "promise")) {
    return true;
  }

  for (let nested of value) {
    if (containsImportedCapabilityReference(nested)) {
      return true;
    }
  }
  return false;
}

// Public interface that wraps RpcSession and hides private implementation details (even from
// JavaScript with no type enforcement).
export class RpcSession {
  #session: RpcSessionImpl;
  #mainStub: RpcStub;

  constructor(transport: AnyRpcTransport, localMain?: any, options: RpcSessionOptions = {}) {
    let mainHook: StubHook;
    if (localMain) {
      mainHook = new PayloadStubHook(RpcPayload.fromAppReturn(localMain));
    } else {
      mainHook = new ErrorStubHook(new Error("This connection has no main object."));
    }
    this.#session = new RpcSessionImpl(transport, mainHook, options);
    this.#mainStub = new RpcStub(this.#session.getMainImport());
  }

  getRemoteMain(): RpcStub {
    return this.#mainStub;
  }

  getStats(): {imports: number, exports: number} {
    return this.#session.getStats();
  }

  drain(): Promise<void> {
    return this.#session.drain();
  }

  __experimental_materializeLivePositiveExports(): Promise<void> {
    return this.#session.__experimental_materializeLivePositiveExports();
  }

  __experimental_snapshot(): RpcSessionSnapshot {
    return this.#session.__experimental_snapshot();
  }

  __experimental_debugState(): RpcSessionDebugState {
    return this.#session.__experimental_debugState();
  }

  __experimental_getImportedStub(importId: number): RpcStub {
    return this.#session.__experimental_getImportedStub(importId);
  }
}
