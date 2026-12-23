/** Real SDK call-site option tests (issue #407; native reconstruction issue
 * #408): the actual `sdk-client.ts` production module drives a scripted SDK
 * boundary, proving the documented public `retryAfterDispatch: false`
 * per-command option is applied authoritatively at the consequential
 * `run.enqueue` and `session.resume` call sites — never derivable from, or
 * overridable through, the opaque `remote_options` — that read-only `run.list`
 * keeps the SDK default, and that the native resume verifies the exact
 * restored identity and consults the declared pending-prompts surface to
 * establish the documented session-event wiring. The fake SDK here is the
 * mock boundary for the *option contract*; the SDK-internal retransmission
 * behavior itself is established by `transport.test.ts` over the real pinned
 * client. */

import { beforeEach, describe, expect, it, vi } from "vitest";

const sdkMock = vi.hoisted(() => {
  const commandCalls: Array<{
    command: string;
    payload: unknown;
    sessionId: unknown;
    options: unknown;
  }> = [];
  const constructionOptions: unknown[] = [];
  const pendingPromptsCalls: Array<{ sessionId: unknown }> = [];
  const startCalls: Array<Record<string, unknown>> = [];
  let commandReply: { payload?: Record<string, unknown> } = { payload: { recorded: true } };
  let failPendingPrompts = false;
  let commandFailure: Error | undefined;
  let invokeOnDispatchBeforeFailure = false;
  let connectFailure: Error | undefined;

  class FakeHubClient {
    readonly options: unknown;

    constructor(options: unknown) {
      constructionOptions.push(options);
      this.options = options;
    }

    async connect(): Promise<void> {
      if (connectFailure !== undefined) {
        throw connectFailure;
      }
    }

    async command(
      command: string,
      payload?: Record<string, unknown>,
      sessionId?: string,
      options?: unknown,
    ): Promise<{ payload?: Record<string, unknown> }> {
      commandCalls.push({ command, payload, sessionId, options });
      if (commandFailure !== undefined) {
        // The pinned SDK invokes onDispatch after the local guard and before
        // writing the frame; the failure can land on either side of it.
        if (invokeOnDispatchBeforeFailure) {
          const onDispatch = (options as { onDispatch?: (requestId: string) => void } | undefined)?.onDispatch;
          onDispatch?.("native-request-id");
        }
        throw commandFailure;
      }
      return commandReply;
    }

    subscribe(_listener: unknown, _options?: unknown): () => void {
      return () => {};
    }

    async dispose(): Promise<void> {}
  }

  const fakeCore = {
    dispose: async () => {},
    start: async (input: Record<string, unknown>) => {
      startCalls.push(input);
      return { sessionId: "sdk-start-1" };
    },
    pendingPrompts: {
      list: async (input: { sessionId: string }) => {
        pendingPromptsCalls.push({ sessionId: input.sessionId });
        if (failPendingPrompts) {
          throw new Error("consultation transport failure");
        }
        return [];
      },
    },
  };

  return {
    commandCalls,
    constructionOptions,
    pendingPromptsCalls,
    startCalls: () => startCalls,
    commandReply: () => commandReply,
    setCommandReply: (reply: { payload?: Record<string, unknown> }) => {
      commandReply = reply;
    },
    setPendingPromptsFailure: (value: boolean) => {
      failPendingPrompts = value;
    },
    setCommandFailure: (error: Error | undefined, invokeOnDispatch = false) => {
      commandFailure = error;
      invokeOnDispatchBeforeFailure = invokeOnDispatch;
    },
    setConnectFailure: (error: Error | undefined) => {
      connectFailure = error;
    },
    FakeHubClient,
    fakeCore,
  };
});

vi.mock("@cline/sdk", () => ({
  ClineCore: {
    create: async () => sdkMock.fakeCore,
  },
  noopBasicLogger: () => {},
  NodeHubClient: sdkMock.FakeHubClient,
  normalizeHubWebSocketUrl: (url: string) => url,
}));

import { observedAdmissionStage } from "../src/errors.js";
import { createRealClientFactory } from "../src/sdk-client.js";
import type { SdkResumeInput } from "../src/bridge.js";
import type { JsonObject, WireRemoteConfig } from "../src/types.js";

const REMOTE: WireRemoteConfig = {
  endpoint: "wss://hub.example/remote",
  client_identity: "openorc-core/test",
  auth_token: "attach-token",
};

const RESUME_INPUT: SdkResumeInput = {
  sessionId: "exact-session-1",
  construction: {
    providerId: "provider-a",
    modelId: "model-a",
    mode: "act",
    rules: "# Producer rules\nBe careful.",
    systemPrompt: "",
    cwd: "/workspace/producer",
    workspaceRoot: "/workspace",
    enableTools: true,
    interactive: true,
  },
  toolPolicies: { "*": { autoApprove: true }, ask_question: { enabled: false } },
};

const EXPECTED_RESUME_PAYLOAD = {
  workspaceRoot: "/workspace",
  cwd: "/workspace/producer",
  sessionConfig: {
    sessionId: "exact-session-1",
    providerId: "provider-a",
    modelId: "model-a",
    cwd: "/workspace/producer",
    workspaceRoot: "/workspace",
    systemPrompt: "",
    mode: "act",
    rules: "# Producer rules\nBe careful.",
    enableTools: true,
  },
  metadata: {
    interactive: true,
    provider: "provider-a",
    model: "model-a",
    enableTools: true,
  },
  runtimeOptions: {},
  toolPolicies: { "*": { autoApprove: true }, ask_question: { enabled: false } },
};

beforeEach(() => {
  sdkMock.commandCalls.length = 0;
  sdkMock.constructionOptions.length = 0;
  sdkMock.pendingPromptsCalls.length = 0;
  sdkMock.startCalls().length = 0;
  sdkMock.setPendingPromptsFailure(false);
  sdkMock.setCommandReply({ payload: { recorded: true } });
  sdkMock.setCommandFailure(undefined);
  sdkMock.setConnectFailure(undefined);
});

describe("consequential dispatch option contract (issue #407)", () => {
  it("passes retryAfterDispatch:false at the real run.enqueue call site", async () => {
    const client = await createRealClientFactory()(REMOTE);
    await client.enqueue({ sessionId: "exact-session-1", prompt: "turn" });

    expect(sdkMock.commandCalls).toHaveLength(1);
    expect(sdkMock.commandCalls[0]).toEqual({
      command: "run.enqueue",
      payload: { prompt: "turn" },
      sessionId: "exact-session-1",
      // Issue #564: the dispatch observer rides the same per-command options;
      // retransmission protection is unchanged.
      options: { retryAfterDispatch: false, onDispatch: expect.any(Function) },
    });
  });

  it("keeps run.list on the SDK default (no per-command options)", async () => {
    const client = await createRealClientFactory()(REMOTE);
    await client.listRuns("exact-session-2");

    expect(sdkMock.commandCalls).toHaveLength(1);
    expect(sdkMock.commandCalls[0]).toEqual({
      command: "run.list",
      payload: {},
      sessionId: "exact-session-2",
      options: undefined,
    });
  });

  it("the safety option survives an opaque remote_options override attempt", async () => {
    // The opaque demonstrated remote_options object is construction-surface
    // only (spread verbatim into the hub client options); the per-command
    // safety option is applied after it at the call site, so remote
    // configuration can never re-enable post-dispatch retransmission.
    const client = await createRealClientFactory()({
      ...REMOTE,
      remote_options: { retryAfterDispatch: true, workspaceRoot: "/workspace" },
    });
    await client.enqueue({ sessionId: "exact-session-3", prompt: "turn" });

    // Construction options carry the verbatim spread with the explicit D2
    // fields authoritative; the per-command options remain suppressed.
    expect(sdkMock.constructionOptions[0]).toEqual({
      retryAfterDispatch: true,
      workspaceRoot: "/workspace",
      url: "wss://hub.example/remote",
      clientType: "openorc-core/test",
      authToken: "attach-token",
    });
    expect(sdkMock.commandCalls[0]?.options).toEqual({
      retryAfterDispatch: false,
      onDispatch: expect.any(Function),
    });
  });
});

describe("native session.resume call-site contract (issue #408)", () => {
  it("passes retryAfterDispatch:false and the full construction bundle at the real session.resume call site", async () => {
    sdkMock.setCommandReply({ payload: { snapshot: { sessionId: "exact-session-1" } } });
    const client = await createRealClientFactory()(REMOTE);
    const result = await client.resume(RESUME_INPUT);

    expect(sdkMock.commandCalls).toHaveLength(1);
    expect(sdkMock.commandCalls[0]).toEqual({
      command: "session.resume",
      payload: EXPECTED_RESUME_PAYLOAD,
      sessionId: "exact-session-1",
      options: { retryAfterDispatch: false },
    });
    expect(result).toEqual({ sessionId: "exact-session-1" });
    // The documented session-event wiring consultation addresses the
    // restored incarnation through the ordinary production surface.
    expect(sdkMock.pendingPromptsCalls).toEqual([{ sessionId: "exact-session-1" }]);
  });

  it("keeps the intentional native-workspace omission absent at the real session.resume call site (issue #455)", async () => {
    // An omitted construction pair leaves both the top-level payload and
    // the sessionConfig without `cwd`/`workspaceRoot`: the Hub selects the
    // session's own neutral chat working context — no guessed path, no
    // client-local default, no null transmission.
    sdkMock.setCommandReply({ payload: { snapshot: { sessionId: "exact-session-1" } } });
    const client = await createRealClientFactory()(REMOTE);
    const construction = { ...RESUME_INPUT.construction };
    delete (construction as Record<string, unknown>)["cwd"];
    delete (construction as Record<string, unknown>)["workspaceRoot"];
    await client.resume({ ...RESUME_INPUT, construction });

    expect(sdkMock.commandCalls).toHaveLength(1);
    const payload = sdkMock.commandCalls[0]!.payload as JsonObject;
    expect(Object.hasOwn(payload, "cwd")).toBe(false);
    expect(Object.hasOwn(payload, "workspaceRoot")).toBe(false);
    const sessionConfig = payload["sessionConfig"] as JsonObject;
    expect(Object.hasOwn(sessionConfig, "cwd")).toBe(false);
    expect(Object.hasOwn(sessionConfig, "workspaceRoot")).toBe(false);
    expect(sessionConfig["sessionId"]).toBe("exact-session-1");
    expect(sessionConfig["providerId"]).toBe("provider-a");
  });

  it("accepts every pinned reply identity shape", async () => {
    const client = await createRealClientFactory()(REMOTE);
    for (const payload of [
      { snapshot: { sessionId: "exact-session-1" } },
      { session: { sessionId: "exact-session-1" } },
      { sessionId: "exact-session-1" },
      { session: { sessionId: " exact-session-1 " } },
    ]) {
      sdkMock.setCommandReply({ payload });
      await expect(client.resume(RESUME_INPUT)).resolves.toEqual({ sessionId: "exact-session-1" });
    }
    expect(sdkMock.commandCalls).toHaveLength(4);
  });

  it("fails closed on a reply that does not carry the exact requested identity", async () => {
    const client = await createRealClientFactory()(REMOTE);
    sdkMock.setCommandReply({ payload: { session: { sessionId: "other-session" } } });
    await expect(client.resume(RESUME_INPUT)).rejects.toMatchObject({
      code: "resume_identity_mismatch",
    });
    // A wrong-identity reply never consults the wiring surface.
    expect(sdkMock.pendingPromptsCalls).toEqual([]);
  });

  it("survives a failed wiring consultation without reclassifying the verified resume", async () => {
    const client = await createRealClientFactory()(REMOTE);
    sdkMock.setCommandReply({ payload: { sessionId: "exact-session-1" } });
    sdkMock.setPendingPromptsFailure(true);

    const result = await client.resume(RESUME_INPUT);

    expect(result).toEqual({ sessionId: "exact-session-1" });
    expect(sdkMock.pendingPromptsCalls).toEqual([{ sessionId: "exact-session-1" }]);
  });
});

describe("per-invocation admission-stage tracking (issue #564)", () => {
  it("records command_pending when the command fails before the dispatch callback", async () => {
    const client = await createRealClientFactory()(REMOTE);
    sdkMock.setCommandFailure(new Error("registration-time transport loss"));

    const error: unknown = await client.enqueue({ sessionId: "exact-session-1", prompt: "turn" }).then(
      () => undefined,
      (thrown: unknown) => thrown,
    );

    expect(error).toBeInstanceOf(Error);
    expect(observedAdmissionStage(error)).toBe("command_pending");
  });

  it("records dispatch_callback when the command fails after the dispatch callback", async () => {
    const client = await createRealClientFactory()(REMOTE);
    sdkMock.setCommandFailure(
      Object.assign(new Error("dispatched then lost"), { code: "hub_command_timeout" }),
      true,
    );

    const error: unknown = await client.enqueue({ sessionId: "exact-session-1", prompt: "turn" }).then(
      () => undefined,
      (thrown: unknown) => thrown,
    );

    expect(error).toBeInstanceOf(Error);
    expect(observedAdmissionStage(error)).toBe("dispatch_callback");
  });

  it("records hub_acquire when the attachment cannot connect before the command", async () => {
    const client = await createRealClientFactory()(REMOTE);
    sdkMock.setConnectFailure(Object.assign(new Error("connect refused"), { code: "hub_connect_failed" }));

    const error: unknown = await client.enqueue({ sessionId: "exact-session-1", prompt: "turn" }).then(
      () => undefined,
      (thrown: unknown) => thrown,
    );

    expect(error).toBeInstanceOf(Error);
    expect(observedAdmissionStage(error)).toBe("hub_acquire");
  });

  it("keeps retransmission protection on the same command as the dispatch observer", async () => {
    const client = await createRealClientFactory()({
      ...REMOTE,
      remote_options: { retryAfterDispatch: true },
    });
    await client.enqueue({ sessionId: "exact-session-1", prompt: "turn" });

    expect(sdkMock.commandCalls[0]?.options).toEqual({
      retryAfterDispatch: false,
      onDispatch: expect.any(Function),
    });
  });

  it("leaves the resume call-site options unchanged (no admission instrumentation)", async () => {
    sdkMock.setCommandReply({ payload: { snapshot: { sessionId: "exact-session-1" } } });
    const client = await createRealClientFactory()(REMOTE);
    await client.resume(RESUME_INPUT);

    expect(sdkMock.commandCalls[0]?.options).toEqual({ retryAfterDispatch: false });
  });
});

describe("native reasoning-effort call-site contract (issue #435)", () => {
  const BASE_START_INPUT = {
    config: {
      providerId: "provider-a",
      modelId: "model-a",
      mode: "plan" as const,
      rules: "# Producer rules\nBe careful.",
      systemPrompt: "",
      cwd: "/workspace/producer",
      workspaceRoot: "/workspace",
      enableTools: true,
    },
    interactive: true,
    toolPolicies: { "*": { autoApprove: true }, ask_question: { enabled: false } },
  };

  it("expands the neutral preference into the native start config fields at the real call site", async () => {
    const client = await createRealClientFactory()(REMOTE);

    // An active level: native thinking=true plus reasoningEffort=<level>.
    await client.start({
      ...BASE_START_INPUT,
      config: { ...BASE_START_INPUT.config, reasoningEffort: "high" },
    });
    // The neutral "none" level: native thinking=false, reasoningEffort omitted.
    await client.start({
      ...BASE_START_INPUT,
      config: { ...BASE_START_INPUT.config, reasoningEffort: "none" },
    });
    // An unset preference: both native fields stay absent entirely.
    await client.start(BASE_START_INPUT);

    const calls = sdkMock.startCalls();
    expect(calls).toHaveLength(3);
    expect(calls[0]?.["config"]).toEqual({
      providerId: "provider-a",
      modelId: "model-a",
      mode: "plan",
      rules: "# Producer rules\nBe careful.",
      systemPrompt: "",
      cwd: "/workspace/producer",
      workspaceRoot: "/workspace",
      enableTools: true,
      thinking: true,
      reasoningEffort: "high",
    });
    expect(calls[1]?.["config"]).toEqual({
      providerId: "provider-a",
      modelId: "model-a",
      mode: "plan",
      rules: "# Producer rules\nBe careful.",
      systemPrompt: "",
      cwd: "/workspace/producer",
      workspaceRoot: "/workspace",
      enableTools: true,
      thinking: false,
    });
    expect(Object.hasOwn(calls[1]?.["config"] as object, "reasoningEffort")).toBe(false);
    expect(calls[2]?.["config"]).toEqual({ ...BASE_START_INPUT.config });
    expect(Object.hasOwn(calls[2]?.["config"] as object, "thinking")).toBe(false);
    expect(Object.hasOwn(calls[2]?.["config"] as object, "reasoningEffort")).toBe(false);
  });

  it("expands the neutral preference into the native resume sessionConfig fields", async () => {
    sdkMock.setCommandReply({ payload: { snapshot: { sessionId: "exact-session-1" } } });
    const client = await createRealClientFactory()(REMOTE);

    await client.resume({
      ...RESUME_INPUT,
      construction: { ...RESUME_INPUT.construction, reasoningEffort: "medium" },
    });
    const active = sdkMock.commandCalls[0]?.payload as { sessionConfig: Record<string, unknown> };
    expect(active.sessionConfig).toEqual({
      ...EXPECTED_RESUME_PAYLOAD.sessionConfig,
      thinking: true,
      reasoningEffort: "medium",
    });

    sdkMock.commandCalls.length = 0;
    await client.resume({
      ...RESUME_INPUT,
      construction: { ...RESUME_INPUT.construction, reasoningEffort: "none" },
    });
    const off = sdkMock.commandCalls[0]?.payload as { sessionConfig: Record<string, unknown> };
    expect(off.sessionConfig).toEqual({
      ...EXPECTED_RESUME_PAYLOAD.sessionConfig,
      thinking: false,
    });
    expect(Object.hasOwn(off.sessionConfig, "reasoningEffort")).toBe(false);

    // The unset preference keeps the historical sessionConfig shape exactly.
    sdkMock.commandCalls.length = 0;
    await client.resume(RESUME_INPUT);
    const unset = sdkMock.commandCalls[0]?.payload as { sessionConfig: Record<string, unknown> };
    expect(unset.sessionConfig).toEqual(EXPECTED_RESUME_PAYLOAD.sessionConfig);
  });
});
