/** Session-independent provider/model discovery tests (issue #409): the two
 * discovery reads map onto exactly the public `providers.list` /
 * `providers.models.list` Hub commands with ordinary defaults, only the
 * allowlisted facts are projected (the native reply's secret-bearing fields
 * never leave the bridge), model replies are validated against the requested
 * provider identity verbatim, and malformed/unattributable replies fail as
 * unavailable observations — never a fabricated empty answer. */

import { describe, expect, it } from "vitest";
import { FakeClineCoreClient, hubCommandRefusal } from "./helpers/fake-client.js";
import {
  errorOf,
  fixedFactory,
  requestLine,
  resultOf,
  startTestBridge,
  until,
} from "./helpers/test-bridge.js";

const CONNECT = { endpoint: "wss://hub.example/remote", client_identity: "openorc-core/test" };

/** A fully populated native provider record carrying every secret-bearing
 * and irrelevant field the pinned `providers.list` reply embeds. */
const SECRET_BEARING_PROVIDER = {
  id: "anthropic",
  name: "Anthropic",
  enabled: true,
  configured: true,
  models: 12,
  apiKey: "sk-ant-SECRET-VALUE",
  oauthAccessTokenPresent: true,
  configValues: { apiKey: "SECRET", baseUrl: "https://api.example" },
  auth: { type: "api_key" },
  baseUrl: "https://api.anthropic.com",
  authDescription: "how auth works",
  baseUrlDescription: "where to reach it",
  configFields: [{ path: "apiKey", label: "API key", type: "password", secret: true }],
  modelList: [{ id: "m1", name: "Model One", contextWindow: 200000 }],
  color: "#ff0000",
  letter: "A",
  family: "anthropic",
  protocol: "anthropic",
  client: "anthropic",
  capabilities: ["streaming", "vision"],
  modelTools: ["read_files"],
};

/** A fully populated native model record carrying the promotional feed
 * metadata the projection must drop. */
const SECRET_BEARING_MODEL = {
  id: "anthropic/claude-sonnet-4",
  name: "Claude Sonnet 4",
  description: "balanced model",
  operation: "completion",
  contextWindow: 200000,
  supportsAttachments: true,
  supportsVision: true,
  supportsReasoning: true,
  operationModes: ["plan", "act"],
  inputModalities: ["text", "image"],
  outputModalities: ["text"],
  featured: { tier: "recommended", rank: 1, tags: ["NEW"] },
};

async function connectedBridge(fake: FakeClineCoreClient) {
  const bridge = startTestBridge(fixedFactory(fake));
  bridge.feed(`${requestLine(0, "connect", CONNECT)}\n`);
  await until(() => (bridge.frames.some((frame) => frame["id"] === 0) ? true : undefined));
  return bridge;
}

describe("provider discovery (list_providers)", () => {
  it("maps onto exactly the public providers.list command and projects only the allowlisted facts", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_providers", [
      {
        ok: {
          providers: [SECRET_BEARING_PROVIDER],
          settingsPath: "/home/user/.cline/settings.json",
          voiceInput: { providerId: "anthropic", modelId: "m" },
        },
      },
    ]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_providers", {})}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));

    const calls = fake.callsOf("list_providers");
    expect(calls.length).toBe(1);
    expect(calls[0]?.args).toEqual({});
    expect(resultOf(bridge.frames, 1)).toEqual({
      providers: [
        {
          id: "anthropic",
          name: "Anthropic",
          enabled: true,
          configured: true,
          model_count: 12,
        },
      ],
    });
  });

  it("projects the nullable model count as null when absent and keeps native empty catalogs empty", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_providers", [
      {
        ok: {
          providers: [{ id: "bare", name: "Bare", enabled: false, configured: false }],
        },
      },
      { ok: { providers: [] } },
    ]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_providers", {})}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
    expect(resultOf(bridge.frames, 1)).toEqual({
      providers: [
        { id: "bare", name: "Bare", enabled: false, configured: false, model_count: null },
      ],
    });
    bridge.feed(`${requestLine(2, "list_providers", {})}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 2) ? true : undefined));
    expect(resultOf(bridge.frames, 2)).toEqual({ providers: [] });
  });

  it("fails a malformed catalog as unavailable instead of fabricating an empty answer", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_providers", [
      { ok: {} },
      { ok: { providers: "not-an-array" } },
      { ok: { providers: [{ id: "x" }] } },
      { ok: { providers: [{ id: "x", name: "X", enabled: "yes", configured: true }] } },
      { ok: { providers: [{ id: "x", name: "X", enabled: true }] } },
      { ok: { providers: [{ id: "", name: "X", enabled: true, configured: true }] } },
      { ok: { providers: [{ id: "x", name: "X", enabled: true, configured: true, models: "many" }] } },
      { ok: "not-an-object" },
    ]);
    const bridge = await connectedBridge(fake);
    for (let index = 1; index <= 8; index += 1) {
      bridge.feed(`${requestLine(index, "list_providers", {})}\n`);
      await until(() => (bridge.frames.some((frame) => frame["id"] === index) ? true : undefined));
      expect(errorOf(bridge.frames, index).data).toEqual({ kind: "uncertain_outcome" });
    }
  });

  it("surfaces a native provider refusal with its safe machine code", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_providers", [{ error: hubCommandRefusal("provider_error") }]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_providers", {})}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
    expect(errorOf(bridge.frames, 1).data).toEqual({
      kind: "sdk_operation_rejected",
      code: "provider_error",
    });
  });

  it("rejects discovery before an attachment exists as a wire protocol error", async () => {
    const fake = new FakeClineCoreClient();
    const bridge = startTestBridge(fixedFactory(fake));
    bridge.feed(`${requestLine(0, "list_providers", {})}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 0) ? true : undefined));
    expect(errorOf(bridge.frames, 0).data).toEqual({
      kind: "wire_protocol",
      reason: "not_attached",
    });
  });
});

describe("provider model discovery (list_provider_models)", () => {
  it("maps onto the public command with the verbatim provider ID and projects only the allowlisted facts", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_provider_models", [
      { ok: { providerId: "anthropic", models: [SECRET_BEARING_MODEL] } },
    ]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_provider_models", { provider_id: "anthropic" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));

    const calls = fake.callsOf("list_provider_models");
    expect(calls.length).toBe(1);
    // Exactly the opaque requested ID: no forced-refresh flag is ever
    // synthesized into the command payload.
    expect(calls[0]?.args).toEqual({ providerId: "anthropic" });
    expect(resultOf(bridge.frames, 1)).toEqual({
      models: [
        {
          id: "anthropic/claude-sonnet-4",
          name: "Claude Sonnet 4",
          description: "balanced model",
          context_window: 200000,
          supports_attachments: true,
          supports_vision: true,
          supports_reasoning: true,
          operation: "completion",
          operation_modes: ["plan", "act"],
          input_modalities: ["text", "image"],
          output_modalities: ["text"],
        },
      ],
    });
  });

  it("preserves absent optional model facts as null and native empty catalogs as empty", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_provider_models", [
      { ok: { providerId: "bare", models: [{ id: "m", name: "M" }] } },
      { ok: { providerId: "bare", models: [] } },
    ]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_provider_models", { provider_id: "bare" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
    expect(resultOf(bridge.frames, 1)).toEqual({
      models: [
        {
          id: "m",
          name: "M",
          description: null,
          context_window: null,
          supports_attachments: null,
          supports_vision: null,
          supports_reasoning: null,
          operation: null,
          operation_modes: null,
          input_modalities: null,
          output_modalities: null,
        },
      ],
    });
    bridge.feed(`${requestLine(2, "list_provider_models", { provider_id: "bare" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 2) ? true : undefined));
    expect(resultOf(bridge.frames, 2)).toEqual({ models: [] });
  });

  it("preserves explicit false capability values unchanged while wrong-typed facts still fail", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_provider_models", [
      {
        ok: {
          providerId: "anthropic",
          models: [
            {
              id: "m",
              name: "M",
              supportsAttachments: false,
              supportsVision: false,
              supportsReasoning: false,
            },
          ],
        },
      },
      // The malformed-value sentinel never collides with a legitimate
      // `false`: a wrong-typed capability still fails the whole read.
      { ok: { providerId: "anthropic", models: [{ id: "m", name: "M", supportsVision: "yes" }] } },
    ]);
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_provider_models", { provider_id: "anthropic" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
    expect(resultOf(bridge.frames, 1)).toEqual({
      models: [
        {
          id: "m",
          name: "M",
          description: null,
          context_window: null,
          supports_attachments: false,
          supports_vision: false,
          supports_reasoning: false,
          operation: null,
          operation_modes: null,
          input_modalities: null,
          output_modalities: null,
        },
      ],
    });
    bridge.feed(`${requestLine(2, "list_provider_models", { provider_id: "anthropic" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 2) ? true : undefined));
    expect(errorOf(bridge.frames, 2).data).toEqual({ kind: "uncertain_outcome" });
  });

  it("fails an unattributable model reply instead of projecting it", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_provider_models", [
      { ok: { providerId: "other-provider", models: [{ id: "m", name: "M" }] } },
      { ok: { models: [{ id: "m", name: "M" }] } },
    ]);
    const bridge = await connectedBridge(fake);
    for (let index = 1; index <= 2; index += 1) {
      bridge.feed(`${requestLine(index, "list_provider_models", { provider_id: "anthropic" })}\n`);
      await until(() => (bridge.frames.some((frame) => frame["id"] === index) ? true : undefined));
      expect(errorOf(bridge.frames, index).data).toEqual({ kind: "uncertain_outcome" });
    }
  });

  it("fails a malformed models reply as unavailable, never an empty answer", async () => {
    const fake = new FakeClineCoreClient();
    fake.script("list_provider_models", [
      { ok: { providerId: "anthropic" } },
      { ok: { providerId: "anthropic", models: [{ name: "no id" }] } },
      { ok: { providerId: "anthropic", models: [{ id: "m", name: "" }] } },
      // A declared optional fact present outside its declared type is a
      // malformed native response — failed unavailable, never silently
      // rewritten to null.
      { ok: { providerId: "anthropic", models: [{ id: "m", name: "M", supportsVision: "yes" }] } },
      {
        ok: {
          providerId: "anthropic",
          models: [{ id: "m", name: "M", inputModalities: ["text", { deep: 1 }] }],
        },
      },
      { ok: { providerId: "anthropic", models: [{ id: "m", name: "M", contextWindow: "big" }] } },
    ]);
    const bridge = await connectedBridge(fake);
    for (let index = 1; index <= 6; index += 1) {
      bridge.feed(`${requestLine(index, "list_provider_models", { provider_id: "anthropic" })}\n`);
      await until(() => (bridge.frames.some((frame) => frame["id"] === index) ? true : undefined));
      expect(errorOf(bridge.frames, index).data).toEqual({ kind: "uncertain_outcome" });
    }
  });

  it("rejects malformed request parameters as a wire protocol error", async () => {
    const fake = new FakeClineCoreClient();
    const bridge = await connectedBridge(fake);
    bridge.feed(`${requestLine(1, "list_provider_models", { provider_id: "" })}\n`);
    await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
    expect(errorOf(bridge.frames, 1).data).toEqual({
      kind: "wire_protocol",
      reason: "invalid_params",
    });
  });
});
