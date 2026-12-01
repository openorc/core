/** Native return-shape tests (issue #72 test 3): representative SDK-native
 * results and permitted nulls cross as unchanged plain JSON — send results,
 * undefined → null, nullable reads, history, and usage, with safe native
 * date serialization. */

import { describe, expect, it } from "vitest";
import { FakeClineCoreClient } from "./helpers/fake-client.js";
import { loadNativeFixturesJson } from "./helpers/native-fixtures-json.js";
import { fixedFactory, requestLine, resultOf, startTestBridge, until } from "./helpers/test-bridge.js";

const CONNECT = { endpoint: "wss://hub.example/remote", client_identity: "openorc-core/test" };

async function call(method: string, params: unknown, script?: Array<Record<string, unknown>>): Promise<unknown> {
  const fake = new FakeClineCoreClient();
  if (script !== undefined) {
    fake.script(method, script);
  }
  const bridge = startTestBridge(fixedFactory(fake));
  bridge.feed(`${requestLine(1, "connect", CONNECT)}\n`);
  await until(() => (bridge.frames.some((frame) => frame["id"] === 1) ? true : undefined));
  bridge.feed(`${requestLine(2, "start", {
    provider_id: "p",
    model_id: "m",
    mode: "plan",
    rules: "",
    system_prompt: "",
    cwd: "/w",
    workspace_root: "/w",
    enable_tools: true,
    interactive: true,
    tool_policies: {},
  })}\n`);
  await until(() => (bridge.frames.some((frame) => frame["id"] === 2) ? true : undefined));
  bridge.feed(`${requestLine(3, method, params)}\n`);
  await until(() => (bridge.frames.some((frame) => frame["id"] === 3) ? true : undefined));
  return resultOf(bridge.frames, 3);
}

describe("native return shapes", () => {
  it("forwards a representative send AgentResult as plain JSON", async () => {
    // The verified pinned AgentResult fixture (issue #443): the exported
    // dates cross as ISO strings unchanged, exactly as recorded.
    const exported = loadNativeFixturesJson();
    const result = await call("send", { session_id: "cline-session-1", prompt: "go" }, [
      { ok: exported["sendResult"] },
    ]);
    expect(result).toEqual(exported["sendResult"]);
  });

  it("maps the SDK's legitimate undefined send response to JSON null", async () => {
    const result = await call("send", { session_id: "cline-session-1", prompt: "go" }, [{ ok: undefined }]);
    expect(result).toBeNull();
  });

  it("serializes native dates as safe ISO strings", async () => {
    const result = await call(
      "get",
      { session_id: "cline-session-1" },
      [{ ok: { sessionId: "cline-session-1", startedAt: new Date("2026-01-02T03:04:05.678Z") } }],
    );
    expect(result).toEqual({ sessionId: "cline-session-1", startedAt: "2026-01-02T03:04:05.678Z" });
  });

  it("preserves permitted null/absent reads", async () => {
    expect(await call("get", { session_id: "cline-session-1" })).toBeNull();
    expect(await call("get_accumulated_usage", { session_id: "cline-session-1" })).toBeNull();
  });

  it("returns representative usage summaries unchanged", async () => {
    const exported = loadNativeFixturesJson();
    expect(
      await call("get_accumulated_usage", { session_id: "cline-session-1" }, [
        { ok: exported["usageSummary"] },
      ]),
    ).toEqual(exported["usageSummary"]);
  });

  it("returns history arrays unchanged", async () => {
    const history = [
      { sessionId: "a", status: "completed", title: "First" },
      { sessionId: "b", status: "active" },
    ];
    expect(await call("list_history", undefined, [{ ok: history }])).toEqual(history);
  });

  it("returns message arrays with full nested structure", async () => {
    const messages = loadNativeFixturesJson()["conversationMessages"];
    expect(await call("read_messages", { session_id: "cline-session-1" }, [{ ok: messages }])).toEqual(messages);
  });
});