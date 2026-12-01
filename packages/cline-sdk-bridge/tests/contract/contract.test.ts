/** Pinned-contract checks (issue #443): the representative native fixtures are
 * typed against the installed SDK's real public declarations (enforced by
 * `npm run typecheck` over this file), the committed JSON export stays in
 * sync with the typed fixtures, and representative incompatible contract
 * shapes are demonstrably rejected at the type level. */

import { describe, expect, it } from "vitest";

import type { MessageWithMetadata } from "@cline/sdk";

import { toPlainJson } from "../../src/bridge.js";
import {
  loadNativeFixturesJson,
  NATIVE_FIXTURES_JSON_PATH,
} from "../helpers/native-fixtures-json.js";
import {
  ABORTED_SEND_RESULT,
  AGENT_USAGE_EVENT,
  CONVERSATION_MESSAGES,
  NATIVE_CONTRACT_FIXTURES,
  SEND_RESULT,
  SESSION_RECORD,
  USAGE_SUMMARY,
  serializedNativeFixtures,
} from "./native-fixtures.js";
import type { NativeUsageSummary } from "./native-fixtures.js";

describe("pinned native contract fixtures (issue #443)", () => {
  it("carries the fixture families the bridge and adapter consume", () => {
    expect(CONVERSATION_MESSAGES.map((message) => message.role)).toEqual([
      "user",
      "assistant",
      "assistant",
      "assistant",
      "assistant",
    ]);
    expect(SEND_RESULT.finishReason).toBe("completed");
    expect(ABORTED_SEND_RESULT.finishReason).toBe("aborted");
    expect(USAGE_SUMMARY.aggregateUsage?.totalCost).toBe(0.03);
    expect(SESSION_RECORD.status).toBe("running");
    expect(AGENT_USAGE_EVENT.type).toBe("usage");
  });

  it("exports the verified fixtures as the shared JSON contract", async () => {
    const serialized = toPlainJson(NATIVE_CONTRACT_FIXTURES);
    // The committed export is exactly the serialized typed fixtures:
    // `toMatchFileSnapshot` fails on drift and `npm test -- -u` regenerates
    // the file; the equality assertion additionally guards the loader path.
    const exportText = `${JSON.stringify(serialized, null, 2)}\n`;
    await expect(exportText).toMatchFileSnapshot(NATIVE_FIXTURES_JSON_PATH);
    expect(loadNativeFixturesJson()).toEqual(serialized);
    // Dates cross as ISO strings exactly as the live bridge serializes them.
    const exportedSendResult = loadNativeFixturesJson()["sendResult"] as Record<string, unknown>;
    expect(exportedSendResult["startedAt"]).toBe("2026-01-02T03:04:05.678Z");
    expect(exportedSendResult["finishReason"]).toBe("completed");
  });

  it("rejects the pre-#419 legacy type/text message shape at the type level", () => {
    const legacyMessage = { type: "assistant", text: "legacy shape" };
    // @ts-expect-error — the legacy shape is not a MessageWithMetadata; this
    // check fails if the declared contract ever loosens enough to accept it.
    const asNative: MessageWithMetadata = legacyMessage;
    expect(asNative.role).toBeUndefined();
    expect(asNative.content).toBeUndefined();
  });

  it("rejects the undeclared totalTokens usage shape at the type level", () => {
    const legacyUsage = { totalTokens: 5 };
    // @ts-expect-error — "totalTokens" is not part of the declared usage summary.
    const asNative: NativeUsageSummary = legacyUsage;
    expect(asNative.usage).toBeUndefined();
    expect(asNative.aggregateUsage).toBeUndefined();
  });
});
