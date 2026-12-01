/** Loader for the committed verified native fixture export (issue #443).
 *
 * The canonical data lives in `tests/contract/native-fixtures.json` and is
 * owned by the bridge's typed contract checks (see
 * `tests/contract/native-fixtures.ts`, type-checked by
 * `tsconfig.contract.json`): the contract test keeps the committed export
 * byte-for-byte in sync with fixtures typed against the pinned `@cline/sdk`
 * declarations. Bridge tests consume the exported JSON through this helper;
 * Python tests consume it through `tests/fakes/native_cline_fixtures.py`.
 */

import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";

export const NATIVE_FIXTURES_JSON_PATH = fileURLToPath(
  new URL("../contract/native-fixtures.json", import.meta.url),
);

export function loadNativeFixturesJson(): Record<string, unknown> {
  return JSON.parse(readFileSync(NATIVE_FIXTURES_JSON_PATH, "utf8")) as Record<string, unknown>;
}
