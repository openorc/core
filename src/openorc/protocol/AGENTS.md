# Protocol Agent Context

## Boundary

Own runtime-independent versioned formal response schemas, typed models, envelopes, initialization/control assets and pure parsing/rendering helpers. No network, SDK, adapter, workflow engine or general agent messaging framework.

- Canonical machine contracts are the six JSON Schemas in schemas/; canonical prose lives in initialization/ and controls/. Load/reference assets rather than duplicating definitions or prompt text. Explicit schema version, controlled schema insertion points, no persisted prompt version/hash/history requirement.
- OpenOrc owns non-overridable initialization and semantic control model. Workspace/role prose cannot replace protocol or change authority, session or workflow semantics. Canonical prompts must work without repository/runtime-local instructions.
- interaction.py and controls_assets.py own closed control vocabulary and rendering. REVIEW/REVISE/IMPLEMENT have no separate prose asset; IMPLEMENT is semantic intent, native PLAN/ACT realization belongs to adapter. The one exception is the Level 2 corrective ``revise_response`` control (issue #580): a placeholder-free canonical asset whose exact packaged text is sent verbatim to the bound role session when a planning/review turn's formal response fails the shared formal contract — never a workflow-operation prompt, never rendered, never augmented with diagnostics.
- Workspace preparation/cleanup inputs use exact caller-selected repository, issue, Task and checkout. Validate shape only; no filesystem/default path/authorization inference. workspace_result is reported operational status, not identity or authorization proof. Caller matches requested operation and settles consequences. session_ready is initial readiness, not preparation.

## Validation and authority

- Adapters strip native envelopes and use shared parsing; harmless presentation normalization allowed, never repair missing fields or infer semantic outcome from prose. Malformed formal output is typed protocol failure, with one bounded exception: when a v1 plan_result is explicitly expected, one complete standalone object whose only syntax damage is unescaped paired quotes around Markdown inline-code identifiers inside the plan string (plus an optional lone trailing comma) is deterministically normalized before ordinary validation.
- OpenOrc retains authoritative Task, plan, PR/head, gate and session identities; agent echo is not proof. Models carry only agent-owned semantic fields.
- Valid result is not workflow advancement. Services/domain own exact-subject acceptance, review budget, retry/recovery and persistence effects. Domain owns entity validation, not formal wire validation.
- Runtime adapters depend on protocol; protocol imports no concrete adapters, services, domain, persistence, API, workers or runtime-specific packages. Non-runtime adapters need no protocol dependency.
- Producer/Reviewer separate sessions; services route artifacts, not direct peer messaging. No generic capability marketplace or provider abstraction.

Read schemas, assets, interaction code and focused protocol tests for exact contracts.
