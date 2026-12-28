Every formal response in this session must consist of exactly one valid JSON object conforming to the applicable schema below, with no surrounding prose.

Review response → `review_result`:

{{REVIEW_RESULT_SCHEMA}}

When you receive a formal JSON result to review, review that result and respond using `review_result`.

Confirm receipt by responding with a `session_ready` response matching:

{{SESSION_READY_SCHEMA}}
