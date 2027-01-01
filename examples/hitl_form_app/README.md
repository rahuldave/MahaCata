# Zero-React HITL form app example

This example shows how to build an interactive human-in-the-loop workflow without writing custom React or CSS.

- `vendor_review.py` registers `app://acme/ops/dev/vendor-review/web` with an `input_schema` (`VendorIntakeRequest`) and a `ui_doc` start form that `provui` renders on the App **Overview** tab. It runs a durable `WorkflowBackend` workflow with keyed `WorkflowContext.step()` memoization, an offline `pydantic_ai.Agent` (`FunctionModel`) step that drafts a risk memo, and a `human_ask()` wait that uses the custom `VendorDecisionForm`.
- `crash_and_resume_demo.py` starts the workflow in a subprocess and sends `SIGKILL` after Step 1 completes. It then runs `LocalProcessOrchestrator.reconcile()` to verify Seal-on-Pause (the `fencing_epoch` bump, `recovered_from_epoch`, and sealed Attempt 1 with `run_failed` and `attempt_recovered`). Finally, it resumes the workflow without running Step 1 again.

## Run offline

```bash
uv run python examples/hitl_form_app/vendor_review.py
uv run python examples/hitl_form_app/crash_and_resume_demo.py
```

To inspect the start form and resolve the parked wait in `provui /waits` or `provr waits answer`:

```bash
uv run python examples/hitl_form_app/vendor_review.py --workspace /tmp/mahacata-vendor-ws --pause-only
```
