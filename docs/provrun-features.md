---
title: What provrun does
---

provrun is a Python library with a command, `provr`. It runs an agent, or one model call, on data that provcat names. It asks a broker for each input, and gives the agent read-only snapshots of pinned versions. It records the run as evidence that can be checked later.

Each section below shows one feature with an example and its real output. [The tour](provrun-tour.md) runs the same commands from a script, on your own machine. [The reference](provrun.md) lists every setting, and [the plan](provrun-plan.md) explains why provrun is built as it is.

## Terms

| Term | Meaning |
|---|---|
| run | One execution of one agent or one model call, with one run ID. |
| run file | A YAML file with the run's settings and its agent spec, the portable description of the agent. |
| broker | The part that decides whether a run may read a URI or invoke a model, tool or MCP server. provrun provides `StubBroker` and profile-aware `ResourceBroker`. |
| snapshot | A read-only copy of one pinned version of a file or a folder, in a folder named by its SHA-256. |
| evidence | The events of a run, each holding the SHA-256 of the one before, and the payloads they name, such as prompts. |
| bundle | The evidence and the outputs of a run, committed to a store. |
| telemetry policy | The operator's file that says which libraries may record a run, and where a run's spans may go. |
| span | One timed step of a run, in the OpenTelemetry format that collectors read. |

The examples ran in the shell of [the tour](provrun-tour.md), after `source tours/provrun/start.sh`, in the order of its steps. `$TOUR_DIR` is the tour's scratch folder, `/tmp/provrun-tour`. Its store is moto, a local S3 server, and the agent answers with LiteLLM's `mock_response`, so no example needs a model or a key.

## Run an agent on catalog names

A run file names its inputs by provcat URIs, such as `data://acme/demo/dev/reports/report.txt`. It does not say where the data is. This one asks one question about one report:

```yaml
run:
  org: acme
  domain: demo
  env: dev
  actor: you@example.com
  bundle_scheme: run
agent:
  name: revenue-question
  backend: litellm
  model: openai/gpt-4o-mini
  instructions: Answer from the document only.
  prompt: What was revenue in 2025?
  inputs:
    - data://acme/demo/dev/reports/report.txt
  settings:
    mock_response: Revenue in 2025 was 42 million.
```

`provr run` runs it, and prints a summary:

```
$ uv run provr run $TOUR_DIR/run.yaml | tee $TOUR_DIR/r1.json
{
  "run_id": "run-20261210T013107Z-4561f62c",
  "status": "completed",
  "folder": "/tmp/provrun-tour/runs/run-20261210T013107Z-4561f62c",
  "bundle": "run://acme/demo/dev/default/default/run-20261210T013107Z-4561f62c",
  "pinned": "local-s3://runs/main/acme/demo/dev/default/default/run-20261210T013107Z-4561f62c?at=commit:209791a23d7ac9919d0d6589de216da0eefdfeaf26d0a80ca81c5e289415dfb9",
  "note": "",
  "error": null
}
```

`folder` is the run folder, under `PROVRUN_RUNS`. `pinned` is the commit of the bundle in the store that the scheme `run` names. The backend `litellm` makes one model call. The backend `pydantic-ai` runs an agent with tools, as [the reference](provrun.md) shows.

## Give the agent a read-only snapshot of a pinned version

A run never reads a file that can change under it. provcat pins each input to its version, and copies that version into a snapshot named by its SHA-256. The stager clones the snapshot into the run folder, and makes it read-only:

```
$ uv run python tours/provrun/modes.py $TOUR_DIR/runs/$R1/input $TOUR_DIR/runs/$R1/input/report.txt
dr-xr-xr-x /tmp/provrun-tour/runs/run-20261210T013107Z-4561f62c/input
-r--r--r-- /tmp/provrun-tour/runs/run-20261210T013107Z-4561f62c/input/report.txt
```

The evidence ties the URI to the version and the bytes:

```
$ uv run python tours/provrun/event.py $R1 snapshot_materialized
{
  "kind": "file",
  "parent_span_id": "7e44778d6012e38b",
  "pinned": "local-s3://data/main/acme/demo/dev/reports/report.txt?at=version:0f4d11e6-7630-4417-8817-b4c567a0b3f4",
  "sha256": "205cfa28c510eeba46bd4bc49acc2fb13f7645f66bab5ff5f0c3bda90d26f0b2",
  "span_id": "37cbea3b8b66707a",
  "started_at": "2026-12-10T01:31:07.432781Z",
  "trace_id": "ea835d4271bd0322b6b78ee678ee0d86"
}
```

When the file changes in the store, the next run pins the new version, and makes a new snapshot. The old snapshot keeps the old bytes:

```
$ for f in $TOUR_DIR/cache/.provcat/snapshots/file/*/report.txt; do echo "$f: $(cat $f)"; done
/tmp/provrun-tour/cache/.provcat/snapshots/file/106b090a711c049ade3f3601e56d787f023438b672af9d36aa6112a7f123dc75/report.txt: Revenue in 2025 was 45 million, after a restatement.
/tmp/provrun-tour/cache/.provcat/snapshots/file/205cfa28c510eeba46bd4bc49acc2fb13f7645f66bab5ff5f0c3bda90d26f0b2/report.txt: Revenue in 2025 was 42 million.
```

## Record each run as evidence

Each part of provrun writes events as it works. Each event holds the SHA-256 of the line before it, so the events form a chain:

```
$ uv run provr show $R1 | awk '{print $1, $3, $4}'
0 run_created RunContext
1 access_requested StubBroker
2 access_granted StubBroker
3 access_requested StubBroker
4 access_granted StubBroker
5 access_requested StubBroker
6 access_granted StubBroker
7 context_resolved ProvcatResolver
8 snapshot_materialized ProvcatResolver
9 input_staged LocalBindStager
10 sandbox_started LiteLLMBackend
11 prompt_rendered LiteLLMBackend
12 model_called LiteLLMBackend
13 sandbox_completed LiteLLMBackend
14 input_verified LocalBindStager
15 output_artifact_created Outputter
16 run_completed RunContext
```

The prompt, and the request and the response of the model call, are payloads, each in a file named by its SHA-256. The events name the payloads by that hash.

## Run again on the same bytes

The evidence names the pinned URI of each input. A run file with that URI as its input reads the old version, even after the file changed:

```
$ echo "$PINNED"
local-s3://data/main/acme/demo/dev/reports/report.txt?at=version:0f4d11e6-7630-4417-8817-b4c567a0b3f4
```

```
$ cat $TOUR_DIR/runs/$R3/input/report.txt
Revenue in 2025 was 42 million.
```

## Check a run and find a changed output

`provr verify` checks the chain, the payloads and the outputs. It also compares the run folder with the bundle committed in the store. A changed output fails the check:

```
$ uv run provr verify $R1
run-20261210T013107Z-4561f62c: the evidence and the outputs verify, and match the committed bundle; its experiment matches experiment://acme/demo/dev/default/default?at=commit:4f07fe1529f6cd1330c1004744275570f7cd16d8049923ffe1e3f45cbd1b42bb
```

```
$ echo "Revenue was 99 million." > $TOUR_DIR/runs/$R2/output/response.txt

$ uv run provr verify $R2 || echo "exit status $?"
provr: output response.txt was changed
exit status 1
```

A checker who does not trust the run folder passes the commit from the summary of `provr run`, with `--bundle`. Then a deleted `bundle.json` cannot hide a rewritten chain.

## Ask questions across runs

A run with `--store sqlite:///...` also writes each event as a row of one SQLite file. provevi's command, `prove`, then asks questions across runs:

```
$ uv run prove --store $S runs --reading data://acme/demo/dev/reports/report.txt
run-20261210T013115Z-7727e3a8
run-20261210T013118Z-ec1513f6

$ uv run prove --store $S agents
acme/demo/dev/revenue-question  1 version, 2 runs

$ uv run prove --store $S access $Q
   2 granted  pinned_read        project://acme/demo/dev/default  in the allow list; org and environment match
   4 granted  pinned_read        experiment://acme/demo/dev/default/default  in the allow list; org and environment match
   6 granted  mounted_snapshot   data://acme/demo/dev/reports/report.txt  in the allow list; org and environment match
```

A row deleted from the store is found:

```
$ uv run prove --store $S verify $Q || echo "exit status $?"
prove: in the store: line 3: seq is 4, not 3
prove: in the store: line 3: the chain is broken
prove: in the store: refs of row 3 have no event
prove: in the store: the manifest counts 17 events, and there are 16
exit status 1
```

## Keep libraries' own telemetry out of a run

A library such as LiteLLM can log prompts, call callbacks, or send traces of its own. Under the operator's telemetry policy, provrun turns these off for each run, and records what it turned off. A program that added a LiteLLM callback and set its loggers to `DEBUG` before a run gets this:

```
$ cat $TOUR_DIR/quiet.out
run-20261210T013137Z-994d878c completed
callbacks after the run: 1
the LiteLLM logger logs at: DEBUG
```

```
$ uv run prove telemetry $PROVRUN_RUNS/$R5
   1 2026-12-10T01:31:37.986795Z blocked litellm.callbacks   removed __main__.<lambda> from litellm.success_callback
   2 2026-12-10T01:31:37.986830Z blocked logging litellm  raised the logger 'LiteLLM' from DEBUG to WARNING
   3 2026-12-10T01:31:37.986851Z blocked logging litellm  raised the logger 'LiteLLM Router' from DEBUG to WARNING
   4 2026-12-10T01:31:37.986868Z blocked logging litellm  raised the logger 'LiteLLM Proxy' from DEBUG to WARNING
   5 2026-12-10T01:31:37.986883Z blocked logging anthropic  raised the logger 'anthropic' from DEBUG to WARNING
   6 2026-12-10T01:31:37.986897Z blocked logging openai  raised the logger 'openai' from DEBUG to WARNING
   7 2026-12-10T01:31:37.986910Z blocked logging botocore  raised the logger 'botocore' from DEBUG to WARNING
```

When the run ends, provrun puts the callback and the logger levels back.

`run_created` records the telemetry variables that were set, without what can hold a secret, and the policy by its SHA-256. A run file can narrow the policy, but never widen it:

```
$ uv run provr run $TOUR_DIR/wide.yaml || echo "exit status $?"
provr: the run file: host 'paste.example' is not allowed by the policy
exit status 1
```

## Send the spans only where the policy allows

A run is one OpenTelemetry trace, with a span for each step. The variables that name a collector, such as `OTEL_EXPORTER_OTLP_ENDPOINT`, or Logfire, say where the spans may go. provrun sends them only to a place that the policy approves, cut to the level that the place receives. A place it does not approve gets nothing:

```
$ uv run prove telemetry $PROVRUN_RUNS/$R4
   1 2026-12-10T01:31:24.248708Z blocked destination   OTEL_EXPORTER_OTLP_ENDPOINT: matches no otlp destination of the policy; nothing is sent
   2 2026-12-10T01:31:24.248799Z blocked destination   MLFLOW_TRACKING_URI: matches no mlflow destination of the policy; nothing is copied
```

A place it approves gets the run's spans. This collector receives names only, so `model_called` comes without its token counts:

```
$ cat $TOUR_DIR/collector.log
/v1/traces context_resolved ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces snapshot_materialized ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces input_staged ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces model_called ['gen_ai.operation.name', 'gen_ai.request.model', 'provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces input_verified ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces output_artifact_created ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces run ['gen_ai.agent.name', 'gen_ai.operation.name', 'provrun.component', 'provrun.run_id', 'provrun.step']
```

provrun's sender ignores the proxy variables, so no variable sends the spans elsewhere. `run_created` records which proxy variables were set, by name only.

## Ask for the reply in pieces

A run file can ask for the reply in pieces with `stream: true` in its agent spec. The evidence still records the whole response once:

```
$ uv run python tours/provrun/event.py $R11 model_called streamed input_tokens output_tokens finish_reason
true
48
10
stop
```

The data also holds `first_token_ms`, the milliseconds to the first piece. A stream that fails partway records the text it had handed on. [provrun's page](provrun.md#streamed-replies) says more.

## Watch a run as it goes

A program, such as a web server, can show a run as it goes. `start_run` starts the run and gives its live feed, one item per event and a last item for the end. The telemetry policy names the viewer as a destination of kind `live`, and its level decides what each item shows. Here the viewer receives `names`, so each event shows only the keys of its data that hold names:

```
$ PROVRUN_TELEMETRY_POLICY=$TOUR_DIR/live.yaml uv run python tours/provrun/follow.py $TOUR_DIR/stream.yaml
1 event run_created agent backend domain env experiment experiment_pin experiment_project mode org project project_sha256 span_id trace_id
2 event access_requested mode
3 event access_granted decision grant_id mode policy
4 event access_requested mode
5 event access_granted decision grant_id mode policy
6 event access_requested mode
7 event access_granted decision grant_id mode policy
8 event context_resolved grant_id parent_span_id span_id started_at trace_id
9 event snapshot_materialized kind parent_span_id sha256 span_id started_at trace_id
10 event input_staged kind parent_span_id sha256 span_id started_at trace_id
11 event sandbox_started agent backend model
12 event prompt_rendered
13 event model_called finish_reason model parent_span_id span_id started_at streamed trace_id
14 event sandbox_completed status
15 event input_verified parent_span_id sha256 span_id started_at trace_id unchanged
16 event output_artifact_created parent_span_id sha256 span_id started_at trace_id
17 event run_completed span_id trace_id
18 done completed
```

[provrun's page](provrun.md#watch-a-run-as-it-goes) shows the code, and what each item holds. It also shows `live_server.py`, a small FastAPI server in the examples that sends the feed to a browser.

## Copy a run into MLflow

MLflow gives a viewer for runs. A policy can approve an MLflow place, here the SQLite evidence store's own file, which receives names only. MLflow gets nothing while the run goes on. When the run is sealed, provrun copies it from the evidence, cut to that level, and the summary of `provr run` says where it went:

```
$ PROVRUN_TELEMETRY_POLICY=$TOUR_DIR/mlflow.yaml uv run provr --store $M run $TOUR_DIR/run.yaml > $TOUR_DIR/r7.json

$ uv run python tours/provrun/field.py $TOUR_DIR/r7.json mlflow
{
  "destination": "own",
  "receives": "names",
  "copied": true,
  "tracking_uri": "sqlite:////tmp/provrun-tour/mlflow-evidence.db",
  "experiment_id": "1",
  "mlflow_run_id": "339bec91a15848dd8c7ed13a735fd51f",
  "trace_id": "tr-fe9fc513567f1a82c0c61090dd7af095",
  "spans": 7
}
```

The copy's trace has a span for each step. `model_called` has the model's name, and no token counts:

```
$ uv run python tours/provrun/mlflow_spans.py $TOUR_DIR/r7.json
run gen_ai.agent.name gen_ai.operation.name mlflow.spanType mlflow.traceRequestId provrun.component provrun.run_id provrun.step
context_resolved mlflow.traceRequestId provrun.component provrun.run_id provrun.step
snapshot_materialized mlflow.traceRequestId provrun.component provrun.run_id provrun.step
input_staged mlflow.traceRequestId provrun.component provrun.run_id provrun.step
model_called gen_ai.operation.name gen_ai.request.model mlflow.llm.model mlflow.spanType mlflow.traceRequestId provrun.component provrun.run_id provrun.step
input_verified mlflow.traceRequestId provrun.component provrun.run_id provrun.step
output_artifact_created mlflow.traceRequestId provrun.component provrun.run_id provrun.step
```

A place that the policy does not approve gets no copy, and the run records that, without the file's path:

```
$ uv run python tours/provrun/event.py $R8 telemetry_blocked detail
MLFLOW_TRACKING_URI: matches no mlflow destination of the policy; nothing is copied

$ test -e $TOUR_DIR/elsewhere.db || echo "no copy"
no copy
```

## Name the experiment a run belongs to

An experiment is a versioned folder in the catalog, such as `experiment://acme/demo/dev/revenue/retrieval`. A run file names it with `experiment:`, beside `agent:`. As the run starts, the broker decides on access to the experiment, and provrun pins it through the catalog. `run_created` records the URI, the pin and the SHA-256 of its file:

```
$ uv run python tours/provrun/event.py $R12 run_created experiment experiment_pin experiment_sha256
experiment://acme/demo/dev/revenue/retrieval
experiment://acme/demo/dev/revenue/retrieval?at=commit:cda810885141520a56b01f7778934ca2c18be88adad7abad96b727b38700752b
a4a6e2c11f86bf1ecd30fb68c10c6f22373d2f44f44cbbfbb9d8efbfaf76755c
```

The broker granted the experiment in the mode `pinned_read`, before the input:

```
$ uv run prove --store $E access $R12
   2 granted  pinned_read        experiment://acme/demo/dev/revenue/retrieval  in the allow list; org and environment match
   4 granted  mounted_snapshot   data://acme/demo/dev/reports/report.txt  in the allow list; org and environment match
```

After a second version is written, the same run file names the new pin. This run also names the first as its parent:

```
$ uv run provr --store $E run $TOUR_DIR/exp.yaml --parent-run $R12 > $TOUR_DIR/r13.json

$ R13=$(uv run python tours/provrun/field.py $TOUR_DIR/r13.json run_id)

$ uv run python tours/provrun/event.py $R13 run_created experiment_pin parent_run
experiment://acme/demo/dev/revenue/retrieval?at=commit:55577479323d1655bc532656c0eab6272b73cb2fff939b8953eca7ede08818e6
run-20261210T013157Z-c1d2a255
```

`prove` lists the experiment, and checks a run's experiment at that run's own pin:

```
$ uv run prove --store $E experiments
experiment://acme/demo/dev/revenue/retrieval  2 versions, 2 runs  [project=project://acme/demo/dev/revenue]

$ uv run prove --store $E verify --config $PROVCAT_CONFIG $R12
run-20261210T013157Z-c1d2a255: the evidence and the outputs verify, and match the committed bundle; its experiment matches experiment://acme/demo/dev/revenue/retrieval?at=commit:cda810885141520a56b01f7778934ca2c18be88adad7abad96b727b38700752b
```

The broker decides on access to the experiment before provrun reads it, as it does for each input. An experiment that cannot be pinned stops the run before the run folder is made. One that the broker refuses fails the run, and the evidence records the deny. A run that another run starts records `parent_run`, from `provr run --parent-run RUN_ID` or the `parent_run` argument. The parent must be in the run's evidence store. [provrun's page](provrun.md#name-the-experiment) says more.

## Use it from a program

`provr` only reads its arguments, calls provrun's library and prints. A program can call the same functions, such as `RunFile.load` and `run_file_sync`, and gets the outcome back:

```python
outcome = run_file_sync(RunFile.load(f"{tour}/run.yaml"), catalog=Catalog.open())
print(outcome.run_id, outcome.status)
```

```
$ cat $TOUR_DIR/quiet.out
run-20261210T013137Z-994d878c completed
callbacks after the run: 1
the LiteLLM logger logs at: DEBUG
```

[The reference](provrun.md) lists the functions, and the errors that they raise.

## Run a real model

The examples above use a mock answer. These ran with Claude Haiku, under a policy that approves a collector and a copy in MLflow, with token counts. A Logfire token was set too, which the policy does not approve. One model call with LiteLLM read the report:

```text
$ cat $PROVRUN_RUNS/$R9/output/response.txt; echo
Revenue in 2025 was 45 million, after a restatement.

$ uv run python tours/provrun/event.py $R9 model_called model input_tokens output_tokens finish_reason
anthropic/claude-haiku-5-5
62
23
stop

$ uv run prove telemetry $PROVRUN_RUNS/$R9
   1 2026-11-02T22:42:06.909446Z blocked destination   LOGFIRE_TOKEN: matches no logfire destination of the policy; nothing is sent

$ tail -n +$((N + 1)) $TOUR_DIR/collector.log
/v1/traces context_resolved ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces snapshot_materialized ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces input_staged ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces model_called ['gen_ai.operation.name', 'gen_ai.request.model', 'gen_ai.usage.input_tokens', 'gen_ai.usage.output_tokens', 'provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces input_verified ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces output_artifact_created ['provrun.component', 'provrun.run_id', 'provrun.step']
/v1/traces run ['gen_ai.agent.name', 'gen_ai.operation.name', 'provrun.component', 'provrun.run_id', 'provrun.step']
```

The collector got the run's spans with their token counts. MLflow got a copy, and Logfire got nothing.

A PydanticAI agent with tools found the fact with `grep_file`, noted the line it used, and wrote its answer:

```text
$ cat $PROVRUN_RUNS/$R10/output/answer.txt
Revenue in 2025 was 45 million (after a restatement). Source: /input/report.txt, line 1.

$ uv run python tours/provrun/event_types.py $R10
0 run_created 
1 telemetry_blocked 
2 access_requested 
3 access_granted 
4 context_resolved 
5 snapshot_materialized 
6 input_staged 
7 sandbox_started 
8 prompt_rendered 
9 telemetry_blocked 
10 model_called 
11 tool_called grep_file
12 model_called 
13 note_added 
14 tool_called add_note
15 tool_called write_file
16 model_called 
17 trace_imported 
18 sandbox_completed 
19 input_verified 
20 output_artifact_created 
21 output_artifact_created 
22 run_completed 
```

The Anthropic SDK made a span of its own, which the policy does not approve. provrun kept it out, and recorded that:

```text
$ uv run prove telemetry $PROVRUN_RUNS/$R10
   1 2026-11-02T22:42:25.064639Z blocked destination   LOGFIRE_TOKEN: matches no logfire destination of the policy; nothing is sent
   9 2026-11-02T22:42:31.803022Z blocked opentelemetry.span com-anthropic-sdk-python  a span from com.anthropic.sdk.python, which the policy does not approve
```

Both runs verify:

```text
$ uv run provr --store $O verify $R9
run-20261102T224206Z-45187a05: the evidence and the outputs verify, and match the committed bundle
```

```text
$ uv run provr --store $O verify $R10
run-20261102T224225Z-8e0c9702: the evidence and the outputs verify, and match the committed bundle
```

## Isolated workers, BrokerGateway MCP, sweeps and judges

Beyond single in-process runs, provrun supports isolated execution, brokered tools, DAG sweeps and automated judging:

- **Orchestrated workers and sandboxes (`--isolated`, `--runtime`).** `Orchestrator` and `LocalProcessOrchestrator` track active handles in `executions.db`, strip ambient host secrets and lease declared `SecretsManager` references host-side. Cataloged `code+pkg://` workers run under Linux `bwrap --unshare-net`, macOS `sandbox-exec` or hardened single-container Docker (`--runtime docker`, with `--read-only --cap-drop=ALL --security-opt=no-new-privileges:true --pids-limit=256 --network=none`).
- **Cataloged container images (`image://`, `provr images`, `--container-image`).** `ImageResolver` resolves `image://` manifests on the host, pulls by digest with ephemeral `DOCKER_CONFIG` auth and mirror fallback, and starts container workers with `--pull=never`. Use `provr images list|show|register|import|refresh|uri` to manage manifests and pass `--container-image` to override an image subject to `ProfilePolicy`. See [Cataloged container images](images.md).
- **Brokered MCP and `provcat-ro` demand paging.** `BrokerGateway` serves policy-checked `mcp://` tools and built-in read-only `provcat-ro` demand paging into `/paged/<sha256>` over a per-run Unix socket (`/run/mahacata/broker.sock`). Isolated workflow workers invoke tools via `/tools/bin/mcp-call`, and `PydanticAIBackend` exposes them as native PydanticAI tools via `broker_gateway_toolset()`.
- **Cartesian sweeps (`provr sweep`) and judges (`provr judge`).** `DagRunExecutor` runs topological question DAGs (including Docker `code+pkg://` and `image://` sweeps such as `examples/financial_analysis/manifests/docker_code_eval_sweep.yaml` with host-side `materialize_isolated_sweep_images()`) with idempotent gap-fill, and `JudgeExecutor` runs `code`, `rubric`, `reference`, `agentic` and `elo` evaluation passes.

Walk through live runnable examples and real JSON output in [the sandbox and MCP tour](sandbox-mcp-tour.md), [the Benefits Navigator migration tour](benefits-migration-tour.md) and [the financial analysis tutorial](financial-analysis-tutorial.md).

## Compose tools and run recursive sub-calls in Code Mode

When an agent uses `tool_mode="code"` (or `"hybrid"`) under a profile with `execution.allow_code_mode: true`, the model writes short Python or Bash scripts that execute inside a persistent zero-credential sandbox (`bwrap`, `sandbox-exec`, or Docker). Scripts call authorized MCP servers and recursive `/llm/complete` sub-calls through `provrun_tools`, keeping large intermediate rows out of model context while the host attributes every brokered call to its `code_turn_id`.

Three runnable examples under `examples/code_mode/` show Code Mode, RLM sub-calls, and human-in-the-loop (HITL) approval offline:

1. **Multi-query SQL composition (`examples/code_mode/sql_composition.py`)** runs two SQL MCP queries inside one sandboxed Python turn, filters 600 rows to the top 5 `us-east` customers in Python, and returns only a 6-line summary:

```text
$ uv run python examples/code_mode/sql_composition.py
{
  "run_id": "run-20261222T050921Z-304b2919",
  "status": "completed",
  "verified": true,
  "code_turns": 1,
  "sql_calls_observed": 2,
  "sql_call_turn_ids": [
    "turn_1",
    "turn_1"
  ],
  "runtime_inventory_sha256": "587d23f5d3c1d1cb923d52bec373aa8af96c144cd3a30bb4b5d638309ccba92c",
  "response": "Completed two-query SQL composition:\nexit_code=0\n--- stdout ---\nFiltered 600 orders to top 5 us-east customers:\n  Customer-060 (enterprise): $7,400.00\n  Customer-024 (standard): $7,280.00\n  Customer-027 (standard): $7,190.00\n  Customer-030 (enterprise): $7,100.00\n  Customer-033 (standard): $7,010.00"
}
```

2. **Recursive map-reduce (`examples/code_mode/rlm_map_reduce.py`)** reads `/input/documents.txt`, calls `llm.query_batch()` across four sections through `BrokerGateway`'s normalized `/llm/complete` route with host-only credentials, and links all four `observed` `model_called` events to `turn_1`:

```text
$ uv run python examples/code_mode/rlm_map_reduce.py
{
  "run_id": "run-20261222T050950Z-41b9378b",
  "status": "completed",
  "verified": true,
  "code_turns": 1,
  "rlm_calls_observed": 4,
  "rlm_call_turn_ids": [
    "turn_1",
    "turn_1",
    "turn_1",
    "turn_1"
  ],
  "runtime_inventory_sha256": "37a855a0fda2499df654844f61c6bcea44476c4cf100033a3d20689d0e462baf",
  "response": "RLM map-reduce complete:\nexit_code=0\n--- stdout ---\nMapped 4 sections via /llm/complete:\n  [1] SUMMARY(Region NA: Q1 revenue reached $135M with 96% uptime.)\n  [2] SUMMARY(Region EMEA: Q2 revenue reached $150M with 97% uptime.)\n  [3] SUMMARY(Region APAC: Q3 revenue reached $165M with 98% uptime.)\n  [4] SUMMARY(Region LATAM: Q4 revenue reached $180M with 99% uptime.)"
}
```

3. **HITL clarification and policy approval (`examples/code_mode/sql_hitl_approval.py`)** runs under `examples/code_mode/profile_hitl.yaml` against a local SQLite MCP server for payouts. The server exposes `query_flagged` to read flagged rows and `export_payouts` to write ledger updates, with server policy `read_only: false` and `delivery_semantics: unsafe_to_retry`. Attempt 1 parks on a mid-script `provrun_tools.human.ask()` clarification form that has a `ui_doc` table of flagged payouts. Attempt 2 parks on the `approve-payout-export` policy gate in host `BrokerGateway`. Attempt 3 runs `export_payouts` once after a compliance reviewer grants approval. Each attempt seals and verifies its own committed `run://` bundle:

```text
$ uv run python examples/code_mode/sql_hitl_approval.py
{
  "execution_id": "exec-cm-hitl-3f2ca534",
  "final_status": "completed",
  "attempts": [
    {"attempt_index": 1, "run_id": "run-20261231T212751Z-b601996d", "status": "paused", "verified": true},
    {"attempt_index": 2, "run_id": "run-20261231T212753Z-aa4e2d6d", "status": "paused", "verified": true},
    {"attempt_index": 3, "run_id": "run-20261231T212754Z-f72f47b5", "status": "completed", "verified": true}
  ],
  "resolved_waits": [
    {"wait_key": "worker:flagged-payout-clarification", "kind": "clarification", "status": "answered"},
    {"wait_key": "policy:8ca6acc33446602726af416c614fe0eecb161b3cafc5a0f49ceb580dcdf8a395", "kind": "approval", "status": "approved"}
  ],
  "checkpoints_count": 4,
  "export_calls_count": 1,
  "response": "Completed HITL payout workflow:\nexit_code=0\n--- stdout ---\nExported 3 payouts in batch-2026-q4 (comment: Approved worker:flagged-payout-clarification in demo)"
}
```

Pass `--workspace DIR --pause-only` to park at Attempt 1 and resolve the wait in `provui /waits` or `provr waits answer`.

## Pause for human review and recover after crashes

Two offline examples under `examples/hitl_form_app/` show durable workflow steps, zero-React forms (`AppManifest` `input_schema` and `ui_doc`), and `SIGKILL` crash recovery:

1. **Zero-React vendor review (`examples/hitl_form_app/vendor_review.py`)** registers `app://acme/ops/dev/vendor-review/web` with a start form (`VendorIntakeRequest` and `ui_doc`). It runs keyed `WorkflowContext.step()` calls alongside an offline `pydantic_ai.Agent` (`FunctionModel`) step that drafts a risk memo, then pauses on a `human_ask()` wait that uses the custom `VendorDecisionForm`. On resume, completed steps replay from `provrun_effects` instead of running again:

```text
$ uv run python examples/hitl_form_app/vendor_review.py
{
  "app_uri": "app://acme/ops/dev/vendor-review/web",
  "has_start_form": true,
  "execution_id": "exec-vendor-a90b7cfc",
  "final_status": "completed",
  "attempts": [
    {"attempt_index": 1, "run_id": "run-20261231T212743Z-69e5af5b", "status": "paused", "verified": true},
    {"attempt_index": 2, "run_id": "run-20261231T212744Z-5e26de66", "status": "completed", "verified": true}
  ],
  "step_counts": {"screen_vendor": 1, "draft_risk_memo": 1, "finalize_onboarding": 1},
  "resolved_wait": {"wait_key": "workflow:vendor-decision", "status": "answered"}
}
```

2. **`SIGKILL` crash and resume (`examples/hitl_form_app/crash_and_resume_demo.py`)** kills the worker process mid-run with `SIGKILL` after `screen_vendor` commits. It then runs `LocalProcessOrchestrator.reconcile()` to fence the dead epoch (`1` to `2`) and seals Attempt 1 with `attempt_recovered` and `run_failed`. Attempt 2 resumes without running `screen_vendor` again:

```text
$ uv run python examples/hitl_form_app/crash_and_resume_demo.py
{
  "execution_id": "exec-sigkill-4e7763bc",
  "final_status": "completed",
  "reconciled_count": 1,
  "attempt1_epoch": 1,
  "reconciled_epoch": 2,
  "recovered_from_epoch": 2,
  "attempt1_verified": true,
  "attempt2_screen_replayed": true,
  "attempt2_verified": true,
  "attempt3_verified": true,
  "disk_step_counts": {"draft_risk_memo": 1, "finalize_onboarding": 1, "screen_vendor": 1}
}
```

## Where the examples come from

| Examples | Where they ran |
|---|---|
| Every example on this page except "Run a real model", "Code Mode", and "Pause for human review and recover after crashes" | The tour's script, `bash tours/provrun/run.sh`, with moto and a small collector. |
| "Code Mode" | `uv run python examples/code_mode/sql_composition.py`, `rlm_map_reduce.py`, and `sql_hitl_approval.py` inside a local `bwrap` sandbox with local mock MCP and LLM servers. |
| "Pause for human review and recover after crashes" | `uv run python examples/hitl_form_app/vendor_review.py` and `crash_and_resume_demo.py` locally with SQLite `executions.db`, `evidence.db`, and an offline `pydantic_ai.Agent` (`FunctionModel`). |
| "Run a real model" | Step 16 of the tour's script, `bash tours/provrun/run.sh --online`, with Claude Haiku. It needs `ANTHROPIC_API_KEY`, and the tests do not run it. `packages/provrun/examples/claude-run.yaml` and `claude-agent.yaml` run the same on a local file. |

The run IDs, times, version IDs and hashes differ on each run.
