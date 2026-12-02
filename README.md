# ChronoSpec — Constraint-Ledger & Deterministic Verification Harness

**ChronoSpec** (`name: chronospec`) is a competition harness for **Physical-Engineering's Last Exam (PLE)** built on top of `taskbridge.Relay` and headless [Pi](https://github.com/badlogic/pi-mono) (`@earendil-works/pi-coding-agent`, `--thinking max`), targeting `google-cloud/claude-opus-5-5`.

## Architecture: 4-Stage Pipeline

```text
Evaluator WebSocket <---> serve.py / taskbridge.py
                                │
                                ▼
          ┌──────────────────────────────────────────────┐
          │ Stage 1: Read-Only Workspace & Spec Triage   │
          │ /tmp/chronospec_triage.py -> inventory,      │
          │ revision/date tags, quarantine superseded    │
          └─────────────────────┬────────────────────────┘
                                │
                                ▼
          ┌──────────────────────────────────────────────┐
          │ Stage 2: Persistent Constraint Ledger        │
          │ /tmp/chronospec_constraints.json             │
          │ (authoritative sources, code limits,         │
          │  deliverable paths/schemas/units)            │
          └─────────────────────┬────────────────────────┘
                                │
                                ▼
          ┌──────────────────────────────────────────────┐
          │ Stage 3: Pre-Edit Snapshot & Domain Pi Loop  │
          │ /tmp/chronospec_backup/ + Pi (--thinking max)│
          │ task-tools.ts + proxied session.mcp_servers  │
          │ <= 0.95x safety buffer & unit discipline     │
          └─────────────────────┬────────────────────────┘
                                │
                                ▼
          ┌──────────────────────────────────────────────┐
          │ Stage 4: Deterministic Verification Gate     │◄──┐
          │ /tmp/chronospec_verify.py                    │   │ 1 Targeted
          │ (existence, size, sheets/formats, DCR/math)  │   │ Pi Repair
          └─────────────────────┬────────────────────────┘   │ Pass
                                │ (Pass / Budget Exhausted)──┘
                                ▼
                  Return session.final_message
```

### Stage Breakdown

1. **Stage 1 — Read-Only Workspace & Revision Triage**: Before mutating anything in `session.workdir`, ChronoSpec runs `/tmp/chronospec_triage.py` inside the task container to inventory all files (`path`, `extension`, `size`, `mtime`) and detect revision/status markers (`Rev`, `Final`, `Draft`, `Superseded`, `IFC`, `Issued for Construction`, `As-Built`, dates). Outdated or superseded siblings are quarantined so they do not contaminate governing engineering assumptions.
2. **Stage 2 — Persistent Constraint Ledger (`/tmp/chronospec_constraints.json`)**: Extracts and persists a structured JSON ledger inside the task container locking in:
   - Authoritative source files vs. quarantined/superseded files and revision groups.
   - Explicit engineering codes/standards (`ASCE`, `AISC`, `ACI`, `NEC`, `NFPA`, `ASHRAE`, `IEEE`, etc.), governing thresholds (`DCR <= 1.0`, allowable deflection `L/240`–`L/600`, voltage drop, clearances, flow rates, safety factors), and `<= 0.95x` target buffers where applicable.
   - Exact required output deliverable paths, file formats, sheet/column schemas, and units.
3. **Stage 3 — Domain-Routed Execution & Pre-Edit Snapshotting**: Copies original input files from `session.workdir` into `/tmp/chronospec_backup/files/` (with SHA-256 manifest) before any edits, then launches headless Pi (`--thinking max`) with `task-tools.ts` and all `session.mcp_servers` proxied through `taskbridge.Relay`. Domain-routed checklists (Structural, Civil/Geotech, Electrical, Mechanical/HVAC/Fire, CAD/BIM, Spreadsheets, MCP) enforce ledger adherence, unit consistency, and clean workspace discipline.
4. **Stage 4 — Deterministic Verification Gate & Targeted Repair**: After Pi completes its primary pass, `/tmp/chronospec_verify.py` checks every deliverable in `/tmp/chronospec_constraints.json` for existence, non-zero size, format/sheet validity (`.xlsx`, `.csv`, `.json`, `.pdf`, `.docx`, `.dxf`, `.ifc`, `.py`, `.md`, `.txt`), zero Excel formula errors (`#REF!`, `#DIV/0!`, `#VALUE!`, `#NAME?`, `#N/A`), governing DCR bounds, and numeric/equation assertions. If any check fails and sufficient time remains, ChronoSpec runs one targeted Pi repair pass fed with the exact failure diagnostics and re-verifies before returning `session.final_message`.

All ChronoSpec helper scripts, ledgers, backups, and verification reports live strictly under `/tmp/` inside the task container so `session.workdir` remains clean.

---

## Competition Run & Submission

Official competition entries must keep `model_api: google-cloud/claude-opus-5-5` (or another Google-sponsored `google-cloud/<id>` model from `uv run python -m kit models`) in `submission.yaml` with **no API keys committed in the repository**.

From the `ple` competition kit directory (next door to this repo):

```bash
# 1. Start the local Vertex AI proxy for google-cloud/* models (see ple/docs/models.md)
gcloud auth application-default login
export VERTEXAI_PROJECT=<your-gcp-project>
export MODEL_PROXY_KEY=$(openssl rand -hex 24)
./kit/model_proxy/start.sh &
export MODEL_PROXY_URL=http://localhost:4000

# 2. Validate, build, and run smoke + MCP checks
uv run python -m kit check ../my-harness --cancel-test

# 3. Run the 29-task dev set and generate ../my-harness/artifacts/
uv run python eval/run.py ../my-harness

# 4. Validate committed artifacts and push one commit with harness + artifacts/
uv run python -m kit artifacts ../my-harness
git -C ../my-harness add -A && git -C ../my-harness commit -m "chronospec harness and dev artifacts"
```

---

## Local Testing with Your Own Model (Never Commit Secrets)

`kit check` and `eval/run.py` support testing locally against either a self-hosted OpenAI-compatible server or commercial provider keys. Keep all keys in an external env file **outside** this repository (e.g., `../ple/local.env`) and restore `model_api: google-cloud/claude-opus-5-5` in `submission.yaml` before committing for submission.

### Option A: Local OpenAI-Compatible Endpoint (`--model-base-url`)

1. Temporarily set in `submission.yaml` (local run only; do not submit this override):
   ```yaml
   model_api: openai-compatible/<served-model-name>
   model_base_url: https://llm.example.org/v1
   ```
2. Put your local gate key in an external file outside the repo:
   ```bash
   echo "MODEL_API_KEY=<your-local-key>" > ../ple/local.env
   ```
3. Run `kit check` or `eval/run.py` with `--model-base-url` pointing at your local server/gate (see `ple/docs/local-models.md`):
   ```bash
   cd ../ple
   uv run python -m kit check ../my-harness \
     --env-file local.env \
     --model-base-url http://localhost:8090/v1
   ```

### Option B: Commercial API Keys (Anthropic, OpenAI, Gemini — Local Runs Only)

1. Temporarily set `model_api` in `submission.yaml` to one of:
   - `anthropic/<model>` (uses `ANTHROPIC_API_KEY`)
   - `openai/<model>` (uses `OPENAI_API_KEY`)
   - `gemini/<model>` (uses `GEMINI_API_KEY`)
2. Store the API key in an external env file **outside** this repo (or export it in your shell):
   ```bash
   echo "ANTHROPIC_API_KEY=sk-ant-..." > ../ple/local.env
   ```
3. Run the kit with `--env-file`:
   ```bash
   cd ../ple
   uv run python -m kit check ../my-harness --env-file local.env
   uv run python eval/run.py ../my-harness --env-file local.env
   ```

> **Security reminder**: Never place API keys in `submission.yaml` or commit `.env` to a public repository. Restore `model_api: google-cloud/claude-opus-5-5` (and remove any temporary `model_base_url`) before committing and submitting.

---

## Repository Files

| File | Purpose |
|---|---|
| `submission.yaml` | Entry metadata (`name: chronospec`), `model_api: google-cloud/claude-opus-5-5`, and `install`/`serve` commands |
| `serve.py` | WebSocket entrypoint handing each task session to `harness.solve` |
| `harness.py` | ChronoSpec 4-stage pipeline (Triage, Constraint Ledger, Snapshot + Pi Execution, Verification Gate + Repair) |
| `task-tools.ts` | Pi extension routing `read`, `write`, `edit`, and `bash` to the task container via `taskbridge.Relay` |
| `taskbridge.py` | PLE competition protocol implementation (`Session`, `Relay`, `MCPClient`, `run_process`) |
| `package.json`, `package-lock.json` | Pinned `@earendil-works/pi-coding-agent` (`1.1.0`) dependency tree |
| `requirements.txt` | Pinned Python dependencies (`websockets==15.0.1`) |
| `artifacts/` | Dev-set outputs generated by `eval/run.py` for portal grading |
