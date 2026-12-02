# ChronoSpec: Constraint-Ledger & Deterministic Verification Harness for Physical-Engineering's Last Exam

* **Harness Name:** `chronospec`
* **GitHub Repository:** https://github.com
* **Submission Commit SHA:** `22c26a93a9e4974b16e4351faab0e860ff9fb24f`
* **Target Model (`submission.yaml`):** `google-cloud/claude-opus-5-5`

---

## 1. Executive Summary & Core Thesis
Physical-Engineering's Last Exam (PLE) evaluates autonomous engineering agents across 85 real-world tasks spanning structural, civil, electrical, and mechanical engineering, each grounded in a multi-format project directory averaging 61 native files. Standard single-loop coding agents fail on PLE because they lose track of governing code limits across superseded revisions, apply irreversible edits to CAD/spreadsheet artifacts without verification, and terminate before executing deterministic engineering checks.

**ChronoSpec** solves these failure modes by wrapping the WebSocket task protocol (`serve.py` / `taskbridge.py`) in a four-stage **Triage → Ledger → Execute → Verify** control loop. By separating read-only constraint extraction from domain-specific MCP tool execution and gating final submission behind automated Python sanity audits, ChronoSpec prevents hard safety violations while keeping long-horizon token usage bounded.

---

## 2. Harness Architecture & Control Flow
*(Figure 1: System Architecture Diagram — render the control flow below as a clean visual figure for the Kaggle Media Gallery)*

```text
[Evaluator WebSocket] <---> [serve.py / taskbridge.py]
                                   │
                                   ▼
                 ┌───────────────────────────────────┐
                 │ Stage 1: Workspace & Spec Triage  │
                 │ (Index files, filter superseded)  │
                 └─────────────────┬─────────────────┘
                                   │
                                   ▼
                 ┌───────────────────────────────────┐
                 │ Stage 2: Constraint Ledger        │
                 │ (constraints.json: limits, paths) │
                 └─────────────────┬─────────────────┘
                                   │
                                   ▼
                 ┌───────────────────────────────────┐
                 │ Stage 3: Domain MCP & Code Loop   │
                 │ (CAD, Spreadsheets, Docs, Email)  │
                 └─────────────────┬─────────────────┘
                                   │
                                   ▼
                 ┌───────────────────────────────────┐
                 │ Stage 4: Verification Gate        │◄──┐
                 │ (Filename, DCR <= 1.0, Code Audit)│   │ Repair
                 └─────────────────┬─────────────────┘   │ Loop
                                   │ (Pass) ─────────────┘
                                   ▼
                       [Submit Final Deliverables]
```

### Stage 1: Project Discovery & Revision Triage
Before any workspace mutation occurs, ChronoSpec runs a read-only inventory script across the task container to classify PDFs, spreadsheets, CAD/IFC models, and correspondence by timestamp and revision index, isolating the latest governing specifications from outdated drafts.

### Stage 2: Persistent Constraint Ledger (`constraints.json`)
From the active specifications and task prompt, the planner populates a structured `constraints.json` ledger recording:
* **Hard Safety & Code Thresholds:** Demand-to-capacity ratios (\(\text{DCR} \le 1.0\)), allowable deflection, voltage-drop ceilings, hydraulic flow rates, and geometric clearances.
* **Required Deliverable Contracts:** Exact output filenames, sheet names, and units expected by the automated grading suite.

### Stage 3: Domain-Routed MCP Execution & Workspace Checkpointing
The solver loop interacts with the task container through `task-tools.ts` and the local MCP servers (documents, spreadsheets, email, CAD) while saving pre-edit snapshots of target files so failed design iterations can be rolled back cleanly without polluting the workspace.

### Stage 4: Deterministic Verification Gate (Self-Check & Repair)
Before signaling task completion, ChronoSpec executes a standalone Python verification pass against `constraints.json`:
1. **Artifact Completeness:** Confirms all required deliverables exist, are non-empty, and match expected schemas.
2. **Safety Margin Audit:** Re-computes governing engineering formulas independently of spreadsheet formulas to verify zero threshold violations (targeting a \(\le 0.95\times\) allowable limit buffer where cost permits).
3. **Targeted Repair:** Any failed assertion triggers a focused repair turn with the exact numerical discrepancy before re-verifying.

---

## 3. Experimental Results: Score vs. Cost Trade-Offs
*(Figure 2: Dev-Set Score vs. Inference Cost Plot — generated from `artifacts/` across the 29 public dev tasks)*

| Configuration | Model API | Mean Dev Score (0–1) | Hard-Check Pass Rate | Avg. Cost / Task ($) | Avg. Runtime / Task |
| :--- | :--- | :---: | :---: | :---: | :---: |
| **Baseline (`submission-template`)** | `google-cloud/claude-opus-5-5` | `[0.XX]` | `[XX%]` | `[.XX]` | `[XXm]` |
| **+ Stage 1–2 (Triage & Ledger)** | `google-cloud/claude-opus-5-5` | `[0.XX]` | `[XX%]` | `[.XX]` | `[XXm]` |
| **+ Stage 4 Verification Gate (Full)** | `google-cloud/claude-opus-5-5` | `[0.XX]` | `[XX%]` | `[.XX]` | `[XXm]` |

* **Trade-Off Analysis:** `[Document how Stage 1–2 reduces wasted exploration tokens on superseded files, and how Stage 4 converts near-miss solutions into full passes.]`

---

## 4. Dev-Set Failure Analysis & Ablations
*(Figure 3: Dev-Set Failure Breakdown Chart — categorizing errors across Structural, Civil, Electrical, and Mechanical dev tasks)*

* **Superseded Specification Drift:** `[Quantify error reduction from revision-header and timestamp triage in Stage 1.]`
* **Borderline Threshold Violations:** `[Quantify reduction in DCR > 1.0 or voltage-drop failures after adding the Stage 4 verification gate.]`
* **Remaining Failure Modes:** `[Identify 1–2 specific dev tasks involving complex 3D CAD/IFC spatial clashes or multi-part rubric nuances and describe future improvements.]`

---

## 5. Reproducibility & Submission Checklist
* **License:** Apache-2.0 (`LICENSE` at repository root).
* **Configuration:** `submission.yaml` configured for `chronospec` using `google-cloud/claude-opus-5-5` with `egress: none`.
* **Validation:** Verified with `uv run python -m kit check ../my-harness` (`ready to submit`) and unpacked `artifacts/` committed at the exact submission SHA above.
