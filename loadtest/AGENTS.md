# Loadtest Agent Notes

This file applies to work under `loadtest/`.

## Run Notes

- After every load-test run, investigation, or change that affects load-test interpretation, update `loadtest/RUN_NOTES.md`.
- Include the run id, scenario name, date, topology, key throughput/latency/error numbers, and the current interpretation.
- If a run changes the bottleneck hypothesis, state the old hypothesis, the new evidence, and the next experiment or metric to add.
- Do not rely on generated `loadtest/results/**` artifacts as the only handoff. Summarize the important facts in `RUN_NOTES.md` so the next agent can start from tracked context.

## Generated Artifacts

- Treat `loadtest/results/**` as generated run output unless the user explicitly asks to preserve or inspect a specific artifact.
- Prefer linking to result paths in `RUN_NOTES.md` only when the exact artifact is important for reproducing an analysis.
