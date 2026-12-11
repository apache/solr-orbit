---
name: finish-converted-workload
description: Take a workload written by `convert-workload` to a Solr workload that runs and answers like the original. Use when `CONVERTED.md` lists operations left out or parameter sources to port, or when a converted workload fails or measures something other than the original.
disable-model-invocation: true
---

# Finish a converted workload

Use `/finish-converted-workload <workload name>` after `solr-orbit convert-workload`. The converter writes what can be written once and the same way every time: operations, test procedures, config sets, names. This skill is for the rest, which needs a decision or a Solr request written by hand: the sources `workload.py` registers, and the operations the converter left out.

## Not this skill

- Writing a workload from scratch: see `CREATE_WORKLOAD_GUIDE.md`.
- A construct the converter should have handled in every workload: fix the converter and regenerate; do not edit the output by hand (see "The converter and the runtime" in `AGENTS.md`).

## Steps

1. Run the converter and read `CONVERTED.md` completely: "Skipped Operations" (left out, with the reason), "Conversion Issues", and "workload.py: to port" (each source, with its line and what the port has to do). The same lines carry a `# TODO(solr-orbit)` comment in `workload.py`.
2. For each operation left out, keep the decision unless Solr can do it. Some are left out because Solr works in another way; then the right result is the reason in `CONVERTED.md`, not a port.
3. For each source in `workload.py` that is marked, write what Solr needs and replace the copied code; nothing translates an OpenSearch request while a benchmark runs, so do not wrap it. A parameter source: [param-sources.md](param-sources.md). A value source for `--randomization-enabled`: [value-sources.md](value-sources.md). A source marked "its operation is left out" is removed, and so is any function that calls the other engine's client, registered or not.
4. Run the workload with `--test-mode` against a Solr node and read the error rate of every task: it is under `results.op_metrics[].error_rate` in `~/.solr-orbit/benchmarks/test-runs/<run-id>/test_run.json`. Run it again with `--randomization-enabled` only if `workload.py` registers a value source; otherwise the second run exercises nothing new. An operation that returns every document or none is wrong even when it does not fail, and a run does not report `numFound`: send one `params()` body to Solr and read it (see `param-sources.md`).
5. If the original engine is at hand, run the same input on both and compare: [compare-with-original.md](compare-with-original.md).
6. Open the PR with the converter's output as it is, the hand-written `workload.py`, and the measurement. If the same manual edit was needed in more than one workload, that is a converter change, and it goes first.

## Do not

- Edit generated operations or procedures by hand to make a run pass.
- Leave an operation that measures something other than the original: remove it and say why.
- Copy a number or a claim from another workload's PR; measure this one.

## Example

`geonames` and `nyc_taxis` in `solr-orbit-workloads`: `workload.py` builds Solr JSON for every parameter source and draws ISO 8601 dates, and the rest is the converter's output.

## Depends on (remove each line when it is merged and the step above is true)

- Steps 1 and 3: `CONVERTED.md` lists each source of `workload.py`, and each carries a `# TODO(solr-orbit)` comment. In apache/solr-orbit#187, not merged.
