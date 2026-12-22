# Scoped MongoDB primary stepdown for a lab run

This is a manual, one-shot companion to a running kcli lab, not a scheduler and
not part of the kcli report. It does not create, stop or delete a run. Start and
observe the desired run separately; do not use `--cleanup` if its resources and
journals must be preserved. Select the stepdown time explicitly during the load
phase. Run from the repository root on the machine with kubectl access:

```sh
python3 scripts/lab-primary-stepdown.py \
  --context k3d-k3s-default \
  --run-id r-0123456789abcdef \
  --evidence /path/to/new-stepdown-evidence.json
```

Replace the context, run ID and evidence path with the actual values. The evidence
file is created exclusively and is never overwritten. The caller must keep the
process running; it does not schedule an eight-hour run. The script checks the
namespace name, run label and UID; requires three owned MongoDB StatefulSet pods,
the exact lab replica-set membership, healthy members, one primary, and at least
one active run-labelled client Job. It rechecks ownership, pod identities, primary
and active Jobs immediately before issuing **one** `replSetStepDown` without force
(default 60 seconds; `--stepdown-seconds` 10–300). It polls for a different
primary (default 120 seconds; `--wait-seconds` changes the deadline).

The local JSON records UTC timestamps, pod and namespace UIDs, active Job names,
replica-set status, request response and observed primary. A `confirmed` outcome
requires an OK response, a different observed primary and an active client Job
afterwards. Job activity is not proof of actual successful operations at the
instant of stepdown; inspect worker journals/metrics and kcli's final report to
establish load and data correctness. A confirmed failover alone is not a soak PASS.
The script does not check or modify other namespaces, and Kubernetes cannot make
its preflight checks and exec atomic: avoid concurrent namespace/pod replacement,
other elections, and kubeconfig context edits during execution. Pin the context to
the intended isolated cluster; this script does not verify physical isolation or
external database routes. Protect evidence as it includes replica-set status.

A command or connection failure after the request begins leaves outcome
`request_started_unknown`, even if an election actually happened. Do not retry
automatically: inspect the recorded response/error and current topology first.
The script makes no cleanup changes. Test the orchestration without Kubernetes:

```sh
python3 cli/test/primary-stepdown.test.py
```

The test uses a simulated kubectl; it is not evidence of a real election. A
completed idle run is rejected, so test a real election only in a separate,
explicitly disposable active-load run.
