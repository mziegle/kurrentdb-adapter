# MongoDB standard write path under load

This local benchmark runs the adapter's public TCP listener against a fresh three-member MongoDB replica set from the existing election fixture. Group Commit and Scavenging are disabled. The adapter uses its ordinary majority-journaled writes and the current majority reads for `$all`. There is no injected failover during measurement.

Eight writers each use a separate official-client connection and stream, with at most one BatchAppend outstanding per writer. Each batch carries ten JSON events with a 1,024-byte payload string. A filtered `$all` subscription runs throughout. After five seconds of warmup at 100 events/s, the runner schedules six ascending 10-second stages. All components run on one AMD Ryzen 5 7640HS host (12 logical CPUs), Linux 7.2.15, without workload isolation or network emulation. Node v26.12.0, official client 1.1.1, MongoDB Node driver 6.22.0, container tag `mongo:7`. The app was built from `bfa71e5` plus the local majority-read change. The measured MongoDB service source SHA-256 was `15bb5ef263c1740435b3fcb4851a736fa27462cac9d39f27c322ee00826bcdd9`.

Run from the repository root with Docker available.

```sh
npx --no-install nest build
npm --prefix cli run build
node benchmark/results/mongodb-standard-load/run.cjs benchmark/results/mongodb-standard-load/result.json
```

- Acknowledged and delivered rates count completions within each stage window. Write latency runs from submission to acknowledgement, and delivery latency runs from submission to the in-process subscriber callback. Quantiles use nearest ranks. Dispatch delay measures how far actual submission fell behind the schedule.
- If a writer falls behind, the runner skips the remaining scheduled requests at the end of the window. Those requests were never submitted. A shortfall therefore measures saturation of this eight-writer workload. Failed or ambiguous results count only submitted calls.
- The sentinel allows the consumer to reconcile acknowledged IDs after all writes settle. The runner checks duplicate IDs, unexpected IDs, stream revision order, and increasing global commit positions. The callback has no external side effects or persistent checkpoints. It excludes consumer application work from delivery latency.

Two 10-second-per-stage ramps use independent fresh replica sets. A separate 60-second run checks the 800 events/s level with the same workload.

```sh
node benchmark/results/mongodb-standard-load/run.cjs benchmark/results/mongodb-standard-load/steady-800.json 800 60
```

| Scheduled events/s | Confirmed events/s, ramp 1 / 2 | Write p99 ms, ramp 1 / 2 | Delivery p99 ms, ramp 1 / 2 |
| ---: | ---: | ---: | ---: |
| 100 | 100 / 100 | 42.87 / 43.15 | 51.97 / 52.24 |
| 200 | 200 / 200 | 51.94 / 51.98 | 91.01 / 52.51 |
| 400 | 399 / 399 | 26.88 / 27.26 | 27.63 / 27.53 |
| 800 | 799 / 799 | 17.26 / 25.82 | 26.07 / 26.12 |
| 1,600 | 1,598 / 1,382 | 26.20 / 126.65 | 29.59 / 158.81 |
| 3,200 | 1,360 / 1,377 | 129.23 / 128.09 | 167.80 / 159.62 |

The separate 60-second run delivered all 48,000 acknowledged events at approximately 800 events/s. Write p95/p99 was 14.10/15.04 ms and delivery p95/p99 was 14.52/25.71 ms. Dispatch delay p95 was 0.25 ms and the consumer drained 30 ms after the stage boundary. Across all three measured runs, the consumer observed all 135,430 acknowledged events, with zero failed or ambiguous batches, duplicate or unexpected IDs, or order violations. Warmup and sentinel events are excluded from that count.

At 3,200 events/s the writers submitted only about 43% of the planned batches within the window. At the 1,600 events/s stage the repeat run fell behind, with a 1.62-second p95 dispatch delay. A provisional pilot starting cap of 400 events/s, or 40 ten-event batches/s, leaves a factor of two to the sustained local measurement. Validate that cap on the actual deployment topology using the production client, event distribution and consumer before relying on it. These runs do not establish a production capacity or SLO.
