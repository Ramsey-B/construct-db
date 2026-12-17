# Pressure v1: host-suspend-contaminated failure

`native-postcleanup-pressure-4cpu-v1.json/.log` remains `passed=false`.
Do not count it as either a capacity pass or clean evidence of saturation.

The Go test reports 362.56 seconds, including 101.011 seconds of seeding. It
checks 1,547 acknowledged writes and 1,860 exact queries, and completes four of
eight expansions. At the last sample (250.465 seconds of traffic), every second
bulk copy is complete; dirty counts are 65, 78, 78, 41 and declining. Final raw
verification and reclamation are not reached. The error is a native execution
start-RPC timeout, with `Complete=false`, not an accepted inexact result.

The engine error reports a 900-second timeout and 1,001 seconds already elapsed.
Payload-free audit correlation for `nativejson_soak_dls6me7tdgwo` shows:

- First query timestamp: 2026-09-29 23:17:17.808 UTC.
- Failed query `746d6a0156c34632-98b919021c62f5dc`: timestamp
  23:23:48.761, `Time(ms)=1001590`, `ErrorCode=1105`, CPU 20 ms,
  RPC phase 1 time 1,001,566 ms. A duplicate audit entry has the same query ID;
  it is not a second independent query.
- Two other error-1105 query IDs starting at 23:23:48 report 1,001,888 and
  1,002,043 ms, also with duplicate audit entries.
- Last matching query timestamp: 23:40:46.631 UTC.

The query timestamps span about 23.5 minutes, whereas Go reports about six
minutes. The test namespace's encoded creation time independently decodes to
23:17:17.596 UTC. Host `pmset` event metadata during that interval includes:

```
2026-09-29 17:22:25 -0600 Sleep due to 'Clamshell Sleep'
2026-09-29 17:23:41 -0600 Sleep due to 'Maintenance Sleep'
2026-09-29 17:23:42 -0600 Wake
2026-09-29 17:40:24 -0600 DarkWake
```

This is strong evidence of host-suspend contamination rather than a clean
steady-state query-cost observation. It does not establish every detail of the
engine's timeout arithmetic or excuse the failed availability check.

At 23:44:25 UTC, host and FE clocks agree to the second. FE and all three BEs
report `OOMKilled=false` and zero restarts. They started at 22:42:54 / 22:43:14
UTC. These are post-event checks, not evidence that clocks never stepped earlier.

Repeat v2 retains all query/proof checks, resource limits, slot counts and the
300-second convergence budget. It adds command-lifetime `caffeinate -i -s -t 750`
on the AC-powered host and wall/monotonic elapsed-time reporting. The assertion
does not change permanent power settings or promise to override manual lid/sleep
actions. A clock discrepancy above one second makes the test fail rather than
allowing suspended elapsed time to qualify as a capacity success.
