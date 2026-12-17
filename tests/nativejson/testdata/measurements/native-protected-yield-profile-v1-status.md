# Intentionally interrupted diagnostic — not a capacity result

`native-protected-yield-pressure-8cpu-v1.json/.log` and
`native-protected-yield-pressure-cpu-v1.pprof` are a CPU-profile diagnostic of the
final scheduler revision, **not a completed pressure qualification**.

Seeding was unexpectedly slow. At 172.65 seconds, with 528 records in the last
progress sample, the isolated native frontend was intentionally stopped so the
test would exit and flush the CPU profile. The logged invalid connection/EOF is
caused by that deliberate stop. Foreground traffic, convergence deadline and final
raw-data oracle were not reached. Do not count this as an engine capacity failure
or a successful run. The frontend was restarted without removing any data.

Resource sample during seeding: VM process ~247% CPU, Go race-instrumented test
~193% CPU; native container CPU point samples BE3 21.86%, BE2 39.72%, BE1 64.20%,
FE 56.78%, control PostgreSQL 19.78%. Native memory approximately 1.8–1.9 GiB per
BE and 1.68 GiB FE, below their container limits. Disk had 46 GiB available.
This is not a saturated-native-CPU diagnosis or isolated profiler-overhead proof.

Use the separately named unprofiled repeat for the final capacity gate.
