# Disorder writing benchmark design

Compare sequential sparse inserts with twelve workload windows (5 s, 15 s, 30 s, 60 s, 180 s, 600 s, 1800 s, 1 h, 4 h, 1 d, 7 d, 30 d). Use the existing standalone Cargo bench convention rather than Criterion batching: custom output can report workload statistics and verify each resulting dataset without timing verification. Do not change storage behavior or add dependencies.

Use identical unique event timestamps and payloads across cases. Apply a fixed-seed uniform arrival delay of 0 through the window to a configurable fraction of events; default to 100% eligible, not 100% necessarily arriving out of order. Sort by simulated arrival time with a deterministic tie-breaker. Report actual late fraction and maximum distance behind the largest timestamp already seen. The full fixture spans longer than 30 days; no real-time waits.

Use fresh sparse datasets per measurement, with retention, journal and background tasks disabled and the default sparse reserve. Time only the `write()` loop, not data preparation, verification or final flush. Report elapsed time, writes/s and throughput relative to sequential, and verify all timestamps/payloads by sorted readback. This is a randomized stress workload, not an adversarial worst-case bound.
