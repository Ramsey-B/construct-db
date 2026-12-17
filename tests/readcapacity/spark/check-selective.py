"""Reject incomplete, inaccurate or full-scan changed-count tests."""

import json
import sys
from pathlib import Path


def events(file, event):
    for line in file.read_text().splitlines():
        if line.startswith(event + " "):
            yield dict(item.split("=", 1) for item in line.split()[1:])


def assess(directory):
    log = directory / "2_changes.log"
    outcomes = {r["shape"] + "_" + r["unrelated"]: r for r in events(log, "PROBE_PASS")}
    bucket = {r["test"]: r for r in events(log, "COUNT_IO")}
    tasks = {r["phase"]: r for r in events(log, "COUNT_METRICS")}
    result = {}
    for shape in ("sparse", "wide"):
        for size in ("100000", "1000000"):
            test = shape + "_" + size
            record = outcomes[test]
            if (record["changed_records"] != "100" or record["current"] != "true"
                    or record["previous"] != "true"):
                raise ValueError("Incomplete mutation control " + test)
            io = bucket[test]
            ranges = [r for worker in ("worker1", "worker2")
                      for r in events(directory / ("2_changes-" + worker + "-ranges.txt"), "COUNT_RANGES")
                      if r["test"] == test]
            transferred = sum(int(r["bytes"]) for r in ranges)
            requests = sum(int(r["requests"]) for r in ranges)
            total = int(io["prior_bytes"])
            if not (0 < transferred < total and 0 < requests <= int(io["gets"])
                    and transferred <= int(io["sent_bytes"])):
                raise ValueError(f"{test} missing or excessive range reads {transferred}/{total}, {requests} GETs")
            task = tasks["refresh_" + test]
            result[test] = dict(prior_bytes=total, prior_rows=int(io["prior_rows"]),
                                prior_groups=int(io["prior_groups"]), range_bytes=transferred,
                                range_requests=requests, node_gets=int(io["gets"]),
                                node_sent_bytes=int(io["sent_bytes"]), signed_rows=int(record["signed_rows"]),
                                task_input_rows=int(task["input_rows"]), task_cpu_ms=int(task["executor_cpu_ms"]),
                                elapsed_ms=int(task["ms"]))
        if result[shape + "_100000"]["signed_rows"] != result[shape + "_1000000"]["signed_rows"]:
            raise ValueError("Different change volume " + shape)
    return result


if __name__ == "__main__":
    print(json.dumps(assess(Path(sys.argv[1])), indent=2))
