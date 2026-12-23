"""Times the queries of an SQL file with Apache DataFusion: python bench/original.py FILE.sql NAME=PATH[,NAME=PATH...] [THREADS] [REPS]"""
import re
import sys
import time

import datafusion

file, tables = sys.argv[1:3]
threads, reps = (sys.argv[3:] + ["1", "3"][len(sys.argv) - 3 :])[:2]
ctx = datafusion.SessionContext(datafusion.SessionConfig().set("datafusion.execution.target_partitions", threads))
for table in tables.split(","):
    ctx.register_parquet(*table.split("="))
total = work = 0.0
for i, sql in enumerate((q for q in re.sub(r"(?m)^\s*--.*$", "", open(file).read()).split(";") if q.strip()), 1):
    best = cpu = 1e9
    # Views are made and dropped once.
    for _ in range(1 if re.match(r"\s*(create|drop)", sql, re.I) else int(reps)):
        start, used = time.perf_counter(), time.process_time()
        rows = sum(b.num_rows for b in ctx.sql(sql).collect())
        best, cpu = min(best, time.perf_counter() - start), min(cpu, time.process_time() - used)
    print(f"{i:4} {best * 1000:8.0f} ms {cpu * 1000:8.0f} ms CPU {rows:9} rows")
    total, work = total + best, work + cpu
print(f"total {total * 1000:.0f} ms, CPU {work * 1000:.0f} ms")
