# How fast it is

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [CLI](../README.md#command-line) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

Compared with Apache DataFusion 56.0.0 from its Python package, which is compiled Rust. Both read the same Parquet files on the same
machine, one after the other.

**In short:** with one thread, a query takes about twice as long as in the original for TPC-H and grouping, three times for joins that
return many rows, and three to four times for the many short queries over texts in ClickBench. Window functions are about as fast. With four
threads the distance grows, because the original makes better use of them.

| Benchmark | Queries | 1 thread | Original | Ratio | 4 threads | Original | Ratio |
| --- | --- | --- | --- | --- | --- | --- | --- |
| TPC-H, scale 1 | 22 | 17.5 s | 9.0 s | 1.9 | 11.0 s | 3.1 s | 3.5 |
| h2o grouping, 10 million rows | 10 | 24.2 s | 11.2 s | 2.2 | 15.3 s | 3.4 s | 4.5 |
| h2o joins, 2 million rows | 5 | 4.8 s | 1.6 s | 2.9 | 4.0 s | 0.9 s | 4.2 |
| h2o windows, 2 million rows | 29 | 18.2 s | 23.3 s | 0.8 | 12.7 s | 11.5 s | 1.1 |
| ClickBench, 2 million rows | 43 | 26.1 s | 7.2 s | 3.6 | 20.5 s | 3.7 s | 5.5 |

The times are the sums over all queries, each the best of three runs. Every query returned as many rows as in the original.

The single queries of TPC-H, in milliseconds:

| Query | 1 thread | Original | Ratio | 4 threads | Original | Ratio |
| --- | --- | --- | --- | --- | --- | --- |
| 1 | 1,140 | 709 | 1.6 | 520 | 217 | 2.4 |
| 2 | 230 | 116 | 2.0 | 278 | 48 | 5.8 |
| 3 | 786 | 372 | 2.1 | 576 | 115 | 5.0 |
| 4 | 357 | 243 | 1.5 | 275 | 73 | 3.8 |
| 5 | 736 | 455 | 1.6 | 554 | 147 | 3.8 |
| 6 | 377 | 213 | 1.8 | 272 | 68 | 4.0 |
| 7 | 1,055 | 439 | 2.4 | 773 | 210 | 3.7 |
| 8 | 846 | 452 | 1.9 | 572 | 152 | 3.8 |
| 9 | 1,315 | 667 | 2.0 | 774 | 254 | 3.0 |
| 10 | 1,027 | 488 | 2.1 | 592 | 170 | 3.5 |
| 11 | 171 | 93 | 1.8 | 155 | 39 | 4.0 |
| 12 | 542 | 247 | 2.2 | 341 | 83 | 4.1 |
| 13 | 1,140 | 450 | 2.5 | 506 | 151 | 3.4 |
| 14 | 550 | 273 | 2.0 | 216 | 87 | 2.5 |
| 15 | 752 | 425 | 1.8 | 333 | 136 | 2.4 |
| 16 | 143 | 76 | 1.9 | 174 | 47 | 3.7 |
| 17 | 1,353 | 820 | 1.6 | 830 | 283 | 2.9 |
| 18 | 1,573 | 757 | 2.1 | 1,064 | 238 | 4.5 |
| 19 | 691 | 398 | 1.7 | 319 | 145 | 2.2 |
| 20 | 1,021 | 383 | 2.7 | 589 | 140 | 4.2 |
| 21 | 1,510 | 876 | 1.7 | 1,072 | 297 | 3.6 |
| 22 | 214 | 78 | 2.7 | 241 | 43 | 5.6 |

Query 15 is three statements: it makes a view, reads it and drops it.

## What to expect

- **Window functions.** 23 of the 29 queries run faster than in the original, with speedups up to 2.4×.
  At the other end of the range, one query takes 3.1 times as long.
- **Short text queries.** Sorting text with `ORDER BY` and `LIMIT 10` takes 0.25 s here and 0.03 s in the original.
  This 8.7× ratio is the largest timing difference in the suite.
- **Threads** make large scans and aggregates faster, 1.6 times for TPC-H as a whole with four. 14 of the 109 queries get slower
  (up to 1.6 times for ClickBench's query 10), and all take more CPU time. Work goes to threads only where the engine expects a gain. Try it
  with your own queries: `new SessionContext({ threads: 4 })`.
- **Memory:** at most 0.7 GB with one thread, and 2.2 GB in the grouping benchmark, which makes ten million groups. With four threads, 1.2 to
  2.7 GB. `memoryLimit` bounds what sorts, joins and groups hold.
- **Start:** loading the package takes about 0.2 s, and the first small query 0.02 s.

## How it was measured

Node 22 on 4 cores of an Intel Xeon with 2.1 GHz in a virtual machine with 16 GB, in December 2026. Times on another machine will differ, the
ratios less so.

The data is random, made for this test:

- **TPC-H** is made by its own generator at scale 1, 6 million order lines. The queries are those in DataFusion's repository.
- **h2o** has the tables of the db-benchmark in smaller sizes, and the queries in DataFusion's repository.
- **ClickBench** runs its 43 queries on synthetic rows with the original table shape. Use these timings to compare local
  runs on the same dataset. Published results use the full 100-million-row file.

To run a benchmark with your own files and queries, with this package and with the original (`pip install datafusion==56.0.0`):

```bash
node bench/run.ts queries.sql orders=orders.parquet,cities=cities.parquet --threads 4 --reps 3
python bench/original.py queries.sql orders=orders.parquet,cities=cities.parquet 4 3
```

Both print the best time and the CPU time of each query, and `bench/run.ts` also the memory of the process.

## Text Top-K

Run `node bench/topk-text.ts` to time the first 50 rows of an ordered text column. It measures the sort operator over
262,144 rows in memory, with separate cases for ASCII, mixed Unicode and repeated empty strings. The script checks
every result against a full sort in UTF-8 byte order and reports the median of 17 runs after seven warmups.
