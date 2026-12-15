# Benchmark of ordered partition execution (OPE)

This directory has one program for each SmartRabbit query of TPC-H (`qNN.cpp`) and a shared framework (`ope_framework.hpp`, `ope_framework.cpp`). Each program compares the blocking Hyrise plan with interactive plans that are written by hand. The interactive plans follow the approach in `approach/ordered_partition_execution.md` of the thesis repository.

## Program

Each program gives a `QuerySpec`:

- `sql`: the SmartRabbit version of the query in Hyrise syntax. The dates of the Hyrise TPC-H tables are strings (`'1995-03-15'`). Use `SUBSTR(col, 1, 4)` for `extract(year FROM col)` and `SUBSTR(c_phone, 1, 2)` for `substring(c_phone FROM 1 FOR 2)`.
- `ordering`: the ordering `O` (step 1 of the approach) over the result columns of `sql`. The interactive plan must emit its rows in this order. `O` can extend the `ORDER BY` of the query.
- `plans`: one or more interactive plans. Each plan is a function `void(PlanContext&)`.
- `setup` (optional): runs one time after the data generation, outside the timed runs. Use it only for the information that a planner has before the query starts.

A plan calls `context.prepare(...)` for the preparation (step 3) and then `context.run_units(spec)` for the work units and the output (steps 4 and 5). See `q01.cpp` (prepared partitioned `D`, many units in each group) and `q09.cpp` (scan mode, units from value ranges, batches that double).

### Units and groups

`UnitSpec<Partial>` describes the units. The units come in ascending order of their lower bound. Each unit belongs to a group, and each group is a range of `O`. All result rows with a key in the range of a group come from the units of this group. The task that completes the last unit of a group merges the partial results (`merge`) and makes the sorted rows of the group (`finalize`). The output step emits the groups in their order (watermark).

- `phase1(unit)` runs in the generator thread (scan mode). It can start worker tasks with `run_tasks()`.
- `phase2(unit)` runs as one task with a high priority. It must not wait for other tasks, so it must not call `run_tasks()` or `run_sql()`.
- At most `W` (number of workers) units are in phase 2 at one time.

## Rules for the plans

1. All work that reads table data happens inside the timed run. A plan must not keep data between runs.
2. A plan can use what the stored tables give: the dictionaries of the segments, the chunk statistics and the key constraints. It computes everything else in the run.
3. A plan can use the constants of the query text. It must not use other knowledge about the data (for example the number of result rows or the values that occur).
4. The rows must be equal to the result of the blocking plan (numbers with a relative tolerance of 1e-6), and they must be sorted by `O`.
5. Hyrise computes an arithmetic expression on `float` columns with `float` rounding and sums in `double`. Use `#pragma clang fp contract(off)` in a function that computes such expressions.

## Performance notes

- Use `iterate_value_ids()` for filters and keys on dictionary columns. It tests the dictionary one time and then compares integers.
- A preparation part runs in its own thread. Use `run_tasks()` to scan the stored chunks in parallel.
- A preparation part can use `run_sql()` for a subtree, for example a subquery or a filter that is hard to write. This is the same work as in the blocking plan.
- Build large hash tables in parallel (see `prepare_orders()` in `q09.cpp`: radix parts).
- A scan in phase 1 must not branch on the data (see `scan_lineitem()` in `q09.cpp`).

## Build and run

Build one program (the lock keeps two builds from running at the same time):

```bash
cd /home/user/Masterthesis/hyrise/cmake-build-release && flock /home/user/ope_work/build.lock ninja -j2 hyriseOpe_q01
```

Run it from the work directory, because the programs cache the tables there:

```bash
cd /home/user/ope_work && /home/user/Masterthesis/hyrise/cmake-build-release/hyriseOpe_q01 0.1 3 q01_sf0.1.json check,solo,dual
```

The arguments are: scale factor, runs, JSON file, parts (`check`, `solo`, `dual`), workers (0: all cores) and the names of the plans (empty: all). The exit code is 0 if all runs are correct. At SF 1, a program needs about 6 GB of memory, so run only one SF 1 program at a time (`flock /home/user/ope_work/sf1.lock ...`).
