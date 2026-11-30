# Distributed Systems Coursework

## Overview

- **Part 1 – Sequential MapReduce:** Implementation of the `map_phase` and `reduce_phase` functions.
- **Part 2 – Distributed MapReduce:** Implementation of the Master and Worker modules to coordinate and execute distributed MapReduce tasks.

## Project Structure

| File | Description |
|---|---|
| `mrseq.ex` | Sequential MapReduce implementation |
| `master.ex` | Master process implementation |
| `worker.ex` | Worker process implementation |
| `mr_job.ex` | Provided MapReduce job module |
| `word_count.ex` | Provided word count example |
| `indexer.ex` | Provided inverted index example |

## Submission Deadline

10 December 2026, 16:00

## Message Protocol
- **Worker → Master (Handshake once on startup):** `{:idle, pid}`
- **Master → Worker (Map task):** `{:map, n, split, nR}` (`n` is 0-indexed file index)
- **Worker → Master (Map complete):** `{:map, pid, n, list}` where `list` is `[{r, file}, ...]` (omit `r` if no pairs hashed to bucket `r`)
- **Master → Worker (Reduce task):** `{:reduce, n, files}` (`n` in `0..nR-1`; `files` may be `[]`)
- **Worker → Master (Reduce complete):** `{:reduce, pid, n, file}`
- **Master → Parent (Job complete):** `{:done, out_files}` (ordered by reduce ID `0..nR-1`)

## File Naming & Formatting Rules
- **Collision-free filenames (include worker PID):**
  - Intermediate map file: `"mr-map-#{n}-#{r}-#{inspect(self())}"`
  - Reduce output file: `"mr-out-#{n}-#{inspect(self())}"`
- **Tuple serialization:**
  - Format every line as `"#{inspect({k, v}, printable_limit: :infinity)}\n"`.
  - Parse lines back using `Code.eval_string(line) |> elem(0)`.
  - Keep keys/values as-is; never force string conversion on reduce return values.

## Edge Cases & Fault Tolerance
- **Worker — Empty reduce input (`files == []`):** Must still write an empty output file and send `{:reduce, self(), n, out_file}` (12 marks).
- **Master — Barrier:** Never assign any reduce task until *all* map tasks have completed.
- **Master — Worker crash (`{:DOWN, ...}`):** Monitor workers on `{:idle, pid}` via `Process.monitor(pid)`. If a busy worker crashes, re-queue its task; if an idle worker crashes, remove it from idle list.
- **Master — Stragglers (5000ms):** If a task is not completed within 5 seconds of assignment, re-queue it for another worker (do not kill the slow worker).
- **Master — Duplicate completions:** Accept only the first completion for task `n`; ignore later completions for `n`, though that worker still becomes idle again.