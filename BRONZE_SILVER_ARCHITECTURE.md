# Bronze & Silver Layer — Architecture, Design Choices, Pros & Cons

This is the companion doc to `PIPELINE_STUDY_NOTES.md`. That doc was a line-by-line walkthrough written earlier in the project; a lot has changed since (SCD2 for issues/pulls, the `snapshot_date` → `batch_date` rename, `SparkSubmitOperator` replacing `subprocess.run`, the serial pool, pinned Spark/Delta/AWS SDK versions). This doc is the current, accurate picture — organized around *decisions* and their tradeoffs, since that's what you'll want to revisit when designing the gold layer or explaining this project to someone else.

---

## 1. System overview

```
GitHub REST API
      │ (repo metadata, issues+PRs, commits)
      ▼
┌─────────────────────────┐
│ github_bronze_extracts   │  Airflow DAG — dynamic task mapping over ~40 repos
│  schedule: Sun 2 AM      │  src/extract.py does the actual HTTP + S3 writes
└───────────┬───────────────┘
            │ TriggerDagRunOperator (only if every repo succeeded)
            ▼
┌─────────────────────────┐
│ github_silver_transforms │  Airflow DAG — schedule: None (trigger-only)
│  3x SparkSubmitOperator  │  repo_transform.py, commits_transform.py,
│  (local[*] Spark)        │  issues_transform.py
└───────────┬───────────────┘
            ▼
   Bronze (raw JSON, S3)  →  Silver (Delta Lake, S3)
   one file per API page      one table per entity:
   partitioned by date         repo_metadata, commits, issues, pulls
```

**Stack**: Airflow 3.1.8 (CeleryExecutor, Postgres, Redis) orchestrates; Spark 4.0.4 (via `spark-submit`, not a managed cluster) does the transformation compute; Delta Lake 4.0.1 is the storage format; everything lives on S3. All self-hosted via `docker-compose`, not a managed platform (Databricks, EMR, Glue).

---

## 2. Bronze layer

**Purpose**: land raw GitHub API responses with minimal transformation — one JSON file per API page, partitioned by date/owner/repo. No deduplication, no type casting, no business logic. If GitHub ever changes its response shape, bronze still captures it faithfully; damage is contained to silver.

### 2.1 Incremental fetch window: Airflow's own interval, not a custom checkpoint read

`process_repo` (`github_extract_dag.py`) computes `since_override`/`until_override` directly from `context["data_interval_start"]`/`context["data_interval_end"]` — **for every run type** (scheduled, backfill, manual), unconditionally.

**Pros**: deterministic and reproducible regardless of *how* a run was triggered. A backfill for a historical week fetches exactly that week's window; a manual rerun with an explicit `--logical-date` is just as well-defined. No custom `run_mode` parameter to misuse, and it plugs directly into Airflow's native `airflow backfill create` for multi-week backfills instead of needing bespoke date-range-looping code.

**Cons**: a plain ad-hoc manual trigger with *no* explicit logical date collapses Airflow's interval to a single instant (`data_interval_start == data_interval_end`), which silently produces a **zero-width fetch window** — `since == until`, zero rows fetched. This was a deliberate, accepted tradeoff (confirmed in design discussion), not a bug, but it means "just hit Trigger with no config" is not a safe way to force an ad-hoc refresh; you need an explicit logical date.

### 2.2 Checkpoint read path removed (fixed, no longer vestigial)

Earlier, `s3_checkpoint_read` and the `incremental` flag threading through `fetch_page_and_upload`/`get_total_pages`/both fetch functions were dead code — `process_repo` always passes an explicit `since_override`, so the checkpoint-read fallback (`since_value = ... if incremental else None`) could never execute, and `incremental` itself was never actually read inside any of those function bodies. Both have since been deleted; `since_value` is now just `since_override` directly, with no branching.

`s3_checkpoint_write` is kept (still called when `run_type == SCHEDULED`) — it's **not** dead, just no longer consumed by anything: it's now explicitly documented as an audit-only log of "when did the last scheduled run for this repo/endpoint actually succeed," independent of Airflow's own UI. The fetch window itself always comes from Airflow's own `data_interval`, never from this file.

### 2.3 Dynamic task mapping over all repos (`process_repo.expand(...)`)

One task instance per repo in `repos.json` (~40), rather than a single task looping internally.

**Pros**: per-repo retry, per-repo logs, per-repo success/failure in the Airflow UI — one bad repo's transient 500 doesn't force a retry of all 40. This is the textbook Airflow-native way to fan out over a data-driven list.

**Cons**: at much larger N (hundreds/thousands of repos) this would add scheduler/UI overhead; irrelevant at the current scale.

### 2.4 `since`/`until` for commits, `since`-only for issues

`until_override` is only ever passed to the commits fetch (`fetch_paginated_and_upload_parallel`), never to issues. This isn't a stylistic choice — GitHub's `/issues` endpoint doesn't support an `until` parameter at all, only `/commits` does.

### 2.5 Sequential vs. parallel fetching

Commits use a `ThreadPoolExecutor` (`fetch_paginated_and_upload_parallel`) because GitHub's `/commits` response includes a `Link: rel="last"` header, so the total page count is knowable upfront. Issues don't reliably expose that header, so they're always fetched page-by-page sequentially, following `next` links.

**Pros**: correctly matches a real GitHub API constraint rather than guessing; parallel fetch meaningfully speeds up commit-heavy repos (pytorch, tensorflow, etc.).
**Cons**: none really — this is dictated by the API, not a design tradeoff.

### 2.6 Rate limiting: hand-rolled, not a library

`safe_request` checks `X-RateLimit-Remaining`/`X-RateLimit-Reset` and sleeps until reset, plus generic exponential backoff on request failures.

**Pros**: respects GitHub's *exact* rate-limit semantics (sleeping precisely until reset, not a generic backoff that might undershoot or overshoot).
**Cons**: a library like `tenacity` would express the generic retry/backoff part more declaratively — but the GitHub-specific "sleep until reset timestamp" logic would need custom code either way, so the win is partial.

### 2.7 Partition/label date: `data_interval_end`, not `data_interval_start`

Both the bronze S3 partition path (`run_timestamp` in `process_repo`) and the checkpoint timestamp use `data_interval_end`. This was a deliberate switch (originally used `data_interval_start`) so that bronze and silver are both consistently anchored to "data as of the end of the interval this run covers," and so `build_silver_conf()`'s `process_date` (also `data_interval_end`) lines up with what bronze actually wrote.

**Pros**: bronze and silver read/write the same date without translation logic.
**Cons**: "data as of interval end" vs. "data as of interval start" is a judgment call either way — the actual GitHub data fetched (bounded by `since=start, until=end`) technically represents the *whole* interval, so labeling it by the end date is a convention, not an objectively correct choice. Worth knowing it's a convention if anyone's ever confused about why a Sunday 2 AM run's data is dated that Sunday rather than the *previous* Sunday.

### 2.8 Bronze→silver handoff: `TriggerDagRunOperator`, not Datasets/Assets or a shared schedule

`github_bronze_extracts` ends with a `TriggerDagRunOperator` (gated by `results >> trigger_silver`, so it only fires if **every** mapped `process_repo` instance succeeded) that explicitly creates a new `github_silver_transforms` run with `conf={process_date, owner, repo}` built by a small `build_args`-style task (`build_silver_conf`) rather than Jinja-templated — avoiding the Jinja `None → "None"` string-coercion footgun.

**Pros**: simple, explicit, directly matches "bronze drives silver." No silver reprocessing of a known-incomplete week (if any repo fails, nothing downstream runs for that week at all).
**Cons considered and rejected**:
- *Asset/Dataset-based scheduling* would be more "Airflow-native" for a producer→consumer chain and scale better to multiple downstream consumers, but would change what `context["ds"]`/interval mean for silver, which the current `process_date` resolution logic depends on.
- *`wait_for_completion=False`* (fire-and-forget) means bronze reports success as soon as it *creates* the silver run, not once silver finishes — you have to watch both DAGs to know the whole week actually succeeded end-to-end. Chosen because `wait_for_completion=True` would hold a bronze worker slot open for the full duration of three Spark jobs.
- *All-or-nothing trigger* (only cascade if every repo succeeded) trades availability for correctness — a single failing repo blocks that week's silver entirely, rather than silver running on the 39/40 repos that succeeded.

### 2.9 `Param(None, type=["string", "null"])` instead of bare `None` defaults

`owner`/`repo` (and silver's `process_date`) are declared as explicit typed `Param` objects.

**Pros**: this was a real bug fix, not just defensive style — bare `None` defaults led to ambiguous behavior where a scoped `owner`/`repo` trigger conf was silently ignored and the DAG processed all repos anyway. Explicit typing removed the ambiguity.
**Cons**: none — this is strictly safer than the alternative with no real downside.

---

## 3. Silver layer

**Purpose**: typed, deduplicated, business-ready Delta tables — one per source entity (`repo_metadata`, `commits`, `issues`, `pulls`). Each table's write strategy is chosen to match that entity's actual data semantics, rather than applying one uniform pattern everywhere.

### 3.1 Orchestration: `SparkSubmitOperator`, not `subprocess.run`

`github_transform_dag.py` submits each transform script via `SparkSubmitOperator` (a real `spark-submit` invocation with `packages`/`conf` supplied at the DAG level), replacing an earlier design that shelled out to `python -m src.xxx_transform` with each script building its own `SparkSession`.

**Pros**: proper Spark job isolation (a Spark driver OOM can't take down the Airflow worker process the way an in-process `SparkSession` could); a real Spark UI per job at `:4040`; JAR packages/config live in one place (`SPARK_PACKAGES`/`SPARK_CONF` in the DAG) instead of duplicated across three scripts.
**Cons**: more moving parts — needs a working `spark-submit` binary on the image, a configured Airflow Spark connection (`spark_default`, via `AIRFLOW_CONN_SPARK_DEFAULT`), and the three scripts' own `create_spark_session()` functions are now just `SparkSession.builder.appName(...).getOrCreate()` — if someone edits a script without knowing config now lives in the DAG, they could reasonably (but wrongly) add `.config(...)` calls there expecting them to matter.

### 3.2 Pinned, hand-verified dependency versions

`SPARK_PACKAGES = ["org.apache.hadoop:hadoop-aws:3.4.1", "io.delta:delta-spark_2.13:4.0.1"]`, matched to Spark 4.0.4 (Dockerfile) and PySpark pinned to the exact same version in the `pip install`.

**Pros**: this isn't arbitrary — it resolved two real, debugged issues: (1) PySpark drifting to a newer version than the `spark-submit` binary via unpinned `pip install`, causing Python/JVM protocol mismatches; (2) a classpath conflict from forcing `com.amazonaws:aws-java-sdk-bundle:1.12.262` (AWS SDK v1) alongside the v2 SDK that `hadoop-aws:3.4.1` already pulls in transitively — removing the v1 bundle and its matching v1 credentials-provider config fixed it.
**Cons**: version pins like this are a maintenance liability — any future Spark/Hadoop/Delta bump needs the same careful classpath verification (checking actual resolved JARs in a real run), not just bumping a number and hoping.

### 3.3 Explicit `StructType` bronze schemas, not inferred

Every transform script reads bronze JSON with `spark.read.schema(explicit_schema).json(...)`.

**Pros**: deterministic (no extra inference pass, no risk of two runs inferring different types from different sample files); fails loudly (`AnalysisException`) the moment GitHub's API shape drifts from what the code expects, rather than silently nulling unexpected fields.
**Cons**: the schema must be manually kept in sync with GitHub's API — a new field GitHub adds is invisible until someone updates the schema; a field GitHub removes/renames causes a hard failure rather than a graceful null.

### 3.4 Window-function dedupe, not `dropDuplicates`

Used everywhere (`dedupe_commits`, `dedupe_df`, `dedupe` in repo_transform, and the repo_id lookup in `enrich_with_repo_id`): `Window.partitionBy(key).orderBy(F.col("bronze_ingested_at").desc())` + `row_number() == 1`, instead of `df.dropDuplicates([...])`.

**Pros**: `dropDuplicates` picks an arbitrary row when duplicates exist (non-deterministic across runs); the window-function pattern explicitly says "keep the most recently fetched one," which matters because a rerun can produce two bronze files for the same entity.
**Cons**: slightly more verbose than `dropDuplicates`, and it's a shuffle-based operation either way — no performance win, purely a correctness one.

### 3.5 Broadcast join for repo_id enrichment

`enrich_with_repo_id` wraps the repo lookup table in `F.broadcast(repo_lookup_df)` before joining against the much larger commits/issues/pulls DataFrame.

**Pros**: repo_metadata is tiny (~40 rows) — broadcasting it avoids shuffling the large side of the join entirely, a straightforward and safe optimization at this data scale.
**Cons**: would stop being safe if the number of tracked repos grew into the tens of thousands (Spark's broadcast size limit), but that's far from the current scale.

### 3.6 `.persist(StorageLevel.MEMORY_AND_DISK)` before DQ checks + write

Every script persists its final pre-write DataFrame once, right after the last transformation, and unpersists after the write completes.

**Pros**: the DQ checks (one `.agg()` call) and the final write both consume the same DataFrame — without persisting, Spark would recompute the entire lineage (bronze read → explode → dedupe → broadcast join) twice. `MEMORY_AND_DISK` (not `MEMORY_ONLY`) means it degrades gracefully instead of failing if a partition doesn't fit in memory.
**Cons**: uses more memory/disk on the executors for the duration of the job — negligible at current data volumes, worth watching if repo count or history grows substantially.

### 3.7 Single-aggregation DQ checks, not N separate `.count()` calls

`run_data_quality_checks` in all three scripts computes row count + every null-check + any other count-based metric in **one** `.agg(F.count("*"), F.sum(F.when(...)), ...)` call, reserving a separate aggregation only for the duplicate-groups check (which genuinely needs a `groupBy`, so it can't be folded in).

**Pros**: cut roughly 6-7 separate Spark actions down to 2 per table — each `.count()`/`.filter().count()` was a full pass over the (already persisted, but still non-trivial) DataFrame; this is a real, measurable optimization.
**Cons**: the aggregation expression gets denser/harder to read at a glance compared to separate named variables — mitigated by comments, but it's a real readability-for-performance tradeoff.

### 3.8 `batch_date` derived from `bronze_batch_timestamp`, not `bronze_ingested_at`

`batch_date = F.to_date("bronze_batch_timestamp")` — `bronze_batch_timestamp` is the DAG run's fixed logical interval end (same for every page/repo in one run); `bronze_ingested_at` is the real wall-clock moment each individual page was fetched.

**Pros**: guarantees every row from one logical run lands in exactly one partition, even if the fetch took long enough to cross a UTC midnight boundary. Using wall-clock time instead could silently split one run's data across two date partitions.
**Cons**: none really — this is strictly more correct than the alternative.

### 3.9 Per-table write strategy — the central design decision

This is the part most worth defending if someone asks "why three different merge strategies instead of one consistent pattern":

| Table | Strategy | Why |
|---|---|---|
| `repo_metadata` | Overwrite via `replaceWhere` (scoped to `batch_date` [+ `repo_full_name` if scoped]), accumulating one row per repo per week | Repo stats (stars, size, description) **genuinely change over time** — this is correctly modeled as a dimensional snapshot history, not a single current-state row |
| `commits` | `MERGE ... WHEN NOT MATCHED THEN INSERT` only (no `whenMatchedUpdateAll`), keyed on `(repo_id, commit_id)` | Commits are **immutable** — once made, a commit's SHA/message/author never changes. "Already exists → do nothing" is the semantically correct behavior, not a Type-1 upsert that would pointlessly rewrite unchanged rows |
| `issues` / `pulls` | Full **SCD Type 2** (`valid_from`/`valid_to`/`is_current`), versioned by GitHub's own `updated_at`, change-detected only on a narrow `tracked_columns` list | Issues/PRs **do change state** (open→closed, title edits) and that history has real value (e.g., "how long did this issue stay open") — a Type-1 upsert silently destroys it |

**Pros of this mixed approach**: each table's write semantics match its actual data generation process — this is more correct than forcing one uniform pattern (e.g., SCD2 everywhere would be pure overhead for immutable commits; Type-1 everywhere would destroy issue/PR history).

**Cons**: three different merge implementations to understand and maintain, rather than one. A new engineer joining the project has to learn three patterns instead of one consistent rule. The SCD2 path in particular (`issues_transform.py`'s `write_silver_data`) is the most complex code in the whole silver layer — two sequential Delta operations (an expiry `MERGE` + an append write) because a single `MERGE` cannot both update a matched row in place *and* insert a separate new row from that same matched source record.

**SCD2 specifics worth noting**:
- **Versioned by `updated_at`, not `batch_date`** — `batch_date` only reflects when *our pipeline* happened to fetch something, not when the entity actually changed on GitHub's side; using it for versioning would have meant a weekly fetch lag shows up as a fake "version."
- **`tracked_columns` is a deliberately curated, narrow list** (`issue_title`, `issue_state`, `closed_at`, `state_reason`, + `pull_request_merged_at` for pulls) — high-churn fields like `comments_count`/`body` are excluded on purpose, since a bumped comment count would otherwise spawn a new SCD2 version on almost every fetch. This list is a judgment call that would need revisiting if a future consumer actually wants comment-count trends.
- **Stale-arrival safety verified by trace**: `is_newer = source.updated_at > target.updated_at` uses strict `>`, so a source row with an older or equal `updated_at` than the current version touches neither the expire nor the insert step — a backfill surfacing old data can never regress a newer current version.

### 3.10 `transform_serial_pool` — forcing commits/issues to never run concurrently

A 1-slot Airflow pool assigned to both `transform_commits` and `transform_issues`.

**Pros**: prevents two local Spark jobs (both targeting `local[*]`) from fighting over the same machine's CPU cores simultaneously — a real, observed concern given both run `spark-submit --master local[*]` on the same Docker host.
**Cons**: this is purely a workaround for the `local[*]` deployment choice — on a real multi-node cluster (or even separate `local[*]` resource allocations), these two jobs are logically independent and could run in parallel for real throughput gains. The pool trades that parallelism away for stability, which is the right call *given the current single-machine deployment*, but is a cost that would disappear with a different deployment target (e.g. Databricks, a real Spark cluster).

---

## 4. Known, deliberately-accepted gaps

Worth keeping an honest list, since "pros and cons" should include what's still imperfect by choice rather than oversight:

- **Stale bronze files from reruns are never cleaned up.** Self-healing downstream (silver dedupes by latest `bronze_ingested_at`), but no S3 lifecycle policy exists yet to reclaim the storage.
- **No automated retention/compaction on `repo_metadata`'s weekly-snapshot history** — it grows by one row per repo per week forever, with no `VACUUM`/retention policy configured.
- **`AWS_REGION` is imported and validated as a required env var in `commits_transform.py`/`issues_transform.py` but never actually referenced in Spark config** — dead code, cosmetic only.
- **The zero-width-interval edge case for plain ad-hoc manual triggers** (§2.1) is accepted, not fixed — worth remembering if a manual trigger "does nothing" and it's not obvious why.

---

## 5. Where this leaves the gold layer

Everything bronze/silver produces is immediately usable as gold-layer input: `repo_metadata` (weekly snapshot facts), `commits` (immutable event log), `issues`/`pulls` (full state-change history via SCD2). The SCD2 `valid_from`/`valid_to`/`is_current` columns in particular are exactly the shape a gold-layer "time in status" or "issue lifecycle" metric would need — that was a deliberate design payoff, not an accident.
