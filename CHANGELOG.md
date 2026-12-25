# Changelog

Versions are git tags. While the version is 0.x, a minor one may change the API: what an app has to
change is under **Removed** and **Changed**. Before 0.14, see the
[releases](https://github.com/MolSuite/ms_flow/releases).

## 0.14.0 (2026-12-25)

### Added

- **Strata**: a third way for a project to keep its data (`storage_mode="strata"`), in Arrow IPC
  containers that become visible when `project.db` commits. `sqlite` and `sqlite+volumes` stay.
- `ms_flow.strata.Table`: declared tables with column groups, natural keys, indexes, sorted pages,
  streamed reads and idle upkeep, the same on the three modes.
- `join_after` on a table: the small shards a job writes little by little are joined while it runs, so
  reads stay fast without waiting for the job to end.
- Segments (`GroupedTable.write(..., segment=)`): the small writes of a long job wait in files of its own
  and pass to the table's container once, as whole shards.
- `ms_flow.table.encode_table` and `GroupedTable.write_encoded`: a worker returns its rows as shards
  already compressed, and the process that stores them appends the bytes.
- `ms_flow.table_reads.HeldColumns`: filters over columns held in RAM, from any source keyed by an
  integer id. After a write only what changed is read again.
- What a process holds in RAM (table columns, order indexes, `HeldColumns`) is under one limit: a
  tenth of the machine's memory, or `MSFLOW_CACHE_MB`.
- `ms_flow.table`: filters as expressions that run on Arrow and on SQL.
- `IdSet`, named entity sets, exclusions that can be restored, and relations between tables
  (cascade, set null, restrict, orphan check).
- Shard containers: merge, repack into fuller files with the same ids, and references from one
  project to the data of another.
- `ms_flow.library`: projects others read from, with an edit mode, revisions, a log and a card.
- `Workspace(read_host="process")`, or `MSFLOW_READ_HOST=process`: a project's reads for its window
  (`Workspace.read`) run in a process of their own, so a busy job does not slow them down. Off by
  default; Linux and macOS. An `AppRuntime` takes `read_host` too.
- `general.zstd_level`, or `MSFLOW_ZSTD_LEVEL`: how hard zstd compresses what a project writes.
- `Workspace.request` runs an app's function where the engine runs. `Engine.cancel(keep_dependents=True)`.
- A job can stop after a streak of failed chunks, and says how many it has computed and delivered.
- Ray without a shared disk: files land once per node; tasks that read this disk stay on this machine.
- The package ships its types (`py.typed`).

### Changed

- The SQLite write lock is waited for up to 120 s.
- Containers and volumes are written with zstd level 1, not 3: about a third less CPU for much the same size.
- A task's peak memory is its own, not what its worker inherited from the app.
- The Ray of a Slurm job and of machines over ssh starts with the highest limit of open files allowed.

### Fixed

- A job is on disk before `submit` returns: an app that dies right after leaves it interrupted, not lost.
- An error of the engine process that cannot be unpickled reaches the app instead of hanging it.
- A task on a thread that takes its process down fails its chunk instead of leaving the job running.
- Ray: a full disk while bringing a result is reported as such, not as a lost worker.
- Ray 2.61, which asks for a token: the Ray of a Slurm job on several nodes makes its own, and `read_metrics`
  shows it. The `ray` extra installs `ray[default]`, without which a node has no metrics.
- Volumes read more than 2 GiB at once and keep payloads of more than 4 GiB.

### Removed

- The data transport of the old engine: `ms_flow.core.data.{bridge,planner,runtime,project_output,backends}`
  and `ms_flow.specs.output`.
- From `ms_flow.api` and `ms_flow.specs`: `project_file`, `project_file_out`, `project_table_out`,
  `simple_items`, `FileArtifact`, `FileInputSpec`, `ProjectOutputDirSpec`. A job's `output` is a sink
  (`table_sink`, `graph_sink`, `file_sink`).
- `db_role`, `db_path`, `schema` and `root` of the sinks: they write in the job's project.
- From `ProjectStore`, functions nothing used: `page_after` and `stream_keyset` (use `ms_flow.query.db_pages`),
  `update_rows` (use `update_where`) and `insert_batch` (use `insert_rows`).
- `catalog.create_generation` and `catalog.activate_generation`: other names of `create_version` and
  `activate_version`.
- `producer_job_id` of `GroupedTable.write` and `GroupedTable.delete`, which was ignored.
