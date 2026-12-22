# Tables and storage

A project keeps its catalog in SQLite (`project.db`) and, when it is opened with
`storage_mode="strata"`, its data in **Strata**: containers of Arrow IPC files next to it. A write
appends to a container and becomes visible when `project.db` commits, so a crash leaves either all
of it or none.

It needs `pip install "ms_flow[parquet]"` (pyarrow and numpy).

## Storage modes

| Mode | Where a table's columns are |
|---|---|
| `sqlite` | In a table of `project.db` |
| `sqlite+volumes` | In a table of `project.db`; its binary columns in the [volumes](payloads.md) |
| `strata` | In Arrow containers under the project; `project.db` keeps only which files there are |

A project remembers the mode it was made with. `Workspace.create_or_open_project(...,
storage_mode="strata")` makes one, and `ProjectStore.open_at` opens one by its path, with no app
around it:

```python
import pyarrow as pa

from ms_flow.api import ProjectStore

db = ProjectStore.open_at("demo_project/project.db", storage_mode="strata")
```

## A table

```python
from ms_flow.strata import Table

people = Table.declare(db, "people", {
    "identity": pa.schema([("name", pa.string()), ("team", pa.string())]),
    "score": pa.schema([("points", pa.float64())]),
}, key=("name",), indexes={"team": "value", "points": "sorted"})
```

- The columns are declared in **groups**: those that are written together. Writing `points` does
  not touch `name`.
- Every row has an integer `id`. With a `key`, `upsert` finds the row its values name; without
  one, a row with no `id` is new.
- `indexes` answer filters on a column (`"value"`: equality; `"sorted"`: ranges too).
- `mode=` declares it on one of the three modes: `upsert`, `delete`, `read`, `scan`, `top`, `ids` and
  `count` are the same on all. What follows about `buffered`, relations and upkeep is for Strata.

```python
people.upsert(pa.table({"name": ["ana", "ben", "eva"], "team": ["red", "blue", "red"]}))
people.upsert(pa.table({"name": ["ana", "eva"], "points": [7.5, 9.0]}))  # the same rows
```

Reads take columns, a filter and a set of ids. A filter is an expression over columns
(`ms_flow.table`), with SQL's rules for nulls:

```python
from ms_flow.table import col

people.read(["name", "points"], where=col("team") == "red")  # a table
people.top([("points", "descending")], 1, ["name"])          # the first rows by an order
red = people.ids(col("team") == "red")                       # an IdSet
people.count(col("points") > 8, ids=red)                     # 1

for batch in people.scan(["points"]):                        # any size: batch by batch
    batch.num_rows
```

`read` is for what fits in memory; `scan` never holds more than a piece of the table. `delete`
takes ids or a filter.

Many small writes cost less inside `buffered`, which commits them together at its end:

```python
with people.buffered():
    people.upsert(pa.table({"name": ["ian"], "team": ["blue"]}))
```

Four more kinds of table serve particular needs: `Table.grouped` (writes by group, without a key),
`Table.versioned` (immutable shards, one version active at a time), `Table.snapshots` (named
versions of a whole table) and `Table.file` (one Arrow part, such as a worker leaves).

## Sets of ids

An `IdSet` is a set of ids kept as bits: a million in a row take 125 kB, and `&`, `|` and `-` work
on whole sets. Reads take one in `ids=`, and it goes to a job as it is.

```python
from ms_flow.strata import IdSet, list_entity_sets, read_entity_set_bits, write_entity_set

chosen = red - IdSet.from_ids([3])
write_entity_set(db, "finalists", chosen, reason="picked by hand")   # kept in the project by name
read_entity_set_bits(db, "finalists").count()
list_entity_sets(db)                                                 # {"finalists": ...}
```

`exclude` and `restore` leave rows of an imported dataset out, and bring them back, without
writing its files again.

## Several writes at once

`publish` commits everything inside it together, or nothing:

```python
with db.publish():
    people.upsert(pa.table({"name": ["zoe"], "team": ["red"]}))
    people.delete(col("name") == "ian")
```

## Relations between tables

`declare_relations` says what the deletion of a row does to others: delete them (`CASCADE`), empty
their column (`SET_NULL`) or refuse (`RESTRICT`).

```python
from ms_flow.strata import CASCADE, Relation, cascade_delete, declare_relations, orphans

notes = Table.declare(db, "notes", {"rows": pa.schema([("person_id", pa.int64()), ("text", pa.string())])})
ana = people.read(["name"], where=col("name") == "ana")
notes.upsert(pa.table({"person_id": ana["id"], "text": ["starts on Monday"]}))
declare_relations(db, [Relation("notes", "person_id", "people", "id", CASCADE)])

with db.publish():
    cascade_delete(db, "people", ana)      # the note goes
    people.delete(ana["id"].to_pylist())   # the row itself is yours to delete
orphans(db)                                # {}: nothing points at a row that is not there
```

## Upkeep

Many small writes leave the rows of an id range in several places, and deleted rows keep their
room. `tidy` rewrites a table that needs it, and does nothing otherwise: call it when no job runs.

```python
from ms_flow.strata import container_usage, tidy_tables

tidy_tables(db, ["people", "notes"])
files, size = container_usage(db)
db.disconnect()
```

A repack may move rows inside the files, and never changes an `id`.

## Libraries

A library is a project that others read from, kept in one place of the machine
(`$MOLSUITE_LIBRARY_HOME`, or its setting). `ms_flow.library` makes, lists, opens and edits them.

- `open_library(path)` opens one read-only: any number of projects may read it at once.
- `edit_library(path)` is a context manager for one editor at a time; each edit counts a revision
  and leaves a line in `library_log`.
- `record_use(project, path)` notes the revision a project took data from, and
  `library_changes(project)` gives the libraries that changed since.

What a library holds is up to the app that made it.
