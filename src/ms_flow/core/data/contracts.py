"""What a sink says of where the results of a job go: `ms_flow.sinks` makes them, the writers of
`ms_flow.engine.flow` and `ProjectStore.persist_output_spec` read them."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


class DataContractError(RuntimeError):
    pass


@dataclass(frozen=True)
class FileOutputSpec:
    path: str
    fmt: str = "binary"
    encoding: str = "utf-8"
    ensure_parent: bool = True
    append: bool = False
    per_batch: bool = False

    def __post_init__(self):
        fmt = str(self.fmt).strip().lower() or "binary"
        if fmt not in {"binary", "text", "json"}:
            raise ValueError(f"Invalid file format '{self.fmt}'. Use binary/text/json.")
        if self.append and fmt == "json":
            # Concatenating JSON arrays does not yield valid JSON. For streaming, use
            # fmt="text" with one JSON line per item (JSON Lines).
            raise ValueError("append=True is not supported with fmt='json'. Use fmt='text' (JSON Lines).")
        if self.append and self.per_batch:
            raise ValueError("append and per_batch are exclusive: one file appended, or one file per batch.")
        object.__setattr__(self, "fmt", fmt)


@dataclass(frozen=True)
class DbOutputSpec:
    """Rows of one table (`mode="insert"`), or of several joined by `meta["graph"]` (`mode="graph"`)."""

    table: str
    columns: tuple[str, ...] = ()
    model_path: str = ""
    write_mode: str = "bulk"
    conflict_keys: tuple[str, ...] = ()
    validate_model: bool = False
    mode: str = "insert"
    meta: dict[str, Any] = field(default_factory=dict)

    def __post_init__(self):
        write_mode = str(self.write_mode or "bulk").strip().lower()
        conflict_keys = tuple(str(key).strip() for key in self.conflict_keys if str(key).strip())
        if self.mode not in {"insert", "graph"}:
            raise ValueError("DbOutputSpec supports only mode='insert' or mode='graph'.")
        if write_mode not in {"bulk", "row", "upsert"}:
            raise ValueError(f"Invalid write_mode '{self.write_mode}'. Use bulk/row/upsert.")
        if write_mode == "upsert":
            if not self.model_path:
                raise ValueError("write_mode='upsert' requires model_path.")
            conflict_keys = conflict_keys or ("id",)
        if self.validate_model and not self.model_path:
            raise ValueError("validate_model=True requires model_path.")
        object.__setattr__(self, "write_mode", write_mode)
        object.__setattr__(self, "conflict_keys", conflict_keys)


__all__ = ["DataContractError", "DbOutputSpec", "FileOutputSpec"]
