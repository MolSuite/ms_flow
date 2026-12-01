"""Compile Pydantic field declarations into storage schemas."""
from __future__ import annotations

from dataclasses import dataclass
from types import UnionType
from typing import Annotated, Union, get_args, get_origin



@dataclass(frozen=True, slots=True)
class IntegerWidth:
    bits: int
    signed: bool = True


Int32 = Annotated[int, IntegerWidth(32)]
UInt32 = Annotated[int, IntegerWidth(32, signed=False)]
Int64 = Annotated[int, IntegerWidth(64)]

_SCALARS = {str: "string", bytes: "binary", float: "float64", bool: "bool"}


@dataclass(frozen=True, slots=True)
class Column:
    name: str
    kind: str
    nullable: bool


def compile_columns(model) -> tuple[Column, ...]:
    """Read annotations once. The model does not see record data."""
    columns = []
    for name, field in model.model_fields.items():
        annotation = field.annotation
        args = get_args(annotation) if get_origin(annotation) in (UnionType, Union) else ()
        nullable = type(None) in args
        if nullable and len(args) == 2:
            annotation = next(x for x in args if x is not type(None))
        metadata = field.metadata
        if get_origin(annotation) is Annotated:
            annotation, *inner = get_args(annotation)
            metadata = [*metadata, *inner]
        widths = [m for m in metadata if isinstance(m, IntegerWidth)]
        if annotation is int:
            if len(widths) > 1:
                raise TypeError(f"{name}: declare one integer width")
            width = widths[0] if widths else IntegerWidth(64)
            if width not in (IntegerWidth(32), IntegerWidth(32, False), IntegerWidth(64)):
                raise TypeError(f"{name}: unsupported integer width")
            kind = ("int" if width.signed else "uint") + str(width.bits)
        elif annotation in _SCALARS and not widths:
            kind = _SCALARS[annotation]
        else:
            raise TypeError(f"{name}: unsupported storage type {annotation!r}")
        columns.append(Column(name, kind, nullable))
    if not columns:
        raise ValueError("a collection needs columns")
    return tuple(columns)


def arrow_schema(columns: tuple[Column, ...]):
    import pyarrow as pa

    return pa.schema([pa.field(c.name, pa.type_for_alias(c.kind), nullable=c.nullable) for c in columns])


def sql_table(name, columns: tuple[Column, ...], key=()):
    import sqlalchemy as sa

    types = dict(int32=sa.Integer, uint32=sa.Integer, int64=sa.BigInteger, string=sa.Text,
                 binary=sa.LargeBinary, float64=sa.Float, bool=sa.Boolean)
    names = {c.name: c for c in columns}
    if len(set(key)) != len(key) or any(n not in names or names[n].nullable for n in key):
        raise ValueError("a collection key needs distinct, non-nullable columns")
    table = sa.Table(name, sa.MetaData(),
                     *(sa.Column(c.name, types[c.kind], nullable=c.nullable) for c in columns))
    if key:
        table.append_constraint(sa.PrimaryKeyConstraint(*(table.c[n] for n in key)))
    for c in columns:
        if c.kind in ("int32", "uint32"):
            lo, hi = (-(1 << 31), (1 << 31) - 1) if c.kind == "int32" else (0, (1 << 32) - 1)
            table.append_constraint(sa.CheckConstraint(table.c[c.name].between(lo, hi)))
    return table
