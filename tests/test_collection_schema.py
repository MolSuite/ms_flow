from typing import Annotated, Optional

import pyarrow as pa
import pytest
from pydantic import BaseModel, Field, create_model

from ms_flow.collection_schema import Int32, IntegerWidth, UInt32, arrow_schema, compile_columns


def test_a_model_says_the_columns():
    class Row(BaseModel):
        id: int
        small: Int32
        count: UInt32 | None = None
        name: Optional[str] = Field(None, max_length=5)
        score: float
        ok: bool
        data: bytes

    assert arrow_schema(compile_columns(Row)) == pa.schema([
        pa.field("id", pa.int64(), False), pa.field("small", pa.int32(), False), pa.field("count", pa.uint32()),
        pa.field("name", pa.string()), pa.field("score", pa.float64(), False), pa.field("ok", pa.bool_(), False),
        pa.field("data", pa.binary(), False)])


@pytest.mark.parametrize("annotation, said", [
    (list[int], "unsupported storage type"), (int | str, "unsupported storage type"),
    (Annotated[int, IntegerWidth(8)], "unsupported integer width"),
    (Annotated[int, IntegerWidth(32), IntegerWidth(64)], "one integer width"),
    (Annotated[str, IntegerWidth(32)], "unsupported storage type"),
])
def test_what_cannot_be_stored_is_refused_by_name(annotation, said):
    with pytest.raises(TypeError, match=f"field_x: .*{said}|field_x: {said}"):
        compile_columns(create_model("Row", field_x=(annotation, ...)))


def test_a_collection_needs_columns():
    with pytest.raises(ValueError, match="needs columns"):
        compile_columns(create_model("Empty"))
