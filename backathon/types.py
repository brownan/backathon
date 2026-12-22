"""Some common pydantic types and validators used throughout"""

from __future__ import annotations

import base64
import enum
import os
import pathlib
import sys
from typing import Annotated
from typing import Any
from typing import NewType

from pydantic import PlainSerializer
from pydantic import PlainValidator
from pydantic import WrapValidator
from pydantic_core.core_schema import ValidationInfo
from pydantic_core.core_schema import ValidatorFunctionWrapHandler

from backathon import dbmodels

# This pydantic type serializes a pathlib.Path into an opaque object that
# will preserve un-decodable bytes in the path without hitting decode errors
# in serialization
PathType = Annotated[
    pathlib.Path,
    PlainSerializer(
        lambda x: base64.urlsafe_b64encode(dbmodels.FSEntry.encode_path(x)).decode(
            "ascii"
        ),
        return_type=str,
    ),
    PlainValidator(
        lambda x: pathlib.Path(os.fsdecode(base64.urlsafe_b64decode(x.encode("ascii"))))
    ),
]


def make_path_printable(path: bytes) -> str:
    """Use the replacement error handler to turn any surrogate codepoints
    into something that won't crash attempts to encode them

    This function is lossy, and should only be used for user-display. Printable
    paths and names can't be used to identify files or objects, because they
    may not be unique.

    """
    return path.decode(sys.getfilesystemencoding(), errors="replace")


PrintableBytes = Annotated[bytes, PlainSerializer(make_path_printable)]

# Strips unprintable characters for user display
PrintablePath = Annotated[
    pathlib.Path,
    PlainSerializer(lambda x: make_path_printable(os.fsencode(x))),
]


def bytes_validator(
    v: Any, handler: ValidatorFunctionWrapHandler, info: ValidationInfo
) -> bytes:
    """If validating in json mode, assume it's hex encoded. Otherwise pass it through"""
    if info.mode == "json" and v is not None:
        assert isinstance(v, str)
        return handler(bytes.fromhex(v))
    return handler(v)


ObjIDType = Annotated[
    NewType("ObjIDType", bytes),
    WrapValidator(bytes_validator),
    PlainSerializer(lambda v: v.hex(), return_type=str, when_used="json-unless-none"),
]


class ObjectType(str, enum.Enum):
    FILE = "file"
    BLOB = "blob"
    TREE = "tree"
    SYMLINK = "symlink"
