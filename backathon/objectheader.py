"""
Pydantic models for the repository object header
"""

from __future__ import annotations

import datetime
import os
import os.path
from typing import IO
from typing import NamedTuple
from typing import Self
from typing import cast

import msgpack
from pydantic import BaseModel
from pydantic import EncoderProtocol

from backathon.types import ObjectType
from backathon.types import ObjIDType


def decode_objid(s: str) -> ObjIDType:
    return cast(ObjIDType, bytes.fromhex(s))


class BytesHexEncoder(EncoderProtocol):
    @classmethod
    def decode(cls, data: bytes) -> bytes:
        str_data = data.decode("ascii")
        return bytes.fromhex(str_data)

    @classmethod
    def encode(cls, value: bytes) -> bytes:
        return value.hex().lower().encode("ascii")


class ObjectStats(BaseModel):
    """Information in the object payload header related to entries on the filesystem

    e.g. file, tree, and symlink all have these fields in common, but blobs don't

    """

    size: int
    inode: int
    uid: int
    gid: int
    mode: int
    # in nanoseconds since the epoch
    mtime: int
    atime: int

    @classmethod
    def from_stat_result(cls, stat_result: os.stat_result):
        return cls(
            size=stat_result.st_size,
            inode=stat_result.st_ino,
            uid=stat_result.st_uid,
            gid=stat_result.st_gid,
            mode=stat_result.st_mode,
            mtime=stat_result.st_mtime_ns,
            atime=stat_result.st_atime_ns,
        )

    def __rich_repr__(self):
        yield "size", self.size
        yield "inode", self.inode
        yield "uid", self.uid
        yield "gid", self.gid
        yield "mode", oct(self.mode)
        yield (
            "mtime",
            datetime.datetime.fromtimestamp(self.mtime / 1000000000, tz=datetime.UTC)
            .astimezone()
            .strftime("%c %Z"),
        )
        yield (
            "atime",
            datetime.datetime.fromtimestamp(self.atime / 1000000000, tz=datetime.UTC)
            .astimezone()
            .strftime("%c %Z"),
        )


class BlobRef(NamedTuple):
    pos: int
    objid: ObjIDType

    def __rich_repr__(self):
        yield "pos", self.pos
        yield "objid", self.objid.hex()

    def __repr__(self):
        return f"<BlobRef pos={self.pos} objid={self.objid.hex()}>"


class EntryRef(NamedTuple):
    name: bytes
    objid: ObjIDType

    def __rich_repr__(self):
        yield "name", self.printable_name
        yield "objid", self.objid.hex().lower()

    def __repr__(self):
        return f"<EntryRef {self.printable_name} {self.objid.hex()}>"

    @property
    def printable_name(self):
        return self.name.decode("utf-8", errors="replace")


class ObjectHeader(BaseModel):
    """Information that gets serialized into the top of every object payload

    note: `blobs` field is relevant only for FILE types, and `entries` field is relevant
    only for TREE types
    """

    type: ObjectType
    length: int
    stats: ObjectStats | None = None
    blobs: list[BlobRef] | None = None
    entries: list[EntryRef] | None = None

    def __rich_repr__(self):
        yield "type", self.type.name
        yield "length", self.length
        yield "stats", self.stats
        if self.blobs:
            yield "blobs", self.blobs
        if self.entries:
            yield "entries", self.entries

    def model_dump_msgpack(self) -> bytes:
        return cast(bytes, msgpack.packb(self.model_dump(exclude_defaults=True)))

    @classmethod
    def model_load_msgpack(cls, data: bytes) -> Self:
        return cls.model_validate(msgpack.unpackb(data))

    @classmethod
    def from_stream(cls, buf: IO[bytes]) -> Self:
        """Reads the header from the bytes stream and returns an ObjectHeader instance

        Leaves the stream open for reading at the position directly after the header

        """
        unpacker = msgpack.Unpacker(buf)
        header_data = unpacker.unpack()
        buf.seek(unpacker.tell())
        return cls.model_validate(header_data)

    @property
    def file_size(self) -> int | None:
        """Convenience property to get the file size of file objects"""
        return self.stats.size if self.stats is not None else None

    @property
    def last_modified_time(self) -> datetime.datetime | None:
        """Convenience property to get the mtime of a file object"""
        return (
            datetime.datetime.fromtimestamp(
                self.stats.mtime / 1_000_000_000, tz=datetime.UTC
            )
            if self.stats is not None
            else None
        )
