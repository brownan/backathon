"""
Pydantic models corresponding to database tables
"""

from __future__ import annotations

import datetime
import os
import pathlib
import sqlite3
from collections.abc import Collection
from collections.abc import Sequence
from functools import cached_property
from typing import Annotated

from pydantic import BaseModel
from pydantic import Field
from pydantic import WrapSerializer

import backathon.db
from backathon.types import ObjectType
from backathon.types import ObjIDType
from backathon.types import make_path_printable


class Object(BaseModel):
    """Represents a row in the object table

    This table keeps track of what objects exist in the remote repository

    The existence of an object in this table implies that an object has been
    committed to the repository.

    The children relation is used in the calculation of garbage objects. If
    an object depends on another in any way, it is added as a "child". Then,
    when a root object is deleted, a set of unreachable garbage objects can
    be calculated.
    """

    # This is the binary representation of the hash of the payload.
    # To get the int representation, you can use int.from_bytes(objid, 'little')
    # To get the hex representation, use objid.hex()
    # To create a bytes representation from a hex representation,
    # use bytes.fromhex(hex_representation)
    objid: ObjIDType

    # These fields are cached about the object. They may or may not have
    # values depending on the object type. Additionally, they may not be
    # filled in after a restore, as the objects have not yet been downloaded
    # and decoded.
    type: ObjectType | None
    uploaded_size: int | None
    file_size: int | None
    last_modified_time: datetime.datetime | None
    sha1: Annotated[
        bytes | None,
        WrapSerializer(func=lambda b, _: b.hex(), when_used="json-unless-none"),
    ]

    # Placeholder indicates the local database knows of the existence of this object in
    # the remote repository, but nothing else (such as its child relations) is known.
    placeholder: bool = False

    # Not stored in the database. Informative field that object putters use when returning
    # the stored object indicating the object already existed, and what's being returned
    # is the existing cached object instead of a newly created object. Used for metering
    # how much data was actually uploaded.
    from_cache: Annotated[bool, Field(exclude=True, repr=False)] = False

    @property
    def objid_hex(self):
        return self.objid.hex()

    @property
    def objid_int(self):
        return int.from_bytes(self.objid, "little")

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, Object)
            and self.objid == other.objid
            and self.type == other.type
            and self.uploaded_size == other.uploaded_size
            and self.file_size == other.file_size
            and self.last_modified_time == other.last_modified_time
            and self.sha1 == other.sha1
        )

    def __str__(self):
        return self.objid_hex[:7]

    def __repr__(self):
        return f"<Object {self.type and self.type.name} {self.objid.hex()}>"

    def add_to_database(
        self,
        db: backathon.db.Database,
        children: Sequence[tuple[ObjIDType, ObjIDType, bytes | None]],
    ):
        """Adds this object and its relations to the database"""
        with db.atomic_or_savepoint(), db.cursor() as cursor:
            try:
                cursor.execute(
                    """
                INSERT INTO objects
                (objid, type, uploaded_size, file_size, last_modified_time, sha1)
                VALUES (?,?,?,?,?,?)
                """,
                    (
                        self.objid,
                        self.type,
                        self.uploaded_size,
                        self.file_size,
                        self.last_modified_time,
                        self.sha1,
                    ),
                )
            except sqlite3.IntegrityError:
                # This can happen if two backup threads try to upload an identical
                # object, which isn't too unlikely in practice. Since they are
                # cryptographically guaranteed to be identical (including relations).
                # The fact that the object was uploaded twice is just inefficient
                # but still results in a consistent database.
                return

            # Add object relations
            cursor.executemany(
                "INSERT INTO object_relations (parent, child, name) VALUES (?,?,?)",
                children,
            )


class ObjectRelation(BaseModel):
    """Represents a row in the object_relations table

    Keeps track of the dependency graph between objects

    This model's primary purpose is to track object relations (when one object
    references another object) so that we can do garbage collection
    calculations purely on the client. This model is not used during a
    restore. During a restore, the object payloads are decoded and the object
    tree traversed from the validated contents of each object.

    This model is also used to support browsing file manifests in the UI.

    The relations table may not be filled in at all after a recovery,
    in which case UI browsing will be impossible or will have to fetch the
    objects on demand. But full restores of an entire snapshot are still
    possible.
    """

    parent: ObjIDType
    child: ObjIDType
    name: bytes | None

    def __repr__(self):
        return f"<ObjectRelation {self.parent.hex()[:7]} - {self.child.hex()[:7]}>"


class FSEntry(BaseModel):
    """Represents a row in the fsentry table

    Keeps track of an entry in the local filesystem, either a directory,
    or a file.

    This tracks the last known state of each filesystem entry, so that it can
    be compared to the actual state of the filesystem to see if it has changed.

    It also keeps track of the last known object ID that was uploaded for
    this object. If obj is null, then this entry is considered "dirty"
    and needs to be uploaded.
    """

    id: int
    objid: ObjIDType | None = None

    # Paths are stored as bytes here and in the database as a reminder that the
    # decoded strings may not be printable due to decoding errors -- we can't
    # generally know the encoding of filesystem names, and filesystems in linux
    # don't have to be valid byte strings in any encoding.
    #
    # The path attribute can be used in most os path apis. To print for console
    # or user output, use the printable_path property. The decoded_path property
    # may be used to manipulate the path as a pathlib.Path object, but still be careful
    # about printing those objects.
    path: bytes

    @staticmethod
    def encode_path(path: pathlib.Path) -> bytes:
        return os.fsencode(path.absolute())

    @cached_property
    def name(self) -> bytes:
        return os.path.basename(self.path)

    @cached_property
    def decoded_path(self) -> pathlib.Path:
        return pathlib.Path(os.fsdecode(self.path))

    @cached_property
    def printable_path(self) -> str:
        """Used in printable representations"""
        return make_path_printable(self.path)

    parent: int | None = None

    new: bool = True

    # These fields are used to determine if an entry has changed
    st_mode: int | None = None
    st_mtime_ns: int | None = None
    st_size: int | None = None

    def _update_stat_info(self, stat_result: os.stat_result):
        self.st_mode = stat_result.st_mode
        self.st_mtime_ns = stat_result.st_mtime_ns
        self.st_size = stat_result.st_size

    def compare_stat_info(self, stat_result: os.stat_result):
        return (
            self.st_mode == stat_result.st_mode
            and self.st_mtime_ns == stat_result.st_mtime_ns
            and self.st_size == stat_result.st_size
        )

    def __repr__(self):
        return f"<FSEntry {self.printable_path}>"

    def __str__(self):
        return self.printable_path

    def matches_glob(self, patterns: Collection[str]) -> bool:
        return any(self.decoded_path.match(pattern) for pattern in patterns)

    def update(
        self,
        db: backathon.db.Database,
        objid: ObjIDType | None,
        new: bool,
        stat_result: os.stat_result,
    ):
        with db.cursor() as cursor:
            cursor.execute(
                """
                UPDATE fsentry SET objid=?, new=?, st_mode=?, st_mtime_ns=?, st_size=?
                WHERE id=?
            """,
                (
                    objid,
                    new,
                    stat_result.st_mode,
                    stat_result.st_mtime_ns,
                    stat_result.st_size,
                    self.id,
                ),
            )
        self.objid = objid
        self.new = new
        self._update_stat_info(stat_result)


class Snapshot(BaseModel):
    """A snapshot of a filesystem at a particular time"""

    id: int
    path: str
    root: ObjIDType
    timestamp: datetime.datetime
