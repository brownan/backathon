from __future__ import annotations

import json
import logging
from functools import lru_cache
from typing import TYPE_CHECKING
from typing import Annotated
from typing import Any

import pydantic

from backathon.asyncutils import StateTracker

if TYPE_CHECKING:
    from backathon.db import Database
from backathon.retention import RetentionSettings
from backathon.schedule import ScheduleSettings
from backathon.types import PathType

logger = logging.getLogger("backathon.settings")

MakeSqliteAdaptable = object()


@lru_cache
def fields_to_adapt(cls: type[pydantic.BaseModel]) -> frozenset[str]:
    ret = frozenset(
        name
        for name, field in cls.model_fields.items()
        if MakeSqliteAdaptable in field.metadata
    )
    return ret


class Settings(pydantic.BaseModel):
    """Backathon settings

    This class is used a bit differently than a normal pydantic model when
    saving and loading to/from the database.

    Instead of serializing the entire instance using .model_dump_json(),
    we dump each individual field to json with a type adapter for the field's
    type, and then store each field in a separate row in the sqlite settings
    table.

    This lets us edit individual fields in the database instead of reading/
    writing one giant json blob.
    """

    encrypter: Annotated[
        pydantic.ImportString,
        pydantic.Field(title="Encryption Backend", description="The encryption backend"),
    ]

    encrypter_config: Annotated[
        pydantic.JsonValue,
        MakeSqliteAdaptable,
        pydantic.Field(
            title="Encrypter Config", description="Encrypter configuration, in JSON"
        ),
    ]

    storage: Annotated[
        pydantic.ImportString,
        pydantic.Field(
            title="Storage Backend",
            description="Storage backend to use for backed-up data",
        ),
    ]
    storage_config: Annotated[
        pydantic.JsonValue,
        MakeSqliteAdaptable,
        pydantic.Field(
            title="Storage Config", description="Storage configuration, in JSON"
        ),
    ]

    enable_compression: Annotated[
        bool,
        pydantic.Field(
            title="Enable Compression",
            description="Whether to enable compression of backed-up data",
        ),
    ] = True

    excludes: Annotated[
        set[PathType],
        MakeSqliteAdaptable,
        pydantic.Field(
            default_factory=set,
            title="Excludes",
            description="Local directories to exclude from backup",
        ),
    ]

    inline_threshold: Annotated[
        int,
        pydantic.Field(
            title="Inline Threshold",
            description="Maximum size for files to automatically inline into INODE"
            " objects instead of uploading as separate BLOBS",
            ge=0,
        ),
    ] = 2**20

    chunk_threshold: Annotated[
        int,
        pydantic.Field(
            title="Chunk Threshold",
            description="Maximum size for files to be uploaded into a single BLOB"
            " object. Files above this size will be split into multiple BLOBS",
            ge=0,
        ),
    ] = 30 * 2**20

    chunk_size: Annotated[
        int,
        pydantic.Field(
            title="Chunk Size",
            description="Size of file chunks for files larger than the chunk_threshold "
            "parameter",
            ge=2**16,
        ),
    ] = 2**16

    max_backup_workers: Annotated[
        int | None,
        pydantic.Field(
            title="Max Backup Workers",
            description="Maximum number of backup workers, for parallelized backups. "
            "If not set, defaults to 8 more than the number of CPU cores",
            gt=1,
        ),
    ] = None

    schedule_settings: Annotated[
        ScheduleSettings,
        MakeSqliteAdaptable,
        pydantic.Field(
            title="Schedule Settings", default_factory=lambda: ScheduleSettings()
        ),
    ]

    retention_settings: Annotated[
        RetentionSettings,
        MakeSqliteAdaptable,
        pydantic.Field(
            title="Retention Settings",
            default_factory=lambda: RetentionSettings(enabled=False, buckets=[]),
        ),
    ]

    _settings_update: StateTracker = pydantic.PrivateAttr()

    def model_post_init(self, context: Any):
        self._settings_updates = StateTracker(self)

    def save(self, db: Database):
        with db.atomic(), db.cursor() as cursor:
            for key, value in self.model_dump(mode="json").items():
                if key in fields_to_adapt(type(self)) and value is not None:
                    value = json.dumps(value)

                cursor.execute("INSERT INTO settings VALUES (?,?)", (key, value))
        self._settings_updates.update_state(self)

    @classmethod
    def load(cls, db: Database):
        with db.cursor() as cursor:
            cursor.execute("SELECT key, value FROM settings")
            all_data = dict(cursor)
        for key in all_data:
            if key in fields_to_adapt(cls):
                cur_value = all_data[key]
                if isinstance(cur_value, str):
                    all_data[key] = json.loads(cur_value)
        return cls.model_validate(all_data)


class MarkerData(pydantic.BaseModel):
    name: str
    version: str
    encrypter: pydantic.ImportString
    encrypter_params: pydantic.JsonValue
