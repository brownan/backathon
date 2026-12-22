from __future__ import annotations

import asyncio
import datetime
import enum
import json
import logging
import traceback
from typing import TYPE_CHECKING
from typing import Concatenate
from typing import cast

from pydantic import BaseModel
from pydantic import JsonValue

from backathon.asyncutils import StateTracker
from backathon.exceptions import ObjectDoesNotExist

if TYPE_CHECKING:
    from collections.abc import Awaitable
    from collections.abc import Callable

    from backathon.db import Database

logger = logging.getLogger("backathon.job")


class JobTypes(enum.StrEnum):
    SCAN = "scan"
    BACKUP = "backup"
    RESTORE = "restore"
    GC = "gc"
    REPAIR = "repair"


class Status(enum.StrEnum):
    RUNNING = "running"
    DONE = "done"
    FAILED = "failed"
    CANCELLED = "cancelled"


class JobInfo(BaseModel):
    """Info about a job for sending on the wire to the frontend, plus methods for
    saving and loading to/from the db.

    """

    id: int
    job_type: JobTypes
    start_time: datetime.datetime
    end_time: datetime.datetime | None = None
    kwargs: dict[str, JsonValue] = {}
    status: Status
    error_msg: str | None = None
    traceback: str | None = None
    progress: dict[str, JsonValue] | None = None

    @classmethod
    def insert(
        cls,
        db: Database,
        job_event_bus: StateTracker[JobInfo | None],
        job_type: JobTypes,
        start_time: datetime.datetime,
        kwargs: dict[str, JsonValue],
        status: Status,
    ) -> JobInfo:
        with db.cursor() as cursor:
            cursor.execute(
                """
                INSERT INTO jobs (job_type, start_time, kwargs, status) VALUES (?,?,?,?) RETURNING id
            """,
                (
                    job_type,
                    start_time,
                    json.dumps(kwargs),
                    status,
                ),
            )
            job_id = cursor.fetchone()[0]

        job_obj = cls.model_construct(
            id=job_id,
            job_type=job_type,
            start_time=start_time,
            kwargs=kwargs,
            status=status,
        )
        job_event_bus.update_state(job_obj)
        return job_obj

    def update(self, db: Database, job_event_bus: StateTracker[JobInfo | None]) -> None:
        with db.cursor() as cursor:
            cursor.execute(
                """
            UPDATE jobs SET end_time=?, status=?, error_msg=?, traceback=?, progress=? WHERE id=?
            """,
                (
                    self.end_time,
                    self.status,
                    self.error_msg,
                    self.traceback,
                    json.dumps(self.progress) if self.progress is not None else None,
                    self.id,
                ),
            )
        job_event_bus.update_state(self)

    @classmethod
    def get(cls, db: Database, job_id: int) -> JobInfo:
        with db.cursor(retdict=True) as cursor:
            cursor.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
            data = cursor.fetchone()
            if data is None:
                raise ObjectDoesNotExist()
        return cls(
            id=data["id"],
            job_type=data["job_type"],
            start_time=data["start_time"],
            end_time=data["end_time"],
            kwargs=json.loads(data["kwargs"]),
            status=data["status"],
            error_msg=data["error_msg"],
            traceback=data["traceback"],
            progress=json.loads(data["progress"])
            if data["progress"] is not None
            else None,
        )


class JobAlreadyRunning(Exception):
    pass


class JobNotRunning(Exception):
    pass


class Job:
    """This class's purpose is to serve as a handle for code executing a job to
    maniuplate the status and progress of the job

    The underlying _info holds the actual job state that's sent to frontend clients
    and persisted to the database. This class holds the machinery to keep all that
    updated

    """

    def __init__(self, supervisor: JobSupervisor, info: JobInfo):
        self.task: asyncio.Task | None = None
        self._info = info
        self._supervisor = supervisor

    def update_progress(self, progress_info: dict[str, JsonValue]) -> None:
        if self._supervisor._current_job is not self:
            raise JobNotRunning()
        self._info.progress = progress_info
        self._info.update(self._supervisor._db, self._supervisor.job_updates)


class JobSupervisor:
    """Handles the launching and finalization of jobs"""

    def __init__(self, db: Database):
        self._current_job: Job | None = None
        self._db = db
        self.job_updates = StateTracker[JobInfo | None](None)

    def get_current_job(self) -> Job | None:
        return self._current_job

    def launch_job[**P, R](
        self,
        job_type: JobTypes,
        coro: Callable[Concatenate[Job, P], Awaitable[R]],
        /,
        *args: P.args,
        **kwargs: P.kwargs,
    ) -> Job:
        """Runs the given coroutine as a job"""
        if args:
            raise AssertionError("Pass only keyword arguments for the coroutine")
        if self._current_job is not None:
            raise JobAlreadyRunning()
        info = JobInfo.insert(
            self._db,
            self.job_updates,
            job_type=job_type,
            start_time=datetime.datetime.now(tz=datetime.UTC),
            kwargs=cast(dict[str, JsonValue], kwargs),
            status=Status.RUNNING,
        )
        self._current_job = Job(
            self,
            info,
        )
        task = asyncio.ensure_future(coro(self._current_job, *args, **kwargs))
        self._current_job.task = task

        def on_done(task: asyncio.Task) -> None:
            if self._current_job is None:
                return
            info = self._current_job._info
            if info.status == Status.RUNNING:
                info.end_time = datetime.datetime.now(tz=datetime.UTC)
                if task.cancelled():
                    info.status = Status.CANCELLED
                elif (exc := task.exception()) is not None:
                    info.status = Status.FAILED
                    info.error_msg = str(exc)
                    info.traceback = "\n".join(traceback.format_exception(exc))
                else:
                    info.status = Status.DONE

                try:
                    info.update(self._db, self.job_updates)
                except Exception:
                    logger.exception("Error finalizing job %s", info)
                self.job_updates.update_state(None)

            self._current_job.task = None
            self._current_job = None

        assert self._current_job.task is not None
        self._current_job.task.add_done_callback(on_done)
        return self._current_job
