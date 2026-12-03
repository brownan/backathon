"""Unit tests for the job launching and tracking machinery in backathon.job.

These tests exercise the public behavior of JobInfo, Job, and JobSupervisor.
They use a real Database for the jobs table, but do not require a repository,
storage backend, or encryption backend.
"""

from __future__ import annotations

import asyncio
import datetime
import json
import pathlib
import tempfile
import unittest
import unittest.mock

from backathon.asyncutils import Bus
from backathon.db import Database
from backathon.exceptions import ObjectDoesNotExist
from backathon.job import Job
from backathon.job import JobAlreadyRunning
from backathon.job import JobInfo
from backathon.job import JobNotRunning
from backathon.job import JobSupervisor
from backathon.job import JobTypes
from backathon.job import Status
from backathon.settings import Settings

UTC = datetime.UTC


class JobTestBase(unittest.TestCase):
    """Creates an isolated database with the jobs table for each test"""

    def setUp(self):
        self._tmpdir = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmpdir.cleanup)
        self.addCleanup(self.close_db)

        db_path = pathlib.Path(self._tmpdir.name) / "test.sqlite"
        initial_settings = Settings.model_construct(
            encrypter="backathon.encryption.null.NullEncrypter",
            encrypter_config={},
            storage="backathon.storage.local.LocalStorage",
            storage_config={"base_path": self._tmpdir.name},
        )
        self.db = Database(db_path, create=True, initial_settings=initial_settings)

    def close_db(self):
        self.db.close()

    def insert_info(
        self,
        *,
        job_type: JobTypes = JobTypes.SCAN,
        start_time: datetime.datetime | None = None,
        kwargs: dict | None = None,
        status: Status = Status.RUNNING,
    ) -> tuple[JobInfo, unittest.mock.Mock]:
        """Inserts a JobInfo row and returns it along with the mocked event bus"""
        bus = unittest.mock.Mock(spec=Bus)
        info = JobInfo.insert(
            self.db,
            bus,
            job_type=job_type,
            start_time=start_time or datetime.datetime.now(UTC),
            kwargs={} if kwargs is None else kwargs,
            status=status,
        )
        return info, bus

    def fetch_job_row(self, job_id: int) -> dict:
        with self.db.cursor() as cursor:
            cursor.execute("SELECT * FROM jobs WHERE id=?", (job_id,))
            row = cursor.fetchone()
        self.assertIsNotNone(row)
        return dict(row)

    def job_task(self, job: Job) -> asyncio.Task:
        task = job.task
        assert task is not None
        return task

    async def wait_for_finalization(self, supervisor: JobSupervisor) -> None:
        """Yields to the event loop until the supervisor's done callback runs"""
        for _ in range(100):
            if supervisor.get_current_job() is None:
                return
            await asyncio.sleep(0)
        self.fail("Job supervisor never finalized the job")


class TestJobInfo(JobTestBase):
    """Tests for the JobInfo model and its database helpers"""

    def test_model_defaults(self):
        """JobInfo supplies the expected defaults for optional fields"""
        start_time = datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
        info = JobInfo(
            id=1,
            job_type=JobTypes.SCAN,
            start_time=start_time,
            status=Status.RUNNING,
        )

        self.assertEqual({}, info.kwargs)
        self.assertIsNone(info.end_time)
        self.assertIsNone(info.error_msg)
        self.assertIsNone(info.traceback)
        self.assertIsNone(info.progress)

    def test_insert_persists_job_and_announces_it(self):
        """insert() writes a new running job and sends it on the event bus"""
        start_time = datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
        kwargs = {"skip_existing": True, "root": "/some/path"}
        info, bus = self.insert_info(
            job_type=JobTypes.BACKUP,
            start_time=start_time,
            kwargs=kwargs,
            status=Status.RUNNING,
        )

        self.assertIsInstance(info, JobInfo)
        self.assertIsInstance(info.id, int)
        self.assertEqual(JobTypes.BACKUP, info.job_type)
        self.assertEqual(start_time, info.start_time)
        self.assertEqual(kwargs, info.kwargs)
        self.assertEqual(Status.RUNNING, info.status)
        self.assertIsNone(info.end_time)
        self.assertIsNone(info.error_msg)
        self.assertIsNone(info.traceback)
        self.assertIsNone(info.progress)

        bus.send.assert_called_once_with(info)

        row = self.fetch_job_row(info.id)
        self.assertEqual("backup", row["job_type"])
        self.assertEqual(start_time.isoformat(), row["start_time"])
        self.assertEqual(json.dumps(kwargs), row["kwargs"])
        self.assertEqual("running", row["status"])
        self.assertIsNone(row["end_time"])
        self.assertIsNone(row["error_msg"])
        self.assertIsNone(row["traceback"])
        self.assertIsNone(row["progress"])

    def test_update_persists_end_state_and_announces_it(self):
        """update() writes the mutable job state and sends the info object"""
        info, bus = self.insert_info(kwargs={"root": "/some/path"})
        end_time = info.start_time + datetime.timedelta(seconds=12)
        progress = {"n": 3, "count": 10, "message": "working"}

        info.end_time = end_time
        info.status = Status.FAILED
        info.error_msg = "something went wrong"
        info.traceback = "the traceback"
        info.progress = progress
        bus.reset_mock()
        info.update(self.db, bus)

        bus.send.assert_called_once_with(info)

        row = self.fetch_job_row(info.id)
        self.assertEqual(end_time.isoformat(), row["end_time"])
        self.assertEqual("failed", row["status"])
        self.assertEqual("something went wrong", row["error_msg"])
        self.assertEqual("the traceback", row["traceback"])
        self.assertEqual(progress, json.loads(row["progress"]))
        # An update should leave immutable fields alone
        self.assertEqual(json.dumps({"root": "/some/path"}), row["kwargs"])

    def test_update_persists_null_progress(self):
        """update() stores SQL NULL when progress is None"""
        info, bus = self.insert_info()
        info.status = Status.CANCELLED

        bus.reset_mock()
        info.update(self.db, bus)

        row = self.fetch_job_row(info.id)
        self.assertEqual("cancelled", row["status"])
        self.assertIsNone(row["progress"])

    def test_get_running_job_with_null_progress(self):
        """get() handles a job that has not reported progress yet"""
        start_time = datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
        info, _ = self.insert_info(
            job_type=JobTypes.SCAN,
            start_time=start_time,
            kwargs={},
        )

        loaded = JobInfo.get(self.db, info.id)

        self.assertEqual(info, loaded)
        self.assertIsNone(loaded.progress)
        self.assertEqual({}, loaded.kwargs)

    def test_get_round_trips_job(self):
        """get() returns the same job info that was written to the database

        This test is expected to fail until JobInfo.get() is fixed. Its query
        currently references a nonexistent 'job' table and uses a '%s' placeholder
        instead of the sqlite '?' placeholder. The kwargs and progress columns also
        need JSON decoding before Pydantic can validate them into dict fields.
        """
        start_time = datetime.datetime(2025, 1, 2, 3, 4, 5, tzinfo=UTC)
        info, bus = self.insert_info(
            job_type=JobTypes.RESTORE,
            start_time=start_time,
            kwargs={"snapshot_id": 7},
        )
        info.end_time = start_time + datetime.timedelta(seconds=30)
        info.status = Status.DONE
        info.progress = {"n": 4, "count": 4, "message": "restored"}
        info.update(self.db, bus)

        loaded = JobInfo.get(self.db, info.id)

        self.assertEqual(info, loaded)

    def test_get_missing_job_raises(self):
        """get() raises ObjectDoesNotExist when the job id is not present

        This test is expected to fail until the JobInfo.get() query is fixed.
        """
        with self.assertRaises(ObjectDoesNotExist):
            JobInfo.get(self.db, 99999)


class TestJobProgress(JobTestBase):
    """Tests for Job.update_progress()"""

    def test_update_progress_when_job_is_current(self):
        """A current job can update and persist its progress"""
        info, _ = self.insert_info()
        supervisor = JobSupervisor(self.db)
        supervisor.job_updates = unittest.mock.Mock(spec=Bus)
        job = Job(supervisor, info)
        supervisor._current_job = job
        progress = {"n": 2, "count": 5, "message": "halfway"}

        job.update_progress(progress)

        self.assertEqual(progress, info.progress)
        row = self.fetch_job_row(info.id)
        self.assertEqual(progress, json.loads(row["progress"]))
        supervisor.job_updates.send.assert_called_once_with(info)

    def test_update_progress_when_job_is_not_current(self):
        """A job that is not the supervisor's current job may not update progress"""
        info, _ = self.insert_info()
        supervisor = JobSupervisor(self.db)
        supervisor.job_updates = unittest.mock.Mock(spec=Bus)
        job = Job(supervisor, info)

        with self.assertRaises(JobNotRunning):
            job.update_progress({"n": 1, "count": 5, "message": "halfway"})

        self.assertIsNone(info.progress)
        row = self.fetch_job_row(info.id)
        self.assertIsNone(row["progress"])
        supervisor.job_updates.send.assert_not_called()

    def test_update_progress_after_job_finishes(self):
        """A finished job may no longer update progress"""

        async def scenario():
            supervisor = JobSupervisor(self.db)
            finished = asyncio.Event()
            release = asyncio.Event()

            async def coro(job: Job):
                finished.set()
                await release.wait()

            job = supervisor.launch_job(JobTypes.SCAN, coro)
            await finished.wait()
            release.set()
            await asyncio.gather(self.job_task(job), return_exceptions=True)
            await self.wait_for_finalization(supervisor)

            with self.assertRaises(JobNotRunning):
                job.update_progress({"n": 2, "count": 5})

        asyncio.run(scenario())


class TestJobSupervisor(JobTestBase):
    """Tests for launching and finalizing jobs through JobSupervisor"""

    def test_no_current_job_initially(self):
        """A new supervisor has no current job"""
        supervisor = JobSupervisor(self.db)
        self.assertIsNone(supervisor.get_current_job())

    def test_launch_job_rejects_positional_arguments(self):
        """launch_job accepts only keyword arguments for the job coroutine"""

        async def coro(job: Job, extra: object):
            pass

        supervisor = JobSupervisor(self.db)
        with self.assertRaises(AssertionError):
            supervisor.launch_job(JobTypes.SCAN, coro, "extra")

        self.assertIsNone(supervisor.get_current_job())

    def test_successful_job(self):
        """A job that returns is marked done and records progress"""

        async def scenario():
            supervisor = JobSupervisor(self.db)
            events: list[JobInfo] = []
            event_queue: asyncio.Queue[JobInfo] = asyncio.Queue()
            supervisor.job_updates.listeners.append(event_queue)
            captured: list[tuple[Job, str, int]] = []

            async def coro(job: Job, /, *, foo: str, n: int):
                captured.append((job, foo, n))
                job.update_progress({"n": 1, "count": n})

            before = datetime.datetime.now(UTC)
            job = supervisor.launch_job(JobTypes.BACKUP, coro, foo="bar", n=2)
            after = datetime.datetime.now(UTC)

            self.assertIs(supervisor.get_current_job(), job)
            self.assertIsNotNone(job.task)
            self.assertEqual(Status.RUNNING, job._info.status)

            await asyncio.gather(self.job_task(job), return_exceptions=True)
            await self.wait_for_finalization(supervisor)

            info = job._info
            self.assertEqual(Status.DONE, info.status)
            self.assertIsNotNone(info.end_time)
            self.assertIsNone(info.error_msg)
            self.assertIsNone(info.traceback)
            self.assertIsNotNone(info.start_time.tzinfo)
            self.assertLessEqual(before, info.start_time)
            self.assertLessEqual(info.start_time, after)
            self.assertEqual({"n": 1, "count": 2}, info.progress)

            self.assertIsNone(supervisor.get_current_job())
            self.assertIsNone(job.task)

            self.assertEqual(1, len(captured))
            self.assertIs(captured[0][0], job)
            self.assertEqual(("bar", 2), captured[0][1:])

            row = self.fetch_job_row(info.id)
            self.assertEqual("done", row["status"])
            self.assertEqual("backup", row["job_type"])
            self.assertIsNotNone(row["end_time"])
            self.assertIsNone(row["error_msg"])
            self.assertIsNone(row["traceback"])
            self.assertEqual({"foo": "bar", "n": 2}, json.loads(row["kwargs"]))
            self.assertEqual({"n": 1, "count": 2}, json.loads(row["progress"]))

            while not event_queue.empty():
                events.append(event_queue.get_nowait())
            self.assertGreaterEqual(len(events), 2)
            self.assertEqual(Status.DONE, events[-1].status)
            self.assertIs(events[-1], info)

        asyncio.run(scenario())

    def test_failed_job(self):
        """A job that raises is marked failed and records the error and traceback"""

        async def scenario():
            supervisor = JobSupervisor(self.db)

            async def coro(job: Job):
                raise ValueError("something went wrong")

            job = supervisor.launch_job(JobTypes.SCAN, coro)
            results = await asyncio.gather(self.job_task(job), return_exceptions=True)
            self.assertIsInstance(results[0], ValueError)
            await self.wait_for_finalization(supervisor)

            info = job._info
            self.assertEqual(Status.FAILED, info.status)
            self.assertIsNotNone(info.end_time)
            self.assertEqual("something went wrong", info.error_msg)
            traceback_text = info.traceback
            assert traceback_text is not None
            self.assertIn("ValueError", traceback_text)
            self.assertIn("something went wrong", traceback_text)

            self.assertIsNone(supervisor.get_current_job())
            self.assertIsNone(job.task)

            row = self.fetch_job_row(info.id)
            self.assertEqual("failed", row["status"])
            self.assertIsNotNone(row["end_time"])
            self.assertEqual("something went wrong", row["error_msg"])
            self.assertIn("ValueError", row["traceback"])
            self.assertIn("something went wrong", row["traceback"])

        asyncio.run(scenario())

    def test_cancelled_job(self):
        """A cancelled job is marked cancelled without an error message"""

        async def scenario():
            supervisor = JobSupervisor(self.db)
            started = asyncio.Event()

            async def coro(job: Job):
                started.set()
                await asyncio.sleep(3600)

            job = supervisor.launch_job(JobTypes.SCAN, coro)
            await started.wait()
            task = self.job_task(job)

            task.cancel()
            results = await asyncio.gather(task, return_exceptions=True)
            self.assertIsInstance(results[0], asyncio.CancelledError)
            await self.wait_for_finalization(supervisor)

            info = job._info
            self.assertEqual(Status.CANCELLED, info.status)
            self.assertIsNotNone(info.end_time)
            self.assertIsNone(info.error_msg)
            self.assertIsNone(info.traceback)

            self.assertIsNone(supervisor.get_current_job())
            self.assertIsNone(job.task)

            row = self.fetch_job_row(info.id)
            self.assertEqual("cancelled", row["status"])
            self.assertIsNotNone(row["end_time"])
            self.assertIsNone(row["error_msg"])
            self.assertIsNone(row["traceback"])

        asyncio.run(scenario())

    def test_rejects_second_job_and_allows_another_after_finish(self):
        """Only one job may run at a time, and a finished job frees the supervisor"""

        async def scenario():
            supervisor = JobSupervisor(self.db)
            started = asyncio.Event()

            async def first_job(job: Job):
                started.set()
                await asyncio.sleep(3600)

            job1 = supervisor.launch_job(JobTypes.SCAN, first_job)
            await started.wait()

            with self.assertRaises(JobAlreadyRunning):
                supervisor.launch_job(JobTypes.SCAN, first_job)

            self.job_task(job1).cancel()
            await asyncio.gather(self.job_task(job1), return_exceptions=True)
            await self.wait_for_finalization(supervisor)

            async def second_job(job: Job):
                return None

            job2 = supervisor.launch_job(JobTypes.GC, second_job)
            self.assertIsNot(job1, job2)
            self.assertIs(supervisor.get_current_job(), job2)

            await asyncio.gather(self.job_task(job2), return_exceptions=True)
            await self.wait_for_finalization(supervisor)

            self.assertNotEqual(job1._info.id, job2._info.id)
            self.assertEqual(Status.CANCELLED, job1._info.status)
            self.assertEqual(Status.DONE, job2._info.status)
            self.assertIsNone(supervisor.get_current_job())

        asyncio.run(scenario())
