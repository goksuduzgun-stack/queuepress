from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from queuepress import Queue


class QueueTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.now = 100
        self.path = Path(folder.name) / "queue.sqlite3"
        self.queue = Queue(self.path, lambda: self.now)

    def test_submission_is_idempotent_across_connections(self):
        identifier = self.queue.submit("demo", "hello")
        self.assertEqual(Queue(self.path).submit("demo", "hello"), identifier)
        with self.assertRaises(ValueError):
            self.queue.submit("demo", "different")

    def test_expired_worker_cannot_overwrite_reclaimed_job(self):
        self.queue.submit("demo", "hello")
        stale = self.queue.claim(5)
        self.now += 5
        self.assertFalse(self.queue.complete(stale, result="late"))
        fresh = self.queue.claim(5)
        self.assertTrue(self.queue.complete(fresh, result="current"))
        self.assertEqual(self.queue.list()[0]["result"], "current")

    def test_retry_backoff_and_terminal_failure(self):
        self.queue.submit("demo", "hello", max_attempts=2)
        self.assertTrue(self.queue.complete(self.queue.claim(), error="failed"))
        self.assertIsNone(self.queue.claim())
        self.now += 2
        self.assertTrue(self.queue.complete(self.queue.claim(), error="failed again"))
        self.assertEqual(self.queue.list()[0]["status"], "failed")

    def test_expired_last_attempt_moves_to_failed(self):
        self.queue.submit("demo", "hello", max_attempts=1)
        self.queue.claim(2)
        self.now += 2
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.list()[0]["status"], "failed")

    def test_parallel_workers_claim_once(self):
        self.queue.submit("demo", "hello")
        with ThreadPoolExecutor(max_workers=6) as pool:
            jobs = list(pool.map(lambda _: self.queue.claim(), range(10)))
        self.assertEqual(sum(job is not None for job in jobs), 1)


if __name__ == "__main__":
    unittest.main()
