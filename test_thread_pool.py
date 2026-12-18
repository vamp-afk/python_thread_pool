"""Проверки пула. Запуск из каталога проекта: python3 -m unittest -v"""

import unittest
from threading import Barrier, Event, Lock, Thread, current_thread

from thread_pool import ThreadPool


class ThreadPoolTests(unittest.TestCase):
    def make_pool(self, size):
        pool = ThreadPool(size)
        self.addCleanup(pool.shutdown)
        return pool

    def test_invalid_size(self):
        for size in (0, -1, 1.5, True):
            with self.subTest(size=size), self.assertRaises(ValueError):
                ThreadPool(size)

    def test_same_workers_in_two_rounds(self):
        pool = self.make_pool(4)
        pool.wait()  # У пустого пула нет незавершённых задач.

        def run_round():
            workers = set()
            lock = Lock()
            barrier = Barrier(4, timeout=5)

            def record_worker():
                with lock:
                    workers.add(current_thread())
                # Каждый из четырёх потоков должен получить по одной задаче.
                barrier.wait()

            for _ in range(4):
                pool.submit(record_worker)
            pool.wait()
            return workers

        first = run_round()
        self.assertEqual(len(first), 4)
        self.assertTrue(all(t.is_alive() for t in first))
        self.assertEqual(run_round(), first)
        pool.shutdown()
        self.assertTrue(all(not t.is_alive() for t in first))

    def test_wait_includes_running_task(self):
        pool = self.make_pool(1)
        started = Event()
        release = Event()
        returned = Event()

        def task():
            started.set()
            release.wait(timeout=5)

        def waiter():
            pool.wait()
            returned.set()

        pool.submit(task)
        self.assertTrue(started.wait(timeout=5))
        thread = Thread(target=waiter)
        thread.start()
        try:
            self.assertFalse(returned.wait(timeout=0.1))
        finally:
            release.set()
            thread.join(timeout=5)
        self.assertTrue(returned.is_set())

    def test_error_does_not_kill_worker(self):
        pool = self.make_pool(1)
        results = []
        pool.submit(int, "abc")
        pool.submit(results.append, 1)
        with self.assertRaises(RuntimeError) as caught:
            pool.wait()
        self.assertIsInstance(caught.exception.__cause__, ValueError)
        pool.submit(results.append, 2)
        pool.wait()
        self.assertEqual(results, [1, 2])

    def test_shutdown_finishes_pending_work(self):
        pool = self.make_pool(3)
        results = []
        lock = Lock()

        def record(number):
            with lock:
                results.append(number)

        for i in range(10_000):
            pool.submit(record, i)
        pool.shutdown()
        self.assertEqual(sorted(results), list(range(10_000)))
        with self.assertRaises(RuntimeError):
            pool.submit(record, -1)


if __name__ == "__main__":
    unittest.main()
