"""Пул с фиксированным числом потоков и пример на миллион задач."""

import argparse
from queue import Queue
from threading import Lock, Thread
from time import perf_counter
from typing import Callable

TASK_COUNT = 1_000_000


class ThreadPool:
    """Главный поток ставит задачи, ждёт их выполнения и закрывает пул."""

    def __init__(self, workers: int):
        if not isinstance(workers, int) or isinstance(workers, bool) or workers < 1:
            raise ValueError("Число потоков должно быть положительным целым числом")

        # При заполнении очереди submit ждёт освобождения места.
        self._tasks = Queue(maxsize=1024)
        self._closed = False
        self._state_lock = Lock()
        self._error = None
        self._error_lock = Lock()
        self._threads = []
        try:
            for i in range(workers):
                thread = Thread(target=self._worker, name=f"worker-{i + 1}")
                thread.start()
                self._threads.append(thread)
        except BaseException:
            self.shutdown()
            raise

    def submit(self, func: Callable, *args) -> None:
        """Поставить один вызов func(*args) в очередь."""
        with self._state_lock:
            if self._closed:
                raise RuntimeError("Пул уже закрыт")
            self._tasks.put((func, args))

    def _worker(self) -> None:
        while True:
            # На пустой очереди поток блокируется до появления работы.
            task = self._tasks.get()
            try:
                if task is None:  # Сигнал завершения от shutdown().
                    return
                func, args = task
                func(*args)
            except BaseException as error:
                # Ошибка одной задачи не должна остановить рабочий поток.
                with self._error_lock:
                    if self._error is None:
                        self._error = error
            finally:
                self._tasks.task_done()

    def wait(self) -> None:
        """Дождаться завершения всех задач, оставив пул готовым к работе."""
        self._tasks.join()
        with self._error_lock:
            error = self._error
            self._error = None
        if error is not None:
            raise RuntimeError("Ошибка при выполнении задачи") from error

    def shutdown(self) -> None:
        """Завершить принятые задачи и остановить все рабочие потоки."""
        with self._state_lock:
            if not self._closed:
                self._closed = True
                # Сигналы остановки идут в очереди после всех принятых задач.
                for _ in self._threads:
                    self._tasks.put(None)
        for thread in self._threads:
            thread.join()
        self.wait()


def main() -> None:
    parser = argparse.ArgumentParser(description="Выполнение миллиона задач в пуле")
    parser.add_argument("--threads", type=int, default=4, help="число потоков (по умолчанию 4)")
    args = parser.parse_args()
    if args.threads < 1:
        parser.error("число потоков должно быть больше нуля")

    # По одному счётчику на задачу, чтобы обнаружить пропуски и повторы.
    runs = bytearray(TASK_COUNT)
    lock = Lock()

    def mark_done(task_id: int) -> None:
        with lock:
            runs[task_id] += 1

    pool = ThreadPool(args.threads)
    print(f"Рабочих потоков: {args.threads}")
    print(f"Задач для выполнения: {TASK_COUNT}")
    try:
        start = perf_counter()
        for task_id in range(TASK_COUNT):
            pool.submit(mark_done, task_id)
        pool.wait()
        elapsed = perf_counter() - start
    finally:
        pool.shutdown()

    completed = runs.count(1)
    print(f"Выполнено ровно один раз: {completed}")
    print(f"Время постановки и выполнения: {elapsed:.3f} с")
    if completed != TASK_COUNT:
        raise RuntimeError("Обнаружены пропуски или повторные выполнения")


if __name__ == "__main__":
    main()
