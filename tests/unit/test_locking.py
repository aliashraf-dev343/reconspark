import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from reconspark.storage.locking import LOCK_FILE, LockError, writer_lock


def test_second_writer_is_rejected_and_told_who_holds_the_lock(tmp_path):
    with (
        writer_lock(tmp_path, "run_1"),
        pytest.raises(LockError, match=r"run run_1, process \d+ on .* delete"),
        writer_lock(tmp_path, "run_2"),
    ):
        pass
    with writer_lock(tmp_path, "run_3"):
        pass


def test_lock_is_released_after_an_error(tmp_path):
    with pytest.raises(ValueError, match="failed"), writer_lock(tmp_path, "run_1"):
        raise ValueError("failed")
    assert not (tmp_path / LOCK_FILE).exists()


def test_only_one_of_many_simultaneous_writers_succeeds(tmp_path):
    writers = 8
    start, done = threading.Barrier(writers), threading.Barrier(writers)

    def attempt(number: int) -> bool:
        start.wait()
        try:
            with writer_lock(tmp_path, f"run_{number}"):
                done.wait()
                return True
        except LockError:
            done.wait()
            return False

    with ThreadPoolExecutor(writers) as pool:
        assert sum(pool.map(attempt, range(writers))) == 1


@pytest.mark.parametrize("content", ["", "{}", "[]"])
def test_leftover_lock_is_kept(tmp_path, content):
    (tmp_path / LOCK_FILE).write_text(content, encoding="utf-8")
    with pytest.raises(LockError, match="owner unknown"), writer_lock(tmp_path, "run_1"):
        pass
    assert (tmp_path / LOCK_FILE).read_text(encoding="utf-8") == content


def test_lock_of_another_run_is_not_removed(tmp_path):
    with writer_lock(tmp_path, "run_1"):
        (tmp_path / LOCK_FILE).write_text('{"run_id": "run_2"}', encoding="utf-8")
    assert (tmp_path / LOCK_FILE).exists()
