import json
import sys
import threading

import pytest

from reconspark.utils import files
from reconspark.utils.files import write_json_atomically


def test_file_can_be_replaced_while_a_reader_briefly_has_it_open(tmp_path):
    path = tmp_path / "CURRENT.json"
    write_json_atomically(path, {"run": 1})
    reader = path.open(encoding="utf-8")
    timer = threading.Timer(0.3, reader.close)
    timer.start()
    write_json_atomically(path, {"run": 2})
    timer.join()
    assert json.loads(path.read_text(encoding="utf-8")) == {"run": 2}
    assert list(tmp_path.iterdir()) == [path]


@pytest.mark.skipif(sys.platform != "win32", reason="only Windows blocks the replacement")
def test_file_that_stays_open_keeps_its_contents(tmp_path, monkeypatch):
    monkeypatch.setattr(files, "_REPLACE_ATTEMPTS", 2)
    path = tmp_path / "CURRENT.json"
    write_json_atomically(path, {"run": 1})
    with path.open(encoding="utf-8"), pytest.raises(PermissionError):
        write_json_atomically(path, {"run": 2})
    assert json.loads(path.read_text(encoding="utf-8")) == {"run": 1}
    assert list(tmp_path.iterdir()) == [path]
