import importlib.util
import stat

from conftest import ROOT

_spec = importlib.util.spec_from_file_location("sqs_store", ROOT / "sqs" / "store.py")
store_module = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(store_module)


def open_store(path):
    store = store_module.RequestStore(path)
    store.open()
    return store


def test_a_claim_survives_a_restart(tmp_path):
    assert open_store(tmp_path).claim("r-1", "c")
    again = open_store(tmp_path)
    assert not again.claim("r-1", "c")
    assert again.running() == [("r-1", "c")]


def test_an_undelivered_reply_waits_and_is_then_forgotten(tmp_path):
    store = open_store(tmp_path)
    store.claim("r-1", "c")
    store.finish("r-1", {"request_id": "r-1", "text": "private answer"})
    again = open_store(tmp_path)
    assert again.unsent() == ["r-1"] and again.reply("r-1") == {"request_id": "r-1", "text": "private answer"}
    store.sent("r-1")
    assert store.unsent() == [] and store.reply("r-1") is None and store.running() == []
    assert b"private answer" not in (tmp_path / "requests.db").read_bytes()
    assert not store.claim("r-1", "c")


def test_the_first_outcome_stands(tmp_path):
    store = open_store(tmp_path)
    store.claim("r-1", "c")
    store.finish("r-1", {"text": "answer"})
    store.finish("r-1", {"text": "interrupted"})
    assert store.reply("r-1") == {"text": "answer"}


def test_only_old_finished_rows_are_pruned(tmp_path, monkeypatch):
    store = open_store(tmp_path)
    store.claim("done", "c")
    store.sent("done")
    store.claim("waiting", "c")
    store.finish("waiting", {"request_id": "waiting"})
    later = store_module.time.time() + store_module.KEEP_SECONDS + 5
    monkeypatch.setattr(store_module.time, "time", lambda: later)
    assert store.claim("done", "c")
    assert not store.claim("waiting", "c")


def test_the_file_is_private(tmp_path):
    open_store(tmp_path / "data")
    assert stat.S_IMODE((tmp_path / "data" / "requests.db").stat().st_mode) == 0o600


def test_the_file_of_version_0_1_is_taken_over_once(tmp_path):
    old, new = tmp_path / "old", tmp_path / "new"
    open_store(old).claim("r-1", "c")
    store = store_module.RequestStore(new)
    store.open(old)
    assert store.known("r-1") and not store.claim("r-1", "c") and not (old / "requests.db").exists()
    assert stat.S_IMODE((new / "requests.db").stat().st_mode) == 0o600
    open_store(old).claim("r-2", "c")  # a file that shows up later is not mixed in
    store.open(old)
    assert store.known("r-1") and not store.known("r-2")
