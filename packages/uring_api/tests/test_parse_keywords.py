"""Keyword-argument paths for methods gated to PyArg_ParseArrayAndKeywords on 3.15+."""

import pytest

import _uring_api
import uring_api

from conftest import require_uring


def test_probe_accepts_keywords():
    result = _uring_api.probe(entries=4, flags=0)
    assert isinstance(result, dict)
    assert "available" in result


def test_probe_rejects_unknown_keyword():
    with pytest.raises(TypeError):
        _uring_api.probe(bogus=1)


def test_ring_construct_read_accepts_keywords():
    require_uring()

    buf = bytearray(16)
    with uring_api.Ring() as ring:
        completion = ring.construct_read(fd=0, buf=buf, offset=0, user_data=None)
        assert completion is not None
        ring.prepare(completion)


def test_ring_wait_idle_accepts_timeout_keyword():
    require_uring()

    with uring_api.Ring() as ring:
        ring.callback = lambda _completion: None
        assert ring.wait_idle(timeout=0) is False


def test_ring_poll_accepts_timeout_keyword():
    require_uring()

    with uring_api.Ring() as ring:
        assert ring.poll(timeout=0) is False


def test_ring_constructor_still_uses_tuple_keywords():
    """tp_init cannot use METH_FASTCALL; keyword construction must keep working."""
    require_uring()

    with uring_api.Ring(
        entries=8,
        flags=0,
        auto_submit=True,
        skip_owner_break_wait=False,
        make_room=False,
    ) as ring:
        assert ring.closed is False
        assert ring.skip_owner_break_wait is False
        assert ring.make_room is False
        assert ring.auto_submit is True
        assert ring.publish_threshold == 0
        assert ring.publish_interval == 0.0


def test_publish_threshold_argument_and_environment(monkeypatch: pytest.MonkeyPatch):
    """An explicit argument wins. Omitted reads the environment, then 0."""

    require_uring()

    monkeypatch.delenv("URING_API_PUBLISH_THRESHOLD", raising=False)
    with uring_api.Ring(flags=0) as ring:
        assert ring.publish_threshold == 0
    with uring_api.Ring(flags=0, publish_threshold=0) as ring:
        assert ring.publish_threshold == 0
    with pytest.raises(ValueError):
        uring_api.Ring(flags=0, publish_threshold=-1)
    monkeypatch.setenv("URING_API_PUBLISH_THRESHOLD", "4")
    with uring_api.Ring(flags=0) as ring:
        assert ring.publish_threshold == 4
    with uring_api.Ring(flags=0, publish_threshold=7) as ring:
        assert ring.publish_threshold == 7
    monkeypatch.setenv("URING_API_PUBLISH_THRESHOLD", "nope")
    with pytest.raises(ValueError):
        uring_api.Ring(flags=0)


def test_publish_interval_argument_and_environment(monkeypatch: pytest.MonkeyPatch):
    """Seconds. An explicit argument wins, including 0. Omitted reads the environment."""

    require_uring()

    monkeypatch.delenv("URING_API_PUBLISH_INTERVAL", raising=False)
    with uring_api.Ring(flags=0) as ring:
        assert ring.publish_interval == 0.0
    with uring_api.Ring(flags=0, publish_interval=0) as ring:
        assert ring.publish_interval == 0.0
    with pytest.raises(ValueError):
        uring_api.Ring(flags=0, publish_interval=-0.001)
    with pytest.raises(TypeError):
        uring_api.Ring(flags=0, publish_interval="0.001")
    monkeypatch.setenv("URING_API_PUBLISH_INTERVAL", "0.0002")
    with uring_api.Ring(flags=0) as ring:
        assert ring.publish_interval == pytest.approx(0.0002)
    with uring_api.Ring(flags=0, publish_interval=0) as ring:
        assert ring.publish_interval == 0.0
    monkeypatch.setenv("URING_API_PUBLISH_INTERVAL", "nope")
    with pytest.raises(ValueError):
        uring_api.Ring(flags=0)
