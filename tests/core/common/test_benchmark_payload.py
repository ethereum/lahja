from lahja.tools.benchmark.process import make_payload


def test_payload_has_requested_size():
    assert len(make_payload(0)) == 0
    assert len(make_payload(1024)) == 1024


def test_payload_is_not_all_zero_bytes():
    assert make_payload(1024) != b"\x00" * 1024


def test_payload_is_reproducible():
    assert make_payload(256) == make_payload(256)
