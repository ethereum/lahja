import lahja


def test_fire_and_forget_broadcasting_is_exported_from_root():
    assert lahja.FIRE_AND_FORGET_BROADCASTING.require_subscriber is False
    assert isinstance(lahja.FIRE_AND_FORGET_BROADCASTING, lahja.BroadcastConfig)
