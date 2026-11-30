from lahja.common import Subscription


def test_subscription_unsubscribes_on_exit():
    calls = []
    subscription = Subscription(lambda: calls.append("unsubscribed"))

    with subscription as entered:
        assert entered is subscription
        assert calls == []

    assert calls == ["unsubscribed"]


def test_subscription_unsubscribes_when_block_raises():
    calls = []
    subscription = Subscription(lambda: calls.append("unsubscribed"))

    try:
        with subscription:
            raise ValueError("boom")
    except ValueError:
        pass

    assert calls == ["unsubscribed"]
