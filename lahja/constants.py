from lahja.common import BroadcastConfig


IPC_WAIT_SECONDS = 2


SIZE_MARKER_LENGTH = 4


ENDPOINT_CONNECT_TIMEOUT = 30


# Broadcast without requiring a subscriber, for fire-and-forget events (#178).
FIRE_AND_FORGET_BROADCASTING = BroadcastConfig(require_subscriber=False)
