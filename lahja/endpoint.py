import abc
import asyncio
from asyncio import (
    AbstractEventLoop,
    StreamReader,
    StreamWriter,
)
import functools
import itertools
import logging
import os
import pathlib
import pickle
from types import (
    TracebackType,
)
from typing import (  # noqa: F401
    Any,
    AsyncGenerator,
    Callable,
    Dict,
    Iterable,
    List,
    NamedTuple,
    Optional,
    Set,
    Tuple,
    Type,
    TypeVar,
    Union,
    cast,
)
import uuid

from ._utils import (
    wait_for_path,
)
from .exceptions import (
    ConnectionAttemptRejected,
    NotServing,
    UnexpectedResponse,
)
from .misc import (
    TRANSPARENT_EVENT,
    BaseEvent,
    BaseRequestResponseEvent,
    BroadcastConfig,
    Subscription,
)


class ConnectionConfig(NamedTuple):
    """
    Configuration class needed to establish :class:`~lahja.endpoint.Endpoint` connections.
    """
    name: str
    path: pathlib.Path

    @classmethod
    def from_name(cls, name: str, base_path: Optional[pathlib.Path]=None) -> 'ConnectionConfig':
        if base_path is None:
            return cls(name=name, path=pathlib.Path(f"{name}.ipc"))
        elif base_path.is_dir():
            return ConnectionConfig(name=name, path=base_path / f"{name}.ipc")
        else:
            raise TypeError("Provided `base_path` must be a directory")


class Message(metaclass=abc.ABCMeta):
    """
    NamedTuple breaks multiple inheritance. register() allows isinstance(obj, Message) to
    work without dropping NamedTuple.
    """
    pass


class Broadcast(NamedTuple):
    event: Union[BaseEvent, bytes]
    config: Optional[BroadcastConfig]
Message.register(Broadcast)


class SubscriptionsUpdated(NamedTuple):
    subscriptions: Set[Type[BaseEvent]]
    response_expected: bool
Message.register(SubscriptionsUpdated)


class SubscriptionsAck:
    pass
Message.register(SubscriptionsAck)


class Connection:
    def __init__(self, reader: StreamReader, writer: StreamWriter) -> None:
        self.writer = writer
        self.reader = reader
        self._drain_lock = asyncio.Lock()

    @staticmethod
    async def connect_to(path: str) -> 'Connection':
        reader, writer = await asyncio.open_unix_connection(path)
        return Connection(reader, writer)

    async def send_message(self, message: Message) -> None:
        await _write_message(self.writer, message)
        async with self._drain_lock:
            # Use a lock to serialize drain() calls. Circumvents this bug:
            # https://bugs.python.org/issue29930
            await self.writer.drain()

    async def read_message(self) -> Message:
        return await _read_message(self.reader)

    @property
    def more_to_read(self) -> bool:
        return not self.reader.at_eof()


async def _read_message(reader: StreamReader) -> Message:
    raw_size = await reader.readexactly(4)
    size = int.from_bytes(raw_size, 'little')
    message = await reader.readexactly(size)
    obj = pickle.loads(message)
    assert isinstance(obj, Message)  # maybe this should be a user-friendly error?
    return obj


async def _write_message(writer: StreamWriter, message: Message) -> None:
    assert isinstance(message, Message)
    pickled = pickle.dumps(message)
    size = len(pickled)
    writer.write(size.to_bytes(4, 'little'))
    writer.write(pickled)


MessageCallback = Callable[[BaseEvent], None]


class InboundConnection:
    """
    Other endpoints which have connected to this Endpint. SubscriptionsUpdated messages
    are sent to it in order to tell it what to send.
    """
    def __init__(self, conn: Connection, new_msg_func: MessageCallback) -> None:
        self.conn = conn
        self.new_msg_func = new_msg_func

        self.logger = logging.getLogger('lahja.endpoint.InboundConnection')

        self._coro = asyncio.ensure_future(self.run())
        self._update_lock = asyncio.Lock()
        self._received_response: asyncio.Event = None

    def stop(self) -> None:
        self._coro.cancel()

    async def run(self) -> None:
        # TOOD: possibly notify Endpoint when we quit
        try:
            while self.conn.more_to_read:
                message = await self.conn.read_message()

                if isinstance(message, Broadcast):
                    self.new_msg_func(message)
                elif isinstance(message, SubscriptionsAck):
                    event = self._received_response
                    if event is None or event.is_set():
                        self.logger.warning(f'received unexpected SuscriptionsAck')
                        continue
                    event.set()
                else:
                    # TODO: could we somehow get the name?
                    self.logger.warning(f'received unexpected message: {message}')
        except asyncio.IncompleteReadError:
            # the remote endpoint has disconnected from us
            pass

    async def notify_subscriptions_updated(self,
                                           subscriptions: Set[Type[BaseEvent]],
                                           block: bool = True) -> None:
        """
        To make this easy to reason about requests to this inbound endpoint are
        serialized. This way, even if the subscriptions are updated concurrently (by two
        different coroutines), there's no chance of getting the messages mixed up.
        """
        async with self._update_lock:
            self._received_response = asyncio.Event()
            try:
                await self.conn.send_message(SubscriptionsUpdated(subscriptions, block))
                if block:
                    await self._received_response.wait()
            finally:
                self._received_response = None


class OutboundConnection:
    """
    An Endpoint this Endpoint has connected to. It sends SubscriptionsUpdated messages
    to this Endpoint.
    """
    def __init__(self, name: str, conn: Connection) -> None:
        self.conn = conn
        self.name = name
        self.subscribed_messages: Set[Type[BaseEvent]] = set()

        self._coro = asyncio.ensure_future(self.run())
        self.logger = logging.getLogger('lahja.endpoint.OutboundConnection')
        self._received_subscription = asyncio.Condition()

    def stop(self) -> None:
        self._coro.cancel()

    async def run(self) -> None:
        while self.conn.more_to_read:
            message = await self.conn.read_message()

            if isinstance(message, SubscriptionsUpdated):
                self.subscribed_messages = message.subscriptions
                async with self._received_subscription:
                    self._received_subscription.notify_all()
                if message.response_expected:
                    await self.send_message(SubscriptionsAck())
            else:
                self.logger.warning(
                    f'received unexpected message: {message}'
                )
        # TOOD: also remove ourselves from _outbound_connections?

    def can_send_item(self, item: BaseEvent, config: Optional[BroadcastConfig]) -> bool:
        is_response = config is not None and config.filter_event_id
        passes_config = config is None or config.allowed_to_receive(self.name)
        passes_filter = type(item) in self.subscribed_messages

        if not passes_config:
            return False

        return is_response or passes_filter

    async def send_message(self, message: Message) -> None:
        await self.conn.send_message(message)

    async def wait_until_subscription_received(self) -> None:
        async with self._received_subscription:
            await self._received_subscription.wait()

    async def wait_until_subscribed_to(self, event: Type[BaseEvent]) -> None:
        while True:
            async with self._received_subscription:
                if event in self.subscribed_messages:
                    return
                await self._received_subscription.wait()


class Endpoint:
    """
    The :class:`~lahja.endpoint.Endpoint` enables communication between different processes
    as well as within a single process via various event-driven APIs.
    """

    _name: str
    _ipc_path: pathlib.Path
    _logger: Optional[logging.Logger] = None

    _receiving_queue: asyncio.Queue
    _receiving_loop_running: asyncio.Event

    _internal_queue: asyncio.Queue
    _internal_loop_running: asyncio.Event

    _server_running: asyncio.Event

    _loop: Optional[asyncio.AbstractEventLoop]

    _has_snappy_support: Optional[bool] = None

    def __init__(self) -> None:
        self._outbound_connections: Dict[str, OutboundConnection] = {}
        self._inbound_connections: Set[InboundConnection] = set()
        self._futures: Dict[Optional[str], asyncio.Future] = {}
        self._handler: Dict[Type[BaseEvent], List[Callable[[BaseEvent], Any]]] = {}
        self._queues: Dict[Type[BaseEvent], List[asyncio.Queue]] = {}

        self._running = False
        self._loop = None

    @property
    def ipc_path(self) -> pathlib.Path:
        return self._ipc_path

    @property
    def event_loop(self) -> asyncio.AbstractEventLoop:
        if self._loop is None:
            raise NotServing("Endpoint isn't serving yet. Call `start_serving` first.")

        return self._loop

    @property
    def logger(self) -> logging.Logger:
        if self._logger is None:
            self._logger = logging.getLogger('lahja.endpoint.Endpoint')

        return self._logger

    @property
    def name(self) -> str:
        return self._name

    @property
    def has_snappy_support(self) -> bool:
        if self._has_snappy_support is None:
            try:
                import snappy  # noqa: F401
                self._has_snappy_support = True
            except ModuleNotFoundError:
                self._has_snappy_support = False

        return self._has_snappy_support

    def start_serving_nowait(self,
                             connection_config: ConnectionConfig,
                             loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        """
        Start serving this :class:`~lahja.endpoint.Endpoint` so that it can receive events. It is
        not guaranteed that the :class:`~lahja.endpoint.Endpoint` is fully ready after this method
        returns. Use :meth:`~lahja.endpoint.Endpoint.start_serving` or combine with
        :meth:`~lahja.endpoint.Endpoint.wait_until_serving`
        """
        if loop is None:
            loop = asyncio.get_event_loop()

        self._name = connection_config.name
        self._ipc_path = connection_config.path
        self._loop = loop
        self._internal_loop_running = asyncio.Event(loop=self.event_loop)
        self._receiving_loop_running = asyncio.Event(loop=self.event_loop)
        self._server_running = asyncio.Event(loop=self.event_loop)
        self._internal_queue = asyncio.Queue(loop=self.event_loop)
        self._receiving_queue = asyncio.Queue(loop=self.event_loop)

        # Using `gather` (over e.g. `wait` or plain `ensure_future`) ensures that the inner futures
        # are automatically cancelled as soon as the parent task is cancelled
        asyncio.gather(
            asyncio.ensure_future(self._connect_receiving_queue(), loop=self.event_loop),
            asyncio.ensure_future(self._connect_internal_queue(), loop=self.event_loop),
            asyncio.ensure_future(self._start_server(), loop=self.event_loop),
            loop=self.event_loop
        )

        self._running = True

    async def start_serving(self,
                            connection_config: ConnectionConfig,
                            loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        """
        Start serving this :class:`~lahja.endpoint.Endpoint` so that it can receive events. Await
        until the :class:`~lahja.endpoint.Endpoint` is ready.
        """
        self.start_serving_nowait(connection_config, loop)
        await self.wait_until_serving()

    async def wait_until_serving(self) -> None:
        """
        Await until the ``Endpoint`` is ready to receive events.
        """
        await asyncio.gather(
            self._receiving_loop_running.wait(),
            self._internal_loop_running.wait(),
            self._server_running.wait(),
            loop=self.event_loop
        )

    async def _start_server(self) -> None:
        self._server = await asyncio.start_unix_server(
            self._accept_conn,
            path=str(self.ipc_path),
        )
        self._server_running.set()

    def receive_message(self, message: Message) -> None:
        self._receiving_queue.put_nowait((message.event, message.config))

    async def _accept_conn(self, reader: StreamReader, writer: StreamWriter) -> None:
        conn = Connection(reader, writer)
        remote = InboundConnection(conn, self.receive_message)
        self._inbound_connections.add(remote)
        await remote.notify_subscriptions_updated(self.subscribed_events)
        # TODO: possibly remove from _inbound_connections when it exits

    @property
    def subscribed_events(self) -> Set[Type[BaseEvent]]:
        "Return the set of events this Endpoint is currently listening for"
        return set(self._handler.keys()) | set(self._queues.keys())

    async def _notify_subscriptions_changed(self) -> None:
        "Tell all inbound connections of our new subscriptions"
        # make a copy so that the set doesn't change while we iterate over it
        for inbound_connection in self._inbound_connections.copy():
            await inbound_connection.notify_subscriptions_updated(self.subscribed_events)

    async def wait_until_any_subscribed_to(self, event: Type[BaseEvent]) -> None:
        """
        blocks until an endpoint we've connected to wants our messages
        """
        while True:
            if len(self._outbound_connections) == 0:
                raise Exception('there are no outbound connections!')

            for outbound in self._outbound_connections.values():
                if event in outbound.subscribed_messages:
                    return

            coros = [
                outbound.wait_until_subscribed_to(event)
                for outbound in self._outbound_connections.values()
            ]

            done, pending = await asyncio.wait(coros, return_when=asyncio.FIRST_COMPLETED)
            (coro.cancel() for coro in pending)

    def _compress_event(self, event: BaseEvent) -> Union[BaseEvent, bytes]:
        if self.has_snappy_support:
            import snappy
            return cast(bytes, snappy.compress(pickle.dumps(event)))
        else:
            return event

    def _decompress_event(self, data: Union[BaseEvent, bytes]) -> BaseEvent:
        if isinstance(data, BaseEvent):
            return data
        else:
            import snappy
            return cast(BaseEvent, pickle.loads(snappy.decompress(data)))

    def _throw_if_already_connected(self, *endpoints: ConnectionConfig) -> None:
        seen: Set[str] = set()

        for config in endpoints:
            if config.name in seen:
                raise ConnectionAttemptRejected(
                    f"Trying to connect to {config.name} twice. Names must be uniqe."
                )
            elif config.name in self._outbound_connections.keys():
                raise ConnectionAttemptRejected(
                    f"Already connected to {config.name} at {config.path}. Names must be unique."
                )
            else:
                seen.add(config.name)

    async def _connect_receiving_queue(self) -> None:
        self._receiving_loop_running.set()
        while self._running:
            (item, config) = await self._receiving_queue.get()
            event = self._decompress_event(item)
            self._process_item(event, config)

    async def _connect_internal_queue(self) -> None:
        self._internal_loop_running.set()
        while self._running:
            (item, config) = await self._internal_queue.get()
            self._process_item(item, config)

    def connect_to_endpoints_blocking(self, *endpoints: ConnectionConfig, timeout: int=30) -> None:
        """
        Connect to the given endpoints and block until the connection to every endpoint is
        established. Raises a ``TimeoutError`` if connections do not become available within
        ``timeout`` seconds (default 30 seconds).
        """
        raise NotImplementedError()

    async def connect_to_endpoints(self, *endpoints: ConnectionConfig) -> None:
        """
        Connect to the given endpoints and await until all connections are established.
        """
        self._throw_if_already_connected(*endpoints)
        loop = None
        if self._loop:
            loop = self.event_loop
        await asyncio.gather(
            *(self._await_connect_to_endpoint(endpoint) for endpoint in endpoints),
            loop=cast(AbstractEventLoop, loop)
        )

    def connect_to_endpoints_nowait(self, *endpoints: ConnectionConfig) -> None:
        """
        Connect to the given endpoints as soon as they become available but do not block.
        """
        self._throw_if_already_connected(*endpoints)
        for endpoint in endpoints:
            asyncio.ensure_future(self._await_connect_to_endpoint(endpoint))

    async def _await_connect_to_endpoint(self, endpoint: ConnectionConfig) -> None:
        await wait_for_path(endpoint.path)
        await self.connect_to_endpoint(endpoint)

    async def connect_to_endpoint(self, config: ConnectionConfig) -> None:
        if config.name in self._outbound_connections.keys():
            self.logger.warning(
                "Tried to connect to %s but we are already connected to that Endpoint",
                config.name
            )
            return

        conn = await Connection.connect_to(str(config.path))
        remote = OutboundConnection(config.name, conn)
        self._outbound_connections[config.name] = remote
        await remote.wait_until_subscription_received()  # block until we know what it wants

    def is_connected_to(self, endpoint_name: str) -> bool:
        return endpoint_name in self._outbound_connections

    def _process_item(self, item: BaseEvent, config: BroadcastConfig) -> None:
        if item is TRANSPARENT_EVENT:
            return

        has_config = config is not None

        event_type = type(item)
        in_futures = has_config and config.filter_event_id in self._futures
        in_queue = event_type in self._queues
        in_handler = event_type in self._handler

        if not in_queue and not in_handler and not in_futures:
            return

        if in_futures:
            future = self._futures[config.filter_event_id]
            if not future.done():
                future.set_result(item)
            self._futures.pop(config.filter_event_id, None)

        if in_queue:
            for queue in self._queues[event_type]:
                queue.put_nowait(item)

        if in_handler:
            for handler in self._handler[event_type]:
                handler(item)

    def stop(self) -> None:
        """
        Stop the :class:`~lahja.endpoint.Endpoint` from receiving further events.
        """
        if not self._running:
            return

        self._running = False
        self._receiving_queue.put_nowait((TRANSPARENT_EVENT, None))
        self._internal_queue.put_nowait((TRANSPARENT_EVENT, None))
        for connection in self._inbound_connections:
            connection.stop()
        for connection in self._outbound_connections.values():
            connection.stop()
        self._server.close()
        os.unlink(self.ipc_path)

    def __enter__(self) -> 'Endpoint':
        return self

    def __exit__(self,
                 exc_type: Optional[Type[BaseException]],
                 exc_value: Optional[BaseException],
                 exc_tb: Optional[TracebackType]) -> None:
        self.stop()

    async def broadcast(self, item: BaseEvent, config: Optional[BroadcastConfig] = None) -> None:
        """
        Broadcast an instance of :class:`~lahja.misc.BaseEvent` on the event bus. Takes
        an optional second parameter of :class:`~lahja.misc.BroadcastConfig` to decide
        where this event should be broadcasted to. By default, events are broadcasted across
        all connected endpoints with their consuming call sites.
        """
        item._origin = self.name
        if config is not None and config.internal:
            # Internal events simply bypass going through the central event bus
            # and are directly put into the local receiving queue instead.
            self._internal_queue.put_nowait((item, config))
            return

        # Broadcast to every connected Endpoint that is allowed to receive the event
        compressed_item = self._compress_event(item)
        for name, remote in self._outbound_connections.items():
            # TODO: do I also need a copy here?
            if remote.can_send_item(item, config):
                await remote.send_message(Broadcast(compressed_item, config))

    TResponse = TypeVar('TResponse', bound=BaseEvent)

    async def request(self,
                      item: BaseRequestResponseEvent[TResponse],
                      config: Optional[BroadcastConfig] = None) -> TResponse:
        """
        Broadcast an instance of :class:`~lahja.misc.BaseRequestResponseEvent` on the event bus and
        immediately wait on an expected answer of type :class:`~lahja.misc.BaseEvent`. Optionally
        pass a second parameter of :class:`~lahja.misc.BroadcastConfig` to decide where the request
        should be broadcasted to. By default, requests are broadcasted across all connected
        endpoints with their consuming call sites.
        """
        item._origin = self.name
        item._id = str(uuid.uuid4())

        future: asyncio.Future = asyncio.Future(loop=self.event_loop)
        self._futures[item._id] = future

        await self.broadcast(item, config)

        future.add_done_callback(functools.partial(self._remove_cancelled_future, item._id))

        result = await future

        expected_response_type = item.expected_response_type()
        if not isinstance(result, expected_response_type):
            raise UnexpectedResponse(
                f"The type of the response is {type(result)}, expected: {expected_response_type}"
            )

        return result

    TSubscribeEvent = TypeVar('TSubscribeEvent', bound=BaseEvent)

    def _remove_cancelled_future(self, id: str, future: asyncio.Future) -> None:
        try:
            future.exception()
        except asyncio.CancelledError:
            self._futures.pop(id, None)

    async def subscribe(self,
                        event_type: Type[TSubscribeEvent],
                        handler: Callable[[TSubscribeEvent], None]) -> Subscription:
        """
        Subscribe to receive updates for any event that matches the specified event type.
        A handler is passed as a second argument an :class:`~lahja.misc.Subscription` is returned
        to unsubscribe from the event if needed.
        """
        if event_type not in self._handler:
            self._handler[event_type] = []

        casted_handler = cast(Callable[[BaseEvent], Any], handler)

        self._handler[event_type].append(casted_handler)
        await self._notify_subscriptions_changed()

        def remove() -> None:
            self._handler[event_type].remove(casted_handler)
            # this is asynchronous because that's a better user experience than making
            # the user `await subscription.remote()`. This means this Endpoint will keep
            # getting events for a little while after it stops listening for them, but
            # that's a performance problem, not a correctness problem.
            asyncio.ensure_future(self._notify_subscriptions_changed())

        return Subscription(remove)

    TStreamEvent = TypeVar('TStreamEvent', bound=BaseEvent)

    async def stream(self,
                     event_type: Type[TStreamEvent],
                     num_events: Optional[int] = None) -> AsyncGenerator[TStreamEvent, None]:
        """
        Stream all events that match the specified event type. This returns an
        ``AsyncIterable[BaseEvent]`` which can be consumed through an ``async for`` loop.
        An optional ``num_events`` parameter can be passed to stop streaming after a maximum amount
        of events was received.
        """
        queue: asyncio.Queue = asyncio.Queue()

        if event_type not in self._queues:
            self._queues[event_type] = []

        self._queues[event_type].append(queue)
        await self._notify_subscriptions_changed()

        if num_events is None:
            # loop forever
            iterations = itertools.repeat(True)
        else:
            iterations = itertools.repeat(True, num_events)

        try:
            for _ in iterations:
                try:
                    yield await queue.get()
                except GeneratorExit:
                    break
                except asyncio.CancelledError:
                    break
        finally:
            self._queues[event_type].remove(queue)
            await self._notify_subscriptions_changed()

    TWaitForEvent = TypeVar('TWaitForEvent', bound=BaseEvent)

    async def wait_for(self, event_type: Type[TWaitForEvent]) -> TWaitForEvent:  # type: ignore
        """
        Wait for a single instance of an event that matches the specified event type.
        """
        # mypy thinks we are missing a return statement but this seems fair to do
        async for event in self.stream(event_type, num_events=1):
            return event
