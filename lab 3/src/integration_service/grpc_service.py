from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from threading import Lock
from uuid import uuid4

import grpc
from google.protobuf.empty_pb2 import Empty

from src.integration_service.broker import Broker, Consumer, ConsumerDisconnectedError
from src.integration_service.generated import order_rpc_pb2 as wire
from src.integration_service.generated import order_rpc_pb2_grpc as rpc
from src.integration_service.grpc_protocol import ORDER_TOPICS, decode_order, encode_order
from src.integration_service.message import Message
from src.integration_service.protocol import ProtocolError
from src.order_service.producer import PublisherDisconnectedError


def _address(host: str, port: int) -> str:
    return f"[{host}]:{port}" if ":" in host else f"{host}:{port}"


_DISCONNECT_STATUSES = {
    grpc.StatusCode.CANCELLED,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.UNAVAILABLE,
}


@dataclass(frozen=True)
class _RemoteConsumer:
    name: str
    address: str
    registration_id: str
    ack_timeout: float

    def handle(self, message: Message) -> None:
        with grpc.insecure_channel(self.address) as channel:
            try:
                result = rpc.MessageReceiverStub(channel).Deliver(
                    encode_order(message), timeout=self.ack_timeout
                )
            except grpc.RpcError as exc:
                if exc.code() in _DISCONNECT_STATUSES:
                    raise ConsumerDisconnectedError(f"{self.name}: {exc.code().name}") from exc
                raise RuntimeError(f"{self.name}: {exc.details()}") from exc
        if result.WhichOneof("outcome") != "ack":
            raise RuntimeError(result.nack or "receiver returned no ACK")


class GrpcBrokerServer(rpc.MessageBrokerServicer):
    def __init__(
        self, broker: Broker, host: str = "127.0.0.1", port: int = 0, ack_timeout: float = 1.0
    ) -> None:
        if ack_timeout <= 0:
            raise ValueError("ACK timeout must be positive")
        self.broker = broker
        self.ack_timeout = ack_timeout
        self._subscriptions = Lock()
        self._server = grpc.server(ThreadPoolExecutor(max_workers=8))
        rpc.add_MessageBrokerServicer_to_server(self, self._server)
        self.address = _address(host, self._server.add_insecure_port(_address(host, port)))

    def start(self) -> None:
        self.broker.start_workers()
        self._server.start()

    def stop(self) -> None:
        self._server.stop(grace=0).wait()
        self.broker.stop_workers()

    def Publish(self, request: wire.OrderEvent, context: grpc.ServicerContext) -> wire.OrderEvent:
        try:
            message = decode_order(request)
        except ProtocolError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        return encode_order(self.broker.publish(message))

    def Subscribe(self, request: wire.Subscription, context: grpc.ServicerContext) -> Empty:
        self._validate_subscription(request, context)
        if (
            not request.callback_host
            or any(not (char.isascii() and (char.isalnum() or char in ".:-")) for char in request.callback_host)
            or not 0 < request.callback_port <= 65535
        ):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "a callback host and port are required")
        consumer = _RemoteConsumer(
            request.consumer_name, _address(request.callback_host, request.callback_port),
            request.registration_id, self.ack_timeout,
        )
        with self._subscriptions:
            for topic in request.event_types:
                self.broker.subscribe(topic, consumer)
        return Empty()

    def Unsubscribe(self, request: wire.Subscription, context: grpc.ServicerContext) -> Empty:
        self._validate_subscription(request, context)
        with self._subscriptions:
            for topic in request.event_types:
                for consumer in self.broker.subscribers_for(topic):
                    if (
                        isinstance(consumer, _RemoteConsumer)
                        and consumer.name == request.consumer_name
                        and consumer.registration_id == request.registration_id
                    ):
                        self.broker.unsubscribe(topic, consumer)
        return Empty()

    @staticmethod
    def _validate_subscription(request: wire.Subscription, context: grpc.ServicerContext) -> None:
        if not request.consumer_name.strip() or not request.registration_id.strip():
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "consumer name and registration ID are required")
        if not request.event_types or not ORDER_TOPICS.issuperset(request.event_types):
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "at least one supported order topic is required")


class GrpcSender:
    def __init__(self, address: str, timeout: float = 3.0) -> None:
        self.address = address
        self.timeout = timeout

    def publish(self, message: Message) -> Message:
        with grpc.insecure_channel(self.address) as channel:
            try:
                result = rpc.MessageBrokerStub(channel).Publish(encode_order(message), timeout=self.timeout)
            except grpc.RpcError as exc:
                if exc.code() == grpc.StatusCode.INVALID_ARGUMENT:
                    raise ProtocolError(exc.details()) from exc
                if exc.code() in _DISCONNECT_STATUSES:
                    raise PublisherDisconnectedError("publish was not confirmed by the gRPC broker") from exc
                raise
        return decode_order(result)


class GrpcReceiver(rpc.MessageReceiverServicer):
    def __init__(
        self, broker_address: str, event_types: list[str], consumer: Consumer,
        host: str = "127.0.0.1", port: int = 0, callback_host: str | None = None,
    ) -> None:
        self._broker_address = broker_address
        self.consumer = consumer
        self._handler_lock = Lock()
        self._server = grpc.server(ThreadPoolExecutor(max_workers=4))
        rpc.add_MessageReceiverServicer_to_server(self, self._server)
        bound_port = self._server.add_insecure_port(_address(host, port))
        self._request = wire.Subscription(
            consumer_name=consumer.name, event_types=event_types, callback_host=callback_host or host,
            callback_port=bound_port, registration_id=uuid4().hex,
        )

    def start(self) -> None:
        self._server.start()
        try:
            with grpc.insecure_channel(self._broker_address) as channel:
                rpc.MessageBrokerStub(channel).Subscribe(self._request, timeout=3)
        except grpc.RpcError:
            self._server.stop(grace=0).wait()
            raise

    def stop(self, graceful: bool = True) -> None:
        try:
            if graceful:
                with grpc.insecure_channel(self._broker_address) as channel:
                    rpc.MessageBrokerStub(channel).Unsubscribe(self._request, timeout=3)
        finally:
            # Cancel immediately. A user handler already executing may still finish locally.
            self._server.stop(grace=0)

    def Deliver(self, request: wire.OrderEvent, context: grpc.ServicerContext) -> wire.DeliveryResult:
        try:
            message = decode_order(request)
        except ProtocolError as exc:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(exc))
        if message.type not in self._request.event_types:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, "receiver is not subscribed to this topic")
        with self._handler_lock:
            if not context.is_active():
                context.abort(grpc.StatusCode.CANCELLED, "delivery RPC expired")
            try:
                self.consumer.handle(message)
            except Exception as exc:
                return wire.DeliveryResult(nack=str(exc))
        result = wire.DeliveryResult()
        result.ack.SetInParent()
        return result
