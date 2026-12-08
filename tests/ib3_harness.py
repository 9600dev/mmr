"""Drive a real ib_async 3 ``IB`` to its API-ready state without a socket.

ib_async 3 speaks IBKR's protobuf protocol: one frame is a 4-byte length and
a body; after the handshake a body opens with a 4-byte message id (IBKR's id
plus 200) followed by the protobuf message. Only the handshake's answer is
still NUL-separated text.

Tests that need ib_async's OWN behaviour — its request registry, stream
registry, order ids, wire encoding — use this instead of a fake, so an
ib_async upgrade that changes the behaviour fails the test.
"""
import struct

PROTOBUF_MSG_ID = 200
NEXT_VALID_ID, MANAGED_ACCOUNTS, PLACE_ORDER = 9, 15, 3


def handshake_frame(*fields) -> bytes:
    payload = "\0".join(str(field) for field in fields).encode() + b"\0"
    return struct.pack(">I", len(payload)) + payload


def proto_frame(message_id: int, message) -> bytes:
    body = struct.pack(">I", PROTOBUF_MSG_ID + message_id) + message.SerializeToString()
    return struct.pack(">I", len(body)) + body


def make_ready(ib, *, client_id: int = 7, next_valid_id: int = 1, account: str = "DU_FAKE") -> list:
    """Make ``ib`` API-ready as a connect would, and return the list every
    frame it writes to the socket is appended to.

    Only transport OUTPUT is replaced. Framing, readiness, id allocation and
    every request / stream registry remain ib_async's own.
    """
    from ib_async._pb import ManagedAccounts_pb2, NextValidId_pb2
    outgoing: list = []
    ib.client.conn.sendMsg = outgoing.append
    ib.client.clientId = client_id
    ib.wrapper.clientId = client_id
    ib.client._onSocketHasData(handshake_frame(ib.client.MaxClientVersion, "20260909 22:00:00"))
    ib.client._onSocketHasData(proto_frame(NEXT_VALID_ID, NextValidId_pb2.NextValidId(orderId=next_valid_id)))
    ib.client._onSocketHasData(proto_frame(
        MANAGED_ACCOUNTS, ManagedAccounts_pb2.ManagedAccounts(accountsList=f"{account},")))
    assert ib.client.isReady(), "ib_async did not reach the API-ready state"
    return outgoing


def sent_messages(frames, message_id: int) -> list:
    """Payloads (bytes) of every protobuf frame with ``message_id`` among
    ``frames`` written to the socket."""
    payloads = []
    for frame in frames:
        (length,), body = struct.unpack(">I", frame[:4]), frame[4:]
        if len(body) != length or len(body) < 4:
            continue    # the handshake request is not a framed protobuf message
        (wire_id,) = struct.unpack(">I", body[:4])
        if wire_id == PROTOBUF_MSG_ID + message_id:
            payloads.append(body[4:])
    return payloads


def order_ids_sent(frames) -> list:
    """orderId of every PlaceOrderRequest among the frames written to the socket."""
    from ib_async._pb import PlaceOrderRequest_pb2
    return [PlaceOrderRequest_pb2.PlaceOrderRequest.FromString(payload).orderId
            for payload in sent_messages(frames, PLACE_ORDER)]
