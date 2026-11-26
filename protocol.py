
"""Shared TCP message protocol for the SUPades client and server."""

import json

RECV_SIZE = 4096
MAX_FRAME_SIZE = 4 * 1024 * 1024  # 4 MiB, excluding the newline


class ProtocolError(ValueError):
    """A message does not follow the shared protocol."""


def validate_message(message):
    """Check the common structure, not game-specific rules."""
    if not isinstance(message, dict):
        raise ProtocolError("Message must be a JSON object.")

    if not isinstance(message.get("type"), str) or not message["type"]:
        raise ProtocolError("Message type must be a non-empty string.")

    if not isinstance(message.get("data"), dict):
        raise ProtocolError("Message data must be a JSON object.")


def encode_message(message_type, data=None):
    """Convert a message to UTF-8 JSON followed by a newline."""
    message = {
        "type": message_type,
        "data": {} if data is None else data,
    }

    validate_message(message)

    try:
        payload = json.dumps(message, ensure_ascii=False, allow_nan=False)
        payload = payload.encode("utf-8")
    except (TypeError, ValueError, RecursionError) as exc:
        raise ProtocolError("Message cannot be encoded as JSON.") from exc

    if len(payload) > MAX_FRAME_SIZE:
        raise ProtocolError("Message is too large.")

    return payload + b"\n"


def send_message(sock, message_type, data=None):
    """Send one complete message using the connected TCP socket."""
    sock.sendall(encode_message(message_type, data))


def reject_constant(value):
    """Reject non-standard JSON numbers such as NaN and Infinity."""
    raise ProtocolError(f"Invalid JSON constant: {value}")


def decode_message(frame):
    """Decode one complete frame, without its newline delimiter."""
    try:
        message = json.loads(
            frame.decode("utf-8"),
            parse_constant=reject_constant
        )
    except (ValueError, RecursionError) as exc:
        raise ProtocolError("Invalid UTF-8 or JSON message.") from exc

    validate_message(message)
    return message


def receive_messages(sock):
    """Yield complete messages until the peer closes its connection."""
    buffer = bytearray()

    while True:
        chunk = sock.recv(RECV_SIZE)

        if not chunk:
            if buffer:
                raise ProtocolError(
                    "Connection closed with an incomplete message."
                )
            return

        buffer.extend(chunk)

        while True:
            newline = buffer.find(b"\n")

            if newline == -1:
                if len(buffer) > MAX_FRAME_SIZE:
                    raise ProtocolError("Message is too large.")
                break

            if newline > MAX_FRAME_SIZE:
                raise ProtocolError("Message is too large.")

            frame = bytes(buffer[:newline])
            del buffer[:newline + 1]

            yield decode_message(frame)
