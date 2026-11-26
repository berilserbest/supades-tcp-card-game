"""Server, slice 1: JOIN, name check, lobby broadcast, disconnects. Console only, no GUI yet."""

import socket
import threading

from protocol import ProtocolError, receive_messages, send_message

# ---------- shared state: only touch these while holding `lock` ----------
lock = threading.RLock()  # RLock: a function holding it can call another that also takes it
clients = {}              # name -> conn, every client that has joined, in connection order
lobby = []                # names waiting for the next game


# TEMPORARY stand-in so the file runs in the console. Becomes the GUI log queue later.
def log(msg):
    print(msg)


# ---------- sending ----------
def send_to(conn, msg_type, data=None):
    """Send one message. A failure is logged, not raised: that client's own
    receive loop will notice the broken connection and clean up."""
    try:
        send_message(conn, msg_type, data)
        return True
    except OSError as e:
        log(f"Could not send {msg_type}: {e}")
        return False


def broadcast(msg_type, data=None):
    """Send one message to every joined client. Call while holding `lock`."""
    for conn in list(clients.values()):
        send_to(conn, msg_type, data)


def broadcast_lobby():
    """Send the whole current lobby list to everyone. Call while holding `lock`."""
    broadcast("LOBBY", {"names": list(lobby)})
    log(f"Lobby is now: {', '.join(lobby) if lobby else '(empty)'}")


# ---------- joining ----------
def check_name(name):
    """Return None if the name is acceptable, otherwise the reason it is rejected."""
    if not isinstance(name, str):
        return "Name must be text."
    if not name:
        return "Name cannot be empty."
    if name in clients:
        return f"Name {name} is already connected."
    return None


def handle_join(conn, addr, message):
    """Handle the first message of a connection.
    Returns the accepted name, or None if the join was rejected."""
    who = f"{addr[0]}:{addr[1]}"

    if message is None:
        log(f"{who} closed the connection before sending JOIN")
        return None

    if message["type"] != "JOIN":
        send_to(conn, "ERROR", {"reason": "First message must be JOIN."})
        log(f"Rejected {who}: first message was {message['type']}, not JOIN")
        return None

    name = message["data"].get("name")
    if isinstance(name, str):
        name = name.strip()

    with lock:
        reason = check_name(name)
        if reason is not None:
            send_to(conn, "ERROR", {"reason": reason})
            log(f"Rejected JOIN from {who}: {reason}")
            return None

        clients[name] = conn
        lobby.append(name)
        send_to(conn, "OK", {"name": name})
        log(f"{name} joined the lobby from {who}")
        broadcast_lobby()

    return name


# ---------- messages after joining ----------
def handle_message(name, conn, message):
    """Handle one message from a joined client.
    Returns False when the client asked to leave, True otherwise."""
    msg_type = message["type"]
    log(f"<- {name}: {msg_type} {message['data']}")

    if msg_type == "QUIT":
        return False

    if msg_type == "PLAY":
        # no game yet in this slice: every card is rejected
        send_to(conn, "INVALID", {"reason": "No game is in progress."})
        log(f"Rejected card from {name}: no game is in progress")
    else:
        log(f"Unknown message type from {name}: {msg_type}")

    return True


# ---------- leaving ----------
def handle_disconnect(name):
    """Remove a joined client and tell everyone who needs to know."""
    with lock:
        clients.pop(name, None)
        if name in lobby:
            lobby.remove(name)
            log(f"{name} disconnected (was in the lobby)")
            broadcast_lobby()
        else:
            log(f"{name} disconnected")


# ---------- one thread per client ----------
def add_member(conn, addr):
    name = None
    try:
        messages = receive_messages(conn)
        name = handle_join(conn, addr, next(messages, None))  # first message must be JOIN
        if name is not None:
            for message in messages:                          # rest of this client's session
                if not handle_message(name, conn, message):
                    break
    except ProtocolError as e:
        send_to(conn, "ERROR", {"reason": f"Malformed message: {e}"})  # tell the client why before closing
        log(f"Connection from {addr[0]}:{addr[1]} closed, malformed message: {e}")
    except OSError as e:
        log(f"Connection from {addr[0]}:{addr[1]} ended: {e}")
    finally:
        if name is not None:
            handle_disconnect(name)
        conn.close()


# ---------- listening ----------
# step 1: create, bind and listen. Fast, so it can run on the GUI thread.
# returns the listening socket, or None if it failed
def open_server(port):
    listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # this socket only listens for new clients. it never carries game messages.
    try:
        listener.bind(("", port))  # "" means all network interfaces, so other computers can connect
        listener.listen()  # start accepting tcp handshakes and queue incoming clients until accept()
    except OSError as e:
        log(f"Could not start server on port {port} : {e}")  # ! requirement: show all errors on the server gui
        listener.close()
        return None
    log(f"Server is listening on port {port}")
    return listener


# step 2: the accept loop. Blocks forever, so it runs in its own daemon thread.
def accept_loop(listener):
    while True:
        try:
            conn, addr = listener.accept()  # accept waits until a client's connect() completes
            # conn is a new socket dedicated to this one client. every msg to and from this player goes through conn
            # addr is (client IP, client port)
        except OSError:
            break  # the listening socket broke; stop the loop

        log(f"New connection from {addr[0]}:{addr[1]}")
        threading.Thread(target=add_member, args=(conn, addr), daemon=True).start()  # when the last non-daemon thread ends, all daemon threads are killed

    log("Server stopped listening")


# the Listen button calls this (on the GUI thread) with the port box text
def on_listen_button(port_text):
    port_text = port_text.strip()
    if not (port_text.isascii() and port_text.isdigit()) or not 1 <= int(port_text) <= 65535:
        log("Port must be a number from 1 to 65535")
        return False
    listener = open_server(int(port_text))
    if listener is None:
        return False  # bind failed: Listen stays enabled so the user can try another port
    # in the GUI: listen_button.config(state="disabled") here
    threading.Thread(target=accept_loop, args=(listener,), daemon=True).start()
    return True


if __name__ == "__main__":
    if on_listen_button(input("Port: ")):
        threading.Event().wait()  # keep the console program alive; close the terminal to stop