import socket
import threading


# TEMPORARY stand-ins so the file runs in the console. Replace both later.
def log(msg):
    print(msg)


def add_member(conn, addr):
    log(f"(placeholder) would handle client {addr[0]}:{addr[1]} here")
    conn.close()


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