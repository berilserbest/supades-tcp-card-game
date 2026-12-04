"""SUPades card game: the client.

Threads:
  - GUI thread: tkinter main loop. The ONLY thread that touches widgets.
  - network thread: connects, sends JOIN, then reads server messages.
The network thread never touches tkinter. It puts events into `self.events`,
and the GUI thread reads that queue every 50 ms (tkinter is not thread-safe).

The client does NOT check card input: whatever is typed is sent as-is and
the server decides whether it is valid.
"""

import json
import queue
import socket
import threading
import time
import tkinter as tk
from tkinter import ttk


# =====================================================================
# Protocol: one JSON object per message, each message ends with "\n".
# Every message is {"type": "...", "data": {...}}. (Same code in server.)
# =====================================================================
RECV_SIZE = 4096
MAX_FRAME_SIZE = 64 * 1024


class ProtocolError(ValueError):
    """A message does not follow the shared protocol."""


def encode_message(message_type, data=None):
    message = {"type": message_type, "data": {} if data is None else data}
    payload = json.dumps(message, ensure_ascii=False).encode("utf-8")
    return payload + b"\n"


def send_message(sock, message_type, data=None):
    sock.sendall(encode_message(message_type, data))


def decode_message(frame):
    try:
        message = json.loads(frame.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise ProtocolError("Invalid UTF-8 or JSON message.") from exc
    if not isinstance(message, dict):
        raise ProtocolError("Message must be a JSON object.")
    if not isinstance(message.get("type"), str) or not message["type"]:
        raise ProtocolError("Message type must be a non-empty string.")
    if not isinstance(message.get("data"), dict):
        raise ProtocolError("Message data must be a JSON object.")
    return message


def receive_messages(sock):
    """Yield complete messages until the peer closes its connection."""
    buffer = bytearray()
    while True:
        chunk = sock.recv(RECV_SIZE)
        if not chunk:  # server closed the connection
            return
        buffer.extend(chunk)
        while True:
            newline = buffer.find(b"\n")
            if newline == -1:
                if len(buffer) > MAX_FRAME_SIZE:
                    raise ProtocolError("Message is too large.")
                break
            frame = bytes(buffer[:newline])
            del buffer[:newline + 1]
            if frame.strip():
                yield decode_message(frame)


CONNECT_TIMEOUT = 5  # seconds


def format_scoreboard(rows, my_name):
    lines = []
    for r in rows:
        line = f"{r['rank']}. {r['name']} - {r['score']} point(s)"
        if not r["connected"]:
            line += "  (disconnected)"
        if r["name"] == my_name:
            line += "  <- you"
        lines.append(line)
    return lines


# =====================================================================
# GUI and client logic (runs on the main thread)
# =====================================================================
class ClientApp:
    def __init__(self, root):
        self.root = root
        self.events = queue.Queue()  # (kind, session, value) from the network thread

        # connection state
        self.sock = None
        self.session = 0          # increases with every Connect/Disconnect; old events are ignored
        self.status = "offline"   # "offline", "connecting", "connected"
        self.name = None
        # game state as told by the server
        self.role = None          # "lobby", "player" or "spectator"
        self.round_open = False
        self.hand = []

        self.build_widgets()
        root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.refresh_controls()
        self.poll()

    # ---------- widgets ----------
    def build_widgets(self):
        root = self.root
        root.title("SUPades Client")
        root.geometry("820x680")
        root.minsize(650, 520)

        conn = ttk.Frame(root, padding=8)
        conn.pack(fill="x")
        ttk.Label(conn, text="Server IP:").grid(row=0, column=0, sticky="w")
        self.ip_entry = ttk.Entry(conn, width=15)
        self.ip_entry.insert(0, "127.0.0.1")
        self.ip_entry.grid(row=0, column=1, padx=4)
        ttk.Label(conn, text="Port:").grid(row=0, column=2, sticky="w")
        self.port_entry = ttk.Entry(conn, width=7)
        self.port_entry.insert(0, "12345")
        self.port_entry.grid(row=0, column=3, padx=4)
        ttk.Label(conn, text="Name:").grid(row=0, column=4, sticky="w")
        self.name_entry = ttk.Entry(conn, width=14)
        self.name_entry.grid(row=0, column=5, padx=4)
        self.connect_button = ttk.Button(conn, text="Connect", command=self.on_connect)
        self.connect_button.grid(row=0, column=6, padx=4)
        self.disconnect_button = ttk.Button(conn, text="Disconnect", command=self.on_disconnect)
        self.disconnect_button.grid(row=0, column=7, padx=4)
        self.name_entry.bind("<Return>", lambda e: self.on_connect())

        self.status_label = ttk.Label(root, text="", padding=(8, 0), font=("TkDefaultFont", 12, "bold"))
        self.status_label.pack(fill="x")

        middle = ttk.Frame(root, padding=8)
        middle.pack(fill="x")

        lobby_frame = ttk.LabelFrame(middle, text="Lobby", padding=4)
        lobby_frame.pack(side="left", fill="both", padx=(0, 4))
        self.lobby_list = tk.Listbox(lobby_frame, height=8, width=22)
        self.lobby_list.pack(fill="both", expand=True)

        game_frame = ttk.LabelFrame(middle, text="Game", padding=6)
        game_frame.pack(side="left", fill="both", expand=True, padx=4)
        self.round_label = ttk.Label(game_frame, text="No game in progress")
        self.round_label.pack(anchor="w")
        self.hand_label = ttk.Label(game_frame, text="Your cards: -", wraplength=280)
        self.hand_label.pack(anchor="w", pady=(4, 8))
        play_row = ttk.Frame(game_frame)
        play_row.pack(anchor="w")
        ttk.Label(play_row, text="Card:").pack(side="left")
        self.card_entry = ttk.Entry(play_row, width=10)
        self.card_entry.pack(side="left", padx=4)
        self.card_entry.bind("<Return>", lambda e: self.on_submit())
        self.submit_button = ttk.Button(play_row, text="Submit", command=self.on_submit)
        self.submit_button.pack(side="left")

        score_frame = ttk.LabelFrame(middle, text="Scoreboard", padding=4)
        score_frame.pack(side="left", fill="both", expand=True, padx=(4, 0))
        self.score_list = tk.Listbox(score_frame, height=8, width=30)
        self.score_list.pack(fill="both", expand=True)

        log_frame = ttk.LabelFrame(root, text="Log", padding=4)
        log_frame.pack(fill="both", expand=True, padx=8, pady=(0, 8))
        self.log_list = tk.Listbox(log_frame, font=("Courier", 11))
        yscroll = ttk.Scrollbar(log_frame, orient="vertical", command=self.log_list.yview)
        xscroll = ttk.Scrollbar(log_frame, orient="horizontal", command=self.log_list.xview)
        self.log_list.config(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)
        yscroll.pack(side="right", fill="y")
        xscroll.pack(side="bottom", fill="x")
        self.log_list.pack(fill="both", expand=True)

    def log(self, text):
        self.log_list.insert("end", time.strftime("[%H:%M:%S] ") + text)
        self.log_list.see("end")

    def refresh_controls(self):
        offline = self.status == "offline"
        for widget in (self.ip_entry, self.port_entry, self.name_entry, self.connect_button):
            widget.config(state="normal" if offline else "disabled")
        self.disconnect_button.config(state="disabled" if offline else "normal")
        # card box and Submit only for a player, only while a round is open
        can_play = self.status == "connected" and self.role == "player" and self.round_open
        self.card_entry.config(state="normal" if can_play else "disabled")
        self.submit_button.config(state="normal" if can_play else "disabled")

        if offline:
            text = "Not connected"
        elif self.status == "connecting":
            text = "Connecting..."
        else:
            role_text = {"lobby": "in the lobby", "player": "PLAYER",
                         "spectator": "SPECTATOR"}.get(self.role, "joining...")
            text = f"Connected as {self.name} - {role_text}"
            if self.role == "player":
                text += " - your turn: submit a card" if self.round_open else " - waiting"
        self.status_label.config(text=text)

    def show_scoreboard(self, rows):
        self.score_list.delete(0, "end")
        for line in format_scoreboard(rows, self.name):
            self.score_list.insert("end", line)

    def show_hand(self):
        self.hand_label.config(text="Your cards: " + (", ".join(map(str, self.hand)) if self.hand else "-"))

    def reset_game_view(self):
        self.role = None
        self.round_open = False
        self.hand = []
        self.show_hand()
        self.round_label.config(text="No game in progress")

    # ---------- connecting ----------
    def on_connect(self):
        if self.status != "offline":
            return
        ip = self.ip_entry.get().strip()
        port_text = self.port_entry.get().strip()
        name = self.name_entry.get().strip()
        if not ip:
            self.log("ERROR: Server IP cannot be empty.")
            return
        if not port_text:
            self.log("ERROR: Port cannot be empty.")
            return
        if not (port_text.isascii() and port_text.isdigit()) or not 1 <= int(port_text) <= 65535:
            self.log(f"ERROR: Invalid port '{port_text}'. Enter a number from 1 to 65535.")
            return
        if not name:
            self.log("ERROR: Name cannot be empty.")
            return

        self.session += 1
        self.status = "connecting"
        self.name = name
        self.reset_game_view()
        self.refresh_controls()
        self.log(f"Connecting to {ip}:{port_text} as '{name}'...")
        threading.Thread(target=self.network_thread,
                         args=(self.session, ip, int(port_text), name), daemon=True).start()

    def network_thread(self, session, ip, port, name):
        """Connect, send JOIN, then read messages. Never touches widgets."""
        try:
            sock = socket.create_connection((ip, port), timeout=CONNECT_TIMEOUT)
            sock.settimeout(None)
        except socket.gaierror:
            self.events.put(("failed", session, f"Invalid IP address or host name '{ip}'."))
            return
        except ConnectionRefusedError:
            self.events.put(("failed", session, f"No server is listening at {ip}:{port}."))
            return
        except socket.timeout:
            self.events.put(("failed", session, f"Server at {ip}:{port} did not answer within {CONNECT_TIMEOUT} s."))
            return
        except OSError as e:
            self.events.put(("failed", session, f"Could not reach {ip}:{port}: {e}"))
            return

        self.events.put(("connected", session, sock))
        reason = "The server closed the connection."
        try:
            send_message(sock, "JOIN", {"name": name})
            for message in receive_messages(sock):
                self.events.put(("message", session, message))
        except ProtocolError as e:
            reason = f"Bad message from server: {e}"
        except OSError as e:
            reason = f"Connection lost: {e}"
        self.events.put(("closed", session, reason))

    def close_socket(self):
        if self.sock is not None:
            try:
                self.sock.shutdown(socket.SHUT_RDWR)  # wakes the network thread's recv()
            except OSError:
                pass
            try:
                self.sock.close()
            except OSError:
                pass
        self.sock = None

    def on_disconnect(self):
        if self.status == "offline":
            return
        if self.sock is not None:
            try:
                send_message(self.sock, "QUIT")
            except OSError:
                pass
        self.close_socket()
        self.session += 1  # ignore anything the old connection still reports
        self.status = "offline"
        self.reset_game_view()
        self.lobby_list.delete(0, "end")
        self.log("Disconnected from the server.")
        self.refresh_controls()

    def on_close(self):
        self.on_disconnect()  # closing the window counts as a disconnect
        self.root.destroy()

    # ---------- playing ----------
    def on_submit(self):
        if not (self.status == "connected" and self.role == "player" and self.round_open):
            return
        text = self.card_entry.get()  # sent exactly as typed: the server validates it
        try:
            send_message(self.sock, "PLAY", {"card": text})
            self.log(f"Sent card input: '{text}'")
        except OSError as e:
            self.log(f"ERROR: could not send the card: {e}")
        self.card_entry.delete(0, "end")

    # ---------- events from the network thread ----------
    def poll(self):
        try:
            while True:
                kind, session, value = self.events.get_nowait()
                if session != self.session:  # from a connection we already left
                    if kind == "connected":
                        try:
                            value.close()
                        except OSError:
                            pass
                    continue
                if kind == "failed":
                    self.status = "offline"
                    self.log("ERROR: " + value)
                elif kind == "connected":
                    self.sock = value
                    self.status = "connected"
                    self.log("TCP connection established, sending name...")
                elif kind == "message":
                    self.handle_message(value)
                elif kind == "closed":
                    self.close_socket()
                    self.status = "offline"
                    self.session += 1
                    self.reset_game_view()
                    self.lobby_list.delete(0, "end")
                    self.log("DISCONNECTED: " + value)
                self.refresh_controls()
        except queue.Empty:
            pass
        self.root.after(50, self.poll)

    def handle_message(self, message):
        t, d = message["type"], message["data"]

        if t == "OK":
            self.role = d.get("role")
            self.log(f"Joined the server as '{d.get('name')}'. You are "
                     + ("in the lobby." if self.role == "lobby" else "a SPECTATOR (a game is in progress)."))
        elif t == "ERROR":
            self.log("SERVER ERROR: " + str(d.get("reason")))
        elif t == "INFO":
            self.log("INFO: " + str(d.get("text")))
        elif t == "LOBBY":
            lobby, spectators = d.get("lobby", []), d.get("spectators", [])
            self.lobby_list.delete(0, "end")
            for n in lobby:
                self.lobby_list.insert("end", n + ("  (you)" if n == self.name else ""))
            for n in spectators:
                self.lobby_list.insert("end", n + "  (spectator)" + ("  (you)" if n == self.name else ""))
            self.log("Lobby: " + (", ".join(lobby) if lobby else "(empty)")
                     + (f" | spectators: {', '.join(spectators)}" if spectators else ""))
        elif t == "GAME_START":
            players = d.get("players", [])
            self.role = "player" if self.name in players else "spectator"
            self.round_open = False
            self.log("=" * 40)
            self.log(f"GAME STARTED: {d.get('rounds')} round(s), players: {', '.join(players)}")
            self.log("You are a PLAYER." if self.role == "player" else "You are a SPECTATOR.")
            self.show_scoreboard(d.get("scoreboard", []))
            self.log("Initial scoreboard: " + " | ".join(format_scoreboard(d.get("scoreboard", []), self.name)))
        elif t == "GAME_STATE":
            self.role = "spectator"
            self.round_open = False
            self.round_label.config(text=f"Round {d.get('round')} of {d.get('rounds')} (watching)")
            self.show_scoreboard(d.get("scoreboard", []))
            self.log(f"A game is in progress: round {d.get('round')} of {d.get('rounds')}, "
                     f"players: {', '.join(d.get('players', []))}")
            if d.get("played"):
                self.log("Already played this round: " + ", ".join(d["played"]))
            self.log("Current scoreboard: " + " | ".join(format_scoreboard(d.get("scoreboard", []), self.name)))
            if d.get("note"):
                self.log("NOTE: " + d["note"])
        elif t == "HAND":
            self.hand = list(d.get("cards", []))
            self.show_hand()
            self.log("Your cards: " + (", ".join(map(str, self.hand)) if self.hand else "(none left)"))
        elif t == "ROUND":
            self.round_open = True
            text = f"Round {d.get('round')} of {d.get('rounds')}"
            self.round_label.config(text=text + ("" if self.role == "player" else " (watching)"))
            self.log(f"--- {text} ---" + (" Submit a card." if self.role == "player" else ""))
        elif t == "ACCEPTED":
            self.log(f"ACCEPTED: your card {d.get('card')} is played for round {d.get('round')} (final).")
        elif t == "INVALID":
            self.log(f"REJECTED '{d.get('input')}': {d.get('reason')}")
        elif t == "PLAYED":
            who = "You" if d.get("name") == self.name else d.get("name")
            self.log(f"{who} played a card" + (" (played by the server, disconnected)" if d.get("auto") else "") + ".")
        elif t == "ROUND_RESULT":
            self.round_open = False
            self.log(f"Round {d.get('round')} of {d.get('rounds')} results:")
            for p in d.get("plays", []):
                self.log(f"    {p['name']} played {p['card']}" + (" (by server)" if p.get("auto") else ""))
            self.log(f"Round winner: {d.get('winner')} with {d.get('winning_card')} (+1 point)")
            self.show_scoreboard(d.get("scoreboard", []))
            self.log("Scoreboard: " + " | ".join(format_scoreboard(d.get("scoreboard", []), self.name)))
        elif t == "PLAYER_DISCONNECTED":
            self.log(f"PLAYER {d.get('name')} DISCONNECTED. The server will play their cards.")
            self.show_scoreboard(d.get("scoreboard", []))
        elif t == "GAME_OVER":
            rows, winners = d.get("scoreboard", []), d.get("winners", [])
            self.show_scoreboard(rows)
            self.log("GAME OVER. Final scoreboard:")
            for line in format_scoreboard(rows, self.name):
                self.log("    " + line)
            self.log(("Winner: " if len(winners) == 1 else "Winners (tie): ") + ", ".join(winners))
            if self.name in winners:
                self.log("Congratulations, you won!")
            self.reset_game_view()
            self.role = "lobby"
            self.round_label.config(text="Game over - back in the lobby")
            self.log("You are back in the lobby. Wait for the next game.")
            self.log("=" * 40)
        else:
            self.log(f"Unknown message from server: {t} {d}")


if __name__ == "__main__":
    root = tk.Tk()
    ClientApp(root)
    root.mainloop()
