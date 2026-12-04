"""SUPades card game: the server.

One server deals the cards and runs every round. Clients connect over TCP as
players or spectators. Everything is standard library: tkinter, socket,
threading, queue, json, random.

Threads:
  - GUI thread: tkinter main loop. The ONLY thread that touches widgets.
  - accept thread: waits for new TCP connections.
  - one thread per client: reads that client's messages.
Socket threads never touch tkinter. They put events into `ui_queue`, and the
GUI thread reads that queue every 50 ms (tkinter is not thread-safe).

All shared game state is changed only while holding `lock`.
"""

import json
import os
import queue
import random  # create_deck uses random, but does not import it itself
import re
import socket
import threading
import time
import tkinter as tk
from tkinter import ttk


# =====================================================================
# Protocol: one JSON object per message, each message ends with "\n".
# Every message is {"type": "...", "data": {...}}. (Same code in client.)
# TCP is a byte stream: messages can arrive merged or split, so the
# receiver keeps a buffer and cuts it at every newline.
# =====================================================================
RECV_SIZE = 4096
MAX_FRAME_SIZE = 64 * 1024  # no real message comes close to this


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
        if not chunk:  # peer closed the connection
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


# =====================================================================
# Message types
#
# client -> server
#   JOIN   {name}                 first message of every connection
#   PLAY   {card}                 raw text from the card box (server checks it)
#   QUIT   {}                     Disconnect button / window closed
#
# server -> client
#   OK          {name, role}      join accepted; role is "lobby" or "spectator"
#   ERROR       {reason}          join refused / protocol error
#   INFO        {text}            any extra information to show in the log
#   LOBBY       {lobby, spectators}
#   GAME_START  {rounds, players, scoreboard}
#   GAME_STATE  {round, rounds, players, played, scoreboard, note}  (to a new spectator)
#   HAND        {cards}           this player's remaining cards
#   ROUND       {round, rounds}   a round is open: players may submit a card
#   ACCEPTED    {card, round}     your card is accepted (final)
#   INVALID     {input, reason}   your input is rejected, try again
#   PLAYED      {name, auto}      "name played a card" (value hidden)
#   ROUND_RESULT {round, rounds, plays, winner, winning_card, scoreboard}
#   PLAYER_DISCONNECTED {name, scoreboard}
#   GAME_OVER   {scoreboard, winners}
#
# scoreboard = list of {rank, name, score, connected}, best first
# =====================================================================


# =====================================================================
# Deck: the course-provided function. Do not change it.
# =====================================================================
#you have to import random at the beginning of your code
def create_deck (seed, size):
    deck = []
    random.seed(seed)
    for i in range(size):
        next_card = random.randint(1, size)
        while next_card in deck:
            next_card = random.randint(1, size)
        deck.append(next_card)
    return deck


# =====================================================================
# Server data
# =====================================================================
# server states
LOBBY = "LOBBY"            # no game: clients wait in the lobby
ROUND_OPEN = "ROUND_OPEN"  # a game is running and a round is waiting for cards
GAME_OVER = "GAME_OVER"    # final results are being sent, then back to LOBBY

MAX_NAME_LENGTH = 20
MAX_ROUNDS = 100


class Client:
    """One live TCP connection. Removed from `clients` when it disconnects."""

    def __init__(self, name, conn, addr, order):
        self.name = name
        self.conn = conn
        self.addr = addr
        self.order = order    # connection order: decides the dealing order
        self.role = "lobby"   # "lobby", "player" or "spectator"


class Player:
    """One seat in the current game. Stays in the game even after its
    connection is gone, so a name can be BOTH a disconnected Player and a
    connected spectator Client at the same time."""

    def __init__(self, name, order, hand):
        self.name = name
        self.order = order
        self.hand = hand        # remaining cards, in dealing order
        self.played = []        # cards played in earlier rounds
        self.choice = None      # card accepted in the current round
        self.auto = False       # True if the server chose `choice` for them
        self.score = 0
        self.connected = True


class Game:
    def __init__(self, rounds, seed, deck, players):
        self.rounds = rounds
        self.seed = seed
        self.deck = deck
        self.deck_size = len(deck)
        self.players = players  # name -> Player, in dealing order
        self.current_round = 0


# ---------- shared state: only touch these while holding `lock` ----------
lock = threading.RLock()  # RLock: a function holding it can call another that also takes it
clients = {}              # name -> Client, everyone connected right now
next_order = 0            # increases with every accepted connection
server_state = LOBBY
game = None               # the running Game, or None
listener = None           # listening socket
shutting_down = False

# events for the GUI thread: ("log", text), ("clients", lines),
# ("scoreboard", lines), ("state", state)
ui_queue = queue.Queue()


def log(msg):
    ui_queue.put(("log", time.strftime("[%H:%M:%S] ") + msg))


# =====================================================================
# Sending
# =====================================================================
def send_to(client, msg_type, data=None):
    """Send one message. A failure is logged, not raised: that client's own
    receive thread will notice the broken connection and clean up."""
    try:
        send_message(client.conn, msg_type, data)
        return True
    except OSError as e:
        log(f"Could not send {msg_type} to {client.name}: {e}")
        return False


def broadcast(msg_type, data=None):
    """Send one message to every connected client. Call while holding `lock`."""
    for client in list(clients.values()):
        send_to(client, msg_type, data)


def clients_in_order():
    return sorted(clients.values(), key=lambda c: c.order)


def lobby_names():
    return [c.name for c in clients_in_order() if c.role == "lobby"]


def spectator_names():
    return [c.name for c in clients_in_order() if c.role == "spectator"]


def broadcast_lobby():
    """Send the current lobby (and spectator) list to everyone. Hold `lock`."""
    lobby, spectators = lobby_names(), spectator_names()
    broadcast("LOBBY", {"lobby": lobby, "spectators": spectators})
    log(f"Lobby is now: {', '.join(lobby) if lobby else '(empty)'}"
        + (f" | spectators: {', '.join(spectators)}" if spectators else ""))
    update_gui_lists()


def update_gui_lists():
    """Push the client list and the scoreboard to the GUI. Hold `lock`."""
    lines = []
    for c in clients_in_order():
        lines.append(f"{c.name}  [{c.role}]  {c.addr[0]}:{c.addr[1]}")
    ui_queue.put(("clients", lines))
    if game is not None:
        ui_queue.put(("scoreboard", scoreboard_lines(scoreboard())))


def set_state(state):
    global server_state
    server_state = state
    ui_queue.put(("state", state))


# =====================================================================
# Scoreboard: descending score, ties share a rank (1, 2, 2, 4)
# =====================================================================
def scoreboard():
    players = sorted(game.players.values(), key=lambda p: (-p.score, p.order))
    rows = []
    for p in players:
        rank = 1 + sum(1 for q in players if q.score > p.score)
        rows.append({"rank": rank, "name": p.name, "score": p.score,
                     "connected": p.connected})
    return rows


def scoreboard_lines(rows):
    return [f"{r['rank']}. {r['name']} - {r['score']} point(s)"
            + ("" if r["connected"] else "  (disconnected)") for r in rows]


def log_scoreboard(title):
    log(title)
    for line in scoreboard_lines(scoreboard()):
        log("    " + line)


# =====================================================================
# Card input check. A standalone function: it only looks at its
# arguments, so it can be tested on its own. Returns (card, None) when
# the input is valid, otherwise (None, reason).
# =====================================================================
DECIMAL_RE = re.compile(r"[+-]?(\d+[.,]\d*|[.,]\d+)")
SIGNED_RE = re.compile(r"[+-]\d+")


def validate_card(text, hand, played, choice, deck_size):
    """text: raw text from the client; hand: remaining cards; played: cards
    from earlier rounds; choice: card already accepted this round or None."""
    if choice is not None:
        return None, (f"You already played {choice} this round. "
                      "Your first choice is final; wait for the next round.")
    if text == "":
        return None, "Input is empty. Please enter one of your card numbers."
    if text.strip() == "":
        return None, "Input contains only spaces. Please enter one of your card numbers."
    if text != text.strip():
        return None, (f"'{text}' has spaces around the number. "
                      "Please enter only the number, e.g. 7.")
    if DECIMAL_RE.fullmatch(text):
        return None, f"'{text}' is a decimal number. Cards are positive whole numbers."
    if SIGNED_RE.fullmatch(text):
        if text.startswith("-"):
            return None, f"'{text}' is negative. Cards are positive whole numbers."
        return None, f"'{text}' has a '+' sign. Please enter only the digits, e.g. 7."
    if not (text.isascii() and text.isdigit()):
        return None, f"'{text}' is not a number. Please enter one of your card numbers."
    if len(text) > 9:
        return None, (f"'{text[:12]}...' is far too large. "
                      f"This game's cards go from 1 to {deck_size}.")
    value = int(text)
    if value == 0:
        return None, "0 is not a valid card. Cards are positive whole numbers."
    if text[0] == "0":
        return None, f"'{text}' has leading zeros. Please write it as {value}."
    if value > deck_size:
        return None, f"There is no card {value}. This game's cards go from 1 to {deck_size}."
    if value in played:
        return None, f"You already played {value} in an earlier round."
    if value not in hand:
        return None, f"{value} is not in your hand. Your cards: {', '.join(map(str, hand))}."
    return value, None


# =====================================================================
# Game flow (all of it runs while holding `lock`)
# =====================================================================
def start_game(rounds_text, seed_text):
    """Called by the Start button on the GUI thread. Returns True if a game started."""
    global game
    rounds_text, seed_text = rounds_text.strip(), seed_text.strip()
    with lock:
        if listener is None:
            log("Cannot start: the server is not listening yet. Press Listen first.")
            return False
        if server_state != LOBBY:
            log("Cannot start: a game is already in progress.")
            return False
        if not rounds_text:
            log("Cannot start: number of rounds is empty.")
            return False
        if not (rounds_text.isascii() and rounds_text.isdigit()) or not 1 <= int(rounds_text) <= MAX_ROUNDS:
            log(f"Cannot start: number of rounds must be a whole number from 1 to {MAX_ROUNDS} (got '{rounds_text}').")
            return False
        if not seed_text:
            log("Cannot start: seed is empty.")
            return False
        if not re.fullmatch(r"-?\d{1,18}", seed_text) or not seed_text.isascii():
            log(f"Cannot start: seed must be a whole number (got '{seed_text}').")
            return False
        names = lobby_names()  # already in connection order
        if len(names) < 2:
            log(f"Cannot start: at least 2 clients must be in the lobby (now {len(names)}).")
            return False

        rounds, seed = int(rounds_text), int(seed_text)
        size = rounds * len(names)
        deck = create_deck(seed, size)
        log("=" * 50)
        log(f"Starting a new game: {len(names)} players, {rounds} round(s), seed {seed}")
        log(f"Deck of {size} cards (1..{size}): {deck}")

        # Deal in connection order, all at once: the first player gets the
        # first `rounds` cards of the deck, the second the next ones, ...
        players = {}
        for i, name in enumerate(names):
            hand = deck[i * rounds:(i + 1) * rounds]
            players[name] = Player(name, i, hand)
            clients[name].role = "player"
            log(f"Dealt to {name}: {hand}")
        game = Game(rounds, seed, deck, players)

        broadcast("GAME_START", {"rounds": rounds, "players": names,
                                 "scoreboard": scoreboard()})
        for name in names:
            send_to(clients[name], "HAND", {"cards": players[name].hand})
        log_scoreboard("Initial scoreboard:")
        broadcast_lobby()  # the lobby is empty now: everyone is a player
        open_round(1)
        advance_game()
        return True


def open_round(number):
    game.current_round = number
    for p in game.players.values():
        p.choice = None
        p.auto = False
    set_state(ROUND_OPEN)
    broadcast("ROUND", {"round": number, "rounds": game.rounds})
    log(f"--- Round {number} of {game.rounds} is open ---")


def auto_play(player):
    """The server plays for a disconnected player: the next card in their hand."""
    player.choice = player.hand[0]
    player.auto = True
    log(f"Server played {player.choice} for {player.name} (disconnected)")
    broadcast("PLAYED", {"name": player.name, "auto": True})


def advance_game():
    """Fill in disconnected players' cards and close rounds while everyone
    has played. Loops, so a game where everyone disconnected still runs to
    the end without waiting."""
    while game is not None and server_state == ROUND_OPEN:
        for p in game.players.values():
            if not p.connected and p.choice is None:
                auto_play(p)
        waiting = [p.name for p in game.players.values() if p.choice is None]
        if waiting:
            log(f"Round {game.current_round}: waiting for {', '.join(waiting)}")
            return
        finish_round()
        if game.current_round >= game.rounds:
            end_game()
            return
        open_round(game.current_round + 1)


def finish_round():
    plays = []
    for p in game.players.values():
        plays.append({"name": p.name, "card": p.choice, "auto": p.auto})
        p.hand.remove(p.choice)
        p.played.append(p.choice)
    best = max(game.players.values(), key=lambda p: p.choice)
    best.score += 1

    log(f"Round {game.current_round} results:")
    for play in plays:
        log(f"    {play['name']} played {play['card']}" + (" (by server)" if play["auto"] else ""))
    log(f"Round {game.current_round} winner: {best.name} with {best.choice} (+1 point)")

    broadcast("ROUND_RESULT", {
        "round": game.current_round, "rounds": game.rounds, "plays": plays,
        "winner": best.name, "winning_card": best.choice, "scoreboard": scoreboard(),
    })
    for p in game.players.values():
        client = clients.get(p.name)
        if p.connected and client is not None and client.role == "player":
            send_to(client, "HAND", {"cards": p.hand})
    log_scoreboard(f"Scoreboard after round {game.current_round}:")
    update_gui_lists()


def end_game():
    global game
    set_state(GAME_OVER)
    rows = scoreboard()
    top = rows[0]["score"]
    winners = [r["name"] for r in rows if r["score"] == top]
    broadcast("GAME_OVER", {"scoreboard": rows, "winners": winners})
    log_scoreboard("GAME OVER. Final scoreboard:")
    log(("Winner: " if len(winners) == 1 else "Winners (tie): ")
        + ", ".join(winners) + f" with {top} point(s)")
    ui_queue.put(("scoreboard", ["FINAL:"] + scoreboard_lines(rows)))

    # players and spectators all go back to the lobby; connections stay open
    for c in clients.values():
        c.role = "lobby"
    game = None
    set_state(LOBBY)
    log("Everyone is back in the lobby. A new game can be started.")
    log("=" * 50)
    broadcast_lobby()


def handle_play(client, data):
    text = data.get("card")
    with lock:
        if not isinstance(text, str):
            card, reason = None, "Card must be sent as text."
            text = repr(text)
        elif game is None or server_state != ROUND_OPEN:
            card, reason = None, "No round is open right now."
        elif client.role != "player":
            card, reason = None, f"You are a {client.role}, not a player in this game."
        else:
            player = game.players[client.name]
            card, reason = validate_card(text, player.hand, player.played,
                                         player.choice, game.deck_size)
        if reason is not None:
            send_to(client, "INVALID", {"input": text, "reason": reason})
            log(f"REJECTED input {text!r} from {client.name}: {reason}")
            return

        player.choice = card
        send_to(client, "ACCEPTED", {"card": card, "round": game.current_round})
        log(f"ACCEPTED card {card} from {client.name} for round {game.current_round}")
        broadcast("PLAYED", {"name": client.name, "auto": False})
        advance_game()


# =====================================================================
# Joining
# =====================================================================
def check_name(name):
    """Return None if the name is acceptable, otherwise the reason it is rejected."""
    if not isinstance(name, str):
        return "Name must be text."
    if not name:
        return "Name cannot be empty."
    if len(name) > MAX_NAME_LENGTH:
        return f"Name can be at most {MAX_NAME_LENGTH} characters."
    if not name.isprintable():
        return "Name contains invalid characters."
    if name in clients:
        return f"Name '{name}' is already connected. Choose another name."
    return None


def handle_join(conn, addr, message):
    """Handle the first message of a connection. Returns the Client, or None."""
    global next_order
    who = f"{addr[0]}:{addr[1]}"
    if message is None:
        log(f"{who} closed the connection before sending JOIN")
        return None
    if message["type"] != "JOIN":
        send_message_safe(conn, "ERROR", {"reason": "First message must be JOIN."})
        log(f"Rejected {who}: first message was {message['type']}, not JOIN")
        return None

    name = message["data"].get("name")
    if isinstance(name, str):
        name = name.strip()

    with lock:
        reason = check_name(name)
        if reason is not None:
            send_message_safe(conn, "ERROR", {"reason": reason})
            log(f"Rejected JOIN from {who} (name {name!r}): {reason}")
            return None

        client = Client(name, conn, addr, next_order)
        next_order += 1
        clients[name] = client

        if server_state == LOBBY:
            send_to(client, "OK", {"name": name, "role": "lobby"})
            log(f"{name} joined the lobby from {who}")
        else:
            client.role = "spectator"
            send_to(client, "OK", {"name": name, "role": "spectator"})
            note = ""
            if name in game.players:
                note = ("You left this game as a player. The server keeps playing "
                        "for you; you can watch until the game ends.")
                log(f"{name} reconnected during the game: joins as a SPECTATOR, "
                    "the server keeps playing for the disconnected player")
            else:
                log(f"{name} connected from {who} during a game: joins as a SPECTATOR")
            send_to(client, "GAME_STATE", {
                "round": game.current_round, "rounds": game.rounds,
                "players": list(game.players),
                "played": [p.name for p in game.players.values() if p.choice is not None],
                "scoreboard": scoreboard(), "note": note,
            })
            log(f"Sent game status to spectator {name}: round {game.current_round} "
                f"of {game.rounds} and the scoreboard")
        broadcast_lobby()
    return client


def send_message_safe(conn, msg_type, data):
    try:
        send_message(conn, msg_type, data)
    except OSError:
        pass


# =====================================================================
# Messages after joining
# =====================================================================
def handle_message(client, message):
    """Returns False when the client asked to leave, True otherwise."""
    msg_type, data = message["type"], message["data"]
    log(f"<- {client.name}: {msg_type} {data if data else ''}")
    if msg_type == "QUIT":
        return False
    if msg_type == "PLAY":
        handle_play(client, data)
    else:
        send_to(client, "ERROR", {"reason": f"Unknown message type {msg_type}."})
        log(f"Unknown message type from {client.name}: {msg_type}")
    return True


# =====================================================================
# Leaving: Disconnect button, closed window, crash, network loss
# =====================================================================
def handle_disconnect(client, how):
    with lock:
        if clients.get(client.name) is client:
            del clients[client.name]
        if shutting_down:
            return
        if client.role == "player" and game is not None and client.name in game.players:
            player = game.players[client.name]
            player.connected = False
            log(f"PLAYER {client.name} DISCONNECTED during the game ({how}). "
                "They stay on the scoreboard; the server will play their cards.")
            if player.choice is not None:
                log(f"{client.name} already played {player.choice} this round; that card is used.")
            broadcast("PLAYER_DISCONNECTED", {"name": client.name, "scoreboard": scoreboard()})
            broadcast_lobby()
            advance_game()
        else:
            log(f"{client.name} ({client.role}) disconnected ({how})")
            broadcast_lobby()


# =====================================================================
# One thread per client
# =====================================================================
def client_thread(conn, addr):
    client = None
    how = "connection closed"
    try:
        messages = receive_messages(conn)
        client = handle_join(conn, addr, next(messages, None))  # first message must be JOIN
        if client is not None:
            for message in messages:                            # rest of this client's session
                if not handle_message(client, message):
                    how = "pressed Disconnect"
                    break
            else:
                how = "connection closed by the client"
    except ProtocolError as e:
        send_message_safe(conn, "ERROR", {"reason": f"Malformed message: {e}"})
        how = f"malformed message: {e}"
        log(f"Connection from {addr[0]}:{addr[1]} closed, malformed message: {e}")
    except OSError as e:
        how = f"connection lost: {e}"
    finally:
        if client is not None:
            handle_disconnect(client, how)
        try:
            conn.close()
        except OSError:
            pass


# =====================================================================
# Listening
# =====================================================================
def open_server(port):
    """Create, bind and listen. Returns the listening socket, or None."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    if os.name != "nt":
        # lets the server restart on the same port right away (Linux/macOS).
        # Not on Windows: there it would allow two servers on one port.
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    try:
        sock.bind(("", port))  # "" = all network interfaces, so other computers can connect
        sock.listen()
    except OSError as e:
        sock.close()
        if e.errno in (48, 98, 10048):  # EADDRINUSE on macOS, Linux, Windows
            log(f"Could not start server: port {port} is already in use. Try another port.")
        elif e.errno in (13, 10013):
            log(f"Could not start server: no permission to use port {port}. Try a port above 1024.")
        else:
            log(f"Could not start server on port {port}: {e}")
        return None
    log(f"Server is listening on port {port}")
    log("Addresses of this computer: " + ", ".join(local_addresses()))
    return sock


def local_addresses():
    addrs = set()
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            addrs.add(info[4][0])
    except OSError:
        pass
    try:  # finds the LAN address; no packet is actually sent
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("10.255.255.255", 1))
        addrs.add(s.getsockname()[0])
        s.close()
    except OSError:
        pass
    addrs.add("127.0.0.1")
    return sorted(addrs)


def accept_loop(sock):
    while True:
        try:
            conn, addr = sock.accept()
        except OSError:
            break  # listening socket was closed
        log(f"New connection from {addr[0]}:{addr[1]}")
        threading.Thread(target=client_thread, args=(conn, addr), daemon=True).start()
    log("Server stopped listening")


def start_listening(port_text):
    """Called by the Listen button. Returns True if the server is now listening."""
    global listener
    port_text = port_text.strip()
    if not port_text:
        log("Port cannot be empty. Enter a number from 1 to 65535.")
        return False
    if not (port_text.isascii() and port_text.isdigit()) or not 1 <= int(port_text) <= 65535:
        log(f"Invalid port '{port_text}'. Enter a number from 1 to 65535.")
        return False
    sock = open_server(int(port_text))
    if sock is None:
        return False
    listener = sock
    threading.Thread(target=accept_loop, args=(sock,), daemon=True).start()
    return True


def shutdown_server():
    """Close every connection so clients notice the server is gone."""
    global shutting_down
    with lock:
        shutting_down = True
        for c in list(clients.values()):
            try:
                c.conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                c.conn.close()
            except OSError:
                pass
        clients.clear()
        if listener is not None:
            try:
                listener.close()
            except OSError:
                pass


# =====================================================================
# GUI (runs only on the main thread)
# =====================================================================
class ServerGUI:
    def __init__(self, root):
        self.root = root
        root.title("SUPades Server")
        root.geometry("900x650")
        root.minsize(700, 500)

        top = ttk.Frame(root, padding=8)
        top.pack(fill="x")

        ttk.Label(top, text="Port:").grid(row=0, column=0, sticky="w")
        self.port_entry = ttk.Entry(top, width=8)
        self.port_entry.insert(0, "12345")
        self.port_entry.grid(row=0, column=1, padx=4)
        self.listen_button = ttk.Button(top, text="Listen", command=self.on_listen)
        self.listen_button.grid(row=0, column=2, padx=4)

        ttk.Label(top, text="Rounds:").grid(row=0, column=3, padx=(20, 0), sticky="w")
        self.rounds_entry = ttk.Entry(top, width=6)
        self.rounds_entry.insert(0, "3")
        self.rounds_entry.grid(row=0, column=4, padx=4)
        ttk.Label(top, text="Seed:").grid(row=0, column=5, sticky="w")
        self.seed_entry = ttk.Entry(top, width=10)
        self.seed_entry.insert(0, "42")
        self.seed_entry.grid(row=0, column=6, padx=4)
        self.start_button = ttk.Button(top, text="Start Game", command=self.on_start, state="disabled")
        self.start_button.grid(row=0, column=7, padx=4)

        self.status = ttk.Label(top, text="Not listening")
        self.status.grid(row=1, column=0, columnspan=8, sticky="w", pady=(6, 0))

        middle = ttk.Frame(root, padding=(8, 0))
        middle.pack(fill="x")
        left = ttk.LabelFrame(middle, text="Connected clients", padding=4)
        left.pack(side="left", fill="both", expand=True, padx=(0, 4))
        self.clients_list = tk.Listbox(left, height=7)
        self.clients_list.pack(fill="both", expand=True)
        right = ttk.LabelFrame(middle, text="Scoreboard", padding=4)
        right.pack(side="left", fill="both", expand=True, padx=(4, 0))
        self.score_list = tk.Listbox(right, height=7)
        self.score_list.pack(fill="both", expand=True)

        bottom = ttk.LabelFrame(root, text="Log", padding=4)
        bottom.pack(fill="both", expand=True, padx=8, pady=8)
        self.log_list = tk.Listbox(bottom, font=("Courier", 11))
        yscroll = ttk.Scrollbar(bottom, orient="vertical", command=self.log_list.yview)
        xscroll = ttk.Scrollbar(bottom, orient="horizontal", command=self.log_list.xview)
        self.log_list.config(yscrollcommand=yscroll.set, xscrollcommand=xscroll.set)
        yscroll.pack(side="right", fill="y")
        xscroll.pack(side="bottom", fill="x")
        self.log_list.pack(fill="both", expand=True)

        root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.poll()

    def on_listen(self):
        if start_listening(self.port_entry.get()):
            self.port_entry.config(state="disabled")
            self.listen_button.config(state="disabled")
            self.start_button.config(state="normal")
            self.status.config(text=f"Listening on port {self.port_entry.get().strip()} - lobby")

    def on_start(self):
        start_game(self.rounds_entry.get(), self.seed_entry.get())

    def apply_state(self, state):
        in_game = state != LOBBY
        widget_state = "disabled" if in_game else "normal"
        # settings cannot change while a game runs
        self.rounds_entry.config(state=widget_state)
        self.seed_entry.config(state=widget_state)
        self.start_button.config(state=widget_state)
        if listener is not None:
            port = self.port_entry.get().strip()
            text = {LOBBY: "lobby (waiting for a new game)", ROUND_OPEN: "game in progress",
                    GAME_OVER: "game over"}[state]
            self.status.config(text=f"Listening on port {port} - {text}")

    def poll(self):
        """Apply everything the socket threads queued. Runs on the GUI thread."""
        try:
            while True:
                kind, value = ui_queue.get_nowait()
                if kind == "log":
                    self.log_list.insert("end", value)
                    self.log_list.see("end")
                elif kind == "clients":
                    self.clients_list.delete(0, "end")
                    for line in value:
                        self.clients_list.insert("end", line)
                elif kind == "scoreboard":
                    self.score_list.delete(0, "end")
                    for line in value:
                        self.score_list.insert("end", line)
                elif kind == "state":
                    self.apply_state(value)
        except queue.Empty:
            pass
        self.root.after(50, self.poll)

    def on_close(self):
        shutdown_server()
        self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    ServerGUI(root)
    root.mainloop()
