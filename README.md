# SUPades – Multiplayer TCP Card Game

## Project Overview

SUPades is a multiplayer client-server card game developed as a university computer networks project. The application uses TCP socket communication, multithreading, and graphical user interfaces built entirely with Python.

The server manages card distribution, round progression, input validation, and score calculation, while multiple clients can connect as players or spectators.

## Features

- Multiplayer client-server architecture
- TCP socket communication
- Server and client graphical user interfaces
- Real-time lobby management
- Unique username validation
- Seed-based deck generation and card distribution
- Server-side card input validation
- Round-based gameplay
- Automatic score calculation and ranking
- Spectator support
- Automatic gameplay for disconnected players
- Support for multiple consecutive games
- Detailed server and client event logs
- Graceful connection and disconnection handling

## Technologies

- **Python 3** – Main programming language
- **Tkinter** – Graphical user interfaces
- **Socket** – TCP network communication
- **Threading** – Concurrent connection management
- **JSON** – Structured message exchange
- **Queue** – Thread-safe communication
- **Random** – Seed-based deck generation

## Project Structure

| File / Directory | Description |
|---|---|
| `server.py` | Server application: GUI, lobby, deck (`create_deck`), rounds, input validation, scoring |
| `client.py` | Client application: GUI, connection, lobby, game panel and card submission |
| `README.md` | Project overview and documentation |
| `.gitignore` | Files excluded from version control |

The shared message protocol is included in both `server.py` and `client.py`, because the project is submitted as two standalone files.

## How to Run

1. Start the server: `python3 server.py`, enter a port (default `12345`) and press **Listen**.
2. Start one or more clients: `python3 client.py`, enter the server IP, the port and a unique name, then press **Connect**.
3. When at least two clients are in the lobby, enter the number of rounds and a seed on the server and press **Start Game**.

On macOS, ports 5000 and 7000 are usually taken by AirPlay Receiver, so use a higher port such as `12345`.

## Technical Architecture

The project follows a centralized client-server architecture.

- The server maintains the authoritative game state.
- Clients communicate with the server through TCP sockets.
- Messages are exchanged using newline-delimited JSON with UTF-8 encoding: `{"type": ..., "data": {...}}`.
- Network operations are handled using separate threads.
- GUI updates are performed safely through the main thread.
- All gameplay decisions and card input validations are handled by the server.

## Development Roadmap

### Week 1 – Communication Infrastructure and Lobby Management

- [x] Define the technical architecture
- [x] Design the communication protocol
- [x] Implement the shared protocol (included in both files)
- [x] Develop the server GUI
- [x] Develop the client GUI
- [x] Implement TCP connection management
- [x] Implement lobby management
- [x] Implement username validation
- [x] Handle connection and disconnection errors
- [x] Perform multiplayer connection tests

### Week 2 – Game Logic and Spectator Management

- [x] Implement game initialization
- [x] Implement deck generation and card distribution
- [x] Develop the client game interface
- [x] Implement server-side card validation
- [x] Implement round progression
- [x] Implement score calculation and ranking
- [x] Implement spectator functionality
- [x] Handle disconnected players
- [x] Implement automatic card selection
- [x] Implement game completion and lobby reset
- [ ] Perform full gameplay tests

### Week 3 – Testing and Final Preparation

- [ ] Perform cross-testing
- [ ] Test invalid inputs and edge cases
- [ ] Test spectator and reconnection scenarios
- [ ] Test consecutive games
- [ ] Test communication between two separate computers
- [ ] Fix identified bugs
- [ ] Review server and client logs
- [ ] Finalize project documentation
- [ ] Prepare for the project demonstration

## Development Branches

| Branch | Purpose |
|---|---|
| `main` | Stable and integrated project code |
| `client-dev` | Client-side development |
| `server-dev` | Server-side development |
| `full-implementation` | Complete server and client implementation |

## Development Status

**Under Development – Testing**: all features are implemented; full gameplay tests and cross-testing are in progress.

## Authors

Developed collaboratively by **Beril Nur Serbest** and **Pelin Umur** as an academic computer networks project.
