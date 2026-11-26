# SUPades – Multiplayer TCP Card Game

## Project Overview

SUPades is a multiplayer client-server card game developed as a university computer networks project. The application uses TCP socket communication, multithreading, and graphical user interfaces built entirely with Python.

The server manages card distribution, round progression, input validation, and score calculation, while multiple clients can connect as players or spectators.

## Planned Features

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
| `server.py` | Server application and game management |
| `client.py` | Client application and graphical user interface |
| `protocol.py` | Shared TCP communication protocol |
| `deck.py` | Seed-based deck generation |
| `DESIGN.md` | Technical design and communication specifications |
| `README.md` | Project overview and documentation |
| `tests/` | Unit and integration tests |
| `.gitignore` | Files excluded from version control |

## Technical Architecture

The project follows a centralized client-server architecture.

- The server maintains the authoritative game state.
- Clients communicate with the server through TCP sockets.
- Messages are exchanged using newline-delimited JSON with UTF-8 encoding.
- Network operations are handled using separate threads.
- GUI updates are performed safely through the main thread.
- All gameplay decisions and card input validations are handled by the server.

## Development Roadmap

### Week 1 – Communication Infrastructure and Lobby Management

- [x] Define the technical architecture
- [x] Design the communication protocol
- [x] Implement the shared protocol module
- [ ] Develop the server GUI
- [ ] Develop the client GUI
- [ ] Implement TCP connection management
- [ ] Implement lobby management
- [ ] Implement username validation
- [ ] Handle connection and disconnection errors
- [ ] Perform multiplayer connection tests

### Week 2 – Game Logic and Spectator Management

- [ ] Implement game initialization
- [ ] Implement deck generation and card distribution
- [ ] Develop the client game interface
- [ ] Implement server-side card validation
- [ ] Implement round progression
- [ ] Implement score calculation and ranking
- [ ] Implement spectator functionality
- [ ] Handle disconnected players
- [ ] Implement automatic card selection
- [ ] Implement game completion and lobby reset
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

## Development Status

**Under Development – Week 1**

## Authors

Developed collaboratively by **Beril Nur Serbest** and **Pelin Umur** as an academic computer networks project.
