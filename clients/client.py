import logging
import random
import shutil
import socket
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from queue import Queue
from tempfile import TemporaryDirectory

from logger import Proc_Logger

from .messages import (
    bitfield_to_bytes,
    build_handshake,
    build_message,
    bytes_to_bitfield,
    parse_handshake,
    read_message,
    recv_exact,
)

logger = logging.getLogger(__name__)

CHOKE = 0
UNCHOKE = 1
INTERESTED = 2
NOT_INTERESTED = 3
HAVE = 4
BITFIELD = 5
REQUEST = 6
PIECE = 7

# Stores information about a connected peer
@dataclass
class Neighbor:
    bitfield: list[bool]
    outgoing: Queue[bytes | None] = field(default_factory=Queue)
    interested: bool = False
    interest_sent: bool | None = None
    unchoked_by: bool = False
    requested_piece: int | None = None
    downloaded_bytes: int = 0
    sending_finished: bool = False

    # Add a message to the outgoing queue
    def send(self, message_type, payload=b""):
        if not self.sending_finished:
            self.outgoing.put(build_message(message_type, payload))

    # Signal that no more messages will be sent
    def finish_sending(self):
        if not self.sending_finished:
            self.sending_finished = True
            self.outgoing.put(None)

# close a socket connection
def shutdown_connection(conn, direction=socket.SHUT_RDWR):
    try:
        conn.shutdown(direction)
    except OSError:
        pass

# handles this peer's connections and file sharing
class Client:
    """One peer, with a listener and a reader and writer per connection."""

    def __init__(self, peer_id, host, port, has_file, config):
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.config = dict(config)
        peer_dir = Path(f"peer_{peer_id}")
        self.file_path = peer_dir / config["FileName"]
        self.peer_log = Proc_Logger(Path(f"log_peer_{peer_id}.log"))
        self.file_size = config["FileSize"]
        self.piece_size = config["PieceSize"]
        self.num_pieces = (self.file_size + self.piece_size - 1) // self.piece_size
        
        # Track which pieces this peer has
        self.bitfield = [has_file] * self.num_pieces
        self.piece_count = self.num_pieces if has_file else 0
        self.has_file = has_file
        self.completed_peers = {peer_id} if has_file else set()

        # Track connected and preferred neighbors
        self.neighbors = {}
        self.preferred_neighbors = set()
        self.optimistic_neighbor = None

        # Manage threads and connections
        self.listener_thread = None
        self.timer_thread = None
        self.connection_threads = []
        self.connection_error = None
        self.connections = {}
        self._server = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

    # Find and prepare the original file if this peer starts with it
    def _prepare_seed(self, config_dir):
        source = self.file_path
        if config_dir is not None and not source.exists():
            bundled_seed = config_dir / str(self.peer_id) / self.config["FileName"]
            if bundled_seed.is_file():
                source = bundled_seed

        if source.stat().st_size != self.file_size:
            raise ValueError(f"{source} does not match the configured FileSize")
        if source != self.file_path:
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            with TemporaryDirectory(dir=self.file_path.parent) as staging_dir:
                staged_seed = Path(staging_dir) / self.file_path.name
                shutil.copyfile(source, staged_seed)
                staged_seed.replace(self.file_path)

    # Set up the file and start listening for connections
    def start(self, *, config_dir=None):
        """Prepare the file and start listening for other peers."""
        if self.listener_thread is not None or self._stop_event.is_set():
            raise RuntimeError("Create a new Client to start another listener")

        if self.has_file:
            self._prepare_seed(config_dir)
        else:
            # Create an empty file for peers that need to download it
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            with self.file_path.open("wb") as file:
                file.truncate(self.file_size)
            if self.num_pieces == 0:
                self.has_file = True
                self.completed_peers.add(self.peer_id)

        # Create the server socket
        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((self.host, self.port))
            server.listen()
            server.settimeout(0.25)
            self.peer_log.path.write_text("", encoding="utf-8")
        except OSError:
            server.close()
            raise

        self._server = server
        self.port = server.getsockname()[1]

        # Start threads for accepting connections and selecting neighbors
        self.listener_thread = threading.Thread(
            target=self._accept_connections, name=f"peer-{self.peer_id}-listener"
        )
        self.listener_thread.start()

        self.timer_thread = threading.Thread(
            target=self._neighbor_selection_loop, name=f"peer-{self.peer_id}-neighbor-timer"
        )
        self.timer_thread.start()

    # Wait for other peers to connect
    def _accept_connections(self):
        while not self._stop_event.is_set():
            try:
                conn, addr = self._server.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._stop_event.is_set():
                    logger.exception("Peer %s listener failed", self.peer_id)
                break
            self._start_connection(conn, addr, initiated=False, expected_id=None)

    # Connect to another peer
    def connect(self, host, port, expected_id):
        conn = socket.create_connection((host, port), timeout=3)
        conn.settimeout(None)
        self._start_connection(conn, conn.getpeername(), initiated=True, expected_id=expected_id)

    # Start a new thread to handle a connection
    def _start_connection(self, conn, addr, initiated, expected_id):
        with self._lock:
            if self._stop_event.is_set():
                conn.close()
                return

            thread = threading.Thread(
                target=self._run_connection,
                args=(conn, addr, initiated, expected_id),
                name=f"peer-{self.peer_id}-connection-{addr[0]}:{addr[1]}",
            )
            self.connections[conn] = None
            self.connection_threads.append(thread)
            thread.start()

    # run the connection and catch file errors
    def _run_connection(self, conn, addr, initiated, expected_id):
        try:
            self.handle_connection(conn, addr, initiated, expected_id)
        except FileNotFoundError as error:
            self.connection_error = error

    # Handle communication with a connected peer
    def handle_connection(self, conn, addr, initiated, expected_id):
        other_id = None
        neighbor = None
        writer = None
        drain_writer = False
        try:
            # 3-way handshake 
            conn.sendall(build_handshake(self.peer_id))
            other_id = parse_handshake(recv_exact(conn, 32))
            if other_id == self.peer_id or (expected_id is not None and other_id != expected_id):
                raise ValueError(f"unexpected peer ID {other_id}")

            direction = "makes a connection to" if initiated else "is connected from"
            message = f"Peer {self.peer_id} {direction} Peer {other_id}."
            with self._lock:
                # if user stops, stop the run
                if self._stop_event.is_set():
                    return
                # if that peer is already connected, raise error (no dup connections)
                if other_id in self.neighbors:
                    raise ValueError(f"duplicate connection to peer {other_id}")
                self.peer_log.append(message)

                # initialize neighbor with none of the pieces 
                neighbor = Neighbor([False] * self.num_pieces)

                # if the peer has any of the file, send it's neighbors it's bitfield
                if self.piece_count or self.has_file:
                    neighbor.send(BITFIELD, bitfield_to_bytes(self.bitfield))
                self.neighbors[other_id] = neighbor
                self.connections[conn] = neighbor

            writer = threading.Thread(
                target=self._write_messages,
                args=(conn, neighbor.outgoing),
                name=f"peer-{self.peer_id}-writer-{other_id}",
            )
            writer.start()

            logger.info("%s", message)

            # Keep receiving and handling messages until the connection closes
            while True:
                msg_type, payload = read_message(conn)
                self.handle_message(msg_type, payload, other_id)

        except ConnectionError:
            drain_writer = True
            logger.info("Peer %s disconnected from %s", self.peer_id, other_id)
        except FileNotFoundError:
            raise
        except (OSError, ValueError):
            if not self._stop_event.is_set():
                logger.exception("Peer %s connection to %s failed", self.peer_id, addr)
        finally:
            # Remove the neighbor and clean up its connection
            with self._lock:
                if neighbor is not None:
                    del self.neighbors[other_id]
                    neighbor.finish_sending()
                    self.preferred_neighbors.discard(other_id)
                    if self.optimistic_neighbor == other_id:
                        self.optimistic_neighbor = None
                    if neighbor.requested_piece is not None:
                        self._resume_waiting_downloads()

            if not drain_writer:
                shutdown_connection(conn)
            if writer is not None:
                writer.join()
            conn.close()
            with self._lock:
                self.connections.pop(conn, None)

    # helper to log messages to peer log file and output to console
    def _log(self, message):
        self.peer_log.append(message)
        logger.info("%s", message)

    @staticmethod
    def _write_messages(conn, outgoing):
        # A single writer preserves protocol order without holding the peer lock during sendall.
        try:
            while (message := outgoing.get()) is not None:
                conn.sendall(message)
        except OSError:
            shutdown_connection(conn)
        else:
            # TCP sends EOF after the queued bytes while the reader can still receive.
            shutdown_connection(conn, socket.SHUT_WR)

    # Process messages received from another peer
    def handle_message(self, msg_type, payload, other_id):
        with self._lock:
            neighbor = self.neighbors[other_id]

            # receive the neighbor's list of available pieces
            if msg_type == BITFIELD:
                if len(payload) != (self.num_pieces + 7) // 8:
                    raise ValueError("invalid bitfield length")
                neighbor.bitfield = bytes_to_bitfield(payload, self.num_pieces)
                self._update_interest(neighbor)
                self._request_piece(neighbor)

            # neighbor expresses it has a new piece
            elif msg_type == HAVE:
                index = self._read_index(payload)
                neighbor.bitfield[index] = True
                self._log(f"Peer {self.peer_id} received the 'have' message from {other_id} for the piece {index}.")
                self._update_interest(neighbor)
                self._request_piece(neighbor)

            # update whether the neighbor is interested in our pieces
            elif msg_type == INTERESTED or msg_type == NOT_INTERESTED:
                neighbor.interested = msg_type == INTERESTED
                interest = "interested" if neighbor.interested else "not interested"
                self._log(f"Peer {self.peer_id} received the '{interest}' message from {other_id}.")

            # handle being choked
            elif msg_type == CHOKE:
                neighbor.unchoked_by = False
                self._log(f"Peer {self.peer_id} is choked by {other_id}.")
                if neighbor.requested_piece is not None:
                    neighbor.requested_piece = None
                    self._resume_waiting_downloads()

            # handle being unchoked
            elif msg_type == UNCHOKE:
                neighbor.unchoked_by = True
                self._log(f"Peer {self.peer_id} is unchoked by {other_id}.")
                self._request_piece(neighbor)

            elif msg_type == REQUEST:
                index = self._read_index(payload)
                if self.bitfield[index] and other_id in self._unchoked_neighbors():
                    data = self.read_piece(index)
                    if len(data) != self._piece_length(index):
                        raise OSError(f"could not read the complete piece {index} from {self.file_path}")
                    neighbor.send(PIECE, payload + data)

            elif msg_type == PIECE:
                self._receive_piece(other_id, neighbor, payload)

            if msg_type in (BITFIELD, HAVE) and all(neighbor.bitfield):
                self.completed_peers.add(other_id)

    # Convert and validate a piece index
    def _read_index(self, payload):
        if len(payload) != 4:
            raise ValueError("piece index must be four bytes")
        index = int.from_bytes(payload, "big")
        if index >= self.num_pieces:
            raise ValueError("invalid piece index")
        return index

    def _receive_piece(self, other_id, neighbor, payload):
        index = self._read_index(payload[:4])
        if index != neighbor.requested_piece:
            return

        data = payload[4:]
        if len(data) != self._piece_length(index):
            raise ValueError(f"incorrect length for piece {index}")

        self.write_piece(index, data)
        neighbor.requested_piece = None
        neighbor.downloaded_bytes += len(data)
        self.bitfield[index] = True
        self.piece_count += 1
        self._log(f"Peer {self.peer_id} has downloaded the piece {index} from {other_id}. Now the number of pieces it has is {self.piece_count}.")

        for connected_neighbor in self.neighbors.values():
            connected_neighbor.send(HAVE, payload[:4])
            self._update_interest(connected_neighbor)

        if self.piece_count == self.num_pieces:
            self.has_file = True
            self.completed_peers.add(self.peer_id)
            self._log(f"Peer {self.peer_id} has downloaded the complete file.")

        self._request_piece(neighbor)

    def _update_interest(self, neighbor):
        interested = any(remote and not own for own, remote in zip(self.bitfield, neighbor.bitfield))
        if interested != neighbor.interest_sent:
            neighbor.send(INTERESTED if interested else NOT_INTERESTED)
            neighbor.interest_sent = interested

    def _resume_waiting_downloads(self):
        if not self._stop_event.is_set():
            for neighbor in self.neighbors.values():
                self._request_piece(neighbor)

    def _request_piece(self, neighbor):
        if not neighbor.unchoked_by or not neighbor.interest_sent or neighbor.requested_piece is not None:
            return

        reserved = {remote.requested_piece for remote in self.neighbors.values()}
        candidates = [
            index for index, available in enumerate(neighbor.bitfield)
            if available and not self.bitfield[index] and index not in reserved
        ]
        if candidates:
            index = random.choice(candidates)
            neighbor.requested_piece = index
            neighbor.send(REQUEST, index.to_bytes(4, "big"))

    def _unchoked_neighbors(self):
        if self.optimistic_neighbor is None:
            return self.preferred_neighbors
        return self.preferred_neighbors | {self.optimistic_neighbor}

    def _send_choke_changes(self, previously_unchoked):
        unchoked = self._unchoked_neighbors()
        for peer_id in previously_unchoked - unchoked:
            self.neighbors[peer_id].send(CHOKE)
        for peer_id in unchoked - previously_unchoked:
            self.neighbors[peer_id].send(UNCHOKE)

    def _select_preferred_neighbors(self):
        candidates = [peer_id for peer_id, neighbor in self.neighbors.items() if neighbor.interested]
        random.shuffle(candidates)
        if not self.has_file:
            # Each rate covers the same interval, so byte totals have the same ordering.
            candidates.sort(key=lambda peer_id: self.neighbors[peer_id].downloaded_bytes, reverse=True)
        for neighbor in self.neighbors.values():
            neighbor.downloaded_bytes = 0

        chosen = set(candidates[:self.config["NumberOfPreferredNeighbors"]])
        if chosen != self.preferred_neighbors:
            previously_unchoked = self._unchoked_neighbors()
            self.preferred_neighbors = chosen
            self._send_choke_changes(previously_unchoked)
            self._log(f"Peer {self.peer_id} has the preferred neighbors {','.join(str(p) for p in sorted(chosen))}.")

    def _select_optimistic_neighbor(self):
        previously_unchoked = self._unchoked_neighbors()
        candidates = [
            peer_id for peer_id, neighbor in self.neighbors.items()
            if neighbor.interested and peer_id not in previously_unchoked
        ]
        chosen = random.choice(candidates) if candidates else None
        if chosen != self.optimistic_neighbor:
            self.optimistic_neighbor = chosen
            self._send_choke_changes(previously_unchoked)
            if chosen is not None:
                self._log(f"Peer {self.peer_id} has the optimistically unchoked neighbor {chosen}.")

    def _neighbor_selection_loop(self):
        preferred_interval = self.config["UnchokingInterval"]
        optimistic_interval = self.config["OptimisticUnchokingInterval"]
        now = time.monotonic()
        preferred_at = now + preferred_interval
        optimistic_at = now + optimistic_interval
        while not self._stop_event.wait(max(0, min(preferred_at, optimistic_at) - time.monotonic())):
            with self._lock:
                if self._stop_event.is_set():
                    return
                now = time.monotonic()
                if now >= preferred_at:
                    self._select_preferred_neighbors()
                    preferred_at = now + preferred_interval
                if now >= optimistic_at:
                    self._select_optimistic_neighbor()
                    optimistic_at = now + optimistic_interval

    def has_confirmed_completion(self, peer_ids):
        """Check that every peer has advertised every piece of the file."""
        with self._lock:
            return self.has_file and all(peer_id in self.completed_peers for peer_id in peer_ids)

    def stop(self, *, graceful=False):
        """Drain established connections after success, or close them immediately on error."""
        with self._lock:
            self._stop_event.set()
            connections = list(self.connections)
            threads = list(self.connection_threads)
            abort = []
            for conn, neighbor in self.connections.items():
                if graceful and neighbor is not None:
                    neighbor.finish_sending()
                else:
                    abort.append(conn)

        if self._server is not None:
            self._server.close()

        for conn in abort:
            shutdown_connection(conn)

        try:
            if self.listener_thread is not None:
                self.listener_thread.join()
            if self.timer_thread is not None:
                self.timer_thread.join()
            for thread in threads:
                thread.join()
        except KeyboardInterrupt:
            for conn in connections:
                shutdown_connection(conn)
            raise

    def _piece_length(self, index):
        return min(self.piece_size, self.file_size - index * self.piece_size)

    def read_piece(self, index):
        with self.file_path.open("rb") as file:
            file.seek(index * self.piece_size)
            return file.read(self._piece_length(index))

    def write_piece(self, index, data):
        with self.file_path.open("r+b") as file:
            file.seek(index * self.piece_size)
            file.write(data)
