import logging
from logger import Proc_Logger
import socket
import threading
import datetime as dt
import time
import math
import random
from pathlib import Path

from .messages import (build_handshake, parse_handshake, recv_exact, 
                       build_message, read_message, bitfield_to_bytes,
                       bytes_to_bitfield)

logger = logging.getLogger(__name__)

#msg types
CHOKE = 0
UNCHOKE = 1
INTERESTED = 2
NOT_INTERESTED = 3
HAVE = 4
BITFIELD = 5
REQUEST = 6
PIECE = 7

class Client:
    """One prototype peer, with a listener and a worker per connection."""

    def __init__(self, peer_id, host, port, has_file, config):
        # this logs the inital connection messages
        self.Logger = Proc_Logger()
        self.peer_id = peer_id
        self.host = host
        self.port = port
        self.has_file = has_file
        self.config = dict(config)

        # file path
        self.file_path = Path("proc_logging") / "peer_files" / f"peer_{peer_id}" / config["FileName"]

        # calculate the number of pieces based on file size and piece size and set the bit field
        self.num_pieces = math.ceil(config["FileSize"] / config["PieceSize"])
        # [True, False, True]
        self.bitfield = [has_file] * self.num_pieces 

        # key is peer id and value is the bitfield of that peer as a list
        self.neighbor_bitfields = {}

        # keep track of neighbors that are interested and preferred neighbors
        self.interested_neighbors = set()
        self.preferred_neighbors = set()

        self.listener_thread = None
        self.connection_threads = []
        # Addresses are temporary keys until the handshake identifies each peer.
        self.conns_addrs = {}
        # key is peer id and value is connection
        self.conns_peers = {}
        self._server = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()

        self.Logger.create_peer_log()

    def start(self):
        """Start listening and return so main can start the other peers."""
        if self.listener_thread is not None or self._stop_event.is_set():
            raise RuntimeError("Create a new Client to start another listener")

        server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server.bind((self.host, self.port))
            server.listen()
            server.settimeout(0.25)
        except OSError:
            server.close()
            raise

        self._server = server
        self.port = server.getsockname()[1]
        self.listener_thread = threading.Thread(
            target=self._accept_connections,
            name=f"peer-{self.peer_id}-listener",
        )
        self.listener_thread.start()

        # creating a thread for the timers
        self.timer_thread = threading.Thread(
            target=self._preferred_neighbors_loop,
            name=f"peer-{self.peer_id}-preferred-timer"
        )
        self.timer_thread.start()    

        # create an empty file that is the size of the full file for each peer
        if not self.has_file:
            self.file_path.parent.mkdir(parents=True, exist_ok=True)
            with open(self.file_path, "wb") as f:
                f.truncate(self.config["FileSize"]) 

        # logging.info("Peer %s listening on %s:%s", self.peer_id, self.host, self.port)

    def _accept_connections(self):
        while not self._stop_event.is_set():
            try:
                conn, addr = self._server.accept()
            except socket.timeout:
                continue
            except OSError:
                if not self._stop_event.is_set():
                    logging.exception("Peer %s listener failed", self.peer_id)
                break
            self._start_connection(conn, addr, initiated=False, expected_id=None)

    def connect(self, host, port, expected_id):
        """Use the same worker for an outgoing socket as for an accepted one."""
        conn = socket.create_connection((host, port), timeout=3)
        conn.settimeout(None)
        self._start_connection(conn, conn.getpeername(), initiated=True, expected_id=expected_id)

    def _start_connection(self, conn, addr, initiated, expected_id):
        with self._lock:

            if self._stop_event.is_set():
                conn.close()
                return
            
            thread = threading.Thread(
                target=self.handle_connection,
                args=(conn, addr, initiated, expected_id),
                name=f"peer-{self.peer_id}-connection-{addr[0]}:{addr[1]}",
            )

            self.conns_addrs[addr] = conn
            self.connection_threads.append(thread)
            thread.start()

    def handle_connection(self, conn, addr, initiated, expected_id):
        other_id = None
        try:
            # this logs the inital connection messages
            with conn:
                #send handshake message
                conn.sendall(build_handshake(self.peer_id))

                # read other peer's handshake
                data = recv_exact(conn, 32)
                other_id = parse_handshake(data)
                # validate
                if expected_id is not None and other_id != expected_id:
                    raise ValueError(f"expected peer {expected_id}, got {other_id}")

                # add connection to conns_peer (which tracks id to sockets)
                with self._lock:
                    self.conns_peers[other_id] = conn

                # this logs the inital connection messages
                Logger = Proc_Logger()
                Logger.log_TCP_connection(time.time(), self.peer_id, other_id)

                # initialize this neighbors bitfield to nothing
                self.neighbor_bitfields[other_id] = [False] * self.num_pieces

                # log connection
                if initiated:
                    now = dt.datetime.now()
                    self.Logger.log_TCP_connection(f"{now:%Y-%m-%d %H:%M:%S}", self.peer_id, other_id, to_or_from="to")
                    logging.info("Peer %s makes a connection to Peer %s.", self.peer_id, other_id)
                else:
                    now = dt.datetime.now()
                    self.Logger.log_TCP_connection(f"{now:%Y-%m-%d %H:%M:%S}", self.peer_id, other_id, to_or_from="from")
                    logging.info("Peer %s is connected from Peer %s.", self.peer_id, other_id)

                # send bitfield to other peer if self has any pieces
                if any(self.bitfield):
                    conn.sendall(build_message(BITFIELD, bitfield_to_bytes(self.bitfield)))
                
                while not self._stop_event.is_set():
                    msg_type, payload = read_message(conn)
                    self.handle_message(conn, msg_type, payload, other_id)

        except (OSError, ValueError):
            if not self._stop_event.is_set():
                logging.exception("Peer %s connection to %s failed", self.peer_id, addr)
        
        finally:
            with self._lock:
                if  self.conns_addrs.get(addr) is conn:
                    del self.conns_addrs[addr]

                if other_id is not None and self.conns_peers.get(other_id) == conn:
                    del self.conns_peers[other_id]

            logging.info("Peer %s disconnected from %s", self.peer_id, other_id)

    def handle_message(self, conn, msg_type, payload, other_id):
        """Placeholder: a recv chunk is not necessarily a complete message."""
        logging.info("Peer %s got message type %s (%s bytes) from %s", self.peer_id, msg_type, len(payload), other_id)
        
        # handle a bitfield message
        if msg_type == BITFIELD:
            others_bitfield = bytes_to_bitfield(payload, self.num_pieces)

            # lock dictionary so that threads don't overwrite
            with self._lock:
                self.neighbor_bitfields[other_id] = others_bitfield

            if self.neighbor_has_something_i_need(others_bitfield):
                conn.sendall(build_message(INTERESTED))
            else:
                conn.sendall(build_message(NOT_INTERESTED))

        elif msg_type == INTERESTED:
            # if recieving an interested message, add that peer to the interested neighbors set
            with self._lock:
                self.interested_neighbors.add(other_id)
            logging.info("Peer %s received the 'interested' message from %s.", self.peer_id, other_id)

        elif msg_type == NOT_INTERESTED:
            # if recieving a not interested message, add that peer to the interested neighbors set
            with self._lock:
                self.interested_neighbors.discard(other_id)
            logging.info("Peer %s received the 'not interested' message from %s.", self.peer_id, other_id)

        elif msg_type == CHOKE:
            logging.info("Peer %s is choked by %s.", self.peer_id, other_id)

        elif msg_type == UNCHOKE:
            logging.info("Peer %s is unchoked by %s.", self.peer_id, other_id)
            # send request message
            piece = self.request_piece(other_id)
            if piece is not None:
                conn.sendall(build_message(REQUEST, piece.to_bytes(4, "big")))

        elif msg_type == REQUEST:
            # send requested piece
            index = int.from_bytes(payload, "big")

            # only send piece if requester is still a preferred neighbor
            with self._lock:
                allowed = other_id in self.preferred_neighbors
            if allowed:
                data = self.read_piece(index)
                conn.sendall(build_message(PIECE, index.to_bytes(4, "big") + data))     

        elif msg_type == PIECE:
            index = int.from_bytes(payload[:4], "big")
            data = payload[4:]
            # write piece to peer's file
            self.write_piece(index, data)

            # update bitfield
            with self._lock:
                self.bitfield[index] = True
                count = sum(self.bitfield)

            logging.info("Peer %s has downloaded the piece %s from peer %s. Now the number of pieces it has is %s.", self.peer_id, index, other_id, count)


    def stop(self):
        """Wake blocked socket workers and wait for all tracked threads."""
        self._stop_event.set()
        if self._server is not None:
            self._server.close()

        with self._lock:
            connections = list(self.conns_addrs.values())
            threads = list(self.connection_threads)

        for conn in connections:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            conn.close()

        if self.listener_thread is not None:
            self.listener_thread.join()
        for thread in threads:
            thread.join()

    # helper establishing interest
    def neighbor_has_something_i_need(self, thiers):
        for i in range(self.num_pieces):
            if thiers[i] and not self.bitfield[i]:
                return True
            else:
                return False

    def select_preferred_neighbors(self):
        k = self.config["NumberOfPreferredNeighbors"]

        with self._lock:
            candidates = list(self.interested_neighbors)

        # if the peer has the whole file, randomly select k neighbors for unchoking
        if all(self.bitfield):
            return set(random.sample(candidates, min(k, len(candidates))))

        #TODO: handle selecting preferred neighbors when its not just completely random
        return set()

    def _preferred_neighbors_loop(self):
        interval = self.config["UnchokingInterval"]

        # select preferred neighbors every UnchokingInterval seconds
        while not self._stop_event.wait(interval):
            chosen = self.select_preferred_neighbors()

            with self._lock:
                old = self.preferred_neighbors
                self.preferred_neighbors = chosen

            # if the preferred neighbors are different from the last interval, log that
            if chosen != old:
                logging.info("Peer %s has the preferred neighbors %s.",
                         self.peer_id, ",".join(str(i) for i in sorted(chosen)))

                # for each newly preferred neighbor, send that neighbor an unchoke message
                for peer in chosen - old:
                    self._send(peer, build_message(UNCHOKE))

                # for each neighbor that is no longer preferred, send that neighbor a choke message
                for peer in old - chosen:
                    self._send(peer, build_message(CHOKE))
           
    # helper send function
    def _send(self, peer_id, data):
        with self._lock:
            conn = self.conns_peers.get(peer_id)
        if conn is None:
            return
        try:
            conn.sendall(data)
        except OSError:
            pass

    def request_piece(self, other_id):
        mine = self.bitfield
        thiers = self.neighbor_bitfields[other_id]
        candidate_pieces = []

        # a possible piece to request is a piece that the requested has that the requester does not have
        for i in range(self.num_pieces):
            if not mine[i] and thiers[i]:
                candidate_pieces.append(i)

        if not candidate_pieces:
            return None
        return random.choice(candidate_pieces)

    def read_piece(self, index):
        piece_size = self.config["PieceSize"]
        start = index * piece_size
        size = min(piece_size, self.config["FileSize"] - start)

        with open(self.file_path, "rb") as f:
            f.seek(start)
            return f.read(size)

    def write_piece(self, index, data):
        piece_size = self.config["PieceSize"]
        start = index * piece_size
    
        with open(self.file_path, "r+b") as f:
            f.seek(start)
            f.write(data)

        
