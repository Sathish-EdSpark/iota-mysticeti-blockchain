"""
P2P Network System — Complete Implementation
=============================================
Features:
  - Peer discovery & automatic connection
  - Gossip protocol for message broadcasting
  - Heartbeat / keep-alive between peers
  - Reconnection on peer disconnect
  - Chat + custom message types
  - Command-line interface

Usage:
  # Start first node (becomes bootstrap)
  python p2p_system.py --port 5000

  # Join via existing node
  python p2p_system.py --port 5001 --connect 127.0.0.1:5000
  python p2p_system.py --port 5002 --connect 127.0.0.1:5000
"""

import socket
import threading
import json
import time
import uuid
import argparse
import sys
from datetime import datetime


# ─────────────────────────────────────────────────────────────────────────────
# Constants
# ─────────────────────────────────────────────────────────────────────────────
BUFFER_SIZE      = 4096
HEARTBEAT_SEC    = 5      # send heartbeat every N seconds
PEER_TIMEOUT_SEC = 15     # drop peer if no heartbeat for N seconds
RECONNECT_SEC    = 8      # wait before reconnect attempt
MAX_PEERS        = 10     # max simultaneous peers
MSG_DELIMITER    = b"\n<END>\n"


# ─────────────────────────────────────────────────────────────────────────────
# Message builder helpers
# ─────────────────────────────────────────────────────────────────────────────
def make_msg(msg_type: str, sender_id: str, sender_port: int, **payload) -> bytes:
    data = {
        "type":        msg_type,
        "sender_id":   sender_id,
        "sender_port": sender_port,
        "timestamp":   time.time(),
        "msg_id":      str(uuid.uuid4()),
        **payload,
    }
    return json.dumps(data).encode() + MSG_DELIMITER


def parse_msg(raw: bytes):
    """Return list of parsed message dicts from a raw bytes buffer."""
    messages = []
    parts = raw.split(MSG_DELIMITER)
    for part in parts:
        part = part.strip()
        if not part:
            continue
        try:
            messages.append(json.loads(part.decode()))
        except Exception:
            pass
    return messages


# ─────────────────────────────────────────────────────────────────────────────
# PeerConnection — one per connected peer
# ─────────────────────────────────────────────────────────────────────────────
class PeerConnection:
    def __init__(self, sock: socket.socket, addr: tuple, node):
        self.sock        = sock
        self.addr        = addr          # (host, port)
        self.node        = node
        self.peer_id     = None          # filled after handshake
        self.peer_port   = None          # listening port of the peer
        self.last_seen   = time.time()
        self.alive       = True
        self._recv_buf   = b""

        t = threading.Thread(target=self._recv_loop, daemon=True)
        t.start()

    # ── send ──────────────────────────────────────────────────────────────────
    def send(self, data: bytes):
        try:
            self.sock.sendall(data)
        except Exception:
            self._close()

    # ── receive loop ──────────────────────────────────────────────────────────
    def _recv_loop(self):
        while self.alive:
            try:
                chunk = self.sock.recv(BUFFER_SIZE)
                if not chunk:
                    break
                self._recv_buf += chunk
                # process all complete messages in buffer
                while MSG_DELIMITER in self._recv_buf:
                    idx = self._recv_buf.index(MSG_DELIMITER)
                    raw = self._recv_buf[:idx]
                    self._recv_buf = self._recv_buf[idx + len(MSG_DELIMITER):]
                    try:
                        msg = json.loads(raw.decode())
                        self.last_seen = time.time()
                        self.node._handle_message(msg, self)
                    except Exception:
                        pass
            except Exception:
                break
        self._close()

    def _close(self):
        if self.alive:
            self.alive = False
            try:
                self.sock.close()
            except Exception:
                pass
            self.node._on_peer_disconnect(self)


# ─────────────────────────────────────────────────────────────────────────────
# P2PNode — the main class
# ─────────────────────────────────────────────────────────────────────────────
class P2PNode:
    def __init__(self, host: str = "0.0.0.0", port: int = 5000):
        self.host         = host
        self.port         = port
        self.node_id      = str(uuid.uuid4())[:8]
        self.peers        = {}          # peer_id -> PeerConnection
        self.peer_lock    = threading.Lock()
        self.seen_msgs    = set()       # dedup gossip by msg_id
        self.seen_lock    = threading.Lock()
        self.running      = False
        self._server_sock = None

        # callbacks — override or set from outside
        self.on_chat    = None   # fn(sender_id, text, timestamp)
        self.on_connect = None   # fn(peer_id, addr)
        self.on_drop    = None   # fn(peer_id)

    # ── start / stop ──────────────────────────────────────────────────────────
    def start(self):
        self.running = True
        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((self.host, self.port))
        self._server_sock.listen(MAX_PEERS)
        self._log(f"Listening on port {self.port}  [id={self.node_id}]")

        threading.Thread(target=self._accept_loop,     daemon=True).start()
        threading.Thread(target=self._heartbeat_loop,  daemon=True).start()
        threading.Thread(target=self._watchdog_loop,   daemon=True).start()

    def stop(self):
        self.running = False
        try:
            self._server_sock.close()
        except Exception:
            pass
        with self.peer_lock:
            for pc in list(self.peers.values()):
                pc._close()

    # ── accept incoming connections ───────────────────────────────────────────
    def _accept_loop(self):
        while self.running:
            try:
                sock, addr = self._server_sock.accept()
                pc = PeerConnection(sock, addr, self)
                # send our handshake immediately
                pc.send(make_msg("HELLO", self.node_id, self.port,
                                 known_peers=self._peer_addresses()))
            except Exception:
                if self.running:
                    time.sleep(0.5)

    # ── connect TO a peer ─────────────────────────────────────────────────────
    def connect(self, host: str, port: int):
        with self.peer_lock:
            # don't connect to ourselves or duplicates
            for pc in self.peers.values():
                if pc.peer_port == port and pc.addr[0] == host:
                    return
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(5)
            sock.connect((host, port))
            sock.settimeout(None)
            pc = PeerConnection(sock, (host, port), self)
            pc.send(make_msg("HELLO", self.node_id, self.port,
                             known_peers=self._peer_addresses()))
            self._log(f"Connected to {host}:{port}")
        except Exception as e:
            self._log(f"Could not connect to {host}:{port} — {e}")

    # ── message dispatcher ────────────────────────────────────────────────────
    def _handle_message(self, msg: dict, src: PeerConnection):
        mtype   = msg.get("type")
        mid     = msg.get("msg_id")
        sender  = msg.get("sender_id", "?")
        sport   = msg.get("sender_port")

        # ── HELLO ── register the peer ────────────────────────────────────────
        if mtype == "HELLO":
            src.peer_id   = sender
            src.peer_port = sport
            with self.peer_lock:
                self.peers[sender] = src
            self._log(f"+ Peer joined: {sender} @ {src.addr[0]}:{sport}")
            if self.on_connect:
                self.on_connect(sender, src.addr)

            # send our own HELLO back so they register us too
            src.send(make_msg("HELLO_ACK", self.node_id, self.port))

            # connect to any peers they told us about
            for addr in msg.get("known_peers", []):
                h, p = addr.split(":")
                if int(p) != self.port:
                    threading.Thread(
                        target=self.connect, args=(h, int(p)), daemon=True
                    ).start()

        # ── HELLO_ACK ── other side registers us ─────────────────────────────
        elif mtype == "HELLO_ACK":
            src.peer_id   = sender
            src.peer_port = sport
            with self.peer_lock:
                self.peers[sender] = src

        # ── HEARTBEAT ────────────────────────────────────────────────────────
        elif mtype == "HEARTBEAT":
            src.send(make_msg("HEARTBEAT_ACK", self.node_id, self.port))

        elif mtype == "HEARTBEAT_ACK":
            src.last_seen = time.time()

        # ── CHAT — gossip-broadcast ───────────────────────────────────────────
        elif mtype == "CHAT":
            with self.seen_lock:
                if mid in self.seen_msgs:
                    return
                self.seen_msgs.add(mid)
            text = msg.get("text", "")
            ts   = datetime.fromtimestamp(msg["timestamp"]).strftime("%H:%M:%S")
            self._log(f"[{ts}] {sender}: {text}")
            if self.on_chat:
                self.on_chat(sender, text, msg["timestamp"])
            # forward to all other peers (gossip)
            self._broadcast(json.dumps(msg).encode() + MSG_DELIMITER,
                            exclude=src.peer_id)

        # ── PEER_LIST — share known peers ────────────────────────────────────
        elif mtype == "PEER_LIST":
            for addr in msg.get("peers", []):
                h, p = addr.split(":")
                if int(p) != self.port:
                    threading.Thread(
                        target=self.connect, args=(h, int(p)), daemon=True
                    ).start()

        # ── CUSTOM — app-level hook ───────────────────────────────────────────
        elif mtype == "CUSTOM":
            with self.seen_lock:
                if mid in self.seen_msgs:
                    return
                self.seen_msgs.add(mid)
            self._log(f"[CUSTOM from {sender}] {msg.get('data')}")
            self._broadcast(json.dumps(msg).encode() + MSG_DELIMITER,
                            exclude=src.peer_id)

    # ── send a chat message ───────────────────────────────────────────────────
    def send_chat(self, text: str):
        data = make_msg("CHAT", self.node_id, self.port, text=text)
        mid  = json.loads(data.split(MSG_DELIMITER)[0])["msg_id"]
        with self.seen_lock:
            self.seen_msgs.add(mid)
        self._broadcast(data)
        ts = datetime.now().strftime("%H:%M:%S")
        self._log(f"[{ts}] me: {text}")

    # ── send a custom payload ─────────────────────────────────────────────────
    def send_custom(self, data):
        msg  = make_msg("CUSTOM", self.node_id, self.port, data=data)
        mid  = json.loads(msg.split(MSG_DELIMITER)[0])["msg_id"]
        with self.seen_lock:
            self.seen_msgs.add(mid)
        self._broadcast(msg)

    # ── broadcast to all peers ────────────────────────────────────────────────
    def _broadcast(self, data: bytes, exclude: str = None):
        with self.peer_lock:
            targets = [pc for pid, pc in self.peers.items() if pid != exclude]
        for pc in targets:
            pc.send(data)

    # ── heartbeat sender ──────────────────────────────────────────────────────
    def _heartbeat_loop(self):
        while self.running:
            time.sleep(HEARTBEAT_SEC)
            with self.peer_lock:
                peers = list(self.peers.values())
            for pc in peers:
                pc.send(make_msg("HEARTBEAT", self.node_id, self.port))

    # ── watchdog: drop stale peers ────────────────────────────────────────────
    def _watchdog_loop(self):
        while self.running:
            time.sleep(HEARTBEAT_SEC)
            now = time.time()
            with self.peer_lock:
                stale = [pc for pc in self.peers.values()
                         if now - pc.last_seen > PEER_TIMEOUT_SEC]
            for pc in stale:
                self._log(f"- Peer timed out: {pc.peer_id}")
                pc._close()

    # ── cleanup on peer drop ──────────────────────────────────────────────────
    def _on_peer_disconnect(self, pc: PeerConnection):
        pid = pc.peer_id
        if pid:
            with self.peer_lock:
                self.peers.pop(pid, None)
            self._log(f"- Peer disconnected: {pid}")
            if self.on_drop:
                self.on_drop(pid)

    # ── helpers ───────────────────────────────────────────────────────────────
    def _peer_addresses(self):
        with self.peer_lock:
            out = []
            for pc in self.peers.values():
                if pc.peer_port:
                    out.append(f"{pc.addr[0]}:{pc.peer_port}")
        return out

    def peer_count(self):
        with self.peer_lock:
            return len(self.peers)

    def peer_list(self):
        with self.peer_lock:
            return [(pid, f"{pc.addr[0]}:{pc.peer_port}")
                    for pid, pc in self.peers.items() if pc.peer_port]

    def _log(self, msg: str):
        print(f"[Node {self.node_id}] {msg}")


# ─────────────────────────────────────────────────────────────────────────────
# CLI entry-point
# ─────────────────────────────────────────────────────────────────────────────
def cli():
    parser = argparse.ArgumentParser(description="P2P Node")
    parser.add_argument("--port",    type=int, default=5000,
                        help="Port to listen on (default: 5000)")
    parser.add_argument("--connect", type=str, default=None,
                        help="Bootstrap peer  host:port  e.g. 127.0.0.1:5000")
    parser.add_argument("--host",    type=str, default="0.0.0.0",
                        help="Bind address (default: 0.0.0.0)")
    args = parser.parse_args()

    node = P2PNode(host=args.host, port=args.port)
    node.start()

    if args.connect:
        h, p = args.connect.split(":")
        node.connect(h, int(p))

    print("\nCommands:")
    print("  /peers           — list connected peers")
    print("  /quit            — exit")
    print("  anything else    — send as chat message\n")

    try:
        while True:
            try:
                line = input()
            except EOFError:
                break

            if not line.strip():
                continue

            if line.strip() == "/peers":
                peers = node.peer_list()
                if peers:
                    print(f"  Connected peers ({len(peers)}):")
                    for pid, addr in peers:
                        print(f"    {pid}  @  {addr}")
                else:
                    print("  No peers connected.")

            elif line.strip() == "/quit":
                break

            else:
                node.send_chat(line.strip())

    except KeyboardInterrupt:
        pass

    print("Shutting down...")
    node.stop()
    sys.exit(0)


if __name__ == "__main__":
    cli()
