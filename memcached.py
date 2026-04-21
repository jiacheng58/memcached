#!/usr/bin/env python3
"""
memcached.py - A minimal Memcached server implementation in Python

Usage:
    python3 memcached.py [host] [port]

Default: 127.0.0.1:11211
"""

import socket
import threading
import time
from collections import defaultdict
import sys
from typing import Optional, Tuple, Dict

class MemcachedServer:
    def __init__(self, host: str = "127.0.0.1", port: int = 11211):
        self.host = host
        self.port = port
        self.store: Dict[str, dict] = {}  # key -> {"value": bytes, "flags": int, "cas": int, "exp": float}
        self.cas_counter = 1
        self.lock = threading.Lock()

    def now(self) -> float:
        return time.time()

    def _is_expired(self, exp_time: float) -> bool:
        if exp_time == 0:
            return False
        return self.now() > exp_time

    def handle_client(self, conn: socket.socket, addr: Tuple[str, int]):
        print(f"Client connected: {addr}")
        buffer = b""

        try:
            while True:
                data = conn.recv(4096)
                if not data:
                    break
                buffer += data

                # Process complete lines
                while b"\r\n" in buffer:
                    line, buffer = buffer.split(b"\r\n", 1)
                    if not line:
                        continue

                    cmd = line.decode("ascii", errors="ignore").strip().split()
                    if not cmd:
                        continue

                    command = cmd[0].lower()

                    try:
                        if command == "set":
                            self._handle_set(conn, cmd, buffer)
                            buffer = b""  # value already consumed
                            continue
                        elif command in ("add", "replace", "append", "prepend"):
                            self._handle_storage(conn, command, cmd, buffer)
                            buffer = b""
                            continue
                        elif command == "get":
                            self._handle_get(conn, cmd)
                        elif command == "gets":
                            self._handle_gets(conn, cmd)
                        elif command == "delete":
                            self._handle_delete(conn, cmd)
                        elif command in ("incr", "decr"):
                            self._handle_incr_decr(conn, command, cmd)
                        elif command == "flush_all":
                            self._handle_flush_all(conn, cmd)
                        elif command == "version":
                            conn.sendall(b"VERSION python-memcached.py 0.1\r\n")
                        elif command == "stats":
                            conn.sendall(b"STAT pid 0\r\nEND\r\n")
                        elif command == "quit":
                            break
                        else:
                            conn.sendall(b"ERROR\r\n")
                    except Exception as e:
                        print(f"Error handling command {command}: {e}")
                        conn.sendall(b"SERVER_ERROR\r\n")

        except Exception as e:
            print(f"Client error {addr}: {e}")
        finally:
            conn.close()
            print(f"Client disconnected: {addr}")

    def _parse_storage(self, cmd: list) -> Tuple[str, int, int, int, bool]:
        """Parse common storage command args: key flags exptime bytes [noreply]"""
        key = cmd[1]
        flags = int(cmd[2])
        exptime = int(cmd[3])
        length = int(cmd[4])
        noreply = len(cmd) > 5 and cmd[5].lower() == "noreply"
        return key, flags, exptime, length, noreply

    def _handle_set(self, conn, cmd, buffer):
        key, flags, exptime, length, noreply = self._parse_storage(cmd)

        # Read value
        while len(buffer) < length + 2:  # + \r\n
            more = conn.recv(4096)
            if not more:
                return
            buffer += more

        value = buffer[:length]
        buffer = buffer[length + 2:]  # skip \r\n

        exp_time = 0
        if exptime > 0:
            exp_time = self.now() + exptime if exptime < 30*24*3600 else exptime  # relative vs absolute

        with self.lock:
            self.store[key] = {
                "value": value,
                "flags": flags,
                "cas": self.cas_counter,
                "exp": exp_time
            }
            self.cas_counter += 1

        if not noreply:
            conn.sendall(b"STORED\r\n")

    def _handle_storage(self, conn, op: str, cmd, buffer):
        """add, replace, append, prepend"""
        key, flags, exptime, length, noreply = self._parse_storage(cmd)

        while len(buffer) < length + 2:
            more = conn.recv(4096)
            if not more:
                return
            buffer += more

        value = buffer[:length]
        buffer = buffer[length + 2:]

        with self.lock:
            item = self.store.get(key)
            if self._is_expired(item.get("exp", 0) if item else 0):
                item = None

            if op == "add" and item is not None:
                if not noreply:
                    conn.sendall(b"NOT_STORED\r\n")
                return
            if op == "replace" and item is None:
                if not noreply:
                    conn.sendall(b"NOT_STORED\r\n")
                return

            if op in ("append", "prepend") and item is None:
                if not noreply:
                    conn.sendall(b"NOT_STORED\r\n")
                return

            if op == "append" and item:
                new_value = item["value"] + value
            elif op == "prepend" and item:
                new_value = value + item["value"]
            else:
                new_value = value

            exp_time = 0
            if exptime > 0:
                exp_time = self.now() + exptime if exptime < 30*24*3600 else exptime

            self.store[key] = {
                "value": new_value,
                "flags": flags if op not in ("append", "prepend") else item.get("flags", 0),
                "cas": self.cas_counter,
                "exp": exp_time
            }
            self.cas_counter += 1

        if not noreply:
            conn.sendall(b"STORED\r\n")

    def _handle_get(self, conn, cmd):
        keys = cmd[1:]
        response = []
        with self.lock:
            for key in keys:
                item = self.store.get(key)
                if item and not self._is_expired(item["exp"]):
                    response.append(f"VALUE {key} {item['flags']} {len(item['value'])}\r\n".encode())
                    response.append(item["value"])
                    response.append(b"\r\n")
        response.append(b"END\r\n")
        conn.sendall(b"".join(response))

    def _handle_gets(self, conn, cmd):
        keys = cmd[1:]
        response = []
        with self.lock:
            for key in keys:
                item = self.store.get(key)
                if item and not self._is_expired(item["exp"]):
                    response.append(f"VALUE {key} {item['flags']} {len(item['value'])} {item['cas']}\r\n".encode())
                    response.append(item["value"])
                    response.append(b"\r\n")
        response.append(b"END\r\n")
        conn.sendall(b"".join(response))

    def _handle_delete(self, conn, cmd):
        key = cmd[1]
        noreply = len(cmd) > 2 and cmd[2].lower() == "noreply"

        with self.lock:
            if key in self.store:
                del self.store[key]
                if not noreply:
                    conn.sendall(b"DELETED\r\n")
            else:
                if not noreply:
                    conn.sendall(b"NOT_FOUND\r\n")

    def _handle_incr_decr(self, conn, op: str, cmd):
        key = cmd[1]
        delta = int(cmd[2])
        noreply = len(cmd) > 3 and cmd[3].lower() == "noreply"

        with self.lock:
            item = self.store.get(key)
            if not item or self._is_expired(item["exp"]):
                if not noreply:
                    conn.sendall(b"NOT_FOUND\r\n")
                return

            try:
                value = int(item["value"])
            except ValueError:
                if not noreply:
                    conn.sendall(b"CLIENT_ERROR cannot increment or decrement non-numeric value\r\n")
                return

            if op == "incr":
                value += delta
            else:
                value = max(0, value - delta)

            item["value"] = str(value).encode()
            item["cas"] = self.cas_counter
            self.cas_counter += 1

            if not noreply:
                conn.sendall(f"{value}\r\n".encode())

    def _handle_flush_all(self, conn, cmd):
        noreply = len(cmd) > 1 and cmd[1].lower() == "noreply"
        with self.lock:
            self.store.clear()
        if not noreply:
            conn.sendall(b"OK\r\n")

    def start(self):
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((self.host, self.port))
        server_socket.listen(100)

        print(f"memcached.py server running on {self.host}:{self.port}")
        print("Press Ctrl+C to stop")

        try:
            while True:
                conn, addr = server_socket.accept()
                thread = threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True)
                thread.start()
        except KeyboardInterrupt:
            print("\nShutting down server...")
        finally:
            server_socket.close()


if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 11211

    server = MemcachedServer(host, port)
    server.start()
