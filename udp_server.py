"""
udp_server.py - The server's single UDP socket.

UDP carries only `countdown` messages. They are sent about once per second
while a question is open; losing one is harmless because the next one
replaces it, and the TCP `question` message already includes the full
`duration`. That is why this traffic does not need TCP's reliability.
"""

from __future__ import annotations

import json
import socket
import threading
from typing import Any

serverPort = 7777
serverHost = "0.0.0.0"


class UDP_Server:
    """
    Manage the UDP socket used to send updates to clients.

    Unlike TCP, UDP does not establish a separate connection
    for each client. The same socket sends datagrams to all clients.
    """

    def __init__(self, host: str = serverHost, port: int = serverPort) -> None:
        """
        Create and bind the server's UDP socket.

        Args:
            host: Interface to bind to ("0.0.0.0" means all interfaces).
            port: UDP port the countdowns are sent from.
        """
        self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.bind((host, port))
        self.port = self.socket.getsockname()[1]

        # Room timer threads send concurrently; one sendto at a time.
        self.lock = threading.Lock()

    def send_udp(self, message: dict[str, Any],
                 address: tuple[str, int]) -> None:
        """
        Send one JSON message to a client's UDP address.

        Args:
            message: The message to encode and send.
            address: The client's IP address and UDP port.

        Returns:
            None.
        """
        data = json.dumps(
            message, separators=(",", ":")).encode("utf-8")

        with self.lock:
            self.socket.sendto(data, address)

    def broadcast_udp(self, clients: list[dict[str, Any]],
                      message: dict[str, Any]) -> None:
        """
        Send the same UDP message to multiple clients.

        A failed send to one client (e.g. unreachable host) is ignored so
        the other clients in the room still get their countdown.

        Args:
            clients: A list of registered client records.
            message: The message to broadcast.

        Returns:
            None.
        """
        for client in clients:
            try:
                self.send_udp(message, client["udp_address"])
            except OSError:
                pass

    def close(self) -> None:
        """Close the UDP socket."""
        with self.lock:
            self.socket.close()
