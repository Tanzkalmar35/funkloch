import logging
import socket
from threading import Thread
 
from protocol.framing import read_frame, serialize
 
from .handler import MessageHandler
 
DEFAULT_HOST = "0.0.0.0"
DEFAULT_PORT = 5000
 
 
class ServerSocketEndpoint:
    def __init__(self, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT):
        self.handler = MessageHandler()
        self.logger = logging.getLogger(__name__)
        self._running = False
 
        self._socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._socket.bind((host, port))
        self._socket.listen()
        self.address = self._socket.getsockname()
 
    def serve_forever(self):
        self._running = True
        self.logger.info("listening on %s:%s", *self.address)
        while self._running:
            try:
                conn, addr = self._socket.accept()
            except OSError as exc:
                self.logger.error("accept failed: %s", exc)
                break
 
            self.logger.debug("connection from %s:%s", *addr)
            thread = Thread(
                target=self._serve_connection, args=(conn, addr), daemon=True
            )
            thread.start()
 
    def _serve_connection(self, conn: socket.socket, addr):
        conn.settimeout(30)
        try:
            with conn:
                frame = read_frame(conn)
                if frame is None:
                    return
                response = self.handler.handle(frame)
                if response is not None:
                    conn.sendall(serialize(response))
        except (OSError, EOFError, ValueError) as exc:
            self.logger.warning("dropping %s:%s: %s", *addr, exc)
 
    def close(self):
        self._running = False
        self._socket.close()
