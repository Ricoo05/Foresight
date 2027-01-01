"""A small HTTP/1.1 site with a fixed worker pool and FIFO queue."""
import concurrent.futures
import http.server
import socketserver
import sys
import ssl
import threading
import time
import urllib.parse


kind = sys.argv[2]


class Pool:
    def __init__(self):
        self.lock = threading.Condition()
        self.limit = 4
        self.ms = 40
        self.mode = "ok"
        self.active = 0
        self.queue = threading.BoundedSemaphore(256)
        self.workers = concurrent.futures.ThreadPoolExecutor(max_workers=4)

    def configure(self, query):
        with self.lock:
            self.limit = int(query["limit"][0])
            self.ms = int(query["ms"][0])
            self.mode = query["mode"][0]
            self.lock.notify_all()

    def work(self, path):
        with self.lock:
            self.lock.wait_for(lambda: self.active < self.limit and self.mode != "hung")
            self.active += 1
            ms, mode = self.ms, self.mode
            if kind == "mixed":
                if path.startswith("/static/"):
                    ms /= 20
                elif path == "/search":
                    ms *= 4
                elif path == "/report":
                    ms *= 20
            elif kind == "thrash":
                ms *= 1 + ((self.active - 1) / 2) ** 2
        try:
            time.sleep(ms / 1000)
            return 500 if mode == "fail" else 200
        finally:
            with self.lock:
                self.active -= 1
                self.lock.notify_all()


pool = Pool()


class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True

    def do_GET(self):
        url = urllib.parse.urlsplit(self.path)
        if url.path == "/__control":
            pool.configure(urllib.parse.parse_qs(url.query))
            status = 200
        elif not pool.queue.acquire(blocking=False):
            status = 503
        else:
            # Work already queued survives impatient visitors leaving.
            try:
                status = pool.workers.submit(pool.work, url.path).result()
            finally:
                pool.queue.release()
        body = b"ok\n" if status == 200 else b"failure\n"
        if kind == "mixed" and status == 200 and url.path.startswith("/static/"):
            body = b"/* static asset */" * 512
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionError:
            pass


class Server(http.server.ThreadingHTTPServer):
    request_queue_size = 512
    allow_reuse_address = True

    def server_bind(self):
        # HTTPServer normally does a reverse lookup here. We already know the
        # numeric loopback address and must be able to start without DNS.
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


server = Server(("127.0.0.1", int(sys.argv[1])), Handler)
if kind == "https":
    tls = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    tls.load_cert_chain(sys.argv[3], sys.argv[4])
    server.socket = tls.wrap_socket(server.socket, server_side=True)
print(server.server_port, flush=True)
server.serve_forever()
