"""A small HTTP/1.1 site with a fixed worker pool and FIFO queue."""
import concurrent.futures
import http.server
import sys
import threading
import time
import urllib.parse


class Pool:
    def __init__(self):
        self.lock = threading.Condition()
        self.limit = 4
        self.ms = 40
        self.mode = "ok"
        self.active = 0
        self.workers = concurrent.futures.ThreadPoolExecutor(max_workers=4)

    def configure(self, query):
        with self.lock:
            self.limit = int(query["limit"][0])
            self.ms = int(query["ms"][0])
            self.mode = query["mode"][0]
            self.lock.notify_all()

    def work(self):
        with self.lock:
            self.lock.wait_for(lambda: self.active < self.limit and self.mode != "hung")
            self.active += 1
            ms, mode = self.ms, self.mode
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
        else:
            # Work already queued survives impatient visitors leaving.
            status = pool.workers.submit(pool.work).result()
        body = b"ok\n" if status == 200 else b"failure\n"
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


server = Server(("127.0.0.1", int(sys.argv[1])), Handler)
print(server.server_port, flush=True)
server.serve_forever()
