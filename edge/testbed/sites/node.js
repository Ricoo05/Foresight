// A FIFO queue in front of four connections. The delay models a database
// round trip. Each active query holds a connection for the whole trip.
const http = require("node:http");
const crypto = require("node:crypto");
const { setTimeout: sleep } = require("node:timers/promises");
const sqlite = process.getBuiltinModule?.("node:sqlite");
if (!sqlite) console.error("node:sqlite unavailable, using an in-memory key/value store");
const idle = Array.from({ length: 4 }, () => {
  if (!sqlite) {
    const db = new Map([[1, "ok\n"]]);
    return () => db.get(1);
  }
  const db = new sqlite.DatabaseSync(":memory:");
  db.exec("CREATE TABLE pages(content TEXT); INSERT INTO pages VALUES ('ok')");
  const query = db.prepare("SELECT content FROM pages WHERE rowid = ?");
  return () => query.get(1).content + "\n";
});
let limit = 4, ms = 40, mode = "ok";
const queue = [];

function dispatch() {
  while (mode !== "hung" && 4 - idle.length < limit && queue.length) {
    const respond = queue.shift();
    const query = idle.pop();
    const failed = mode === "fail";
    setTimeout(() => {
      respond(failed ? null : query());
      idle.push(query);
      dispatch();
    }, ms);
  }
}

const chunk = Buffer.alloc(64 * 1024, 65);
function download(res) {
  let remaining = 128;
  res.writeHead(200, {"Content-Length": chunk.length * remaining});
  function pump() {
    while (remaining-- > 0) {
      if (!res.write(chunk)) return res.once("drain", pump);
    }
    res.end();
  }
  pump();
}

async function events(res) {
  res.writeHead(200, {"Content-Type": "text/event-stream"});
  for (let i = 0; i < 5 && !res.destroyed; i++) {
    res.write("data: " + i + "\n\n");
    await sleep(40);
  }
  res.end();
}

const server = http.createServer(async (req, res) => {
  const path = new URL(req.url, "http://127.0.0.1").pathname;
  if (path === "/__control") {
    const params = new URL(req.url, "http://127.0.0.1").searchParams;
    limit = Number(params.get("limit"));
    ms = Number(params.get("ms"));
    mode = params.get("mode");
    res.end("ok\n");
  } else {
    if (path === "/upload") {
      let received = 0;
      try {
        for await (const part of req) {
          received += part.length;
          await sleep(10);
        }
      } catch {
        return res.destroy();
      }
      if (received !== 256 * 1024) return res.writeHead(400).end();
    }
    queue.push(result => {
      if (res.destroyed) return;
      if (!result) return res.writeHead(500).end("failure\n");
      if (path === "/download") return download(res);
      if (path === "/events") return events(res);
      res.end(result);
    });
  }
  dispatch();
});

// The test chat only accepts short, single-frame text messages. Broadcast
// each to the whole room, including the sender for end-to-end verification.
const room = new Set();
server.on("upgrade", (req, socket, head) => {
  socket.on("error", () => socket.destroy());
  socket.on("close", () => room.delete(socket));
  if (req.url !== "/chat" || !req.headers["sec-websocket-key"]) return socket.destroy();
  queue.push(result => {
    if (socket.destroyed) return;
    if (!result) return socket.end("HTTP/1.1 500 Failed\r\nContent-Length: 0\r\n\r\n");
    const key = req.headers["sec-websocket-key"] + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    const accept = crypto.createHash("sha1").update(key).digest("base64");
    socket.write("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n" +
                 "Connection: Upgrade\r\nSec-WebSocket-Accept: " + accept + "\r\n\r\n");
    room.add(socket);
    let buffer = head;
    function receive(data) {
      buffer = Buffer.concat([buffer, data]);
      while (buffer.length >= 2) {
        const op = buffer[0];
        const size = buffer[1] & 127;
        if (!(buffer[1] & 128) || size > 125) return socket.destroy();
        if (buffer.length < size + 6) return;
        const payload = Buffer.alloc(size);
        for (let i = 0; i < size; i++) payload[i] = buffer[6+i] ^ buffer[2+i%4];
        buffer = buffer.subarray(size+6);
        if (op === 0x88) return socket.end(Buffer.from([0x88, 0]));
        if (op !== 0x81) return socket.destroy();
        const frame = Buffer.concat([Buffer.from([0x81, size]), payload]);
        for (const peer of room) if (!peer.write(frame)) peer.destroy();
      }
    }
    socket.on("data", receive);
    socket.on("end", () => socket.end());
    receive(Buffer.alloc(0));
  });
  dispatch();
});
server.listen(Number(process.argv[1]), "127.0.0.1", () => console.log(server.address().port));
