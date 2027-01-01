// A FIFO queue in front of four connections. The delay models a database
// round trip. Each active query holds a connection for the whole trip.
const http = require("node:http");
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
    const response = queue.shift();
    const query = idle.pop();
    const failed = mode === "fail";
    setTimeout(() => {
      response.statusCode = failed ? 500 : 200;
      response.end(failed ? "failure\n" : query());
      idle.push(query);
      dispatch();
    }, ms);
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/__control") {
    limit = Number(url.searchParams.get("limit"));
    ms = Number(url.searchParams.get("ms"));
    mode = url.searchParams.get("mode");
    res.end("ok\n");
  } else {
    queue.push(res);
  }
  dispatch();
});
server.listen(Number(process.argv[1]), "127.0.0.1", () => console.log(server.address().port));
