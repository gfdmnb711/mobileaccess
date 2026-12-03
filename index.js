const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("MobileAccess Relay Running\n");
});

const wss = new WebSocket.Server({ server });

// Track connected clients: { ws, role: "phone" | "viewer" | null, deviceId: string | null }
const clients = new Set();

function sendJson(ws, payload) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch (_) {}
}

function broadcastToViewers(payload) {
  for (const c of clients) {
    if (c.role === "viewer" && c.ws.readyState === WebSocket.OPEN) {
      sendJson(c.ws, payload);
    }
  }
}

function getTargetPhones(deviceId) {
  const phones = [];
  for (const c of clients) {
    if (c.role === "phone" && c.ws.readyState === WebSocket.OPEN) {
      if (!deviceId || deviceId === "__ALL__" || !c.deviceId || c.deviceId === deviceId) {
        phones.push(c.ws);
      }
    }
  }
  return phones;
}

wss.on("connection", (ws) => {
  const meta = { ws, role: null, deviceId: null };
  clients.add(meta);

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch (_) {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    const msgType = String(msg.type || "").toUpperCase();
    const action = String(msg.action || msg.command || "").toUpperCase();

    if (msgType === "REGISTER") {
      meta.role = msg.role === "phone" || msg.role === "viewer" ? msg.role : null;
      if (typeof msg.deviceId === "string" && msg.deviceId.trim()) {
        meta.deviceId = msg.deviceId.trim();
      }
      sendJson(ws, {
        type: "REGISTERED",
        role: meta.role,
        deviceId: meta.deviceId,
        ts: Date.now()
      });
      return;
    }

    if (meta.role === "phone" && typeof msg.deviceId === "string" && msg.deviceId.trim()) {
      meta.deviceId = msg.deviceId.trim();
    }

    // Route commands from viewers to matching phone client(s)
    if (
      msgType === "COMMAND" ||
      action.startsWith("GET_") ||
      action.startsWith("SYNC_") ||
      action.startsWith("START_") ||
      action.startsWith("STOP_")
    ) {
      const targetDevice = typeof msg.deviceId === "string" ? msg.deviceId.trim() : "";
      const targetPhones = getTargetPhones(targetDevice);
      for (const ph of targetPhones) {
        sendJson(ph, msg);
      }
      return;
    }

    // Forward data / acks / responses to viewers (and pass-through messages)
    broadcastToViewers(msg);
  });

  ws.on("close", () => {
    clients.delete(meta);
  });

  ws.on("error", () => {
    clients.delete(meta);
  });
});

server.listen(PORT, () => {
  console.log(`Relay server listening on port ${PORT}`);
});
