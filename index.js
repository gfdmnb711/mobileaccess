const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("MobileAccess Relay Running\n");
});

const wss = new WebSocket.Server({ server });

// Track connected clients: { id, ws, role: "phone" | "viewer" | "data_server" | null, deviceId: string | null }
const clients = new Set();
let nextClientId = 1;

function sendJson(ws, payload) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  try {
    ws.send(JSON.stringify(payload));
  } catch (_) {}
}

function getClientsByRole(role) {
  return Array.from(clients).filter((c) => c.role === role && c.ws.readyState === WebSocket.OPEN);
}

function sendToTargetViewerOrAll(payload) {
  const viewers = getClientsByRole("viewer");
  if (payload && payload._viewerId) {
    const matched = viewers.find((v) => v.id === payload._viewerId);
    if (matched) {
      sendJson(matched.ws, payload);
      return;
    }
  }
  for (const v of viewers) {
    sendJson(v.ws, payload);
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
  const meta = {
    id: `c_${nextClientId++}`,
    ws,
    role: null,
    deviceId: null
  };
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

    if (msgType === "PING") {
      sendJson(ws, { type: "PONG", ts: Date.now() });
      return;
    }
    if (msgType === "PONG") {
      return;
    }

    if (msgType === "REGISTER") {
      const validRoles = ["phone", "viewer", "data_server"];
      meta.role = validRoles.includes(msg.role) ? msg.role : null;
      if (typeof msg.deviceId === "string" && msg.deviceId.trim()) {
        meta.deviceId = msg.deviceId.trim();
      }
      sendJson(ws, {
        type: "REGISTERED",
        clientId: meta.id,
        role: meta.role,
        deviceId: meta.deviceId,
        ts: Date.now()
      });
      return;
    }

    if (meta.role === "phone" && typeof msg.deviceId === "string" && msg.deviceId.trim()) {
      meta.deviceId = msg.deviceId.trim();
    }

    // Tag viewer-originated requests with _viewerId so responses return to the right viewer
    const enriched = meta.role === "viewer"
      ? { ...msg, _viewerId: msg._viewerId || meta.id }
      : msg;

    const isAuthOrAdminOrQuery =
      action.startsWith("AUTH_") ||
      action.endsWith("_USER") ||
      action === "LIST_USERS" ||
      action === "LIST_DEVICES" ||
      action.startsWith("GET_") ||
      action === "GET_STORED_FILE";

    if (meta.role === "viewer" && isAuthOrAdminOrQuery) {
      const dataServers = getClientsByRole("data_server");
      if (dataServers.length === 0) {
        if (action === "AUTH_LOGIN") {
          sendJson(ws, {
            type: "AUTH_LOGIN_RESULT",
            ok: false,
            error: "Data server is offline. Please try again later.",
            _viewerId: enriched._viewerId
          });
        } else if (action === "AUTH_SESSION") {
          sendJson(ws, {
            type: "AUTH_SESSION_RESULT",
            ok: false,
            error: "Data server is offline.",
            _viewerId: enriched._viewerId
          });
        }
        return;
      }
      for (const ds of dataServers) {
        sendJson(ds.ws, enriched);
      }
      return;
    }

    // Route commands intended for phone clients
    if (
      msgType === "COMMAND" ||
      msgType === "REMOTE_COMMAND" ||
      action.startsWith("SYNC_") ||
      action.startsWith("START_") ||
      action.startsWith("STOP_") ||
      action === "SEND_FINAL_LIVE_AUDIO"
    ) {
      const targetDevice = typeof msg.deviceId === "string" ? msg.deviceId.trim() : "";
      const targetPhones = getTargetPhones(targetDevice);
      for (const ph of targetPhones) {
        sendJson(ph, enriched);
      }
      return;
    }

    // Messages coming from data_server -> route to specific viewer or broadcast to viewers
    if (meta.role === "data_server") {
      sendToTargetViewerOrAll(msg);
      return;
    }

    // Messages coming from phone -> forward to data_server and viewers as needed
    if (meta.role === "phone") {
      for (const ds of getClientsByRole("data_server")) {
        sendJson(ds.ws, msg);
      }
      sendToTargetViewerOrAll(msg);
      return;
    }

    // Fallback for any other client
    sendToTargetViewerOrAll(msg);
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
