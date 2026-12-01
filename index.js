const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 10000;
const HEARTBEAT_INTERVAL_MS = 25000;

const server = http.createServer((req, res) => {
  const urlPath = (req.url || "/").split("?")[0];

  if (urlPath === "/health" || urlPath === "/") {
    const summary = {
      status: "ok",
      service: "phone-dataserver-relay",
      uptimeSec: Math.floor(process.uptime()),
      timestamp: Date.now(),
      clients: {
        total: clients.size,
        phone: getByRole("phone").length,
        data_server: getByRole("data_server").length,
        viewer: getByRole("viewer").length,
      },
    };
    res.writeHead(200, {
      "Content-Type": "application/json",
      "Cache-Control": "no-store",
    });
    res.end(JSON.stringify(summary));
    return;
  }

  res.writeHead(404, { "Content-Type": "text/plain" });
  res.end("Not found");
});

const wss = new WebSocketServer({
  server,
  maxPayload: 100 * 1024 * 1024,
});

const clients = new Set();

function sendJson(ws, obj) {
  if (ws && ws.readyState === 1) {
    try {
      ws.send(JSON.stringify(obj));
    } catch (_) {
      // Ignore transient send errors; close/error handler will clean up
    }
  }
}

function getByRole(role) {
  return Array.from(clients).filter((c) => c.readyState === 1 && c.role === role);
}

function getPhonesForDevice(deviceId) {
  const allPhones = getByRole("phone");
  if (!deviceId) return allPhones;
  const exact = allPhones.filter((p) => p.deviceId === deviceId);
  return exact.length > 0 ? exact : allPhones;
}

// Protocol-level WebSocket ping/pong heartbeat to clear dead sockets & keep NAT open
const heartbeatTimer = setInterval(() => {
  for (const ws of clients) {
    if (ws.readyState !== 1) {
      clients.delete(ws);
      continue;
    }

    if (ws.isAlive === false) {
      clients.delete(ws);
      try {
        ws.terminate();
      } catch (_) {}
      continue;
    }

    ws.isAlive = false;
    try {
      ws.ping();
    } catch (_) {
      clients.delete(ws);
      try {
        ws.terminate();
      } catch (_) {}
    }
  }
}, HEARTBEAT_INTERVAL_MS);

heartbeatTimer.unref();

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.role = "unknown";
  ws.deviceId = "";
  ws.sessionToken = "";
  clients.add(ws);

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (raw) => {
    ws.isAlive = true;

    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch (_) {
      return;
    }
    if (!msg || typeof msg !== "object") return;

    const msgType = String(msg.type || "").toUpperCase();
    const action = String(msg.action || "").toUpperCase();

    // Application-level heartbeat support
    if (msgType === "PING" || action === "PING") {
      sendJson(ws, { type: "PONG", ts: Date.now() });
      return;
    }

    if (msgType === "PONG" || action === "PONG") {
      ws.isAlive = true;
      return;
    }

    if (msgType === "REGISTER" || action === "REGISTER") {
      ws.role = String(msg.role || "unknown").toLowerCase();
      ws.deviceId = String(msg.deviceId || "");
      if (msg.sessionToken) ws.sessionToken = String(msg.sessionToken);
      sendJson(ws, {
        type: "REGISTERED",
        role: ws.role,
        deviceId: ws.deviceId,
        ts: Date.now(),
      });
      return;
    }

    const dataServers = getByRole("data_server");
    const viewers = getByRole("viewer");
    const targetDeviceId = String(msg.deviceId || ws.deviceId || "");
    const targetPhones = getPhonesForDevice(targetDeviceId);

    // 0. Viewer authentication & user management -> data_server (and responses -> originating viewer)
    if (
      action === "AUTH_LOGIN" ||
      action === "AUTH_SESSION" ||
      action === "LIST_DEVICES" ||
      action === "LIST_USERS" ||
      action === "CREATE_USER" ||
      action === "UPDATE_USER" ||
      action === "DELETE_USER"
    ) {
      for (const ds of dataServers) {
        sendJson(ds, {
          ...msg,
          _viewerId:
            ws._viewerId ||
            (ws._viewerId = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`),
        });
      }
      return;
    }

    if (
      msgType === "AUTH_LOGIN_RESULT" ||
      msgType === "AUTH_SESSION_RESULT" ||
      msgType === "DEVICES_LIST" ||
      msgType === "USERS_LIST" ||
      msgType === "USER_MUTATE_RESULT"
    ) {
      if (msg._viewerId) {
        const targetViewer = viewers.find((v) => v._viewerId === msg._viewerId);
        if (targetViewer) {
          sendJson(targetViewer, msg);
          return;
        }
      }
      for (const vw of viewers) sendJson(vw, msg);
      return;
    }

    // 1. Phone -> data-server ingestion & acknowledgements
    if (
      msgType === "INGEST_CHUNK" ||
      action === "INGEST_CHUNK" ||
      msgType === "FILE_CHUNK" ||
      action === "FILE_CHUNK" ||
      msgType === "LIVE_AUDIO_CHUNK" ||
      action === "LIVE_AUDIO_CHUNK"
    ) {
      const enriched = { ...msg, deviceId: targetDeviceId };
      for (const ds of dataServers) sendJson(ds, enriched);
      return;
    }

    if (
      msgType === "INGEST_ACK" ||
      msgType === "FILE_CHUNK_ACK" ||
      msgType === "LIVE_AUDIO_ACK"
    ) {
      const phonesToNotify = getPhonesForDevice(targetDeviceId);
      for (const ph of phonesToNotify) sendJson(ph, msg);
      return;
    }

    // 2. Viewer -> data-server queries
    if (
      action === "GET_BATCH_SUMMARY" ||
      action === "GET_BATCH_ITEMS" ||
      action === "GET_STORED_FILE" ||
      action === "GET_LIVE_AUDIO"
    ) {
      if (dataServers.length > 0) {
        for (const ds of dataServers) {
          sendJson(ds, {
            ...msg,
            _replyToViewer: true,
            _viewerId:
              ws._viewerId ||
              (ws._viewerId = `${Date.now()}_${Math.random().toString(36).slice(2, 8)}`),
          });
        }
      } else {
        for (const ph of targetPhones) sendJson(ph, msg);
      }
      return;
    }

    // 3. data-server -> Viewer responses
    if (
      msgType === "BATCH_SUMMARY" ||
      msgType === "BATCH_ITEMS" ||
      msgType === "STORED_FILE" ||
      msgType === "STORED_FILE_MISSING" ||
      msgType === "LIVE_AUDIO_ITEMS"
    ) {
      if (msg._viewerId) {
        const targetViewer = viewers.find((v) => v._viewerId === msg._viewerId);
        if (targetViewer) {
          sendJson(targetViewer, msg);
          return;
        }
      }
      for (const vw of viewers) sendJson(vw, msg);
      return;
    }

    // 4. Live Viewer -> Phone commands
    if (msgType === "COMMAND" || action.startsWith("GET_") || action.startsWith("SYNC_")) {
      for (const ph of targetPhones) sendJson(ph, msg);
      return;
    }

    // 5. Phone -> Viewer live responses
    for (const vw of viewers) {
      if (vw !== ws) sendJson(vw, msg);
    }
  });

  ws.on("error", () => {
    clients.delete(ws);
  });

  ws.on("close", () => {
    clients.delete(ws);
  });
});

wss.on("close", () => {
  clearInterval(heartbeatTimer);
});

server.listen(PORT, () => {
  console.log("Relay listening on port", PORT);
});
