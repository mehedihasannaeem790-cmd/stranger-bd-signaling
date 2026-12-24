const express = require("express");
const http = require("http");
const cors = require("cors");
const { Server } = require("socket.io");

const app = express();
app.use(cors());

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: "*", methods: ["GET", "POST"] }
});

const waitingQueue = [];
const partners = new Map();

function removeFromQueue(socketId) {
  const idx = waitingQueue.indexOf(socketId);
  if (idx !== -1) waitingQueue.splice(idx, 1);
}

function pairUsers(socket) {
  removeFromQueue(socket.id);

  while (waitingQueue.length > 0) {
    const candidateId = waitingQueue.shift();
    const candidate = io.sockets.sockets.get(candidateId);
    if (!candidate || candidate.id === socket.id) continue;

    partners.set(socket.id, candidate.id);
    partners.set(candidate.id, socket.id);

    socket.emit("matched", { peerId: candidate.id, initiator: true });
    candidate.emit("matched", { peerId: socket.id, initiator: false });
    return;
  }

  waitingQueue.push(socket.id);
  socket.emit("waiting");
}

function disconnectPartner(socketId, notifyPartner = true) {
  removeFromQueue(socketId);
  const partnerId = partners.get(socketId);
  if (!partnerId) return;

  partners.delete(socketId);
  partners.delete(partnerId);

  if (notifyPartner) {
    const partnerSocket = io.sockets.sockets.get(partnerId);
    if (partnerSocket) {
      partnerSocket.emit("partner_disconnected");
    }
  }
}

io.on("connection", (socket) => {
  socket.on("join_queue", () => {
    disconnectPartner(socket.id, true);
    pairUsers(socket);
  });

  socket.on("signal", ({ to, data }) => {
    if (partners.get(socket.id) !== to) return;
    io.to(to).emit("signal", { from: socket.id, data });
  });

  socket.on("chat_message", (text) => {
    const partnerId = partners.get(socket.id);
    if (!partnerId || typeof text !== "string") return;
    const clean = text.trim().slice(0, 500);
    if (!clean) return;
    io.to(partnerId).emit("chat_message", { text: clean, ts: Date.now() });
  });

  socket.on("skip", () => {
    disconnectPartner(socket.id, true);
    pairUsers(socket);
  });

  socket.on("leave_queue", () => {
    disconnectPartner(socket.id, true);
  });

  socket.on("report_user", ({ reason }) => {
    const partnerId = partners.get(socket.id);
    console.log(`[REPORT] reporter=${socket.id} target=${partnerId} reason=${reason || "none"}`);
    disconnectPartner(socket.id, true);
  });

  socket.on("disconnect", () => {
    disconnectPartner(socket.id, true);
  });
});

app.get("/health", (_, res) => res.json({ ok: true, waiting: waitingQueue.length }));

const PORT = process.env.PORT || 4000;
server.listen(PORT, () => console.log(`Signaling server running on :${PORT}`));
