// Serveur de sonnerie Dooz : surveille les appels et fait sonner le téléphone appelé
const http = require("http");
const { initializeApp, cert } = require("firebase-admin/app");
const { getFirestore } = require("firebase-admin/firestore");
const { getMessaging } = require("firebase-admin/messaging");

// La clé secrète est lue dans les variables de Render, jamais écrite dans le code
initializeApp({ credential: cert(JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT)) });
const db = getFirestore();
const active = new Map();

async function ring(id, call) {
  const snap = await db.collection("users").where("phoneKey", "==", call.callee).get();
  const tokens = [...new Set(snap.docs.map(d => d.data().fcmToken).filter(Boolean))];
  if (!tokens.length) return console.log("Pas de notification activée chez l'appelé");

  const send = type => getMessaging().sendEachForMulticast({
    tokens,
    data: {
      type, callId: id, roomId: call.roomId || "",
      title: type === "missed" ? "Appel manqué" : "📞 " + (call.callerName || "Dooz"),
      body: type === "missed" ? (call.callerName || "Dooz") : call.type === "video" ? "Appel vidéo Dooz entrant…" : "Appel vocal Dooz entrant…"
    },
    webpush: { headers: { Urgency: "high", TTL: "30" } }
  }).catch(e => console.error(e.message));

  // Re-sonne toutes les 4 secondes, 30 secondes environ
  let count = 0;
  const next = async () => {
    if (!active.has(id)) return;
    if (count++ >= 8) { active.delete(id); return send("missed"); }
    await send("call");
    if (active.has(id)) active.set(id, { send, timer: setTimeout(next, 4000) });
  };
  active.set(id, { send });
  next();
}

db.collection("dooz_calls").where("status", "==", "ringing").onSnapshot(snap => {
  snap.docChanges().forEach(async change => {
    const id = change.doc.id, call = change.doc.data();
    if (change.type === "added") {
      // on ignore les vieux appels restés "ringing"
      if (Date.now() - (call.createdAt?.toMillis() || Date.now()) > 30000) return;
      ring(id, call).catch(e => console.error(e.message));
    }
    if (change.type === "removed" && active.has(id)) {
      const { send, timer } = active.get(id);
      clearTimeout(timer);
      active.delete(id);
      const after = (await change.doc.ref.get()).data();
      // décroché ou refusé : rien à envoyer ; raccroché par l'appelant : appel manqué
      if (after?.status === "ended") send("missed");
    }
  });
}, error => { console.error(error.message); process.exit(1); });

http.createServer((req, res) => res.end("Dooz sonnerie OK")).listen(process.env.PORT || 3000);
