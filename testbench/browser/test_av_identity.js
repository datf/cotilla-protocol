const puppeteer = require("puppeteer-core");
const http = require("http");

const SERVER_URL = process.env.SERVER_URL || "http://cotilla-signaling:8080";
const SVELTE_URL = process.env.SVELTE_URL || `${SERVER_URL}/svelte/`;
const SEEDER_URL = process.env.SEEDER_URL || "http://cotilla-seeder:8081";

const FYNE_ALICE_URL = process.env.FYNE_ALICE_URL || "http://cotilla-fyne-alice:8080";
const FYNE_BOB_URL = process.env.FYNE_BOB_URL || "http://cotilla-fyne-bob:8080";
const FYNE_CHARLIE_URL = process.env.FYNE_CHARLIE_URL || "http://cotilla-fyne-charlie:8080";
const FYNE_DAVE_URL = process.env.FYNE_DAVE_URL || "http://cotilla-fyne-dave:8080";
const FYNE_EVE_URL = process.env.FYNE_EVE_URL || "http://cotilla-fyne-eve:8080";

const ALL_FYNE = [
  { name: "Fyne-Alice", url: FYNE_ALICE_URL },
  { name: "Fyne-Bob", url: FYNE_BOB_URL },
  { name: "Fyne-Charlie", url: FYNE_CHARLIE_URL },
  { name: "Fyne-Dave", url: FYNE_DAVE_URL },
  { name: "Fyne-Eve", url: FYNE_EVE_URL },
];

const colorReset = "\x1b[0m";
const colorGreen = "\x1b[32m";
const colorCyan = "\x1b[36m";
const colorRed = "\x1b[31m";
const colorBold = "\x1b[1m";

const _t0 = Date.now();
function _ts() {
  return `+${((Date.now() - _t0) / 1000).toFixed(1)}s`;
}
function logStep(step, msg) {
  console.log(`\n${colorBold}${colorCyan}[${step}] (${_ts()}) ${msg}${colorReset}`);
}
function logPass(msg) {
  console.log(`   ${colorGreen}✓${colorReset} (${_ts()}) ${msg}`);
}
function logFail(msg) {
  console.error(`   ${colorRed}✗ ${msg}${colorReset}`);
  process.exit(1);
}

function fetchJSON(url) {
  return new Promise((resolve, reject) => {
    http
      .get(url, (res) => {
        let data = "";
        res.on("data", (c) => (data += c));
        res.on("end", () => {
          if (res.statusCode >= 400) {
            return reject(new Error(`GET ${url} -> ${res.statusCode}: ${data}`));
          }
          try {
            resolve(JSON.parse(data));
          } catch (e) {
            reject(e);
          }
        });
      })
      .on("error", reject);
  });
}

function postJSON(url, body = {}) {
  return new Promise((resolve, reject) => {
    const payload = JSON.stringify(body);
    const req = http.request(
      url,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "Content-Length": Buffer.byteLength(payload),
        },
      },
      (res) => {
        let data = "";
        res.on("data", (c) => (data += c));
        res.on("end", () => {
          if (res.statusCode >= 400) {
            return reject(new Error(`POST ${url} -> ${res.statusCode}: ${data}`));
          }
          try {
            resolve(JSON.parse(data));
          } catch {
            resolve(data);
          }
        });
      }
    );
    req.on("error", reject);
    req.write(payload);
    req.end();
  });
}

async function waitUntil(fn, timeoutMs, desc) {
  const deadline = Date.now() + timeoutMs;
  let lastErr = null;
  while (Date.now() < deadline) {
    try {
      const res = await fn();
      if (res) return res;
    } catch (e) {
      lastErr = e;
    }
    await new Promise((r) => setTimeout(r, 300));
  }
  throw new Error(`Timed out waiting for ${desc}${lastErr ? ` (lastErr=${lastErr.message})` : ""}`);
}

async function waitForSeederReady() {
  return waitUntil(
    async () => {
      const h = await fetchJSON(`${SEEDER_URL}/health`);
      return h && h.status === "seeding" && h.app_id === "cotilla-svelte" && h.connected_peers?.length >= 1 ? h : null;
    },
    25000,
    "cotilla-seeder ready"
  );
}

async function launchChromium() {
  return puppeteer.launch({
    executablePath: process.env.PUPPETEER_EXECUTABLE_PATH || "/usr/bin/chromium",
    headless: "new",
    defaultViewport: { width: 1280, height: 800 },
    args: [
      "--no-sandbox",
      "--disable-setuid-sandbox",
      "--disable-dev-shm-usage",
      "--disable-gpu",
      "--autoplay-policy=no-user-gesture-required",
      `--unsafely-treat-insecure-origin-as-secure=${SERVER_URL}`,
      "--use-fake-ui-for-media-stream",
      "--use-fake-device-for-media-stream",
      "--enable-usermedia-screen-capturing",
      "--auto-select-desktop-capture-source=Entire screen",
      "--disable-background-timer-throttling",
      "--disable-backgrounding-occluded-windows",
      "--disable-renderer-backgrounding",
    ],
  });
}

// Install a deterministic canvas-based getDisplayMedia stream in headless Chromium
// (where no X11/Wayland compositor exists) so real VP8 + SFrame mid-2 screen RTP flows end-to-end.
async function installHeadlessDisplayMedia(page, label, accentColor) {
  await page.evaluateOnNewDocument((lbl, accent) => {
    const origGetDisplayMedia = navigator.mediaDevices?.getDisplayMedia?.bind(navigator.mediaDevices);
    const origGetUserMedia = navigator.mediaDevices?.getUserMedia?.bind(navigator.mediaDevices);
    const makeCanvasScreenStream = () => {
      const canvas = document.createElement("canvas");
      canvas.width = 160;
      canvas.height = 120;
      const ctx = canvas.getContext("2d");
      let tick = 0;
      const draw = () => {
        tick++;
        ctx.fillStyle = "#111827";
        ctx.fillRect(0, 0, canvas.width, canvas.height);
        ctx.fillStyle = accent;
        ctx.fillRect((tick * 12) % 120, 80, 40, 20);
        ctx.fillStyle = "#ffffff";
        ctx.font = "bold 12px sans-serif";
        ctx.fillText(`SCR:${lbl} #${tick}`, 8, 24);
      };
      draw();
      const timer = setInterval(draw, 250);
      const stream = canvas.captureStream(4);
      const origStop = stream.getVideoTracks()[0].stop.bind(stream.getVideoTracks()[0]);
      stream.getVideoTracks()[0].stop = () => {
        clearInterval(timer);
        origStop();
      };
      return stream;
    };
    if (navigator.mediaDevices) {
      if (origGetUserMedia) {
        navigator.mediaDevices.getUserMedia = async (constraints) => {
          const c = constraints && typeof constraints === "object" ? { ...constraints } : constraints;
          if (c && c.video) {
            c.video = { width: { ideal: 160, max: 160 }, height: { ideal: 120, max: 120 }, frameRate: { ideal: 5, max: 5 } };
          }
          return origGetUserMedia(c);
        };
      }
      navigator.mediaDevices.getDisplayMedia = async () => makeCanvasScreenStream();
    }
  }, label, accentColor);
}

async function openWebPeer(ctx, url, label, accentColor = "#22c55e") {
  const page = await ctx.newPage();
  await installHeadlessDisplayMedia(page, label, accentColor);
  const errors = [];
  page.on("pageerror", (err) => {
    const msg = err?.message || String(err);
    console.error(`[${label} PageError] ${msg}`);
    errors.push(msg);
  });
  page.on("console", (msg) => {
    const t = msg.type();
    if (t === "error" || ((t === "warn" || t === "warning") && /call|sframe|ice|offer|answer/i.test(msg.text()))) {
      console.log(`[${label} ${t}] ${msg.text()}`);
    }
  });
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(
    () =>
      window.__COTILLA_BOOTSTRAP__?.manifest?.app_id === "cotilla-svelte" &&
      window.cotillaApp?.wasmReady === true &&
      document.getElementById("app") !== null,
    { polling: 250, timeout: 35000 }
  );
  await new Promise((r) => setTimeout(r, 300));
  return { name: label, type: "web", page, ctx, errors };
}

async function getWebSessionAddr(peer) {
  return peer.page.evaluate(() => {
    const app = window.cotillaApp;
    const rid = app.roomID;
    const sess = rid && window.cotilla?.channelSessionAddress ? window.cotilla.channelSessionAddress(rid) : "";
    return { transport: app.me?.address || "", session: sess || app.me?.address || "" };
  });
}

async function getFyneAddrs(fyne) {
  const st = await fetchJSON(`${fyne.url}/status`);
  const parts = await fetchJSON(`${fyne.url}/call/participants`);
  // When in a call, local participant carries selfCallAddr (session pub in group call)
  return { transport: st.address, status: st, participants: parts };
}

// Helper: verify a Web peer sees target's cam and/or screen tile in DOM with live video frames.
async function assertWebSeesVideo(viewer, targetAddrs, { cam = false, screen = false }, desc, senderPeer = null) {
  const candidates = Array.isArray(targetAddrs) ? targetAddrs.filter(Boolean) : [targetAddrs].filter(Boolean);
  await viewer.page.evaluate(() => {
    const app = window.cotillaApp;
    if (app?.callJoined && !document.querySelector("[data-tile-id]")) {
      const btn = Array.from(document.querySelectorAll("aside button")).find((b) =>
        (b.textContent || "").includes("Voice") || (b.textContent || "").includes("Call")
      );
      if (btn) btn.click();
      else if (!app.callIsDM) app.joinGroupCall?.();
    }
  });
  try {
    await viewer.page.waitForFunction(
      (addrs, wantCam, wantScreen) => {
        const app = window.cotillaApp;
        if (!app?.callJoined) return false;
        let p = null;
        let matchedAddr = "";
        for (const a of addrs) {
          if (app.callParticipants.has(a)) {
            p = app.callParticipants.get(a);
            matchedAddr = a;
            break;
          }
        }
        if (!p) return false;
        if (wantCam) {
          if (!p.hasVideo || !p.camStream) return false;
          const tile = document.querySelector(`[data-tile-id="cam:${matchedAddr}"]`);
          const vid = tile?.querySelector("video");
          if (!tile || !vid || vid.videoWidth <= 0) return false;
        }
        if (wantScreen) {
          if (!p.isScreen || !p.screenStream) return false;
          const tile = document.querySelector(`[data-tile-id="screen:${matchedAddr}"]`);
          const vid = tile?.querySelector("video");
          if (!tile || !vid || vid.videoWidth <= 0) return false;
        }
        if (wantCam && wantScreen) {
          const camTile = document.querySelector(`[data-tile-id="cam:${matchedAddr}"]`);
          const scrTile = document.querySelector(`[data-tile-id="screen:${matchedAddr}"]`);
          if (!camTile || !scrTile || camTile === scrTile) return false;
          if (p.camStream === p.screenStream) return false;
        }
        return true;
      },
      { polling: 250, timeout: 35000 },
      candidates,
      cam,
      screen
    );
  } catch (err) {
    const diag = await viewer.page.evaluate(async (addrs) => {
      const app = window.cotillaApp;
      const matched = addrs.find((a) => app?.callParticipants?.has(a)) || "";
      const p = matched ? app.callParticipants.get(matched) : null;
      const camVid = matched ? document.querySelector(`[data-tile-id="cam:${matched}"] video`) : null;
      const scrVid = matched ? document.querySelector(`[data-tile-id="screen:${matched}"] video`) : null;
      const pcEntry = matched && app?.callScopeID ? app.client?.callPCs?.get(`${app.callScopeID}::${matched}`) : null;
      let trStats = null;
      if (pcEntry?.pc?.getStats) {
        const stats = await pcEntry.pc.getStats().catch(() => null);
        if (stats) {
          trStats = [];
          stats.forEach((r) => {
            if (r.type === "transport" || r.type === "inbound-rtp") {
              trStats.push({
                type: r.type,
                kind: r.kind,
                dtls: r.dtlsState,
                ice: r.iceState,
                bytesRx: r.bytesReceived,
                bytesTx: r.bytesSent,
                pktsRx: r.packetsReceived,
                framesDec: r.framesDecoded,
              });
            }
          });
        }
      }
      let overlayPeers = [];
      try {
        const raw = window.cotilla?.connectedPeers?.();
        const parsed = raw ? JSON.parse(raw) : [];
        if (Array.isArray(parsed)) overlayPeers = parsed.map((x) => String(x).slice(0, 8));
      } catch {}
      return {
        epoch: app?.activeEpoch,
        callJoined: !!app?.callJoined,
        callParticipantsCount: app?.callParticipants?.size || 0,
        overlayPeersCount: overlayPeers.length,
        matched,
        hasVideo: !!p?.hasVideo,
        isScreen: !!p?.isScreen,
        hasCamStream: !!p?.camStream,
        hasScreenStream: !!p?.screenStream,
        camW: camVid?.videoWidth || 0,
        scrW: scrVid?.videoWidth || 0,
        pcConn: pcEntry?.pc?.connectionState || "none",
        pcIce: pcEntry?.pc?.iceConnectionState || "none",
        pcSig: pcEntry?.pc?.signalingState || "none",
        trStats,
      };
    }, candidates).catch(() => ({}));
    const vAddrs = await getWebSessionAddr(viewer).catch(() => ({ session: "", transport: "" }));
    const senderDiag = await collectSenderCallDiag(senderPeer, [vAddrs.session, vAddrs.transport]);
    throw new Error(`${viewer.name} failed ${desc} (diag=${JSON.stringify({ ...diag, senderDiag })}): ${err.message}`);
  }
}

// Helper: collect sender-side call diagnostics (Web or Fyne) for a failing viewer.
async function collectSenderCallDiag(senderPeer, viewerAddrs) {
  if (!senderPeer) return null;
  const vAddrs = Array.from(new Set((viewerAddrs || []).filter(Boolean)));
  if (senderPeer.type === "web") {
    return senderPeer.page.evaluate(async (addrs) => {
      const app = window.cotillaApp;
      const scopeID = app?.callScopeID || "";
      const matched = addrs.find((a) => scopeID && app?.client?.callPCs?.has(`${scopeID}::${a}`)) || "";
      const pcEntry = matched ? app.client.callPCs.get(`${scopeID}::${matched}`) : null;
      let outStats = null;
      if (pcEntry?.pc?.getStats) {
        const stats = await pcEntry.pc.getStats().catch(() => null);
        if (stats) {
          outStats = [];
          stats.forEach((r) => {
            if (r.type === "transport" || r.type === "outbound-rtp") {
              outStats.push({
                type: r.type,
                kind: r.kind,
                dtls: r.dtlsState,
                ice: r.iceState,
                bytesTx: r.bytesSent,
                pktsTx: r.packetsSent,
                framesEnc: r.framesEncoded,
                keyFramesEnc: r.keyFramesEncoded,
                pliRx: r.pliCount,
              });
            }
          });
        }
      }
      const allPCKeys = app?.client?.callPCs ? Array.from(app.client.callPCs.keys()) : [];
      const transceivers = pcEntry?.pc?.getTransceivers
        ? pcEntry.pc.getTransceivers().map((t) => ({
            mid: t.mid,
            dir: t.direction,
            curDir: t.currentDirection,
            txTrack: t.sender?.track?.readyState || "none",
            hasTxTransform: !!t.sender?.transform,
          }))
        : [];
      const sframeStats = app?.client?.getCallStats ? await app.client.getCallStats().then((s) => s?.worker || s).catch(() => null) : null;
      return {
        sender: "web",
        epoch: app?.activeEpoch,
        callJoined: !!app?.callJoined,
        matchedViewer: matched,
        pcCount: allPCKeys.length,
        pcConn: pcEntry?.pc?.connectionState || "none",
        pcIce: pcEntry?.pc?.iceConnectionState || "none",
        pcSig: pcEntry?.pc?.signalingState || "none",
        camTrackState: pcEntry?.camSender?.track?.readyState || "none",
        screenTrackState: pcEntry?.screenSender?.track?.readyState || "none",
        transceivers,
        sframeStats,
        outStats,
      };
    }, vAddrs).catch((e) => ({ sender: "web", diagErr: e.message }));
  }
  try {
    const [st, stats] = await Promise.all([
      fetchJSON(`${senderPeer.url}/status`).catch((e) => ({ err: e.message })),
      fetchJSON(`${senderPeer.url}/call/stats`).catch((e) => ({ err: e.message })),
    ]);
    return {
      sender: senderPeer.name,
      epoch: st?.active_epoch,
      stats,
    };
  } catch (e) {
    return { sender: senderPeer.name, diagErr: e.message };
  }
}

// Helper: verify a Native Fyne peer sees target's cam and/or screen with decoded frames & separate tiles.
async function assertFyneSeesVideo(viewer, targetAddrs, { cam = false, screen = false }, desc, senderPeer = null) {
  const candidates = new Set((Array.isArray(targetAddrs) ? targetAddrs : [targetAddrs]).filter(Boolean));
  try {
    await waitUntil(
      async () => {
        const parts = await fetchJSON(`${viewer.url}/call/participants`);
        const p = parts.find((x) => candidates.has(x.peer_addr));
        if (!p) return false;
        if (cam && (!p.has_video || !p.has_cam_frame)) return false;
        if (screen && (!p.is_screen || !p.has_screen_frame)) return false;
        if (cam && screen) {
          const tiles = p.tile_ids || [];
          const hasCamTile = tiles.some((t) => t.startsWith("cam:"));
          const hasScrTile = tiles.some((t) => t.startsWith("screen:"));
          if (!hasCamTile || !hasScrTile || tiles.length < 2) return false;
        }
        return true;
      },
      35000,
      `${viewer.name} sees ${desc}`
    );
  } catch (err) {
    const [st, parts, stats] = await Promise.all([
      fetchJSON(`${viewer.url}/status`).catch((e) => ({ err: e.message })),
      fetchJSON(`${viewer.url}/call/participants`).catch(() => []),
      fetchJSON(`${viewer.url}/call/stats`).catch((e) => ({ err: e.message })),
    ]);
    const matched = Array.isArray(parts) ? parts.find((x) => candidates.has(x.peer_addr)) || null : null;
    const localP = Array.isArray(parts) ? parts[0] : null;
    const senderDiag = await collectSenderCallDiag(senderPeer, [st?.address, localP?.peer_addr]);
    const diag = {
      viewerEpoch: st?.active_epoch,
      viewerAddr: st?.address,
      viewerCallAddr: localP?.peer_addr,
      targetAddrs: Array.from(candidates),
      participantCount: Array.isArray(parts) ? parts.length : 0,
      matchedParticipant: matched,
      viewerCallStats: stats,
      senderDiag,
    };
    throw new Error(`${viewer.name} failed ${desc} (diag=${JSON.stringify(diag)}): ${err.message}`);
  }
}

async function assertAllSeeVideo(viewers, targetAddrs, opts, desc, senderPeer = null) {
  await Promise.all(
    viewers.map((v) =>
      v.type === "web"
        ? assertWebSeesVideo(v, targetAddrs, opts, desc, senderPeer)
        : assertFyneSeesVideo(v, targetAddrs, opts, desc, senderPeer)
    )
  );
}

async function setWebAvatarColor(peer, hexColor) {
  return peer.page.evaluate(async (color) => {
    const canvas = document.createElement("canvas");
    canvas.width = 64;
    canvas.height = 64;
    const ctx = canvas.getContext("2d");
    ctx.fillStyle = color;
    ctx.fillRect(0, 0, 64, 64);
    ctx.fillStyle = "#ffffff";
    ctx.fillRect(16, 16, 32, 32);
    const blob = await new Promise((res) => canvas.toBlob(res, "image/png"));
    const bytes = new Uint8Array(await blob.arrayBuffer());
    await window.cotillaApp.updateUserAvatar("image/png", bytes);
    return window.cotillaApp.account.activeAccount?.profile?.avatar_hash || "";
  }, hexColor);
}

async function assertWebSeesCallAvatar(viewer, targetAddrs, expectedName) {
  const candidates = (Array.isArray(targetAddrs) ? targetAddrs : [targetAddrs]).filter(Boolean);
  try {
    await waitUntil(
      async () =>
        viewer.page.evaluate(
          (addrs, expName) => {
            for (const a of addrs) {
              const tile = document.querySelector(`[data-tile-id="cam:${a}"]`);
              if (tile) {
                const img = tile.querySelector("img");
                const text = tile.textContent || "";
                if (img && img.src && text.includes(expName)) return true;
              }
            }
            return false;
          },
          candidates,
          expectedName
        ),
      30000,
      `${viewer.name} sees call avatar for ${expectedName}`
    );
  } catch (err) {
    const diag = await viewer.page.evaluate((addrs) => {
      const app = window.cotillaApp;
      const tiles = addrs.map((a) => {
        const t = document.querySelector(`[data-tile-id="cam:${a}"]`);
        return {
          addr: a.slice(0, 8),
          found: !!t,
          hasImg: !!t?.querySelector("img")?.src,
          text: (t?.textContent || "").trim().slice(0, 60),
        };
      });
      return {
        epoch: app?.activeEpoch,
        callPeers: app?.callParticipants?.size || 0,
        tiles,
      };
    }, candidates).catch(() => ({}));
    throw new Error(`${viewer.name} failed call avatar for ${expectedName} (diag=${JSON.stringify(diag)}): ${err.message}`);
  }
}

async function assertFyneSeesCallAvatar(viewer, targetAddrs, expectedName) {
  const candidates = new Set((Array.isArray(targetAddrs) ? targetAddrs : [targetAddrs]).filter(Boolean));
  await waitUntil(
    async () => {
      const parts = await fetchJSON(`${viewer.url}/call/participants`);
      const p = parts.find((x) => candidates.has(x.peer_addr));
      return p && p.display_name === expectedName && p.has_avatar;
    },
    30000,
    `${viewer.name} sees call avatar for ${expectedName}`
  );
}

async function sendChat(peer, text) {
  if (peer.type === "web") {
    const ok = await peer.page.evaluate((t) => window.cotillaApp.sendMessage(t), text);
    if (!ok) throw new Error(`${peer.name} sendMessage failed`);
  } else {
    await postJSON(`${peer.url}/send`, { text });
  }
}

async function assertSeesChatMessages(viewer, expectedTexts) {
  if (viewer.type === "web") {
    await viewer.page.waitForFunction(
      (texts) => {
        const msgs = window.cotillaApp.messages.get("main") || [];
        return texts.every((t) => msgs.some((m) => m.text === t));
      },
      { polling: 250, timeout: 30000 },
      expectedTexts
    );
  } else {
    await waitUntil(
      async () => {
        const msgs = await fetchJSON(`${viewer.url}/messages`);
        return expectedTexts.every((t) => msgs.some((m) => m.text === t));
      },
      30000,
      `${viewer.name} receives all chat messages`
    );
  }
}

async function assertSeesChatAuthorNameAndAvatar(viewer, msgText, expectedName, expectedAvatarHash = "") {
  if (viewer.type === "web") {
    await viewer.page.evaluate(() => {
      const btn = Array.from(document.querySelectorAll("aside button")).find((b) =>
        (b.textContent || "").includes("#")
      );
      if (btn) btn.click();
    });
    try {
      await waitUntil(
        async () =>
          viewer.page.evaluate(
            (text, name, avHash) => {
              const app = window.cotillaApp;
              const msgs = app?.messages?.get("main") || [];
              const msg = msgs.find((m) => m.text === text);
              if (!msg) return false;
              const row = document.querySelector(`[data-msg-id="${msg.id}"]`);
              if (!row) return false;
              const authorName = row.getAttribute("data-author-name") || "";
              const img = row.querySelector("img");
              if (authorName !== name || !img || !img.src) return false;
              if (avHash) {
                const resolved = app.resolvePeerProfile(msg.author, undefined, app.roomID);
                if (resolved?.avatarHash && resolved.avatarHash !== avHash) return false;
              }
              return true;
            },
            msgText,
            expectedName,
            expectedAvatarHash
          ),
        30000,
        `${viewer.name} sees ${expectedName} + avatar on "${msgText}"`
      );
    } catch (err) {
      const diag = await viewer.page.evaluate((text) => {
        const app = window.cotillaApp;
        const msgs = app?.messages?.get("main") || [];
        const msg = msgs.find((m) => m.text === text);
        const row = msg ? document.querySelector(`[data-msg-id="${msg.id}"]`) : null;
        return {
          msgCount: msgs.length,
          foundMsg: !!msg,
          author: msg?.author?.slice(0, 8),
          foundRow: !!row,
          rowAuthorName: row?.getAttribute("data-author-name"),
          hasImg: !!row?.querySelector("img")?.src,
          resolved: msg ? app.resolvePeerProfile(msg.author, undefined, app.roomID) : null,
        };
      }, msgText).catch(() => ({}));
      throw new Error(`${viewer.name} failed chat avatar for ${expectedName} on "${msgText}" (diag=${JSON.stringify(diag)}): ${err.message}`);
    }
  } else {
    await waitUntil(
      async () => {
        const msgs = await fetchJSON(`${viewer.url}/messages`);
        const m = msgs.find((x) => x.text === msgText);
        if (!m || m.author_name !== expectedName || !m.author_has_avatar) return false;
        if (expectedAvatarHash && m.author_avatar_hash !== expectedAvatarHash) return false;
        return true;
      },
      30000,
      `${viewer.name} sees ${expectedName} + avatar on "${msgText}"`
    );
  }
}

async function runAVIdentityE2E() {
  console.log(`\n${colorBold}${colorCyan}=== Cotilla Dual-Video (Cam+Screen), Claimed Avatars, Pairing & 1:1 DM E2E Suite ===${colorReset}`);
  await waitForSeederReady();
  const browser = await launchChromium();

  try {
    // Reset all 5 Fyne containers
    for (const f of ALL_FYNE) {
      await postJSON(`${f.url}/reset`, { new_identity: true });
    }
    const [fAlice, fBob, fCharlie, fDave, fEve] = ALL_FYNE.map((f) => ({ ...f, type: "fyne" }));

    // =========================================================================
    // 1. 6-peer initial join & call (Alice, Bob, Charlie Web + Fyne-Alice, Fyne-Bob, Fyne-Charlie)
    // =========================================================================
    logStep("1/12", "6-peer mixed mesh (3 Web + 3 Fyne) joining channel and group call...");
    const ctxAlice = await browser.createBrowserContext();
    const ctxBob = await browser.createBrowserContext();
    const ctxCharlie = await browser.createBrowserContext();
    for (const ctx of [ctxAlice, ctxBob, ctxCharlie]) {
      await ctx.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
    }

    const alice = await openWebPeer(ctxAlice, SVELTE_URL, "Alice", "#3b82f6");
    await alice.page.evaluate(() => window.cotillaApp.createRoom());
    await alice.page.waitForFunction(() => window.cotillaApp?.inRoom && window.cotillaApp?.currentRoomHash, { polling: 250, timeout: 20000 });
    const inviteHash1 = await alice.page.evaluate(() => window.cotillaApp.currentRoomHash);
    const inviteURL1 = `${SVELTE_URL}${inviteHash1.startsWith("#") ? inviteHash1 : "#" + inviteHash1}`;

    const [bob, charlie] = await Promise.all([
      openWebPeer(ctxBob, inviteURL1, "Bob", "#10b981"),
      openWebPeer(ctxCharlie, inviteURL1, "Charlie", "#f59e0b"),
    ]);

    await Promise.all([
      postJSON(`${fAlice.url}/room/join`, { link: inviteHash1 }),
      postJSON(`${fBob.url}/room/join`, { link: inviteHash1 }),
      postJSON(`${fCharlie.url}/room/join`, { link: inviteHash1 }),
    ]);

    const initial6 = [alice, bob, charlie, fAlice, fBob, fCharlie];
    await Promise.all([
      ...[alice, bob, charlie].map((w) =>
        w.page.waitForFunction(() => window.cotillaApp.activeEpoch >= 6, { polling: 250, timeout: 35000 })
      ),
      ...[fAlice, fBob, fCharlie].map((f) =>
        waitUntil(async () => (await fetchJSON(`${f.url}/status`)).active_epoch >= 6, 35000, `${f.name} epoch >= 6`)
      ),
    ]);

    // All 6 join the group call (audio only initially)
    await Promise.all([
      ...[alice, bob, charlie].map((w) => w.page.evaluate(() => window.cotillaApp.joinGroupCall())),
      ...[fAlice, fBob, fCharlie].map((f) => postJSON(`${f.url}/call/join`, { audio: true, video: false, screen: false })),
    ]);

    // Wait for call mesh convergence across all 6
    await Promise.all([
      ...[alice, bob, charlie].map((w) =>
        w.page.waitForFunction(() => window.cotillaApp.callJoined && window.cotillaApp.callParticipants.size >= 6, { polling: 250, timeout: 35000 })
      ),
      ...[fAlice, fBob, fCharlie].map((f) =>
        waitUntil(async () => (await fetchJSON(`${f.url}/call/participants`)).length >= 6, 35000, `${f.name} sees 6 call participants`)
      ),
    ]);
    logPass("All 6 peers (Alice, Bob, Charlie, Fyne-Alice, Fyne-Bob, Fyne-Charlie) connected in group call.");

    const addrMap = async (peer) => {
      if (peer.type === "web") {
        const a = await getWebSessionAddr(peer);
        return [a.session, a.transport];
      }
      const st = await fetchJSON(`${peer.url}/status`);
      const parts = await fetchJSON(`${peer.url}/call/participants`);
      const localP = parts.find((p) => p.peer_addr === st.address) || parts[0];
      return [st.address, localP?.peer_addr].filter(Boolean);
    };

    // Resolve each peer's session address in the call
    const aliceAddrs = await addrMap(alice);
    const bobAddrs = await addrMap(bob);
    const charlieAddrs = await addrMap(charlie);
    const fAliceAddrs = await addrMap(fAlice);
    const fBobAddrs = await addrMap(fBob);
    const fCharlieAddrs = await addrMap(fCharlie);

    // =========================================================================
    // 2. Alice shares webcam + Bob shares screen -> all 6 see Alice cam & Bob screen
    // =========================================================================
    logStep("2/12", "Alice (Web) shares webcam + Bob (Web) shares screen...");
    await alice.page.evaluate(() => window.cotillaApp.toggleCam());
    await bob.page.evaluate(() => window.cotillaApp.toggleScreenShare());

    await assertAllSeeVideo(initial6.filter((p) => p !== alice), aliceAddrs, { cam: true }, "Alice webcam");
    await assertAllSeeVideo(initial6.filter((p) => p !== bob), bobAddrs, { screen: true }, "Bob screen");
    logPass("All 6 Web & Native peers see Alice's webcam and Bob's screen.");

    // =========================================================================
    // 3. Fyne-Alice shares webcam + Fyne-Bob shares screen -> all 6 see both
    // =========================================================================
    logStep("3/12", "Fyne-Alice shares webcam + Fyne-Bob shares screen...");
    await postJSON(`${fAlice.url}/call/options`, { video: true });
    await postJSON(`${fBob.url}/call/options`, { screen: true });

    await assertAllSeeVideo(initial6.filter((p) => p !== fAlice), fAliceAddrs, { cam: true }, "Fyne-Alice webcam");
    await assertAllSeeVideo(initial6.filter((p) => p !== fBob), fBobAddrs, { screen: true }, "Fyne-Bob screen");
    logPass("All 6 Web & Native peers see Fyne-Alice's webcam and Fyne-Bob's screen.");

    // =========================================================================
    // 4. Charlie (Web) shares webcam + screen -> all 6 see two distinct boxes
    // =========================================================================
    logStep("4/12", "Charlie (Web) shares webcam AND screen simultaneously...");
    await charlie.page.evaluate(async () => {
      await window.cotillaApp.toggleCam();
      await window.cotillaApp.toggleScreenShare();
    });
    await assertAllSeeVideo(initial6.filter((p) => p !== charlie), charlieAddrs, { cam: true, screen: true }, "Charlie cam+screen");
    logPass("All 6 peers see Charlie's webcam AND screen in two separate boxes.");

    // =========================================================================
    // 5. Fyne-Charlie (Native) shares webcam + screen -> all 6 see two distinct boxes
    // =========================================================================
    logStep("5/12", "Fyne-Charlie (Native) shares webcam AND screen simultaneously...");
    await postJSON(`${fCharlie.url}/call/options`, { video: true, screen: true });
    await assertAllSeeVideo(initial6.filter((p) => p !== fCharlie), fCharlieAddrs, { cam: true, screen: true }, "Fyne-Charlie cam+screen");
    logPass("All 6 peers see Fyne-Charlie's webcam AND screen in two separate boxes.");

    // =========================================================================
    // 6 & 7. Dave (Web) & Fyne-Dave (Native) claim accounts, set name & avatar, join call
    // =========================================================================
    logStep("6/12", "Dave (Web) & Fyne-Dave (Native) claim accounts, set names & avatars, join call...");
    const freshInvite2 = await alice.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    const freshURL2 = `${SVELTE_URL}${freshInvite2.startsWith("#") ? freshInvite2 : "#" + freshInvite2}`;

    const ctxDave = await browser.createBrowserContext();
    await ctxDave.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
    const dave = await openWebPeer(ctxDave, freshURL2, "Dave", "#ec4899");
    console.log(`   [6/12 timing] (${_ts()}) Dave page opened`);
    await dave.page.waitForFunction(() => window.cotillaApp.activeEpoch >= 7, { polling: 250, timeout: 35000 });
    console.log(`   [6/12 timing] (${_ts()}) Dave reached epoch >= 7`);

    await postJSON(`${fDave.url}/room/join`, { link: freshInvite2 });
    await Promise.all([
      ...[alice, bob, charlie, dave].map((w) =>
        w.page.waitForFunction(() => window.cotillaApp.activeEpoch >= 8, { polling: 250, timeout: 35000 })
      ),
      ...[fAlice, fBob, fCharlie, fDave].map((f) =>
        waitUntil(async () => (await fetchJSON(`${f.url}/status`)).active_epoch >= 8, 35000, `${f.name} epoch >= 8`)
      ),
    ]);
    console.log(`   [6/12 timing] (${_ts()}) All 8 reached epoch >= 8`);

    // Dave claims account, sets name "Dave" and avatar
    await dave.page.evaluate(async () => {
      await window.cotillaApp.claimCurrentSession("Dave-Web", "Dave");
    });
    const daveAvatarHash = await setWebAvatarColor(dave, "#ec4899");

    // Fyne-Dave claims account, sets name "Fyne-Dave" and avatar
    await postJSON(`${fDave.url}/account/claim`, { device_label: "Fyne-Dave", display_name: "Fyne-Dave" });
    const fDaveAvRes = await postJSON(`${fDave.url}/account/avatar`, { color: "#14b8a6" });
    const fDaveAvatarHash = fDaveAvRes.avatar_hash;

    // Both join the group call (audio only, cam off -> avatar rendered in call box)
    await Promise.all([
      dave.page.evaluate(() => window.cotillaApp.joinGroupCall()),
      postJSON(`${fDave.url}/call/join`, { audio: true, video: false, screen: false }),
    ]);
    console.log(`   [6/12 timing] (${_ts()}) Dave & Fyne-Dave claimed + joined call`);

    const daveAddrs = await addrMap(dave);
    const fDaveAddrs = await addrMap(fDave);
    const all8 = [...initial6, dave, fDave];

    // All Web & Native users should see Dave's and Fyne-Dave's avatars in their call boxes
    await Promise.all(
      all8.map((v) =>
        v.type === "web"
          ? Promise.all([
              v !== dave ? assertWebSeesCallAvatar(v, daveAddrs, "Dave") : Promise.resolve(),
              assertWebSeesCallAvatar(v, fDaveAddrs, "Fyne-Dave"),
            ])
          : Promise.all([
              assertFyneSeesCallAvatar(v, daveAddrs, "Dave"),
              v !== fDave ? assertFyneSeesCallAvatar(v, fDaveAddrs, "Fyne-Dave") : Promise.resolve(),
            ])
      )
    );
    logPass("All 8 Web & Native peers see Dave's and Fyne-Dave's avatars in their call tiles.");

    // Dave & Fyne-Dave see Alice's cam, Bob's screen, Charlie's cam+screen, Fyne-Charlie's cam+screen
    await Promise.all([
      assertAllSeeVideo([dave, fDave], aliceAddrs, { cam: true }, "Alice webcam", alice),
      assertAllSeeVideo([dave, fDave], bobAddrs, { screen: true }, "Bob screen", bob),
      assertAllSeeVideo([dave, fDave], charlieAddrs, { cam: true, screen: true }, "Charlie cam+screen", charlie),
      assertAllSeeVideo([dave, fDave], fCharlieAddrs, { cam: true, screen: true }, "Fyne-Charlie cam+screen", fCharlie),
    ]);
    logPass("Dave & Fyne-Dave see Alice's cam, Bob's screen, Charlie's cam+screen, and Fyne-Charlie's cam+screen.");

    // =========================================================================
    // 8. Eve joins via Web, claims account, sets name & avatar, pairs Fyne-Eve,
    //    closes Web, joins room & call on Fyne-Eve
    // =========================================================================
    logStep("7/12", "Eve joins on Web, claims account, sets avatar, pairs Fyne-Eve, closes Web & joins call on Fyne-Eve...");
    const freshInvite3 = await alice.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    const freshURL3 = `${SVELTE_URL}${freshInvite3.startsWith("#") ? freshInvite3 : "#" + freshInvite3}`;

    const ctxEve = await browser.createBrowserContext();
    await ctxEve.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
    let eveWeb = await openWebPeer(ctxEve, freshURL3, "Eve-Web", "#a855f7");
    try {
      await eveWeb.page.waitForFunction(() => window.cotillaApp.activeEpoch >= 9, { polling: 250, timeout: 35000 });
    } catch (err) {
      const diag = await eveWeb.page.evaluate(() => ({
        epoch: window.cotillaApp?.activeEpoch || 0,
        roomID: window.cotillaApp?.roomID || "",
        peers: window.cotillaApp?.client?.peers?.size || 0,
        direct: window.cotillaApp?.client?.directPeers?.size || 0,
        overlay: window.cotillaApp?.client?.overlayPeers?.size || 0,
      })).catch(() => ({}));
      throw new Error(`Eve-Web failed epoch >= 9 (diag=${JSON.stringify(diag)}): ${err.message}`);
    }

    await eveWeb.page.evaluate(async () => {
      await window.cotillaApp.claimCurrentSession("Eve-Web", "Eve");
    });
    const eveAvatar1Hash = await setWebAvatarColor(eveWeb, "#a855f7");

    // Create pairing invite on Eve-Web, join on Fyne-Eve, approve on Eve-Web
    const pairInvite = await eveWeb.page.evaluate(() => window.cotillaApp.createPairingInvite());
    await postJSON(`${fEve.url}/account/pair-join`, { uri: pairInvite.uri, device_label: "Fyne-Eve" });

    // Wait for Eve-Web to receive pairing request & approve it
    await eveWeb.page.waitForFunction(() => !!window.cotillaApp.account.pendingPairingRequest?.token, { polling: 250, timeout: 25000 });
    await eveWeb.page.evaluate(async () => {
      const tok = window.cotillaApp.account.pendingPairingRequest.token;
      await window.cotillaApp.approvePairingRequest(tok);
    });

    // Wait for Fyne-Eve to complete pairing & receive Eve's claimed account
    await waitUntil(
      async () => {
        const st = await fetchJSON(`${fEve.url}/account/status`);
        return st.active_account_id && st.display_name === "Eve";
      },
      30000,
      "Fyne-Eve completes pairing with Eve account"
    );

    // Eve closes the Web client (preserving ctxEve IndexedDB for later reopen)
    await eveWeb.page.close();
    eveWeb = null;

    // Fyne-Eve joins the room (as Eve's paired device) and joins the call
    const freshInvite4 = await alice.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    await postJSON(`${fEve.url}/room/join`, { link: freshInvite4 });
    await Promise.all([
      ...[alice, bob, charlie, dave].map((w) =>
        w.page.waitForFunction(() => window.cotillaApp.activeEpoch >= 10, { polling: 250, timeout: 35000 })
      ),
      ...[fAlice, fBob, fCharlie, fDave, fEve].map((f) =>
        waitUntil(async () => (await fetchJSON(`${f.url}/status`)).active_epoch >= 10, 35000, `${f.name} epoch >= 10`)
      ),
    ]);
    await postJSON(`${fEve.url}/call/join`, { audio: true, video: false, screen: false });

    const active9 = [...all8, fEve];
    // Verify everyone is still on the call
    await Promise.all([
      ...[alice, bob, charlie, dave].map(async (w) => {
        try {
          await w.page.waitForFunction(() => window.cotillaApp.callJoined && window.cotillaApp.callParticipants.size >= 9, { polling: 250, timeout: 35000 });
        } catch (err) {
          const diag = await w.page.evaluate(() => ({
            epoch: window.cotillaApp?.activeEpoch || 0,
            callJoined: !!window.cotillaApp?.callJoined,
            partCount: window.cotillaApp?.callParticipants?.size || 0,
            partKeys: Array.from(window.cotillaApp?.callParticipants?.keys() || []).map((k) => k.slice(0, 8)),
          })).catch(() => ({}));
          const fEveSt = await fetchJSON(`${fEve.url}/status`).catch(() => ({}));
          throw new Error(`${w.name} failed 9-peer call check (diag=${JSON.stringify(diag)}, fEveEpoch=${fEveSt.active_epoch}): ${err.message}`);
        }
      }),
      ...[fAlice, fBob, fCharlie, fDave, fEve].map((f) =>
        waitUntil(async () => (await fetchJSON(`${f.url}/call/participants`)).length >= 9, 35000, `${f.name} sees 9 call participants`)
      ),
    ]);
    logPass("Eve paired Fyne-Eve, closed Web, joined call on Fyne-Eve; all 9 peers remain in call.");

    // =========================================================================
    // 9. Chat & Avatar checks across all 9 active peers
    // =========================================================================
    logStep("8/12", "All 9 users write their names in chat & verify names + avatars...");
    const chatEntries = [
      { peer: alice, text: "Alice" },
      { peer: bob, text: "Bob" },
      { peer: charlie, text: "Charlie" },
      { peer: dave, text: "Dave" },
      { peer: fAlice, text: "Fyne-Alice" },
      { peer: fBob, text: "Fyne-Bob" },
      { peer: fCharlie, text: "Fyne-Charlie" },
      { peer: fDave, text: "Fyne-Dave" },
      { peer: fEve, text: "Eve" },
    ];
    for (const entry of chatEntries) {
      await sendChat(entry.peer, entry.text);
    }
    const allNames = chatEntries.map((e) => e.text);
    await Promise.all(active9.map((v) => assertSeesChatMessages(v, allNames)));

    // Verify Dave, Fyne-Dave, and Eve names + avatars on their respective chat messages
    await Promise.all(
      active9.map((v) =>
        Promise.all([
          assertSeesChatAuthorNameAndAvatar(v, "Dave", "Dave", daveAvatarHash),
          assertSeesChatAuthorNameAndAvatar(v, "Fyne-Dave", "Fyne-Dave", fDaveAvatarHash),
          assertSeesChatAuthorNameAndAvatar(v, "Eve", "Eve", eveAvatar1Hash),
        ])
      )
    );
    logPass("All 9 peers received every chat message and verified Dave, Fyne-Dave, and Eve names + avatars.");

    // =========================================================================
    // 10. Eve changes avatar & name to "NeoEve" on Fyne-Eve; Alice refreshes browser
    // =========================================================================
    logStep("9/12", "Eve changes name to NeoEve + new avatar; Alice refreshes browser & verifies catch-up + updated profile...");
    await postJSON(`${fEve.url}/account/profile`, { display_name: "NeoEve", status: "upgraded" });
    const neoEveAvRes = await postJSON(`${fEve.url}/account/avatar`, { color: "#ef4444" });
    const neoEveAvatarHash = neoEveAvRes.avatar_hash;
    if (!neoEveAvatarHash || neoEveAvatarHash === eveAvatar1Hash) {
      logFail(`Expected distinct NeoEve avatar hash (old=${eveAvatar1Hash}, new=${neoEveAvatarHash})`);
    }

    // Grab a fresh room invite from Bob before performing a full reload of Alice's browser
    const aliceRejoinHash = await bob.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    const aliceRejoinURL = `${SVELTE_URL}${aliceRejoinHash.startsWith("#") ? aliceRejoinHash : "#" + aliceRejoinHash}`;
    await alice.page.goto("about:blank");
    await alice.page.goto(aliceRejoinURL, { waitUntil: "domcontentloaded" });
    await alice.page.waitForFunction(
      () => window.cotillaApp?.wasmReady === true && window.cotillaApp?.inRoom === true,
      { polling: 250, timeout: 35000 }
    );

    // Alice should recover all 9 chat messages via catch-up sync
    await assertSeesChatMessages(alice, allNames);
    // Alice should see Dave & Fyne-Dave names + avatars, AND Eve's "Eve" message with NeoEve name + new avatar!
    await Promise.all([
      assertSeesChatAuthorNameAndAvatar(alice, "Dave", "Dave", daveAvatarHash),
      assertSeesChatAuthorNameAndAvatar(alice, "Fyne-Dave", "Fyne-Dave", fDaveAvatarHash),
      assertSeesChatAuthorNameAndAvatar(alice, "Eve", "NeoEve", neoEveAvatarHash),
    ]);
    // Also verify Alice's sidebar peer list shows Dave, Fyne-Dave, and NeoEve with avatars
    await alice.page.waitForFunction(
      () => {
        const aside = document.querySelector("aside");
        if (!aside) return false;
        const txt = aside.textContent || "";
        return txt.includes("Dave") && txt.includes("Fyne-Dave") && txt.includes("NeoEve");
      },
      { polling: 250, timeout: 25000 }
    );
    logPass("Alice refreshed, recovered all messages, and verified Dave, Fyne-Dave, and NeoEve (new name + avatar) in chat & peer list.");

    // =========================================================================
    // 11. Staggered hang-up every 5s; remaining peers stay on call & still see active shares
    // =========================================================================
    logStep("10/12", "Hanging up participants one by one every 5s while verifying remaining peers keep active call & shares...");
    // Keep Fyne-Charlie (sharing cam+screen) until the end so remaining peers continuously verify live video
    const hangupOrder = [dave, fDave, fEve, fAlice, fBob, bob, charlie, fCharlie];
    const stillInCall = new Set(hangupOrder); // Alice left call on reload above

    for (const leaving of hangupOrder) {
      if (leaving.type === "web") {
        await leaving.page.evaluate(() => window.cotillaApp.leaveVoiceCall());
      } else {
        await postJSON(`${leaving.url}/call/leave`, {});
      }
      stillInCall.delete(leaving);
      if (stillInCall.size > 0) {
        await new Promise((r) => setTimeout(r, 5000));
        // Verify all remaining peers are still joined and (while Fyne-Charlie is still in) still see Fyne-Charlie's cam+screen
        for (const rem of stillInCall) {
          if (rem.type === "web") {
            const joined = await rem.page.evaluate(() => window.cotillaApp.callJoined);
            if (!joined) logFail(`${rem.name} unexpectedly dropped from call after ${leaving.name} hung up`);
          } else {
            const st = await fetchJSON(`${rem.url}/status`);
            if (!st.call_joined) logFail(`${rem.name} unexpectedly dropped from call after ${leaving.name} hung up`);
          }
        }
        if (stillInCall.has(fCharlie)) {
          const watchers = [...stillInCall].filter((p) => p !== fCharlie);
          if (watchers.length > 0) {
            await assertAllSeeVideo(watchers, fCharlieAddrs, { cam: true, screen: true }, "Fyne-Charlie cam+screen after hangup");
          }
        }
      }
    }
    logPass("Staggered 5s hangups completed: departing peers never terminated the call or active video shares for remaining peers.");

    // =========================================================================
    // 12. Four 1:1 DM Dual-Video (Cam + Screen) Calls
    // =========================================================================
    logStep("11/12", "Testing 4 1:1 DM dual-video (cam+screen) calls (Web<->Native, Web<->Web, Native<->Native, Native<->Web)...");
    async function runDMDualVideoCall(peerA, peerB, label) {
      const aAddrs = await addrMap(peerA);
      const bAddrs = await addrMap(peerB);
      const bTransport = peerB.type === "web" ? bAddrs[1] : bAddrs[0];
      const aTransport = peerA.type === "web" ? aAddrs[1] : aAddrs[0];

      // A sends DM invite to B
      if (peerA.type === "web") {
        await peerA.page.evaluate((t) => window.cotillaApp.startDM(t), bTransport);
      } else {
        await postJSON(`${peerA.url}/dm/invite`, { target: bTransport });
      }

      // B accepts DM invite
      if (peerB.type === "web") {
        await peerB.page.waitForFunction(() => !!window.cotillaApp.pendingDMInvite, { polling: 250, timeout: 25000 });
        await peerB.page.evaluate(() => window.cotillaApp.respondDM(true));
      } else {
        const inv = await waitUntil(
          async () => {
            const list = await fetchJSON(`${peerB.url}/invites`);
            return list.find((i) => i.from === aTransport) || list[list.length - 1];
          },
          25000,
          `${peerB.name} receives DM invite from ${peerA.name}`
        );
        await postJSON(`${peerB.url}/dm/accept`, { invite_id: inv.invite_id, accept: true });
      }

      // Both join 1:1 DM call and enable webcam + screen share
      const joinAndShareDM = async (p, otherTransport) => {
        if (p.type === "web") {
          await p.page.evaluate(async (ot) => {
            await window.cotillaApp.joinDMCall(ot);
            await window.cotillaApp.toggleCam();
            await window.cotillaApp.toggleScreenShare();
          }, otherTransport);
        } else {
          await postJSON(`${p.url}/dm/call/join`, { peer: otherTransport, audio: true, video: true, screen: true });
        }
      };
      await Promise.all([joinAndShareDM(peerA, bTransport), joinAndShareDM(peerB, aTransport)]);

      // Both must see each other's webcam AND screen in two separate boxes
      await Promise.all([
        assertAllSeeVideo([peerA], [bTransport, ...bAddrs], { cam: true, screen: true }, `${peerB.name} DM cam+screen`),
        assertAllSeeVideo([peerB], [aTransport, ...aAddrs], { cam: true, screen: true }, `${peerA.name} DM cam+screen`),
      ]);

      // Hang up DM call cleanly
      for (const p of [peerA, peerB]) {
        if (p.type === "web") {
          await p.page.evaluate(() => window.cotillaApp.leaveVoiceCall());
        } else {
          await postJSON(`${p.url}/dm/call/leave`, {});
        }
      }
      logPass(`1:1 DM dual-video (cam+screen) verified: ${label}.`);
    }

    await runDMDualVideoCall(alice, fAlice, "Alice (Web) <-> Fyne-Alice (Native)");
    await runDMDualVideoCall(bob, charlie, "Bob (Web) <-> Charlie (Web)");
    await runDMDualVideoCall(fBob, fCharlie, "Fyne-Bob (Native) <-> Fyne-Charlie (Native)");
    await runDMDualVideoCall(fDave, dave, "Fyne-Dave (Native) <-> Dave (Web)");

    // =========================================================================
    // 13. Eve reopens Web client -> syncs NeoEve + new avatar -> sends "NeoEve"
    // =========================================================================
    logStep("12/12", "Eve reopens Web client, syncs NeoEve + new avatar, and sends 'NeoEve' to everyone...");
    const freshInvite5 = await alice.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    const freshURL5 = `${SVELTE_URL}${freshInvite5.startsWith("#") ? freshInvite5 : "#" + freshInvite5}`;
    eveWeb = await openWebPeer(ctxEve, freshURL5, "Eve-Web-Reopen", "#ef4444");

    // Wait for Eve's Web client to sync NeoEve name + new avatar from Fyne-Eve
    try {
      await eveWeb.page.waitForFunction(
        (expAvHash) => {
          const app = window.cotillaApp;
          return (
            app?.account?.localDisplayName === "NeoEve" &&
            app?.account?.activeAccount?.profile?.avatar_hash === expAvHash &&
            Boolean(app?.myAvatarUrl)
          );
        },
        { polling: 250, timeout: 35000 },
        neoEveAvatarHash
      );
    } catch (err) {
      const diag = await eveWeb.page.evaluate(() => {
        const app = window.cotillaApp;
        return {
          epoch: app?.activeEpoch || 0,
          roomID: app?.roomID || "",
          localDisplayName: app?.account?.localDisplayName || "",
          avatarHash: app?.account?.activeAccount?.profile?.avatar_hash || "",
          hasMyAvatarUrl: Boolean(app?.myAvatarUrl),
          peers: app?.client?.peers?.size || 0,
          direct: app?.client?.directPeers?.size || 0,
          overlay: app?.client?.overlayPeers?.size || 0,
        };
      }).catch(() => ({}));
      throw new Error(`Eve-Web-Reopen failed NeoEve sync (expAvHash=${neoEveAvatarHash}, diag=${JSON.stringify(diag)}): ${err.message}`);
    }

    // Eve sends "NeoEve" from the Web client
    await sendChat(eveWeb, "NeoEve");

    // Everyone else sees "NeoEve" from NeoEve with her latest avatar
    await Promise.all(
      [alice, bob, charlie, dave, fAlice, fBob, fCharlie, fDave, fEve].map((v) =>
        assertSeesChatAuthorNameAndAvatar(v, "NeoEve", "NeoEve", neoEveAvatarHash)
      )
    );
    logPass("Eve reopened Web, synced NeoEve + latest avatar, and everyone verified her 'NeoEve' message!");

    console.log(`\n${colorBold}${colorGreen}=== ALL 12 DUAL-VIDEO, AVATAR, PAIRING & 1:1 DM E2E SCENARIOS PASSED! ===${colorReset}\n`);
  } finally {
    await browser.close();
  }
}

runAVIdentityE2E().catch((err) => {
  logFail(err?.stack || err?.message || String(err));
});
