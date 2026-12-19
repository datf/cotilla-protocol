const puppeteer = require("puppeteer-core");
const http = require("http");

const SERVER_URL = process.env.SERVER_URL || "http://cotilla-signaling:8080";
const SVELTE_URL = process.env.SVELTE_URL || `${SERVER_URL}/svelte/`;
const SEEDER_URL = process.env.SEEDER_URL || "http://cotilla-seeder:8081";

const FYNE_PEERS = [
  { name: "A'", url: process.env.FYNE_A_URL || "http://cotilla-fyne-alice:8080" },
  { name: "B'", url: process.env.FYNE_B_URL || "http://cotilla-fyne-bob:8080" },
  { name: "C'", url: process.env.FYNE_C_URL || "http://cotilla-fyne-charlie:8080" },
  { name: "D'", url: process.env.FYNE_D_URL || "http://cotilla-fyne-dave:8080" },
  { name: "E'", url: process.env.FYNE_E_URL || "http://cotilla-fyne-eve:8080" },
  { name: "F'", url: process.env.FYNE_F_URL || "http://cotilla-fyne-frank:8080" },
];

const colorReset = "\x1b[0m";
const colorGreen = "\x1b[32m";
const colorCyan = "\x1b[36m";
const colorRed = "\x1b[31m";
const colorBold = "\x1b[1m";

function logStep(step, msg) {
  console.log(`\n${colorBold}${colorCyan}[${step}] ${msg}${colorReset}`);
}
function logPass(msg) {
  console.log(`   ${colorGreen}✓${colorReset} ${msg}`);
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
      `--unsafely-treat-insecure-origin-as-secure=${SERVER_URL}`,
      "--disable-background-timer-throttling",
      "--disable-backgrounding-occluded-windows",
      "--disable-renderer-backgrounding",
    ],
  });
}

function toInviteURL(hash) {
  return `${SVELTE_URL}${hash.startsWith("#") ? hash : "#" + hash}`;
}

async function openWebPeer(ctx, url, label) {
  const page = await ctx.newPage();
  const errors = [];
  page.on("pageerror", (err) => {
    const msg = err?.message || String(err);
    console.error(`[${label} PageError] ${msg}`);
    errors.push(msg);
  });
  page.on("console", (msg) => {
    if (msg.type() === "error") {
      console.log(`[${label} error] ${msg.text()}`);
    }
  });
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(
    () =>
      window.__COTILLA_BOOTSTRAP__?.manifest?.app_id === "cotilla-svelte" &&
      window.cotillaApp?.wasmReady === true &&
      document.getElementById("app") !== null,
    { polling: 250, timeout: 45000 }
  );
  await new Promise((r) => setTimeout(r, 250));
  return { name: label, type: "web", page, ctx, errors };
}

async function getInviteHash(peer) {
  if (peer.type === "web") {
    return peer.page.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
  }
  const res = await fetchJSON(`${peer.url}/invite-link`);
  return res.invite_link;
}

async function waitForInRoom(peer, minEpoch = 1, timeoutMs = 45000) {
  if (peer.type === "web") {
    await peer.page.waitForFunction(
      (ep) => window.cotillaApp?.inRoom === true && (window.cotillaApp?.activeEpoch || 0) >= ep,
      { polling: 250, timeout: timeoutMs },
      minEpoch
    );
  } else {
    await waitUntil(
      async () => {
        const st = await fetchJSON(`${peer.url}/status`);
        return st.room_id && (st.active_epoch || 0) >= minEpoch;
      },
      timeoutMs,
      `${peer.name} in room with epoch >= ${minEpoch}`
    );
  }
}

async function sendChat(peer, text) {
  if (peer.type === "web") {
    const ok = await peer.page.evaluate((t) => window.cotillaApp.sendMessage(t), text);
    if (!ok) throw new Error(`${peer.name} sendMessage("${text}") failed`);
  } else {
    await postJSON(`${peer.url}/send`, { text });
  }
}

async function getChatMessages(peer) {
  if (peer.type === "web") {
    return peer.page.evaluate(() =>
      (window.cotillaApp?.messages?.get("main") || []).map((m) => ({
        id: m.id,
        text: m.text,
        author: m.author,
      }))
    );
  }
  const msgs = await fetchJSON(`${peer.url}/messages`);
  return msgs.map((m) => ({ id: m.id, text: m.text, author: m.author }));
}

// Snapshot existing message IDs on each viewer so subsequent checks verify NEW messages.
async function snapshotMessageIDs(viewers) {
  const map = new Map();
  await Promise.all(
    viewers.map(async (v) => {
      const msgs = await getChatMessages(v);
      map.set(v.name, new Set(msgs.map((m) => m.id)));
    })
  );
  return map;
}

async function assertAllSeeNewMessages(viewers, expectedTexts, baselineMap, timeoutMs = 45000) {
  await Promise.all(
    viewers.map(async (v) => {
      const seenBefore = baselineMap ? baselineMap.get(v.name) || new Set() : new Set();
      try {
        await waitUntil(
          async () => {
            const msgs = await getChatMessages(v);
            const freshTexts = new Set(msgs.filter((m) => !seenBefore.has(m.id)).map((m) => m.text));
            return expectedTexts.every((t) => freshTexts.has(t));
          },
          timeoutMs,
          `${v.name} receives new messages [${expectedTexts.join(", ")}]`
        );
      } catch (err) {
        const msgs = await getChatMessages(v).catch(() => []);
        const fresh = msgs.filter((m) => !seenBefore.has(m.id)).map((m) => m.text);
        const missing = expectedTexts.filter((t) => !fresh.includes(t));
        const diag =
          v.type === "web"
            ? await v.page
                .evaluate(() => ({
                  inRoom: window.cotillaApp?.inRoom,
                  epoch: window.cotillaApp?.activeEpoch,
                  peers: window.cotillaApp?.peers?.size || 0,
                  directPeers: window.cotillaApp?.directPeers?.size || 0,
                }))
                .catch(() => ({}))
            : await fetchJSON(`${v.url}/status`).catch(() => ({}));
        throw new Error(
          `${v.name} missing [${missing.join(", ")}] (got fresh=[${fresh.join(", ")}], diag=${JSON.stringify(diag)}): ${err.message}`
        );
      }
    })
  );
}

async function closeClient(peer) {
  if (peer.type === "web") {
    // Gracefully leave + shut down WASM/WebRTC cleanly (like Fyne /room/leave), then navigate
    // to about:blank while keeping tab sessionStorage + context IndexedDB.
    await peer.page.evaluate(() => {
      try {
        window.cotillaApp?.leaveRoom?.(false);
      } catch {}
      try {
        window.cotilla?.shutdown?.();
      } catch {}
    });
    await new Promise((r) => setTimeout(r, 200));
    await peer.page.goto("about:blank");
  } else {
    await postJSON(`${peer.url}/room/leave`, {});
  }
}

async function reopenViaRecentLink(peer) {
  if (peer.type === "web") {
    await peer.page.goto(SVELTE_URL, { waitUntil: "domcontentloaded" });
    await peer.page.waitForFunction(
      () =>
        window.__COTILLA_BOOTSTRAP__?.manifest?.app_id === "cotilla-svelte" &&
        window.cotillaApp?.wasmReady === true &&
        document.getElementById("app") !== null,
      { polling: 250, timeout: 45000 }
    );
    await peer.page.waitForFunction(
      () => (window.cotillaApp?.recentRooms?.length || 0) > 0,
      { polling: 250, timeout: 25000 }
    );
    const clicked = await peer.page.evaluate(() => {
      const btn = Array.from(document.querySelectorAll("button")).find((b) =>
        (b.textContent || "").includes("Rejoin")
      );
      if (btn) {
        btn.click();
        return true;
      }
      return false;
    });
    if (!clicked) {
      await peer.page.evaluate(async () => {
        const recent = window.cotillaApp.recentRooms[0];
        if (!recent?.link) throw new Error("No recent room link available");
        await window.cotillaApp.joinRoomFromHash(recent.link);
      });
    }
    await waitForInRoom(peer, 1, 45000);
  } else {
    await postJSON(`${peer.url}/room/join-recent`, {});
    await waitForInRoom(peer, 1, 45000);
  }
}

async function runChatMeshE2E() {
  console.log(`\n${colorBold}${colorCyan}=== Cotilla 12-Peer Mixed Chat Mesh (No Calls), Pairing & Recent-Link Rejoin E2E Suite ===${colorReset}`);
  await waitForSeederReady();
  const browser = await launchChromium();

  try {
    // Reset all 6 Fyne containers with fresh identities
    for (const f of FYNE_PEERS) {
      await postJSON(`${f.url}/reset`, { new_identity: true });
    }
    const [fA, fB, fC, fD, fE, fF] = FYNE_PEERS.map((f) => ({ ...f, type: "fyne" }));

    // =========================================================================
    // 1. A invites B, B invites C, D joins with B's invite too.
    //    A invites A' and B', B' invites C', D' joins with the invite from A.
    // =========================================================================
    logStep("1/10", "Building 8-peer mixed mesh via chained invites (A->B->C,D and A->A',B',D'; B'->C')...");
    const ctxA = await browser.createBrowserContext();
    const ctxB = await browser.createBrowserContext();
    const ctxC = await browser.createBrowserContext();
    const ctxD = await browser.createBrowserContext();
    const ctxE = await browser.createBrowserContext();
    const ctxF = await browser.createBrowserContext();

    const wA = await openWebPeer(ctxA, SVELTE_URL, "A");
    await wA.page.evaluate(() => window.cotillaApp.createRoom());
    await waitForInRoom(wA, 1);

    // A invites B
    const inviteFromA = await getInviteHash(wA);
    const wB = await openWebPeer(ctxB, toInviteURL(inviteFromA), "B");
    await waitForInRoom(wB, 2);

    // B invites C, D joins with B's invite too
    const inviteFromB = await getInviteHash(wB);
    const [wC, wD] = await Promise.all([
      openWebPeer(ctxC, toInviteURL(inviteFromB), "C"),
      openWebPeer(ctxD, toInviteURL(inviteFromB), "D"),
    ]);
    await Promise.all([waitForInRoom(wC, 3), waitForInRoom(wD, 4)]);

    // A invites A' and B'
    await Promise.all([
      postJSON(`${fA.url}/room/join`, { link: inviteFromA }),
      postJSON(`${fB.url}/room/join`, { link: inviteFromA }),
    ]);
    await Promise.all([waitForInRoom(fA, 5), waitForInRoom(fB, 6)]);

    // B' invites C', D' joins with the invite from A
    const inviteFromFB = await getInviteHash(fB);
    await Promise.all([
      postJSON(`${fC.url}/room/join`, { link: inviteFromFB }),
      postJSON(`${fD.url}/room/join`, { link: inviteFromA }),
    ]);

    const initial8 = [wA, wB, wC, wD, fA, fB, fC, fD];
    await Promise.all(initial8.map((p) => waitForInRoom(p, 8, 45000)));
    logPass("All 8 initial peers (A, B, C, D, A', B', C', D') converged at epoch >= 8.");

    // =========================================================================
    // 2. All 8 message their name in the chat
    // =========================================================================
    logStep("2/10", "All 8 initial peers message their name in chat...");
    const base2 = await snapshotMessageIDs(initial8);
    for (const p of initial8) {
      await sendChat(p, p.name);
    }
    await assertAllSeeNewMessages(
      initial8,
      initial8.map((p) => p.name),
      base2
    );
    logPass("All 8 peers see each other's names in chat.");

    // =========================================================================
    // 3. A and A' claim their profiles
    // =========================================================================
    logStep("3/10", "A (Web) and A' (Native) claim their profiles...");
    await Promise.all([
      wA.page.evaluate(async () => {
        await window.cotillaApp.claimCurrentSession("A-Web", "A");
      }),
      postJSON(`${fA.url}/account/claim`, { device_label: "A-Native", display_name: "A'" }),
    ]);
    logPass("A and A' claimed their accounts.");

    // =========================================================================
    // 4. E joins with a link from D', claims her profile and syncs E' (Native).
    //    E' messages "E'" -> Everyone can see "E'" in the channel.
    // =========================================================================
    logStep("4/10", "E joins via D' invite, claims profile, pairs E' (Native), and E' messages \"E'\"...");
    const inviteFromFD = await getInviteHash(fD);
    const wE = await openWebPeer(ctxE, toInviteURL(inviteFromFD), "E");
    await waitForInRoom(wE, 9, 45000);

    await wE.page.evaluate(async () => {
      await window.cotillaApp.claimCurrentSession("E-Web", "E");
    });

    const pairInviteE = await wE.page.evaluate(() => window.cotillaApp.createPairingInvite());
    await postJSON(`${fE.url}/account/pair-join`, { uri: pairInviteE.uri, device_label: "E-Native" });
    await wE.page.waitForFunction(() => !!window.cotillaApp.account.pendingPairingRequest?.token, {
      polling: 250,
      timeout: 30000,
    });
    await wE.page.evaluate(async () => {
      const tok = window.cotillaApp.account.pendingPairingRequest.token;
      await window.cotillaApp.approvePairingRequest(tok);
    });
    await waitUntil(
      async () => {
        const st = await fetchJSON(`${fE.url}/account/status`);
        const recents = await fetchJSON(`${fE.url}/room/recent`);
        return st.active_account_id && st.display_name === "E" && Array.isArray(recents) && recents.length > 0;
      },
      35000,
      "E' completes pairing and hydrates synced room"
    );

    // E' joins the synced room via recent/saved room credentials (no invite!)
    await postJSON(`${fE.url}/room/join-recent`, {});
    const active10 = [...initial8, wE, fE];
    await Promise.all(active10.map((p) => waitForInRoom(p, 10, 45000)));

    const base4 = await snapshotMessageIDs(active10);
    await sendChat(fE, "E'");
    await assertAllSeeNewMessages(active10, ["E'"], base4);
    logPass("E joined via D', paired E', and everyone saw \"E'\" in the channel.");

    // =========================================================================
    // 5. A, B, C, D, A', B', C', D' message their name again -> everyone sees
    // =========================================================================
    logStep("5/10", "A, B, C, D, A', B', C', D' message their names again...");
    const base5 = await snapshotMessageIDs(active10);
    for (const p of initial8) {
      await sendChat(p, p.name);
    }
    await assertAllSeeNewMessages(
      active10,
      initial8.map((p) => p.name),
      base5
    );
    logPass("All 10 active peers see all 8 new name messages.");

    // =========================================================================
    // 6. F' joins with a link from D, claims his profile and syncs F (Web).
    //    F messages "F" -> Everyone can see "F" in the channel.
    // =========================================================================
    logStep("6/10", "F' joins via D invite, claims profile, pairs F (Web), and F messages \"F\"...");
    const inviteFromD = await getInviteHash(wD);
    await postJSON(`${fF.url}/room/join`, { link: inviteFromD });
    await waitForInRoom(fF, 11, 45000);

    await postJSON(`${fF.url}/account/claim`, { device_label: "F-Native", display_name: "F'" });
    const pairInviteF = await postJSON(`${fF.url}/account/pair-create`, {});
    if (!pairInviteF?.uri) {
      throw new Error(`F' pair-create failed: ${JSON.stringify(pairInviteF)}`);
    }

    // F opens Web welcome screen (no room invite!) and pairs with F'
    const wF = await openWebPeer(ctxF, SVELTE_URL, "F");
    await wF.page.evaluate((uri) => window.cotillaApp.joinWithPairingInvite(uri, "F-Web"), pairInviteF.uri);

    const pendingF = await waitUntil(
      async () => {
        const st = await fetchJSON(`${fF.url}/account/status`);
        return st.pending_pairing?.token ? st.pending_pairing : null;
      },
      30000,
      "F' receives pairing request from F"
    );
    await postJSON(`${fF.url}/account/pair-approve`, { token: pendingF.token });

    // Wait for F (Web) to complete pairing and receive F's saved room
    const fSyncedRoom = await waitUntil(
      async () =>
        wF.page.evaluate(() => {
          const acct = window.cotillaApp?.account?.activeAccount;
          const rooms = Object.values(acct?.saved_rooms || {}).filter(
            (r) => r && r.room_id && r.bootstrap_key && !(r.removed_at && r.removed_at >= (r.joined_at || 0))
          );
          return rooms.length > 0
            ? { room_id: String(rooms[0].room_id), bootstrap_key: String(rooms[0].bootstrap_key) }
            : null;
        }),
      35000,
      "F completes pairing and receives synced saved_rooms"
    );

    // F enters the synced room using its synced room_id + bootstrap_key (no invite!)
    await wF.page.evaluate(async (r) => {
      const hash = `#room=${encodeURIComponent(r.room_id)}&key=${encodeURIComponent(r.bootstrap_key)}`;
      await window.cotillaApp.joinRoomFromHash(hash);
    }, fSyncedRoom);

    const all12 = [...active10, fF, wF];
    await Promise.all(all12.map((p) => waitForInRoom(p, 12, 45000)));

    const base6 = await snapshotMessageIDs(all12);
    await sendChat(wF, "F");
    await assertAllSeeNewMessages(all12, ["F"], base6);
    logPass("F' joined via D, paired F (Web), and all 12 peers saw \"F\" in the channel.");

    // =========================================================================
    // 7. A, B, C, D, A', B', C', D', E' message their name again -> everyone sees
    // =========================================================================
    logStep("7/10", "A, B, C, D, A', B', C', D', E' message their names again...");
    const senders7 = [wA, wB, wC, wD, fA, fB, fC, fD, fE];
    const base7 = await snapshotMessageIDs(all12);
    for (const p of senders7) {
      await sendChat(p, p.name);
    }
    await assertAllSeeNewMessages(
      all12,
      senders7.map((p) => p.name),
      base7
    );
    logPass("All 12 peers see all 9 new name messages.");

    // =========================================================================
    // 8. A, B', C, C', E' and F close their client.
    //    Remaining (B, D, E, A', D', F') message "<NAME> here!" -> all remaining see.
    // =========================================================================
    logStep("8/10", "A, B', C, C', E', F close; remaining 6 send \"<NAME> here!\"...");
    const closing6 = [wA, fB, wC, fC, fE, wF];
    const remaining6 = [wB, wD, wE, fA, fD, fF];
    await Promise.all(closing6.map((p) => closeClient(p)));
    await new Promise((r) => setTimeout(r, 1500));

    const base8 = await snapshotMessageIDs(remaining6);
    const hereMsgs = remaining6.map((p) => `${p.name} here!`);
    for (const p of remaining6) {
      await sendChat(p, `${p.name} here!`);
    }
    await assertAllSeeNewMessages(remaining6, hereMsgs, base8);
    logPass("All 6 remaining peers (B, D, E, A', D', F') see each other's \"<NAME> here!\" messages.");

    // =========================================================================
    // 9. A, B', E' and F reopen via recent link (not an invite).
    //    Everyone active (10) sends "<NAME> again!" -> all 10 see all 10 (C & C' absent).
    // =========================================================================
    logStep("9/10", "A, B', E', F reopen via recent link (no invite); all 10 active send \"<NAME> again!\"...");
    const rejoining4 = [wA, fB, fE, wF];
    try {
      await Promise.all(rejoining4.map((p) => reopenViaRecentLink(p)));
    } catch (err) {
      const active10Diag = await Promise.all(
        [...remaining6, ...rejoining4].map(async (p) => {
          if (p.type === "web") {
            const d = await p.page
              .evaluate(() => ({
                inRoom: window.cotillaApp?.inRoom,
                epoch: window.cotillaApp?.activeEpoch,
                peers: window.cotillaApp?.peers?.size || 0,
                direct: window.cotillaApp?.directPeers?.size || 0,
                connPeers: (() => {
                  try {
                    const r = JSON.parse(window.cotilla?.connectedPeers?.() || "[]");
                    return Array.isArray(r) ? r.map((x) => String(x).slice(0, 8)) : r;
                  } catch {
                    return [];
                  }
                })(),
                addr: (window.cotillaApp?.me?.address || "").slice(0, 8),
                sess: (window.cotilla?.channelSessionAddress?.(window.cotillaApp?.roomID || "") || "").slice(0, 8),
              }))
              .catch((e) => ({ err: e.message }));
            return { name: p.name, ...d };
          }
          const st = await fetchJSON(`${p.url}/status`).catch((e) => ({ err: e.message }));
          return {
            name: p.name,
            inRoom: st.in_room,
            epoch: st.active_epoch,
            peers: st.peer_count,
            direct: st.direct_peers?.length || 0,
            addr: (st.address || "").slice(0, 8),
          };
        })
      );
      console.error("Step 9 rejoin diag:", JSON.stringify(active10Diag, null, 2));
      throw err;
    }

    const activeAfterRejoin10 = [...remaining6, ...rejoining4];
    // Give mesh a moment to settle after 4 simultaneous rejoins
    await new Promise((r) => setTimeout(r, 2000));

    const base9 = await snapshotMessageIDs(activeAfterRejoin10);
    const again10Msgs = activeAfterRejoin10.map((p) => `${p.name} again!`);
    for (const p of activeAfterRejoin10) {
      await sendChat(p, `${p.name} again!`);
    }
    await assertAllSeeNewMessages(activeAfterRejoin10, again10Msgs, base9, 50000);

    // Explicitly check C and C' have NOT sent "again!" yet
    for (const v of activeAfterRejoin10) {
      const msgs = await getChatMessages(v);
      const texts = new Set(msgs.map((m) => m.text));
      if (texts.has("C again!") || texts.has("C' again!")) {
        logFail(`${v.name} unexpectedly saw C/C' "again!" before C and C' rejoined`);
      }
    }
    logPass("All 10 active peers see each other's \"<NAME> again!\" messages (C & C' not back yet).");

    // =========================================================================
    // 10. C and C' reopen via recent link (not an invite).
    //     All 12 send "<NAME> again!" -> all 12 see all 12 names.
    // =========================================================================
    logStep("10/10", "C and C' reopen via recent link (no invite); all 12 send \"<NAME> again!\"...");
    await Promise.all([reopenViaRecentLink(wC), reopenViaRecentLink(fC)]);
    await new Promise((r) => setTimeout(r, 2000));

    const base10 = await snapshotMessageIDs(all12);
    const again12Msgs = all12.map((p) => `${p.name} again!`);
    for (const p of all12) {
      await sendChat(p, `${p.name} again!`);
    }
    await assertAllSeeNewMessages(all12, again12Msgs, base10, 50000);
    logPass("All 12 peers (including C and C') see every \"<NAME> again!\" message!");

    console.log(`\n${colorBold}${colorGreen}ALL 10 STEPS PASSED: 12-Peer Mixed Chat Mesh, Pairing & Recent-Link Rejoin E2E Suite!${colorReset}\n`);
  } finally {
    await browser.close();
  }
}

runChatMeshE2E().catch((err) => {
  console.error(`\n${colorRed}✗ ${err?.stack || err}${colorReset}`);
  process.exit(1);
});
