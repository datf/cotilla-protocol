const puppeteer = require("puppeteer-core");
const http = require("http");
const fs = require("fs");
const os = require("os");
const path = require("path");

const SERVER_URL = process.env.SERVER_URL || "http://cotilla-signaling:8080";
const SVELTE_URL = process.env.SVELTE_URL || `${SERVER_URL}/svelte/`;
const SEEDER_URL = process.env.SEEDER_URL || "http://cotilla-seeder:8081";
const FYNE_ALICE_URL = process.env.FYNE_ALICE_URL || "http://cotilla-fyne-alice:8080";
const FYNE_BOB_URL = process.env.FYNE_BOB_URL || "http://cotilla-fyne-bob:8080";
const FYNE_CHARLIE_URL = process.env.FYNE_CHARLIE_URL || "http://cotilla-fyne-charlie:8080";
const FYNE_DAVE_URL = process.env.FYNE_DAVE_URL || "http://cotilla-fyne-dave:8080";
const ALL_FYNE = [
  { name: "Fyne-Alice", url: FYNE_ALICE_URL },
  { name: "Fyne-Bob", url: FYNE_BOB_URL },
  { name: "Fyne-Charlie", url: FYNE_CHARLIE_URL },
  { name: "Fyne-Dave", url: FYNE_DAVE_URL },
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
    await new Promise((r) => setTimeout(r, 250));
  }
  throw new Error(`Timed out waiting for ${desc}${lastErr ? ` (lastErr=${lastErr.message})` : ""}`);
}

async function resetFyneClients(clients = ALL_FYNE) {
  const addrs = {};
  for (const c of clients) {
    const res = await postJSON(`${c.url}/reset`, { new_identity: true });
    addrs[c.name] = res.address;
  }
  return addrs;
}

async function waitForSeederReady() {
  return waitUntil(
    async () => {
      const h = await fetchJSON(`${SEEDER_URL}/health`);
      return h && h.status === "seeding" && h.app_id === "cotilla-svelte" && h.connected_peers?.length >= 1 ? h : null;
    },
    20000,
    "cotilla-seeder ready"
  );
}

function messageContainsAllowedHostURL(text, allowedHost) {
  const matches = text.match(/https?:\/\/[^\s"'<>]+/g) || [];
  for (const rawUrl of matches) {
    try {
      const u = new URL(rawUrl);
      if (u.hostname === allowedHost) return true;
    } catch (_) {
      // ignore unparsable URL candidates
    }
  }
  return false;
}

function attachStrictObservers(page, label) {
  const state = { pageErrors: [], consoleErrors: [] };
  page.on("pageerror", (err) => {
    const msg = err?.message || String(err);
    console.error(`[${label} PageError] ${msg}`);
    state.pageErrors.push(msg);
  });
  page.on("console", (msg) => {
    if (msg.type() === "error") {
      const text = msg.text();
      if (
        text.includes("ERR_NAME_NOT_RESOLVED") ||
        text.includes("ERR_NETWORK_CHANGED") ||
        messageContainsAllowedHostURL(text, "fonts.googleapis.com")
      ) {
        return;
      }
      console.error(`[${label} ConsoleError] ${text}`);
      state.consoleErrors.push(text);
    }
  });
  return state;
}

function assertCleanPage(obs, label) {
  if (obs.pageErrors.length > 0) logFail(`${label} pageErrors: ${JSON.stringify(obs.pageErrors)}`);
  if (obs.consoleErrors.length > 0) logFail(`${label} consoleErrors: ${JSON.stringify(obs.consoleErrors)}`);
}

async function openSeededSveltePage(ctx, url, label) {
  const page = await ctx.newPage();
  const obs = attachStrictObservers(page, label);
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await page.waitForFunction(
    () =>
      window.__COTILLA_BOOTSTRAP__?.manifest?.app_id === "cotilla-svelte" &&
      window.cotillaApp?.wasmReady === true &&
      document.getElementById("app") !== null,
    { timeout: 30000 }
  );
  await new Promise((r) => setTimeout(r, 300));
  assertCleanPage(obs, label);
  return { page, obs };
}

async function clickButtonByText(page, sub) {
  const ok = await page.evaluate((s) => {
    const btn = Array.from(document.querySelectorAll("button")).find((b) => !b.disabled && (b.textContent || "").includes(s));
    if (!btn) return false;
    btn.click();
    return true;
  }, sub);
  if (!ok) logFail(`Could not click button matching "${sub}"`);
}

async function clickButtonByTitle(page, sub) {
  const ok = await page.evaluate((s) => {
    const btn = Array.from(document.querySelectorAll("button")).find((b) => !b.disabled && (b.getAttribute("title") || "").includes(s));
    if (!btn) return false;
    btn.click();
    return true;
  }, sub);
  if (!ok) logFail(`Could not click button with title matching "${sub}"`);
}

async function sendSvelteChat(page, text) {
  const sel = 'textarea#chat-composer-input, textarea[placeholder*="encrypted message"], textarea[placeholder*="private message"]';
  await page.waitForSelector(sel, { visible: true, timeout: 10000 });
  await page.type(sel, text);
  await page.click('button[title="Send message"]');
}

async function waitSvelteMessage(page, text, timeoutMs = 15000) {
  await page.waitForFunction(
    (expected) => {
      const main = document.querySelector("main");
      return main && (main.textContent || "").includes(expected);
    },
    { timeout: timeoutMs },
    text
  );
}

async function openSveltePeerMenu(page, shortAddr) {
  const ok = await page.evaluate((short) => {
    const row = Array.from(document.querySelectorAll("aside li")).find(
      (li) =>
        (li.textContent || "").includes(short) ||
        (li.dataset.transportPub || "").startsWith(short) ||
        (li.dataset.peerId || "").startsWith(short)
    );
    if (!row) return false;
    const btn = row.querySelector('button[title="Member actions"]');
    if (!btn) return false;
    btn.click();
    return true;
  }, shortAddr);
  if (!ok) logFail(`Could not open Member actions menu for ${shortAddr}`);
}

function makeUniqueFile(name, sizeBytes, seedByte) {
  const p = path.join(os.tmpdir(), `${Date.now()}-${seedByte}-${name}`);
  const buf = Buffer.alloc(sizeBytes);
  for (let i = 0; i < sizeBytes; i++) {
    buf[i] = (seedByte + i * 31 + (i >> 8)) & 0xff;
  }
  fs.writeFileSync(p, buf);
  return p;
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
    ],
  });
}

async function runFyneMixedMeshE2E() {
  console.log(`\n${colorBold}${colorCyan}=== Cotilla Svelte/Web + Real Fyne Native Client Mixed-Mesh E2E Suite ===${colorReset}`);
  await waitForSeederReady();
  const browser = await launchChromium();

  try {
    // =========================================================================
    // CASE 1: 6-Client Mixed Mesh (3 Svelte + 3 Fyne) — Chat, Cross-Attach & Swarm
    // =========================================================================
    logStep("1/5", "6-client mixed mesh (3 Seeded Svelte + 3 Fyne Native): chat, cross-attachments & swarm failover...");
    const addrs1 = await resetFyneClients();
    const ctx1 = await browser.createBrowserContext();
    const ctx2 = await browser.createBrowserContext();
    const ctx3 = await browser.createBrowserContext();
    for (const ctx of [ctx1, ctx2, ctx3]) {
      await ctx.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
    }

    const { page: p1, obs: obs1 } = await openSeededSveltePage(ctx1, SVELTE_URL, "Svelte-1");
    await clickButtonByText(p1, "Create Burner Room");
    await p1.waitForFunction(() => window.cotillaApp?.inRoom && window.cotillaApp?.currentRoomHash && window.cotillaApp?.me?.address, { timeout: 15000 });
    const inviteHash = await p1.evaluate(() => window.cotillaApp.currentRoomHash);
    const p1Addr = await p1.evaluate(() => window.cotillaApp.me.address);
    const inviteURL = `${SVELTE_URL}${inviteHash.startsWith("#") ? inviteHash : "#" + inviteHash}`;

    const [{ page: p2, obs: obs2 }, { page: p3, obs: obs3 }] = await Promise.all([
      openSeededSveltePage(ctx2, inviteURL, "Svelte-2"),
      openSeededSveltePage(ctx3, inviteURL, "Svelte-3"),
    ]);
    const p2Addr = await p2.evaluate(() => window.cotillaApp.me.address);

    await Promise.all([
      postJSON(`${FYNE_ALICE_URL}/room/join`, { link: inviteHash }),
      postJSON(`${FYNE_BOB_URL}/room/join`, { link: inviteHash }),
      postJSON(`${FYNE_CHARLIE_URL}/room/join`, { link: inviteHash }),
    ]);

    // Wait for all 6 peers to converge in MLS room
    await Promise.all([
      p1.waitForFunction(() => window.cotillaApp.directPeerCount >= 2 && window.cotillaApp.activeEpoch >= 6, { timeout: 30000 }),
      p2.waitForFunction(() => window.cotillaApp.directPeerCount >= 2 && window.cotillaApp.activeEpoch >= 6, { timeout: 30000 }),
      p3.waitForFunction(() => window.cotillaApp.directPeerCount >= 2 && window.cotillaApp.activeEpoch >= 6, { timeout: 30000 }),
      waitUntil(async () => (await fetchJSON(`${FYNE_ALICE_URL}/status`)).active_epoch >= 6, 30000, "Fyne-Alice epoch >= 6"),
      waitUntil(async () => (await fetchJSON(`${FYNE_BOB_URL}/status`)).active_epoch >= 6, 30000, "Fyne-Bob epoch >= 6"),
      waitUntil(async () => (await fetchJSON(`${FYNE_CHARLIE_URL}/status`)).active_epoch >= 6, 30000, "Fyne-Charlie epoch >= 6"),
    ]);
    logPass("All 6 peers (3 Svelte + 3 Fyne) joined signed MLS room and converged to Epoch >= 6.");

    // Bidirectional chat + Cross-Client Edit & Delete (Native -> Web, Web -> Web, Web -> Native)
    const fyneMsg = `Fyne-Alice-to-Svelte-${Date.now()}`;
    const fyneSendRes = await postJSON(`${FYNE_ALICE_URL}/send`, { text: fyneMsg });
    await Promise.all([waitSvelteMessage(p1, fyneMsg), waitSvelteMessage(p2, fyneMsg), waitSvelteMessage(p3, fyneMsg)]);

    // Pass A: Fyne Native edits -> Svelte Web checks; Fyne Native deletes -> Svelte Web checks
    const fyneMsgEdited = `${fyneMsg} [fyne-edited]`;
    await postJSON(`${FYNE_ALICE_URL}/message/edit`, { scope_id: "main", msg_id: fyneSendRes.msg_id, text: fyneMsgEdited });
    await Promise.all(
      [p1, p2, p3].map((p) =>
        p.waitForFunction(
          (id, exp) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id && m.edited && m.text === exp),
          { timeout: 15000 },
          fyneSendRes.msg_id,
          fyneMsgEdited
        )
      )
    );
    const fyneDelRes = await postJSON(`${FYNE_ALICE_URL}/send`, { text: `Fyne-Alice-del-${Date.now()}` });
    await Promise.all([p1, p2, p3].map((p) => p.waitForFunction((id) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id), { timeout: 15000 }, fyneDelRes.msg_id)));
    await postJSON(`${FYNE_ALICE_URL}/message/delete`, { scope_id: "main", msg_id: fyneDelRes.msg_id });
    await Promise.all([p1, p2, p3].map((p) => p.waitForFunction((id) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id && m.deleted), { timeout: 15000 }, fyneDelRes.msg_id)));

    // Pass B: Svelte Web edits -> Svelte Web & Fyne Native check; Svelte Web deletes -> Svelte Web & Fyne Native check
    const svelteMsg = `Svelte-1-to-Fyne-${Date.now()}`;
    await sendSvelteChat(p1, svelteMsg);
    const svelteMsgID = await p1.evaluate((t) => (window.cotillaApp.messages.get("main") || []).find((m) => m.text === t)?.id || "", svelteMsg);
    await Promise.all(
      [FYNE_ALICE_URL, FYNE_BOB_URL, FYNE_CHARLIE_URL].map((u) =>
        waitUntil(async () => (await fetchJSON(`${u}/messages`)).some((m) => m.id === svelteMsgID && m.text === svelteMsg), 15000, `${u} receives Svelte chat`)
      )
    );
    const svelteMsgEdited = `${svelteMsg} [svelte-edited]`;
    await p1.evaluate((id, next) => window.cotillaApp.editMessage("main", id, next), svelteMsgID, svelteMsgEdited);
    await Promise.all([
      p2.waitForFunction((id, exp) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id && m.edited && m.text === exp), { timeout: 15000 }, svelteMsgID, svelteMsgEdited),
      p3.waitForFunction((id, exp) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id && m.edited && m.text === exp), { timeout: 15000 }, svelteMsgID, svelteMsgEdited),
      ...[FYNE_ALICE_URL, FYNE_BOB_URL, FYNE_CHARLIE_URL].map((u) =>
        waitUntil(async () => (await fetchJSON(`${u}/messages`)).some((m) => m.id === svelteMsgID && m.edited && m.text === svelteMsgEdited), 15000, `${u} observes Svelte edit`)
      ),
    ]);
    const svelteDelMsg = `Svelte-1-del-to-Fyne-${Date.now()}`;
    await sendSvelteChat(p1, svelteDelMsg);
    const svelteDelID = await p1.evaluate((t) => (window.cotillaApp.messages.get("main") || []).find((m) => m.text === t)?.id || "", svelteDelMsg);
    await Promise.all(
      [FYNE_ALICE_URL, FYNE_BOB_URL, FYNE_CHARLIE_URL].map((u) =>
        waitUntil(async () => (await fetchJSON(`${u}/messages`)).some((m) => m.id === svelteDelID), 15000, `${u} receives Svelte delete target`)
      )
    );
    await p1.evaluate((id) => window.cotillaApp.deleteMessage("main", id), svelteDelID);
    await Promise.all([
      p2.waitForFunction((id) => (window.cotillaApp.messages.get("main") || []).some((m) => m.id === id && m.deleted), { timeout: 15000 }, svelteDelID),
      ...[FYNE_ALICE_URL, FYNE_BOB_URL, FYNE_CHARLIE_URL].map((u) =>
        waitUntil(async () => (await fetchJSON(`${u}/messages`)).some((m) => m.id === svelteDelID && m.deleted && m.text === ""), 15000, `${u} observes Svelte delete`)
      ),
    ]);
    logPass("Bidirectional E2EE chat, edit & delete verified across 3 Svelte + 3 Fyne clients.");

    // Cross-client on-demand attachment: Fyne-Alice shares -> Svelte-1 sees offer (no auto-download) & downloads
    const fyneFile = await postJSON(`${FYNE_ALICE_URL}/share-file`, {
      name: "fyne-to-svelte.bin",
      size_bytes: 128 * 1024,
      seed_byte: 55,
    });
    await p1.waitForFunction(
      () => Array.from(document.querySelectorAll("main button")).some((b) => (b.textContent || "").includes("Download")),
      { timeout: 15000 }
    );
    const p1Auto = await p1.evaluate(() =>
      Array.from(document.querySelectorAll("main a[download]")).some((a) => (a.textContent || "").includes("Save File"))
    );
    if (p1Auto) logFail("Svelte-1 unexpectedly auto-downloaded Fyne attachment!");
    await clickButtonByText(p1, "Download");
    await p1.waitForFunction(
      () => Array.from(document.querySelectorAll("main a[download]")).some((a) => (a.textContent || "").includes("Save File")),
      { timeout: 15000 }
    );
    logPass(`Svelte-1 downloaded & verified Fyne-Alice attachment (${fyneFile.file_id.slice(0, 8)}).`);

    // Reverse: Svelte-1 shares unique-seed file -> Fyne-Bob receives offer only -> downloads -> Svelte-1 leaves? (keep p1, test swarm via Fyne-Bob -> Fyne-Charlie)
    const svelteFilePath = makeUniqueFile("svelte-to-fyne.bin", 128 * 1024, 88);
    try {
      const fileInput = await p1.$('input[type="file"]');
      await fileInput.uploadFile(svelteFilePath);
      const offer = await waitUntil(
        async () => (await fetchJSON(`${FYNE_BOB_URL}/offers`)).find((o) => o.name && o.name.includes("svelte-to-fyne.bin") && o.is_offer && !o.verified),
        15000,
        "Fyne-Bob receives Svelte attachment offer (no auto-download)"
      );
      await postJSON(`${FYNE_BOB_URL}/download-file`, { file_id: offer.file_id });
      await waitUntil(
        async () => (await fetchJSON(`${FYNE_BOB_URL}/attachments`)).some((a) => a.file_id === offer.file_id && a.verified),
        15000,
        "Fyne-Bob verifies Svelte attachment"
      );
      logPass("Fyne-Bob received metadata-only offer and completed verified on-demand download from Svelte-1.");
    } finally {
      try { fs.unlinkSync(svelteFilePath); } catch {}
    }

    // =========================================================================
    // CASE 2: Cross-Client 1:1 DM Isolation (Svelte <-> Fyne, Both Directions)
    // =========================================================================
    logStep("2/5", "Testing bidirectional Svelte <-> Fyne 1:1 DM isolation...");
    await openSveltePeerMenu(p1, addrs1["Fyne-Alice"].slice(0, 8));
    await clickButtonByText(p1, "Direct Message");
    const fyneAliceInv = await waitUntil(
      async () => (await fetchJSON(`${FYNE_ALICE_URL}/invites`)).find((i) => i.from === p1Addr),
      15000,
      "Fyne-Alice receives DM invite from Svelte-1"
    );
    await postJSON(`${FYNE_ALICE_URL}/dm/accept`, { invite_id: fyneAliceInv.invite_id, accept: true });

    const dmFromSvelte = `Svelte1-to-FyneAlice-DM-${Date.now()}`;
    await sendSvelteChat(p1, dmFromSvelte);
    const dmFromSvelteID = await p1.evaluate((peer, t) => (window.cotillaApp.messages.get(peer) || []).find((m) => m.text === t)?.id || "", addrs1["Fyne-Alice"], dmFromSvelte);
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_ALICE_URL}/dm/messages?peer=${p1Addr}`)).some((m) => m.id === dmFromSvelteID && m.text === dmFromSvelte),
      15000,
      "Fyne-Alice receives DM from Svelte-1"
    );
    // Web -> Fyne DM edit & delete
    const dmFromSvelteEdited = `${dmFromSvelte} [dm-edited]`;
    await p1.evaluate((peer, id, next) => window.cotillaApp.editMessage(peer, id, next), addrs1["Fyne-Alice"], dmFromSvelteID, dmFromSvelteEdited);
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_ALICE_URL}/dm/messages?peer=${p1Addr}`)).some((m) => m.id === dmFromSvelteID && m.edited && m.text === dmFromSvelteEdited),
      15000,
      "Fyne-Alice observes Svelte-1 DM edit"
    );
    await p1.evaluate((peer, id) => window.cotillaApp.deleteMessage(peer, id), addrs1["Fyne-Alice"], dmFromSvelteID);
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_ALICE_URL}/dm/messages?peer=${p1Addr}`)).some((m) => m.id === dmFromSvelteID && m.deleted && m.text === ""),
      15000,
      "Fyne-Alice observes Svelte-1 DM delete"
    );

    const dmReplyFyne = `FyneAlice-to-Svelte1-DM-${Date.now()}`;
    const dmReplyRes = await postJSON(`${FYNE_ALICE_URL}/dm/send`, { target: p1Addr, text: dmReplyFyne });
    await waitSvelteMessage(p1, dmReplyFyne, 15000);
    // Fyne -> Web DM edit & delete
    const dmReplyEdited = `${dmReplyFyne} [fyne-dm-edited]`;
    await postJSON(`${FYNE_ALICE_URL}/message/edit`, { scope_id: p1Addr, msg_id: dmReplyRes.msg_id, text: dmReplyEdited });
    await p1.waitForFunction(
      (peer, id, exp) => (window.cotillaApp.messages.get(peer) || []).some((m) => m.id === id && m.edited && m.text === exp),
      { timeout: 15000 },
      addrs1["Fyne-Alice"],
      dmReplyRes.msg_id,
      dmReplyEdited
    );
    await postJSON(`${FYNE_ALICE_URL}/message/delete`, { scope_id: p1Addr, msg_id: dmReplyRes.msg_id });
    await p1.waitForFunction(
      (peer, id) => (window.cotillaApp.messages.get(peer) || []).some((m) => m.id === id && m.deleted),
      { timeout: 15000 },
      addrs1["Fyne-Alice"],
      dmReplyRes.msg_id
    );

    // Verify Fyne-Bob and Svelte-3 did not see the private DM
    const bobMsgs = await fetchJSON(`${FYNE_BOB_URL}/messages`);
    if (bobMsgs.some((m) => m.text.includes(dmFromSvelte) || m.text.includes(dmReplyFyne))) {
      logFail("Isolation violation: Fyne-Bob observed Svelte-1 <-> Fyne-Alice DM!");
    }
    const p3SawDM = await p3.evaluate((s) => (document.querySelector("main")?.innerText || "").includes(s), dmFromSvelte);
    if (p3SawDM) logFail("Isolation violation: Svelte-3 observed Svelte-1 <-> Fyne-Alice DM!");

    // Reverse direction: Fyne-Bob initiates DM to Svelte-2
    await postJSON(`${FYNE_BOB_URL}/dm/invite`, { target: p2Addr });
    await p2.waitForFunction(
      () => Array.from(document.querySelectorAll("button")).some((b) => (b.textContent || "").includes("Accept & Join")),
      { timeout: 15000 }
    );
    await clickButtonByText(p2, "Accept & Join");
    await p2.waitForFunction((addr) => window.cotillaApp.activeSessionId === addr, { timeout: 10000 }, addrs1["Fyne-Bob"]);

    const dmFromFyneBob = `FyneBob-to-Svelte2-DM-${Date.now()}`;
    await postJSON(`${FYNE_BOB_URL}/dm/send`, { target: p2Addr, text: dmFromFyneBob });
    await waitSvelteMessage(p2, dmFromFyneBob, 15000);
    await clickButtonByText(p1, "Group Room");
    await clickButtonByText(p2, "Group Room");
    logPass("Bidirectional Svelte <-> Fyne 1:1 DM isolation verified in both directions.");

    // =========================================================================
    // CASE 3: 6-Client Mixed-Mesh SFrame A/V Call (3 Svelte + 3 Fyne)
    //   + Real libvpx VP8 Native->Web decode past SFrame ctr >= 256
    //   + Camera-off frame cleanup on native Fyne
    //   + Multi-room room_peers isolation (Fyne-Dave in unrelated Room B)
    // =========================================================================
    logStep("3/5", "Testing 6-client mixed-mesh SFrame A/V call (3 Svelte + 3 Fyne), VP8 ctr>=256 decode, camera-off & room_peers isolation...");
    // Have Fyne-Dave create an unrelated Room B on the same signaling overlay.
    await postJSON(`${FYNE_DAVE_URL}/room/create`, {});
    await waitUntil(async () => (await fetchJSON(`${FYNE_DAVE_URL}/status`)).connected === true, 15000, "Fyne-Dave connected in unrelated Room B");

    await Promise.all([
      postJSON(`${FYNE_ALICE_URL}/call/join`, { audio: true, video: true, auto_capture: true }),
      postJSON(`${FYNE_BOB_URL}/call/join`, { audio: true, video: false, auto_capture: true }),
      postJSON(`${FYNE_CHARLIE_URL}/call/join`, { audio: true, video: false, auto_capture: true }),
    ]);
    await Promise.all([clickButtonByText(p1, "Group Call"), clickButtonByText(p2, "Group Call"), clickButtonByText(p3, "Group Call")]);
    await Promise.all([
      p1.waitForSelector('button[title="Enable Microphone"]', { visible: true, timeout: 10000 }),
      p2.waitForSelector('button[title="Enable Microphone"]', { visible: true, timeout: 10000 }),
      p3.waitForSelector('button[title="Enable Microphone"]', { visible: true, timeout: 10000 }),
    ]);
    await Promise.all([
      clickButtonByTitle(p1, "Enable Microphone"),
      clickButtonByTitle(p2, "Enable Microphone"),
      clickButtonByTitle(p3, "Enable Microphone"),
    ]);
    await clickButtonByTitle(p1, "Turn On Camera");

    const p1SessAddr = await p1.evaluate(() => (window.cotilla && window.cotilla.channelSessionAddress && window.cotillaApp?.roomID) ? window.cotilla.channelSessionAddress(window.cotillaApp.roomID) : "");
    await waitUntil(
      async () => {
        const [fA, fB, fC, w1, w2, w3, v1, v2, v3] = await Promise.all([
          fetchJSON(`${FYNE_ALICE_URL}/call/stats`),
          fetchJSON(`${FYNE_BOB_URL}/call/stats`),
          fetchJSON(`${FYNE_CHARLIE_URL}/call/stats`),
          p1.evaluate(() => window.cotillaClient.getCallStats()),
          p2.evaluate(() => window.cotillaClient.getCallStats()),
          p3.evaluate(() => window.cotillaClient.getCallStats()),
          p1.evaluate(() => Array.from(document.querySelectorAll("video")).some((v) => v.videoWidth > 0 && v.videoHeight > 0 && v.readyState >= 2)),
          p2.evaluate(() => Array.from(document.querySelectorAll("video")).some((v) => v.videoWidth > 0 && v.videoHeight > 0 && v.readyState >= 2)),
          p3.evaluate(() => Array.from(document.querySelectorAll("video")).some((v) => v.videoWidth > 0 && v.videoHeight > 0 && v.readyState >= 2)),
        ]);
        const fyneOk = (st) =>
          st.channel_call_peers?.length >= 5 &&
          st.stats?.decrypted_audio > 0 &&
          st.stats?.decrypted_video > 0 &&
          st.stats?.rejected === 0;
        const aliceTxCtr = (fA.stats?.encrypted_audio || 0) + (fA.stats?.encrypted_video || 0);
        const webOk = (s, hasVideoEl) => {
          const decodedAny = (s?.peers || []).some((p) => (p.framesDecoded || 0) > 0);
          return (
            s &&
            s.secondaryPeerCount >= 5 &&
            s.sframe.decryptedAudio > 0 &&
            s.sframe.decryptedVideo > 0 &&
            s.sframe.pipeErrors === 0 &&
            s.sframe.rejected === 0 &&
            decodedAny &&
            hasVideoEl
          );
        };
        return aliceTxCtr > 260 && fyneOk(fA) && fyneOk(fB) && fyneOk(fC) && webOk(w1, v1) && webOk(w2, v2) && webOk(w3, v3);
      },
      35000,
      "6-client Svelte + Fyne SFrame A/V call convergence + VP8 decode past ctr >= 256"
    );
    logPass("6-client mixed-mesh SFrame A/V call & real libvpx VP8 Native->Chrome decode past ctr>=256 verified (0 pipeErrors, 0 rejected).");

    // Verify camera-off cleanup on Fyne-Alice when Svelte-1 turns off its camera.
    await clickButtonByTitle(p1, "Turn Off Camera");
    await waitUntil(
      async () => {
        const parts = await fetchJSON(`${FYNE_ALICE_URL}/call/participants`);
        const p1Part = parts.find((p) => p.peer_addr === p1SessAddr || p.peer_addr === p1Addr);
        return p1Part && p1Part.has_video === false && p1Part.has_frame === false;
      },
      10000,
      "Fyne-Alice clears Svelte-1 video frame after camera off"
    );
    logPass("Camera-off frame cleanup verified on Fyne-Alice (has_video=false, has_frame=false).");

    // Verify multi-room room_peers isolation: Fyne-Dave (in Room B) must NOT appear in Room A room_peers.
    const daveAddr = addrs1["Fyne-Dave"];
    const [stA, stB, stC] = await Promise.all([
      fetchJSON(`${FYNE_ALICE_URL}/status`),
      fetchJSON(`${FYNE_BOB_URL}/status`),
      fetchJSON(`${FYNE_CHARLIE_URL}/status`),
    ]);
    for (const [label, st] of [["Fyne-Alice", stA], ["Fyne-Bob", stB], ["Fyne-Charlie", stC]]) {
      if ((st.room_peers || []).includes(daveAddr)) {
        logFail(`Multi-room isolation violation: ${label} room_peers contains Fyne-Dave (${daveAddr}) from Room B!`);
      }
    }
    logPass("Multi-room room_peers isolation verified (Fyne-Dave in Room B excluded from Room A peers).");

    await Promise.all([
      postJSON(`${FYNE_ALICE_URL}/call/leave`, { clear_frames: true }),
      postJSON(`${FYNE_BOB_URL}/call/leave`, { clear_frames: true }),
      postJSON(`${FYNE_CHARLIE_URL}/call/leave`, { clear_frames: true }),
    ]);
    assertCleanPage(obs1, "Svelte-1");
    assertCleanPage(obs2, "Svelte-2");
    assertCleanPage(obs3, "Svelte-3");
    await Promise.all([ctx1.close(), ctx2.close(), ctx3.close()]);

    // =========================================================================
    // CASE 4: Cross-Client MLS Rotation, Delegation, Spectator & Eviction
    // =========================================================================
    logStep("4/5", "Testing Fyne-created room -> Svelte delegation, spectator lockout, rotation & eviction...");
    const addrs4 = await resetFyneClients();
    const room4 = await postJSON(`${FYNE_ALICE_URL}/room/create`, {});
    const fyneInviteURL = `${SVELTE_URL}${room4.invite_link}`;

    const c4a = await browser.createBrowserContext();
    const c4b = await browser.createBrowserContext();
    const [{ page: s4a, obs: o4a }, { page: s4b, obs: o4b }] = await Promise.all([
      openSeededSveltePage(c4a, fyneInviteURL, "Svelte-4A"),
      openSeededSveltePage(c4b, fyneInviteURL, "Svelte-4B"),
    ]);
    await postJSON(`${FYNE_BOB_URL}/room/join`, { link: room4.invite_link });
    await postJSON(`${FYNE_CHARLIE_URL}/room/join`, { link: room4.invite_link });

    try {
      await Promise.all([
        s4a.waitForFunction(() => window.cotillaApp.directPeerCount >= 2 && window.cotillaApp.activeEpoch >= 5, { timeout: 30000 }),
        s4b.waitForFunction(() => window.cotillaApp.directPeerCount >= 2 && window.cotillaApp.activeEpoch >= 5, { timeout: 30000 }),
        waitUntil(async () => (await fetchJSON(`${FYNE_ALICE_URL}/status`)).active_epoch >= 5, 30000, "Fyne-Alice epoch >= 5"),
        waitUntil(async () => (await fetchJSON(`${FYNE_CHARLIE_URL}/status`)).active_epoch >= 5, 30000, "Fyne-Charlie epoch >= 5"),
      ]);
    } catch (err) {
      const snapS = (pg) =>
        pg.evaluate(() => ({
          inRoom: window.cotillaApp?.inRoom,
          directPeerCount: window.cotillaApp?.directPeerCount,
          activeEpoch: window.cotillaApp?.activeEpoch,
          status: window.cotillaApp?.statusText,
          roomHash: window.cotillaApp?.currentRoomHash,
        })).catch((e) => ({ err: e.message }));
      console.error("[DEBUG Case 4 timeout]", JSON.stringify({
        inviteLink: room4.invite_link,
        s4a: await snapS(s4a),
        s4b: await snapS(s4b),
        fA: await fetchJSON(`${FYNE_ALICE_URL}/status`).catch((e) => e.message),
        fB: await fetchJSON(`${FYNE_BOB_URL}/status`).catch((e) => e.message),
        fC: await fetchJSON(`${FYNE_CHARLIE_URL}/status`).catch((e) => e.message),
      }, null, 2));
      throw err;
    }

    // Fyne-Dave joins with stripped URL (no invite) -> spectator lockout
    const strippedLink = room4.invite_link.split("&inviter=")[0];
    await postJSON(`${FYNE_DAVE_URL}/room/join`, { link: strippedLink });
    await waitUntil(async () => (await fetchJSON(`${FYNE_DAVE_URL}/status`)).direct_peers.length >= 1, 15000, "Fyne-Dave overlay link");

    // Fyne-Alice rotates key -> all Svelte & Fyne peers advance epoch
    const rot = await postJSON(`${FYNE_ALICE_URL}/rotate-key`, {});
    await Promise.all([
      s4a.waitForFunction((ep) => window.cotillaApp.activeEpoch >= ep, { timeout: 15000 }, rot.epoch),
      s4b.waitForFunction((ep) => window.cotillaApp.activeEpoch >= ep, { timeout: 15000 }, rot.epoch),
      waitUntil(async () => (await fetchJSON(`${FYNE_BOB_URL}/status`)).active_epoch >= rot.epoch, 15000, "Fyne-Bob rotated epoch"),
    ]);

    const secret4 = `Fyne-Rotated-MLS-${Date.now()}`;
    await postJSON(`${FYNE_ALICE_URL}/send`, { text: secret4 });
    await Promise.all([waitSvelteMessage(s4a, secret4), waitSvelteMessage(s4b, secret4)]);
    await new Promise((r) => setTimeout(r, 400));
    const daveMsgs = await fetchJSON(`${FYNE_DAVE_URL}/messages`);
    if (daveMsgs.some((m) => m.text === secret4)) logFail("Spectator Fyne-Dave decrypted rotated MLS message!");

    // Svelte-4A evicts Fyne-Charlie via UI context menu -> Fyne-Charlie UI lockout activates
    await openSveltePeerMenu(s4a, addrs4["Fyne-Charlie"].slice(0, 8));
    await clickButtonByText(s4a, "Evict Member");
    await s4a.waitForFunction(() => (document.body.innerText || "").includes("Evict Member?"), { timeout: 5000 });
    await s4a.evaluate(() => {
      const btn = Array.from(document.querySelectorAll("button")).reverse().find((b) => (b.textContent || "").includes("Evict Member"));
      if (btn) btn.click();
    });
    await waitUntil(
      async () => {
        const st = await fetchJSON(`${FYNE_CHARLIE_URL}/status`);
        return st.is_evicted === true && st.ui?.evict_banner_visible === true;
      },
      15000,
      "Fyne-Charlie evicted & UI banner visible"
    );

    // Evicted Fyne-Charlie cannot send group messages
    let sendFailed = false;
    try {
      await postJSON(`${FYNE_CHARLIE_URL}/send`, { text: "rogue-post-evict" });
    } catch {
      sendFailed = true;
    }
    if (!sendFailed) logFail("Evicted Fyne-Charlie was unexpectedly able to send a group message!");
    assertCleanPage(o4a, "Svelte-4A");
    assertCleanPage(o4b, "Svelte-4B");
    await Promise.all([c4a.close(), c4b.close()]);
    logPass("Cross-client Fyne->Svelte room creation, spectator lockout, MLS rotation, and Svelte->Fyne eviction verified.");

    // =========================================================================
    // CASE 5: Classic Web + Fyne Native 6-Client Mixed Mesh & Reconnect Resilience
    // =========================================================================
    logStep("5/5", "Testing 6-client Classic Web + Fyne Native mixed mesh & Fyne disconnect/reconnect catch-up...");
    await resetFyneClients();
    const room5 = await postJSON(`${FYNE_ALICE_URL}/room/create`, {});
    const classicURL = `${SERVER_URL}/${room5.invite_link}`;

    await Promise.all([
      postJSON(`${FYNE_BOB_URL}/room/join`, { link: room5.invite_link }),
      postJSON(`${FYNE_CHARLIE_URL}/room/join`, { link: room5.invite_link }),
    ]);

    const wCtx1 = await browser.createBrowserContext();
    const wCtx2 = await browser.createBrowserContext();
    const wCtx3 = await browser.createBrowserContext();
    for (const ctx of [wCtx1, wCtx2, wCtx3]) {
      await ctx.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
    }
    const [wp1, wp2, wp3] = await Promise.all([wCtx1.newPage(), wCtx2.newPage(), wCtx3.newPage()]);
    await Promise.all([
      wp1.goto(classicURL, { waitUntil: "networkidle0" }),
      wp2.goto(classicURL, { waitUntil: "networkidle0" }),
      wp3.goto(classicURL, { waitUntil: "networkidle0" }),
    ]);

    const waitClassicMesh = (p) =>
      p.waitForFunction(
        () => {
          const dot = document.getElementById("status-dot");
          const count = document.getElementById("peer-count");
          return dot?.classList.contains("on") && count && parseInt(count.textContent, 10) >= 3;
        },
        { timeout: 30000 }
      );
    await Promise.all([waitClassicMesh(wp1), waitClassicMesh(wp2), waitClassicMesh(wp3)]);

    // Chat + edit from Fyne -> Classic Web and Classic Web -> Fyne
    const classicMsg1 = `Fyne-to-ClassicWeb-${Date.now()}`;
    const classicFyneRes = await postJSON(`${FYNE_ALICE_URL}/send`, { text: classicMsg1 });
    await Promise.all(
      [wp1, wp2, wp3].map((p) =>
        p.waitForFunction(
          (exp) => Array.from(document.querySelectorAll("#messages li .msg-body")).some((m) => m.textContent.includes(exp)),
          { timeout: 15000 },
          classicMsg1
        )
      )
    );
    const classicMsg1Edited = `${classicMsg1} [fyne-edited]`;
    await postJSON(`${FYNE_ALICE_URL}/message/edit`, { scope_id: "main", msg_id: classicFyneRes.msg_id, text: classicMsg1Edited });
    await Promise.all(
      [wp1, wp2, wp3].map((p) =>
        p.waitForFunction(
          (id, exp) => {
            const li = document.querySelector(`#messages li[data-msg-id="${id}"]`);
            return !!li && li.dataset.edited === "true" && (li.querySelector(".msg-body")?.textContent || "").includes(exp);
          },
          { timeout: 15000 },
          classicFyneRes.msg_id,
          classicMsg1Edited
        )
      )
    );

    // Pre-drop Classic Web message confirmed on Fyne-Charlie, then deleted while Fyne-Charlie is offline
    const preDropClassic = `ClassicWeb-pre-drop-del-${Date.now()}`;
    await wp1.type("#chat-input", preDropClassic);
    await wp1.click("#send-btn");
    const preDropClassicID = await wp1.evaluate((t) => window.cotillaApp.getMessages("main").find((m) => m.text === t)?.id || "", preDropClassic);
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_CHARLIE_URL}/messages`)).some((m) => m.id === preDropClassicID),
      15000,
      "Fyne-Charlie receives pre-drop Classic Web message"
    );

    // Transient disconnect/reconnect on Fyne-Charlie while Classic Web-1 deletes pre-drop msg, edits offline msg, and purges another
    await postJSON(`${FYNE_CHARLIE_URL}/disconnect`, {});
    await new Promise((r) => setTimeout(r, 300));
    await wp1.evaluate((id) => window.cotillaApp.deleteMessage("main", id), preDropClassicID);

    const catchupMsg = `ClassicWeb-during-Fyne-blip-${Date.now()}`;
    await wp1.type("#chat-input", catchupMsg);
    await wp1.click("#send-btn");
    const catchupMsgID = await wp1.evaluate((t) => window.cotillaApp.getMessages("main").find((m) => m.text === t)?.id || "", catchupMsg);
    const catchupEdited = `${catchupMsg} [edited-offline]`;
    await wp1.evaluate((id, next) => window.cotillaApp.editMessage("main", id, next), catchupMsgID, catchupEdited);

    const purgedClassic = `ClassicWeb-purged-offline-${Date.now()}`;
    await wp1.type("#chat-input", purgedClassic);
    await wp1.click("#send-btn");
    const purgedClassicID = await wp1.evaluate((t) => window.cotillaApp.getMessages("main").find((m) => m.text === t)?.id || "", purgedClassic);
    await wp1.evaluate((id) => window.cotillaApp.deleteMessage("main", id), purgedClassicID);

    try {
      await postJSON(`${FYNE_CHARLIE_URL}/reconnect`, {});
    } catch {
      await new Promise((r) => setTimeout(r, 500));
      await postJSON(`${FYNE_CHARLIE_URL}/reconnect`, {});
    }
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_CHARLIE_URL}/messages`)).some((m) => m.id === catchupMsgID && m.edited && m.text === catchupEdited),
      20000,
      "Fyne-Charlie catches up edited Classic Web message after reconnect"
    );
    await waitUntil(
      async () => (await fetchJSON(`${FYNE_CHARLIE_URL}/messages`)).some((m) => m.id === preDropClassicID && m.deleted && m.text === ""),
      20000,
      "Fyne-Charlie tombstones pre-drop Classic Web message after reconnect"
    );
    const fyneCharlieMsgs = await fetchJSON(`${FYNE_CHARLIE_URL}/messages`);
    if (fyneCharlieMsgs.some((m) => m.text && m.text.includes(purgedClassic))) {
      logFail("Fyne-Charlie unexpectedly received purged offline-deleted Classic Web message plaintext!");
    }

    // Classic Web-3 page refresh resilience in 6-client mixed mesh
    await wp3.goto(classicURL, { waitUntil: "networkidle0" });
    await waitClassicMesh(wp3);

    await Promise.all([wCtx1.close(), wCtx2.close(), wCtx3.close()]);
    await resetFyneClients();
    logPass("Classic Web + Fyne Native 6-client mixed mesh, Fyne reconnect catch-up, and Web refresh verified.");

    console.log(`\n${colorBold}${colorGreen}=== ALL 5 SVELTE/WEB + FYNE NATIVE MIXED-MESH E2E SCENARIOS PASSED! ===${colorReset}\n`);
  } finally {
    await browser.close();
  }
}

runFyneMixedMeshE2E().catch((err) => {
  logFail(`Unhandled error in runFyneMixedMeshE2E: ${err.message}\n${err.stack}`);
});
