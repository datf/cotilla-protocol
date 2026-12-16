const puppeteer = require("puppeteer-core");
const http = require("http");

const SERVER_URL = process.env.SERVER_URL || "http://cotilla-signaling:8080";
const SVELTE_URL = process.env.SVELTE_URL || `${SERVER_URL}/svelte/`;
const SEEDER_URL = process.env.SEEDER_URL || "http://cotilla-seeder:8081";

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
        res.on("data", (chunk) => (data += chunk));
        res.on("end", () => {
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

async function waitForSeederReady(timeoutMs = 20000) {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const health = await fetchJSON(`${SEEDER_URL}/health`);
      if (
        health &&
        health.status === "seeding" &&
        health.app_id === "cotilla-svelte" &&
        Array.isArray(health.connected_peers) &&
        health.connected_peers.length >= 1
      ) {
        return;
      }
    } catch {}
    await new Promise((r) => setTimeout(r, 300));
  }
  throw new Error("Timed out waiting for cotilla-seeder");
}

async function installVirtualMediaHarness(page, config = {}) {
  await page.evaluateOnNewDocument((cfg) => {
    const state = {
      permissionGranted: !cfg.prePermissionUnlabeled,
      denyMicPermission: !!cfg.denyMicPermission,
      failDeviceIds: new Set(cfg.failDeviceIds || []),
      getUserMediaCalls: [],
      setSinkIdCalls: [],
      activeOscGains: [],
      speaking: true,
    };

    const virtualDevices = [
      { deviceId: "mic-builtin", kind: "audioinput", label: "Built-in Mic", groupId: "g1" },
      { deviceId: "mic-usb", kind: "audioinput", label: "USB Studio Mic", groupId: "g2" },
      { deviceId: "mic-broken", kind: "audioinput", label: "Broken USB Mic", groupId: "g3" },
      // Intentionally place HDMI at index 0 to catch index-0 output hijacking!
      { deviceId: "out-hdmi", kind: "audiooutput", label: "HDMI Monitor Audio", groupId: "g4" },
      { deviceId: "out-headset", kind: "audiooutput", label: "USB Headset Output", groupId: "g5" },
      { deviceId: "cam-builtin", kind: "videoinput", label: "Built-in Camera", groupId: "g6" },
      { deviceId: "cam-usb", kind: "videoinput", label: "USB Camera", groupId: "g7" },
    ];

    function makeSyntheticAudioStream(deviceId, constraints) {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      const ctx = new AudioCtx();
      const osc = ctx.createOscillator();
      osc.frequency.value = deviceId === "mic-usb" ? 880 : 440;
      const gain = ctx.createGain();
      gain.gain.value = state.speaking ? 0.35 : 0.0;
      const dest = ctx.createMediaStreamDestination();
      osc.connect(gain);
      gain.connect(dest);
      osc.start();
      state.activeOscGains.push({ ctx, gain });

      const track = dest.stream.getAudioTracks()[0];
      const dev = virtualDevices.find((d) => d.deviceId === deviceId) || virtualDevices[0];
      Object.defineProperty(track, "label", { get: () => dev.label, configurable: true });
      const origStop = track.stop.bind(track);
      track.stop = () => {
        try {
          osc.stop();
          ctx.close().catch(() => {});
        } catch {}
        return origStop();
      };
      const appliedSettings = {
        deviceId: dev.deviceId,
        noiseSuppression: constraints?.noiseSuppression ?? true,
        echoCancellation: constraints?.echoCancellation ?? true,
        autoGainControl: constraints?.autoGainControl ?? false,
      };
      track.getSettings = () => ({ ...appliedSettings });
      return dest.stream;
    }

    function makeSyntheticVideoStream(label = "Virtual Cam", color = "#3b82f6") {
      const canvas = document.createElement("canvas");
      canvas.width = 320;
      canvas.height = 180;
      const ctx2d = canvas.getContext("2d");
      let frame = 0;
      const draw = () => {
        ctx2d.fillStyle = color;
        ctx2d.fillRect(0, 0, canvas.width, canvas.height);
        ctx2d.fillStyle = "#ffffff";
        ctx2d.font = "20px sans-serif";
        ctx2d.fillText(`${label} #${++frame}`, 20, 95);
      };
      draw();
      const timer = setInterval(draw, 100);
      const stream = canvas.captureStream(10);
      const track = stream.getVideoTracks()[0];
      const origStop = track.stop.bind(track);
      track.stop = () => {
        clearInterval(timer);
        return origStop();
      };
      Object.defineProperty(track, "label", { get: () => label, configurable: true });
      return stream;
    }

    if (navigator.mediaDevices) {
      navigator.mediaDevices.enumerateDevices = async () => {
        if (!state.permissionGranted) {
          return [
            { deviceId: "", kind: "audioinput", label: "", groupId: "" },
            { deviceId: "", kind: "audiooutput", label: "", groupId: "" },
            { deviceId: "", kind: "videoinput", label: "", groupId: "" },
          ];
        }
        return virtualDevices.map((d) => ({ ...d, toJSON: () => ({ ...d }) }));
      };

      navigator.mediaDevices.getUserMedia = async (constraints = {}) => {
        state.getUserMediaCalls.push(JSON.parse(JSON.stringify(constraints)));
        if (constraints.audio) {
          if (state.denyMicPermission) {
            throw new DOMException("Permission denied", "NotAllowedError");
          }
          const reqId =
            typeof constraints.audio === "object"
              ? constraints.audio.deviceId?.exact || constraints.audio.deviceId?.ideal || constraints.audio.deviceId || ""
              : "";
          if (reqId && state.failDeviceIds.has(reqId)) {
            throw new DOMException("Device busy", "NotReadableError");
          }
          state.permissionGranted = true;
          const devId = reqId || "mic-builtin";
          return makeSyntheticAudioStream(devId, typeof constraints.audio === "object" ? constraints.audio : {});
        }
        if (constraints.video) {
          state.permissionGranted = true;
          return makeSyntheticVideoStream("Virtual Cam", "#2563eb");
        }
        throw new Error("Unsupported constraints");
      };

      navigator.mediaDevices.getDisplayMedia = async () => {
        return makeSyntheticVideoStream("Shared Screen", "#059669");
      };
    }

    // Spy on HTMLMediaElement.prototype.setSinkId
    Object.defineProperty(HTMLMediaElement.prototype, "sinkId", {
      get() {
        return this.__appliedSinkId || "";
      },
      configurable: true,
    });
    HTMLMediaElement.prototype.setSinkId = async function (sinkId) {
      const normalized = sinkId == null ? "" : String(sinkId);
      state.setSinkIdCalls.push({ tag: this.tagName, sinkId: normalized, ts: Date.now() });
      this.__appliedSinkId = normalized;
    };

    window.__cotillaTestMedia = {
      getUserMediaCalls: state.getUserMediaCalls,
      setSinkIdCalls: state.setSinkIdCalls,
      setSpeaking(on) {
        state.speaking = !!on;
        for (const item of state.activeOscGains) {
          try {
            if (item.ctx.state !== "closed") {
              item.gain.gain.setValueAtTime(state.speaking ? 0.35 : 0.0, item.ctx.currentTime);
            }
          } catch {}
        }
      },
      setFailDeviceIds(ids) {
        state.failDeviceIds = new Set(ids || []);
      },
    };
  }, config);
}

async function openSeededPage(ctx, url, label, mediaCfg = {}) {
  await ctx.overridePermissions(SERVER_URL, ["microphone", "camera"]).catch(() => {});
  const page = await ctx.newPage();
  await page.setViewport({ width: 1280, height: 800 });
  const errors = [];
  page.on("pageerror", (err) => {
    console.error(`[${label} pageerror]`, err.message);
    errors.push(err.message);
  });
  await installVirtualMediaHarness(page, mediaCfg);
  await page.goto(url, { waitUntil: "domcontentloaded", timeout: 30000 });
  await page.waitForFunction(
    () =>
      window.__COTILLA_BOOTSTRAP__ &&
      window.__COTILLA_BOOTSTRAP__.manifest &&
      window.__COTILLA_BOOTSTRAP__.manifest.app_id === "cotilla-svelte" &&
      window.cotillaApp &&
      window.cotillaApp.wasmReady === true &&
      document.getElementById("app") !== null,
    { timeout: 30000 }
  );
  return { page, errors, label };
}

async function clickButtonByText(page, text) {
  const ok = await page.evaluate((t) => {
    const btn = Array.from(document.querySelectorAll("button")).find(
      (b) => !b.disabled && b.offsetParent !== null && (b.textContent || "").includes(t)
    );
    if (!btn) return false;
    btn.click();
    return true;
  }, text);
  if (!ok) throw new Error(`Button containing "${text}" not found`);
}

async function waitCallStats(page, pred, timeoutMs, label) {
  const deadline = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < deadline) {
    last = await page.evaluate(() => window.cotillaClient?.getCallStats?.());
    if (last && pred(last)) return last;
    await new Promise((r) => setTimeout(r, 300));
  }
  throw new Error(`Timed out waiting for ${label}; last=${JSON.stringify(last)}`);
}

(async () => {
  let browser;
  try {
    await waitForSeederReady();
    browser = await puppeteer.launch({
      executablePath: process.env.CHROME_PATH || "/usr/bin/chromium",
      headless: "new",
      args: [
        "--no-sandbox",
        "--disable-setuid-sandbox",
        "--disable-dev-shm-usage",
        "--autoplay-policy=no-user-gesture-required",
        `--unsafely-treat-insecure-origin-as-secure=${SERVER_URL}`,
        "--use-fake-ui-for-media-stream",
        "--use-fake-device-for-media-stream",
      ],
    });

    // -----------------------------------------------------------------------
    // STEP 1: 3-Peer Room Join + Auto-Join Mic + Fresh Defaults + Zero Output Hijack
    // -----------------------------------------------------------------------
    logStep("1/5", "3-Peer Auto-Join Mic, Audio Defaults (NS On, AGC Off) & Zero Output Hijack...");
    const ctx1 = await browser.createBrowserContext();
    const ctx2 = await browser.createBrowserContext();
    const ctx3 = await browser.createBrowserContext();

    const p1Obj = await openSeededPage(ctx1, SVELTE_URL, "Peer1", { failDeviceIds: ["mic-broken"] });
    const p1 = p1Obj.page;
    await clickButtonByText(p1, "Create Burner Room");
    await p1.waitForFunction(() => window.cotillaApp.inRoom && window.cotillaApp.activeEpoch >= 1, {
      timeout: 20000,
    });
    const inviteHash = await p1.evaluate(() => window.cotillaApp.client.getInviteData(15 * 60 * 1000).hash);
    const inviteURL = `${SVELTE_URL}${inviteHash.startsWith("#") ? inviteHash : "#" + inviteHash}`;

    const [p2Obj, p3Obj] = await Promise.all([
      openSeededPage(ctx2, inviteURL, "Peer2"),
      openSeededPage(ctx3, inviteURL, "Peer3"),
    ]);
    const p2 = p2Obj.page;
    const p3 = p3Obj.page;

    await Promise.all([
      p1.waitForFunction(() => window.cotillaApp.directPeerCount >= 2, { timeout: 25000 }),
      p2.waitForFunction(() => window.cotillaApp.inRoom && window.cotillaApp.directPeerCount >= 2, { timeout: 25000 }),
      p3.waitForFunction(() => window.cotillaApp.inRoom && window.cotillaApp.directPeerCount >= 2, { timeout: 25000 }),
    ]);

    // Text-only room join MUST NOT trigger getUserMedia
    const gumBeforeCall = await p1.evaluate(() => window.__cotillaTestMedia.getUserMediaCalls.length);
    if (gumBeforeCall !== 0) logFail(`Expected 0 getUserMedia calls on text room join, got ${gumBeforeCall}`);
    logPass("Text-only room join triggered 0 getUserMedia calls.");

    // All 3 click Group Call (NO manual Enable Microphone click)
    await Promise.all([
      clickButtonByText(p1, "Group Call"),
      clickButtonByText(p2, "Group Call"),
      clickButtonByText(p3, "Group Call"),
    ]);

    await Promise.all([
      p1.waitForSelector('button[title="Mute Microphone"]', { visible: true, timeout: 10000 }),
      p2.waitForSelector('button[title="Mute Microphone"]', { visible: true, timeout: 10000 }),
      p3.waitForSelector('button[title="Mute Microphone"]', { visible: true, timeout: 10000 }),
    ]);

    await Promise.all([
      waitCallStats(p1, (s) => s.secondaryPeerCount >= 2 && s.sframe.encryptedAudio > 0 && s.sframe.decryptedAudio > 0 && s.sframe.pipeErrors === 0 && s.sframe.rejected === 0, 25000, "P1 auto-mic SFrame"),
      waitCallStats(p2, (s) => s.secondaryPeerCount >= 2 && s.sframe.decryptedAudio > 0 && s.sframe.pipeErrors === 0, 25000, "P2 auto-mic SFrame"),
      waitCallStats(p3, (s) => s.secondaryPeerCount >= 2 && s.sframe.decryptedAudio > 0 && s.sframe.pipeErrors === 0, 25000, "P3 auto-mic SFrame"),
    ]);
    logPass("All 3 peers auto-enabled microphone and established SFrame audio with 0 clicks.");

    // Verify fresh defaults (NS on, AGC off, micGain 1.0)
    const firstGum = await p1.evaluate(() => window.__cotillaTestMedia.getUserMediaCalls[0]);
    if (firstGum?.audio?.noiseSuppression !== true || firstGum?.audio?.autoGainControl !== false) {
      logFail(`Unexpected fresh audio constraints: ${JSON.stringify(firstGum)}`);
    }
    logPass("Fresh browser audio constraints verified: noiseSuppression=true, autoGainControl=false.");

    // Verify ZERO setSinkId hijack when opening Settings mid-call!
    await p1.click('button[title="Device & Audio Settings"]');
    await new Promise((r) => setTimeout(r, 500));
    const settingsCheck = await p1.evaluate(() => ({
      sinkCalls: window.__cotillaTestMedia.setSinkIdCalls.length,
      outId: window.cotillaApp.selectedAudioOutputId,
      inId: window.cotillaApp.selectedAudioInputId,
      selectVal: document.querySelector("#speaker-select")?.value,
    }));
    if (settingsCheck.sinkCalls !== 0 || settingsCheck.outId !== "" || settingsCheck.inId !== "" || settingsCheck.selectVal !== "") {
      logFail(`Output/Input hijacked on Settings open: ${JSON.stringify(settingsCheck)}`);
    }
    logPass("Opening Settings mid-call caused 0 setSinkId calls and preserved System Default.");

    // Test explicit output switching -> out-headset -> back to ""
    await p1.select("#speaker-select", "out-headset");
    await new Promise((r) => setTimeout(r, 250));
    const sinkAfterHeadset = await p1.evaluate(() => window.__cotillaTestMedia.setSinkIdCalls.map((c) => c.sinkId));
    if (!sinkAfterHeadset.includes("out-headset")) {
      logFail(`Expected setSinkId('out-headset'), got ${JSON.stringify(sinkAfterHeadset)}`);
    }
    await p1.select("#speaker-select", "");
    await new Promise((r) => setTimeout(r, 250));
    const sinkAfterReset = await p1.evaluate(() => window.__cotillaTestMedia.setSinkIdCalls.map((c) => c.sinkId));
    if (sinkAfterReset[sinkAfterReset.length - 1] !== "") {
      logFail(`Expected setSinkId('') on reset to default, got ${JSON.stringify(sinkAfterReset)}`);
    }
    await p1.select("#speaker-select", "out-headset");
    await p1.click('button[aria-label="Close settings"]');
    await p1.waitForSelector("#speaker-select", { hidden: true, timeout: 5000 });
    logPass("Explicit output switch to out-headset and reset to System Default verified.");

    // -----------------------------------------------------------------------
    // STEP 2: Dynamic Mid-Call Audio Input Switching, Rollback & Manual Mic Gain
    // -----------------------------------------------------------------------
    logStep("2/5", "Dynamic Mid-Call Input Hot-Swap, Failure Rollback & Manual Mic Gain...");
    const beforeSwap = await p1.evaluate(async () => ({
      dbg: window.cotillaApp.getDebugAudioState(),
      stats: await window.cotillaClient.getCallStats(),
    }));

    // Open quick Call Dock audio popover and switch to mic-usb
    await p1.click('[data-popover-trigger="audio-devices"]');
    try {
      await p1.waitForSelector('[data-audio-input-option="mic-usb"]', { visible: true, timeout: 5000 });
    } catch (e) {
      const diag = await p1.evaluate(() => ({
        hasPopover: !!document.querySelector('[data-popover="audio-devices"]'),
        popoverHTML: document.querySelector('[data-popover="audio-devices"]')?.innerHTML?.slice(0, 500) || null,
        availableInputs: window.cotillaApp?.availableAudioInputs?.map((d) => ({ id: d.deviceId, label: d.label })),
        settingsOpen: window.cotillaApp ? !!document.querySelector('#speaker-select') : null,
        triggerExpanded: document.querySelector('[data-popover-trigger="audio-devices"]')?.getAttribute('aria-expanded'),
      }));
      throw new Error(`audio-devices popover diag: ${JSON.stringify(diag)} :: ${e.message}`);
    }
    await p1.click('[data-audio-input-option="mic-usb"]');
    await p1.waitForFunction(
      (prevTrackId) => window.cotillaApp.getDebugAudioState().activeRawTrackId !== prevTrackId && window.cotillaApp.activeAudioInputLabel === "USB Studio Mic",
      { timeout: 10000 },
      beforeSwap.dbg.activeRawTrackId
    );
    const afterSwapStats = await p1.evaluate(() => window.cotillaClient.getCallStats());
    if (!afterSwapStats.localAudioTrackId || afterSwapStats.localAudioTrackId === beforeSwap.stats.localAudioTrackId) {
      logFail("Expected new localAudioTrackId after mic swap");
    }
    for (const [peerAddr, tid] of Object.entries(afterSwapStats.audioSenderTrackIds || {})) {
      if (tid !== afterSwapStats.localAudioTrackId) {
        logFail(`Peer ${peerAddr} audioSender track (${tid}) did not update to ${afterSwapStats.localAudioTrackId}`);
      }
    }
    logPass("Mid-call mic hot-swap updated audioSender across all remote PCs with 0 renegotiation.");

    // Attempt switch to mic-broken -> rollback preserves mic-usb live
    await p1.click('[data-audio-input-option="mic-broken"]');
    await new Promise((r) => setTimeout(r, 400));
    const afterBroken = await p1.evaluate(() => window.cotillaApp.getDebugAudioState());
    if (!afterBroken.micEnabled || afterBroken.activeAudioInputLabel !== "USB Studio Mic") {
      logFail(`Rollback failed after broken mic error: ${JSON.stringify(afterBroken)}`);
    }
    await p1.click('[data-popover-trigger="audio-devices"]'); // close popover
    logPass("Failed mic switch rolled back cleanly while preserving active USB Studio Mic.");

    // Manual Mic Gain adjustment (no extra getUserMedia!)
    const gumCountBeforeGain = await p1.evaluate(() => window.__cotillaTestMedia.getUserMediaCalls.length);
    await p1.evaluate(() => {
      window.cotillaApp.micGain = 1.65;
    });
    await new Promise((r) => setTimeout(r, 150));
    const gumCountAfterGain = await p1.evaluate(() => window.__cotillaTestMedia.getUserMediaCalls.length);
    if (gumCountAfterGain !== gumCountBeforeGain) {
      logFail("Changing manual micGain must NOT re-call getUserMedia");
    }
    const persistedAudio = await p1.evaluate(() => JSON.parse(localStorage.getItem("cotilla_audio_processing") || "{}"));
    if (persistedAudio.micGain !== 1.65 || persistedAudio.schemaVersion !== 2) {
      logFail(`Expected persisted micGain=1.65 v2, got ${JSON.stringify(persistedAudio)}`);
    }
    logPass("Manual Mic Gain updated live without getUserMedia teardown and persisted in localStorage.");

    // -----------------------------------------------------------------------
    // STEP 3: Peer Volume Stability & Call Audio Mixer Popover
    // -----------------------------------------------------------------------
    logStep("3/5", "Call Audio Mixer Popover & Peer Volume Stability Across Transitions...");
    await p1.click('[data-action="open-call-mixer"]');
    await p1.waitForSelector('[data-popover="call-mixer"]', { visible: true, timeout: 5000 });
    const remoteAddrs = await p1.evaluate(() =>
      Array.from(document.querySelectorAll("[data-mixer-slider]")).map((el) => el.getAttribute("data-mixer-slider"))
    );
    if (remoteAddrs.length < 2) logFail(`Expected >=2 remote mixer sliders, got ${remoteAddrs.length}`);

    // Adjust both peers consecutively without closing popover
    await p1.evaluate((addrs) => {
      const s0 = document.querySelector(`[data-mixer-slider="${addrs[0]}"]`);
      s0.value = "45";
      s0.dispatchEvent(new Event("input", { bubbles: true }));
      const s1 = document.querySelector(`[data-mixer-slider="${addrs[1]}"]`);
      s1.value = "160";
      s1.dispatchEvent(new Event("input", { bubbles: true }));
    }, remoteAddrs);
    await new Promise((r) => setTimeout(r, 200));

    const sinkGains = await p1.evaluate((addrs) => ({
      g0: document.querySelector(`audio[data-sink-peer="${addrs[0]}"]`)?.getAttribute("data-sink-gain"),
      g1: document.querySelector(`audio[data-sink-peer="${addrs[1]}"]`)?.getAttribute("data-sink-gain"),
      stillOpen: !!document.querySelector('[data-popover="call-mixer"]'),
    }), remoteAddrs);
    if (sinkGains.g0 !== "0.45" || sinkGains.g1 !== "1.60" || !sinkGains.stillOpen) {
      logFail(`Unexpected mixer/sink state: ${JSON.stringify(sinkGains)}`);
    }
    await p1.keyboard.press("Escape");

    // Epoch ratchet + cam toggle must NOT reset peer gains
    await p1.evaluate(() => window.cotillaApp.rotateKey());
    await p2.click('button[title="Turn On Camera"]');
    await new Promise((r) => setTimeout(r, 800));
    const gainsAfterTransitions = await p1.evaluate((addrs) => ({
      g0: window.cotillaApp.getPeerGain(addrs[0]),
      g1: window.cotillaApp.getPeerGain(addrs[1]),
    }), remoteAddrs);
    if (gainsAfterTransitions.g0 !== 0.45 || gainsAfterTransitions.g1 !== 1.6) {
      logFail(`Peer gains shifted after rotateKey/cam toggle: ${JSON.stringify(gainsAfterTransitions)}`);
    }
    logPass("Non-blocking Call Audio Mixer & peer volume stability across key rotation/cam toggle verified.");

    // -----------------------------------------------------------------------
    // STEP 4: Layout Defaults, Speaker Stability, Click-Toggle & Screen-Share Auto-Presenter
    // -----------------------------------------------------------------------
    logStep("4/5", "3-Peer Grid Default, Speaker Stability, Click-Toggle & Screen-Share Auto-Presenter...");
    const nestedButtons = await p1.evaluate(() => document.querySelectorAll("button button").length);
    if (nestedButtons !== 0) logFail(`Found ${nestedButtons} invalid nested <button> elements!`);

    const initialLayout = await p1.evaluate(() => ({
      mode: document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode"),
      tiles: Array.from(document.querySelectorAll("[data-tile-id]")).map((el) => ({
        id: el.getAttribute("data-tile-id"),
        rect: el.getBoundingClientRect().toJSON(),
      })),
    }));
    if (initialLayout.mode !== "split") {
      logFail(`Expected 3-peer Group Call to default to Grid ('split'), got '${initialLayout.mode}'`);
    }

    // Verify strictly ID ASC order & zero shift under rapid speaking changes
    const tileIds = initialLayout.tiles.map((t) => t.id);
    const sortedIds = [...tileIds].sort((a, b) => a.toLowerCase().localeCompare(b.toLowerCase()));
    if (JSON.stringify(tileIds) !== JSON.stringify(sortedIds)) {
      logFail(`Tiles not in deterministic ID ASC order: got ${JSON.stringify(tileIds)}, want ${JSON.stringify(sortedIds)}`);
    }

    for (let i = 0; i < 4; i++) {
      await p2.evaluate((on) => window.__cotillaTestMedia.setSpeaking(on), i % 2 === 0);
      await p3.evaluate((on) => window.__cotillaTestMedia.setSpeaking(on), i % 2 === 1);
      await new Promise((r) => setTimeout(r, 250));
      const snap = await p1.evaluate(() =>
        Array.from(document.querySelectorAll("[data-tile-id]")).map((el) => ({
          id: el.getAttribute("data-tile-id"),
          x: el.getBoundingClientRect().x,
          y: el.getBoundingClientRect().y,
        }))
      );
      if (JSON.stringify(snap.map((s) => s.id)) !== JSON.stringify(tileIds)) {
        logFail("DOM tile order shifted during speaking!");
      }
      for (let j = 0; j < snap.length; j++) {
        if (Math.abs(snap[j].x - initialLayout.tiles[j].rect.x) > 1 || Math.abs(snap[j].y - initialLayout.tiles[j].rect.y) > 1) {
          logFail(`Tile ${snap[j].id} shifted coordinates during speaking!`);
        }
      }
    }
    logPass("3-peer Grid default, ID-ASC ordering, zero nested <button>s & zero shift under speaking verified.");

    // Click-to-toggle cycle: Grid -> Presenter (Peer 2) -> Carousel (Peer 3) -> Main Stage -> Grid
    const targetTile1 = `cam:${remoteAddrs[0]}`;
    const targetTile2 = `cam:${remoteAddrs[1]}`;
    await p1.click(`[data-tile-click-surface="${targetTile1}"]`);
    await p1.waitForFunction(
      (id) =>
        document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode") === "stage" &&
        document.querySelector("[data-stage-tile-id]")?.getAttribute("data-stage-tile-id") === id,
      { timeout: 5000 },
      targetTile1
    );
    const dupInCarousel = await p1.evaluate(
      (id) => !!document.querySelector(`[data-carousel-strip] [data-tile-id="${id}"]`),
      targetTile1
    );
    if (dupInCarousel) logFail(`Pinned stage tile ${targetTile1} was duplicated in carousel!`);

    await p1.click(`[data-tile-click-surface="${targetTile2}"]`);
    await p1.waitForFunction(
      (id) => document.querySelector("[data-stage-tile-id]")?.getAttribute("data-stage-tile-id") === id,
      { timeout: 5000 },
      targetTile2
    );

    // Click main stage tile -> returns to Grid
    await p1.click(`[data-tile-click-surface="${targetTile2}"]`);
    await p1.waitForFunction(
      () => document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode") === "split",
      { timeout: 5000 }
    );

    // Clicking ⋮ menu button in Grid MUST NOT switch to Presenter
    await p1.click(`[data-tile-menu-btn="${targetTile1}"]`);
    await new Promise((r) => setTimeout(r, 150));
    const modeAfterMenu = await p1.evaluate(() => document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode"));
    if (modeAfterMenu !== "split") logFail(`Clicking ⋮ menu inadvertently switched mode to ${modeAfterMenu}`);
    await p1.keyboard.press("Escape");
    logPass("Click-to-toggle Grid <-> Presenter cycle & overlay button isolation verified.");

    // Screen-share auto-Presenter + user Grid override freedom
    await p2.click('button[title="Share Screen"]');
    await p1.waitForFunction(
      () =>
        document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode") === "stage" &&
        (document.querySelector("[data-stage-tile-id]")?.getAttribute("data-stage-tile-id") || "").startsWith("screen:"),
      { timeout: 15000 }
    );
    const screenTileId = await p1.evaluate(() => document.querySelector("[data-stage-tile-id]")?.getAttribute("data-stage-tile-id"));
    // User overrides back to Grid while screen share continues
    await p1.click(`[data-tile-click-surface="${screenTileId}"]`);
    await p1.waitForFunction(
      () => document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode") === "split",
      { timeout: 5000 }
    );
    await new Promise((r) => setTimeout(r, 1000));
    const modeStillGrid = await p1.evaluate(() => document.querySelector("[data-layout-mode]")?.getAttribute("data-layout-mode"));
    if (modeStillGrid !== "split") logFail("User Grid override during ongoing screen share was overridden!");
    await p2.click('button[title="Stop Screen Share"]');
    logPass("Screen-share auto-Presenter and user Grid override freedom verified.");

    // -----------------------------------------------------------------------
    // STEP 5: Mute Preservation on Re-Entry & Listen-Only Fallback on Mic Denial
    // -----------------------------------------------------------------------
    logStep("5/5", "Mute Preservation on Stage Re-Entry & Permission-Denied Listen-Only Fallback...");
    await p1.click('button[title="Mute Microphone"]');
    await p1.waitForSelector('button[title="Enable Microphone"]', { visible: true, timeout: 5000 });
    await p1.evaluate(() => {
      window.cotillaApp.joinGroupCall();
    });
    await new Promise((r) => setTimeout(r, 300));
    const stillMuted = await p1.evaluate(() => window.cotillaApp.micEnabled === false);
    if (!stillMuted) logFail("Re-entering active call forced muted mic back on!");

    // Peer 4 joins with mic permission denied -> stays in call listen-only
    const ctx4 = await browser.createBrowserContext();
    const p4Obj = await openSeededPage(ctx4, inviteURL, "Peer4-Denied", { denyMicPermission: true });
    const p4 = p4Obj.page;
    await p4.waitForFunction(() => window.cotillaApp.inRoom && window.cotillaApp.directPeerCount >= 2, { timeout: 25000 });
    await clickButtonByText(p4, "Group Call");
    await p4.waitForFunction(() => window.cotillaApp.callJoined === true && window.cotillaApp.micEnabled === false, { timeout: 10000 });
    await waitCallStats(p4, (s) => s.secondaryPeerCount >= 2 && s.sframe.decryptedAudio > 0 && s.sframe.pipeErrors === 0, 20000, "P4 listen-only SFrame");
    logPass("Mute preservation and permission-denied listen-only fallback verified.");

    for (const obj of [p1Obj, p2Obj, p3Obj, p4Obj]) {
      if (obj.errors.length > 0) {
        logFail(`Uncaught page errors on ${obj.label}: ${obj.errors.join("; ")}`);
      }
    }

    await Promise.all([ctx1.close(), ctx2.close(), ctx3.close(), ctx4.close()]);
    console.log(`\n${colorBold}${colorGreen}>>> ALL AUDIO & CALL LAYOUT E2E TESTS PASSED! <<<${colorReset}\n`);
  } catch (err) {
    logFail(err?.stack || String(err));
  } finally {
    if (browser) await browser.close();
  }
})();
