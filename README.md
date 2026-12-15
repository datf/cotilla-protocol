# Cotilla

Privacy should not mean trusting someone else's server with your messages.

Cotilla lets you chat, share files, and make voice or video calls without storing anything on a third-party server. No accounts required. No message database. No ads. No tracking pixels.

Clean. Direct. Fast. Reliable.

You only need a small signaling server to act as a doorway into the network. Once two devices find each other, the server steps out of the way. Everything else goes straight peer-to-peer over WebRTC and is end-to-end encrypted with [RFC 9420](https://www.rfc-editor.org/rfc/rfc9420.html) (MLS). When everyone leaves a room, it is gone.

![Cotilla Web Client Demo](https://raw.githubusercontent.com/datf/p2p-chat-web-client/master/docs/demo.svg)

---

## Install the Signaling Server

Pick your Linux distribution below. These commands install the `cotilla` service using signed packages.

> Want the web chat served right away on the same server? Add `cotilla-webchat` to the install command (for example, `sudo apt-get install -y cotilla cotilla-webchat`).

### Debian / Ubuntu

```bash
sudo apt-get update
sudo apt-get install -y --no-install-recommends ca-certificates curl
sudo install -d -m 0755 /usr/share/keyrings
curl -fsSL https://deb.repos.datf.net/repo.gpg | sudo tee /usr/share/keyrings/datf.gpg > /dev/null
printf 'Types: deb\nURIs: https://deb.repos.datf.net\nSuites: stable\nComponents: main\nSigned-By: /usr/share/keyrings/datf.gpg\n' \
  | sudo tee /etc/apt/sources.list.d/datf.sources > /dev/null
sudo apt-get update
sudo apt-get install -y --no-install-recommends cotilla
```

### Fedora

```bash
printf '[datf]\nname=DATF RPM Repo\nbaseurl=https://rpm.repos.datf.net/$basearch\nenabled=1\ngpgcheck=1\nrepo_gpgcheck=1\ngpgkey=https://rpm.repos.datf.net/gpg.key\n' \
  | sudo tee /etc/yum.repos.d/datf.repo > /dev/null
sudo dnf install -y cotilla
```

### Arch Linux

```bash
curl -fsSL https://arch.repos.datf.net/gpg.key -o /tmp/datf.gpg
FPR=$(gpg --show-keys --with-colons /tmp/datf.gpg | awk -F: '/^fpr:/ {print $10; exit}')
sudo pacman-key --add /tmp/datf.gpg
sudo pacman-key --lsign-key "$FPR"
rm -f /tmp/datf.gpg
printf '\n[datf]\nSigLevel = Required DatabaseRequired\nServer = https://arch.repos.datf.net/$arch\n' \
  | sudo tee -a /etc/pacman.conf > /dev/null
sudo pacman -Syu cotilla
```

### Alpine Linux

*(Uses `doas`. If you use `sudo` or a root shell, swap `doas` accordingly.)*

```sh
wget -qO- https://apk.repos.datf.net/datf@repos.datf.net.rsa.pub \
  | doas tee /etc/apk/keys/datf@repos.datf.net.rsa.pub > /dev/null
echo "https://apk.repos.datf.net" | doas tee -a /etc/apk/repositories > /dev/null
doas apk add --no-cache cotilla
```

### Start It Up

1. Start the service:
   - Debian / Ubuntu / Fedora / Arch: `sudo systemctl enable --now cotilla`
   - Alpine: `doas rc-service cotilla start`
2. Open UDP port `49265` in your firewall for direct WebRTC connections.
3. Put an HTTPS reverse proxy (like Caddy or Nginx) in front of `localhost:49265`. Browsers require HTTPS (`wss://`) for WebRTC audio and video calls.

---

## Run the Web Client

You have two quick options:

**Option 1 — Serve it directly from your server (easiest):**  
Install the `cotilla-webchat` package alongside `cotilla`. Your server automatically switches `/` to the web chat app. Open `https://your-domain/` in any browser and start a room.

**Option 2 — Seed the web app peer-to-peer:**  
Keep the tiny bootstrap page on your server and run a seeder node anywhere with the single-file Svelte bundle:

```bash
cotilla \
  -signaling wss://your-domain/ws \
  -bundle cotilla-svelte.html \
  -manifest cotilla-svelte.manifest.json
```

If you omit `-manifest` and pass `-publisher-key publisher.json`, `cotilla` signs the bundle automatically. To build the bundle yourself from source, see [`READ_MORE.md`](READ_MORE.md).

---

## Use the Native Client

Grab the desktop or mobile build from the [native client repo](https://github.com/datf/p2p-chat-native-client), then point it at your signaling server:

1. Open **Cotilla** and click **Settings** (bottom right).
2. Select **Network & Appearance**.
3. Set **Signaling Gateway** to `wss://your-domain/ws`.
4. Click **Save**.

Now click **Create Burner Room** and share the invite link or QR code. Anyone connected to the same gateway can join right away.

You can also pass the gateway from the command line:

```bash
Cotilla --signaling wss://your-domain/ws
```

![Cotilla Native Client Demo](https://raw.githubusercontent.com/datf/p2p-chat-native-client/master/docs/demo.svg)

---

## Want the Technical Details?

Protocol architecture, TreeKEM MLS internals, HyParView routing, building from source, WASM/C libraries, and the full test suite are documented in [`READ_MORE.md`](READ_MORE.md).
