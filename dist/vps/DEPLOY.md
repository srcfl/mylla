# Deploying `mylla.myllra.io` on a small VPS

This runs a single container with **`mylla daemon --seed`** behind **Caddy** (automatic Let's Encrypt HTTPS):

- **Always-on sync seed:** keeps your shared folders synced 24/7 even when laptops sleep.
- **Zero-knowledge share relay (`https://mylla.myllra.io/s/<id>#<key>`):** accepts pre-encrypted 64 KiB AES-256-GCM chunks from `mylla send`, serves the 42 KiB WebAssembly BLAKE3 verifier to any browser, enforces a disk quota (default 20 GiB, configurable via `share_max_gib` in `/data/config.toml`), and automatically deletes expired shares every 5 minutes. The VPS **never** sees decryption keys, filenames, or plaintext.

## 1. DNS

Create an `A` (and optionally `AAAA`) DNS record under `myllra.io`:

```text
mylla.myllra.io  ->  <YOUR_VPS_IP>
```

Open ports `80/tcp`, `443/tcp`, and `443/udp` on the VPS firewall.

## 2. Start on the VPS

```sh
git clone https://github.com/srcfl/mylla.git
cd mylla/dist/vps

cat > .env <<EOF
MYLLA_DOMAIN=mylla.myllra.io
MYLLA_SHARE_UPLOAD_TOKEN=$(openssl rand -hex 32)
EOF
chmod 600 .env
cat .env   # copy the token for your laptop config below

docker compose up -d --build
```

Verify it is live:

```sh
curl -fsS https://mylla.myllra.io/healthz   # prints: ok
```

*(Optional: to also connect this seed node to your Myllra channels, put a `config.toml` with `myllra = "https://myllra.io"` inside the `mylla-data` volume and join folders with `docker compose exec mylla-seed mylla join <ticket>`.)*

## 3. Configure your laptop / agents

Add two lines to `~/.local/share/mylla/config.toml`:

```toml
share_relay = "https://mylla.myllra.io"
share_upload_token = "<same token as in VPS .env>"
```

Now, from any terminal or agent (via MCP `send`) or the local Web UI (`mylla ui --open`):

```sh
mylla send ~/Desktop/big-demo.mov --expires 7d --note "Demo recording"
```

Mylla encrypts locally, uploads only ciphertext to `mylla.myllra.io`, and prints:

```text
https://mylla.myllra.io/s/<id>#<key>
```

The relay keeps a link for at most 30 days, so it refuses `--expires 0` and anything longer.

You can close your laptop immediately. Anyone can open that link in any browser (decrypted & BLAKE3-verified in WebAssembly) or download via `mylla receive <url>`. Revoking with `mylla sends --revoke <id>` deletes the ciphertext from `mylla.myllra.io`. If the relay cannot be reached, the command says that the link still works, and the laptop's daemon tries again every 30 s.
