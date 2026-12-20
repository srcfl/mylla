# Running your own relay, such as `mylla.myllra.io`

A relay is where two devices meet that cannot reach each other directly, as when both are behind a router. It helps them to connect directly, and where that does not work, it passes their traffic on. Two devices can also pair there with a code (`mylla pair`), wherever they are. This runs `mylla-relay` in one container on a small server: an [iroh relay](https://github.com/n0-computer/iroh/tree/main/iroh-relay) that knows who may use it (`crates/mylla-relay`).

**The relay keeps no files, not even encrypted.** It can write nothing but its own certificate. It sees the addresses and ids of the devices, when two of them pair, and when and how much they send, never what. To have your files available while your laptop is off, have another device of your own that is on, such as a seed (`mylla daemon --seed`).

## 1. DNS and ports

Point an `A` record (and `AAAA`, if the server has IPv6) for your domain, here `mylla.myllra.io`, to the server. It has to point there directly, not through a proxy such as Cloudflare's. Open these ports:

| Port | For |
|---|---|
| 443/tcp | The relay, and its Let's Encrypt certificate |
| 80/tcp | A check that devices make to see whether they are behind a sign-in page, as in a hotel |
| 7842/udp | Telling devices how others see their address, so that they can connect directly |

## 2. Start

The server needs Docker with Compose. For another domain than `mylla.myllra.io`, change `--hostname` in `docker-compose.yml` first. Let's Encrypt gets the address `hostmaster@<hostname>`; `--contact` names another.

```sh
git clone https://github.com/srcfl/mylla.git
cd mylla/dist/vps
(umask 077; echo "MYLLA_RELAY_TOKEN=$(openssl rand -hex 32)" > .env)
docker compose up -d                        # builds the program the first time
curl -fsS https://mylla.myllra.io/healthz   # {"status":"ok",...}
```

A small server may be too slow to build on, or run out of memory. Build on your own computer then, from the root of the repository, and send the result. Then the server needs only `docker-compose.yml` and `.env`:

```sh
docker build --platform linux/arm64 -f dist/vps/Dockerfile -t mylla-relay .   # or linux/amd64
docker save mylla-relay | gzip | ssh <server> docker load
```

Only devices with the token get to use the relay, since its traffic costs you money. There is one exception: while a device with the token waits with a pairing code, one device without it gets in to pair, at most until the code runs out. `docker compose logs` is empty unless something went wrong. To see how much went through, run `curl -s http://127.0.0.1:9090/metrics | grep bytes` on the server.

## 3. Your devices

On your first device, add the relay and the token from `.env` to `config.toml` in Mylla's home (`~/.local/share/mylla`), and start the daemon again:

```toml
relay = "https://mylla.myllra.io"
relay_token = "<the token>"
```

`mylla status` says so if a device cannot use the relay, as with a wrong token. Keep the file to yourself (`chmod 600`).

The others get both when they pair. `mylla pair --folder <name>` on the first device shows a code that ends in `@mylla.myllra.io`. Type all of it on the new device, which then finds the first one from any network. If it says that it is yours and you let it in, it gets the token, sealed so that the relay cannot read it, and keeps it in `relay.toml` in its home. What its `config.toml` says about the relay comes first. A device of another person pairs the same way, but does not get the token: without it, it cannot use the relay, so give it the token by hand if it should.

To change the token, change it in `.env`, run `docker compose up -d`, and change it on your devices, in `config.toml` or `relay.toml`.
