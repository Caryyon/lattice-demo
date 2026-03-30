# WAIKOLOA LIVE

A real-time family trip board for the Hawaii vacation at Hilton Waikoloa Village, Big Island.

## Features

- Check in with name + emoji + status ("Cary - at the pool")
- Post trip moments to a live feed
- Like moments with the shaka
- See who is currently online
- Day counter showing "DAY N OF HAWAII"
- Real-time updates via WebSocket

## Architecture

```
+------------------+     +-------------------+     +------------------+
|                  |     |                   |     |                  |
|  Browser Client  |<--->|  Axum SSR Server  |<--->|   SpacetimeDB    |
|  (Vanilla JS)    | WS  |  (Rust + Maud)    | HTTP|   (WASM Module)  |
|                  |     |                   |     |                  |
+------------------+     +-------------------+     +------------------+
```

### SpacetimeDB Module (`./module/`)

Tables:
- `TripMember` - Family members with name, status, emoji, online status
- `Moment` - Trip moments with text, emoji, likes
- `TripStats` - Active count, total moments, trip start timestamp

Reducers:
- `check_in(name, status, emoji)` - Upsert member
- `post_moment(text, emoji)` - Add moment (max 280 chars)
- `like_moment(moment_id)` - Increment likes
- `on_connect` / `on_disconnect` - Track active count

### Axum Server (`./server/`)

- Serves SSR HTML via Maud templates
- WebSocket endpoint `/ws` for real-time updates
- Polls SpacetimeDB via HTTP REST API
- Fans out updates to all connected browser clients

## Local Development

### Prerequisites

- Rust 1.87+
- SpacetimeDB CLI (`spacetime`)
- A running SpacetimeDB instance

### Setup SpacetimeDB Module

```bash
# Install SpacetimeDB CLI if needed
curl -sSf https://spacetimedb.com/install | sh

# Build and publish the module
cd module
spacetime build
spacetime publish waikoloa-live --server http://localhost:3000
```

### Run the Server

```bash
cd server
SPACETIMEDB_URL=http://localhost:3000 cargo run
```

The server will be available at http://localhost:3800

### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `SPACETIMEDB_URL` | `http://localhost:3000` | SpacetimeDB instance URL |
| `MODULE_NAME` | `waikoloa-live` | SpacetimeDB module name |
| `PORT` | `3800` | Server listen port |
| `RUST_LOG` | `info` | Log level |

## Production Deployment

### Docker Build

```bash
cd server
docker build -t waikoloa-live .
docker run -p 3800:3800 \
  -e SPACETIMEDB_URL=http://spacetimedb:3000 \
  -e MODULE_NAME=waikoloa-live \
  waikoloa-live
```

### Kubernetes

Manifests are in the infrastructure repo at `apps/lattice-demo/`:

```bash
kubectl apply -k /path/to/infrastructure/apps/lattice-demo/
```

This deploys to `demo.lattice.black` with TLS via Let's Encrypt.

### GitHub Actions

Push to `main` triggers automatic build and push to `ghcr.io/caryyon/lattice-demo:latest`.

## Visual Design

Tropical meets tech aesthetic:
- Background: Deep ocean blue-black (#020d1a)
- Primary: Bioluminescent cyan (#00f5d4)
- Secondary: Sunset coral (#ff6b35)
- Tertiary: Volcanic gold (#f7c948)
- Glass morphism cards with blur effects
- Wave animation overlay
- DM Mono + Space Grotesk fonts
- Mobile-first responsive layout

## Project Structure

```
lattice-demo/
  module/
    Cargo.toml
    src/lib.rs          # SpacetimeDB WASM module
  server/
    Cargo.toml
    src/main.rs         # Axum SSR server + inline CSS/JS
    Dockerfile
  .github/
    workflows/
      deploy.yml        # CI/CD pipeline
  README.md
```

## License

MIT
