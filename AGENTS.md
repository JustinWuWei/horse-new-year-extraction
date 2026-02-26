# AGENTS.md

## Cursor Cloud specific instructions

### Project overview

A Three.js + TypeScript + Vite 3D browser game ("赤焰马年：新春搜打撤") with a WebSocket relay server for multiplayer. See `README.md` for full details.

### Services

| Service | Port | Command | Notes |
|---|---|---|---|
| Vite Dev Server (frontend) | 5173 | `npm run dev` | Serves game + admin panel with HMR |
| WebSocket Relay Server | 3001 | `npm run dev:server` | Multiplayer only; single-player works without it |
| Both together | 5173 + 3001 | `npm run dev:all` | Uses `concurrently` to start both |

### Key development notes

- **No lint tool or test framework** is configured; the only checks available are `tsc --noEmit` (frontend) and `cd server && npx tsc --noEmit` (server).
- `npm run build` runs `tsc && vite build` for the frontend. Server build: `npm run build:server`.
- The Vite config proxies `/ws` to `ws://localhost:3001`, so the WebSocket server must be running for multiplayer features during dev.
- `npm install` at the root triggers `postinstall` which also runs `cd server && npm install`, so a single `npm install` sets up everything.
- No external services (databases, Redis, etc.) are required.
- Admin panel is available at `/admin.html`.
