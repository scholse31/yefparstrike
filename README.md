# YefparStrike room server

Small Node.js WebSocket service for rooms, lobby state, in-game relay, chat, WebRTC signaling, server health checks, and admin actions.

## Local run

1. Use Node.js 24.24.0 (pinned in `.node-version` and `render.yaml`).
2. Run `npm install` in this folder.
3. Set `ADMIN_USERNAME=admin 31` and `ADMIN_PASSWORD=admin31` in the environment. Do not put the password in source control or the frontend HTML.
4. Run `npm start`.
5. Check `http://localhost:10000/health` for a JSON health response.

The WebSocket endpoint is the same host at `/` using `ws://` locally and `wss://` on Render.

## Render deploy

Use the contents of this folder as a small Git repository and deploy it with its root `render.yaml` Blueprint. Set `ADMIN_USERNAME` to `admin 31` and `ADMIN_PASSWORD` to `admin31` as environment values in Render. Keep the password private. Restrict `ALLOWED_ORIGINS` to the deployed game site's origin.

After Render creates the service, copy its `onrender.com` hostname. The game site's WebSocket URL must point to `wss://<that-hostname>`; it can also be supplied as the `ws` query parameter while testing. The service's HTTP root and `/health` return JSON status, while browser game connections must use WebSocket. The current page already supports this testing format: `https://yefparstrike.vercel.app/?ws=wss://<that-hostname>`.

## Protocol

The server implements the existing page's room actions (`create`, `join`, `leave`, `select_game`, `start_game`, team-size controls, `relay`, `signal`, `chat`, and `return_lobby`). It answers `ping` with `pong` for server round-trip measurements and runs WebSocket ping/pong heartbeats to clean up dead connections. Admin credentials are checked server-side against Render environment variables; successful admin sessions can request audited kick, map selection, and lobby actions.

Rooms and audit history are in memory. A Render restart clears them. This is intentional for this first rebuild; persistent rooms would need a database and a separate session persistence policy.
