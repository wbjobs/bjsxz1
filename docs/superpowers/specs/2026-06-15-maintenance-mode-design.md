# Namespace Maintenance Mode Design

## Problem

Current namespace "offline" behavior is too coarse for operational use:
- Setting `offline = 'on'` immediately rejects new connections at handshake
- Existing connections are kicked with a random delay (5s-5min) via adapter offline listener
- No way for clients to prepare for disconnection (save state, notify users)
- No visibility into remaining connection count during the process
- `delAll()` skips cleanup when `offline == 'on'`, causing `disconnect_callback` to not fire

Operations team needs a three-phase graceful shutdown: reject new connections, batch-notify existing clients, then disconnect.

## Solution: Maintenance Mode with Manual Phase Transitions

### Status Model

Add a new `status` field to namespace data alongside the existing `offline` field (dual-write for backward compatibility).

**Redis namespace hash `p_nsp_s_{key}`:**

```
existing fields...
status: 'off' | 'draining' | 'offline'   (new)
offline: 'on' | 'off'                     (existing, kept in sync)
```

**Dual-write rules:**

| status | offline | Meaning |
|--------|---------|---------|
| `off` | `off` | Normal operation |
| `draining` | `off` | Reject new connections, clients being notified/disconnected |
| `offline` | `on` | Fully disconnected (existing semantics) |

**State transitions:**

```
off --(drain API)--> draining --(set-offline API)--> offline
 ^                      |                              |
 +---------(set-online API)---------------------------+
```

Valid transitions:
- `off -> draining`: drain API (rejects new connections, starts batch disconnect)
- `draining -> offline`: set-offline API (finalizes shutdown)
- `draining -> off`: set-online API (cancels drain, restores normal operation)
- `offline -> off`: set-online API (restores normal operation)
- `off -> offline`: set-offline API with `force: true` (fast path, existing behavior via save with offline='on')

**Constraints:**
- `draining` state blocks push/transfer (same as offline)
- `draining` state allows `disconnect_callback` to fire normally (unlike offline)
- `draining -> offline` transition checks connection count; returns remaining count if non-zero unless `force: true`

### Connection Acceptance Changes

**`src/socket/handshake.js`:**

Replace:
```js
if (nspData.offline == 'on') {
  socket.disconnect();
  return next(new Error('this namespace offline'));
}
```

With:
```js
if (nspData.status === 'offline' || nspData.status === 'draining') {
  socket.disconnect();
  const msg = nspData.status === 'draining'
    ? 'this namespace is draining'
    : 'this namespace offline';
  return next(new Error(msg));
}
```

**`src/logic/push.js` and `src/logic/transfer.js`:**

Replace `nspConfig.offline == 'on'` with:
```js
if (nspConfig.status === 'offline' || nspConfig.status === 'draining') {
  apiError.throw('this namespace is not available');
}
```

**`src/socket/home-adapter.js` `delAll()` safety valve:**

Replace `namespace.data[nspName].offline == 'on'` with `namespace.data[nspName].status === 'offline'`.

Semantic change: `draining` state does NOT trigger the safety valve. Cleanup runs normally during draining, meaning `disconnect_callback` fires and Redis data is properly updated.

### Drain Execution Mechanism

**Architecture:** Centralized timer + Redis pub/sub broadcast (Approach A).

**Flow:**

1. Admin calls drain API on a logic node
2. Logic node validates namespace status is `off`
3. Logic node updates Redis: `status = 'draining'`
4. Logic node publishes to `nsp_save` channel (all nodes update in-memory status)
5. Logic node publishes to new `nsp_drain` channel with `{ key, batch_size, batch_interval }`
6. Each socket node receives `nsp_drain`, creates a `DrainController` for its local connections
7. Each DrainController independently executes: emit `maintenance_warning` to a batch, wait `batch_interval`, disconnect the batch
8. Each disconnect goes through normal `delAll()` cleanup (fires `disconnect_callback`, updates Redis sets)
9. Admin polls status API to monitor `connected_remaining` via `SCARD c_s_{nsp}`

**New module `src/socket/drain-controller.js`:**

```js
class DrainController {
  constructor(nsp) { ... }

  async start(batchSize, batchInterval) {
    this.active = true;
    const sockets = Object.values(this.nsp.connected);
    this.total = sockets.length;
    this.currentBatch = 0;

    for (let i = 0; i < sockets.length && this.active; i += batchSize) {
      const batch = sockets.slice(i, i + batchSize);

      // Notify clients
      batch.forEach(socket => {
        socket.emit('maintenance_warning', {
          phase: 'prepare',
          deadline: batchInterval
        });
      });

      // Wait for interval
      await sleep(batchInterval * 1000);

      // Disconnect this batch
      if (!this.active) break;
      batch.forEach(socket => {
        if (socket.connected) {
          socket._force_disconnect = true;
          socket.disconnect();
        }
      });

      this.currentBatch++;
    }

    this.active = false;
  }

  getStatus() {
    return {
      active: this.active,
      remaining: Object.keys(this.nsp.connected).length,
      total: this.total,
      currentBatch: this.currentBatch
    };
  }

  cancel() {
    this.active = false;
  }
}
```

**Pub/sub integration in `src/socket/index.js`:**

Subscribe to new `nsp_drain` channel. On message, find the local namespace instance and start a DrainController.

**DrainController cancellation:** When `set-online` is called, the logic node sets `status: 'off'` and publishes via `nsp_save`. Each socket node updates its in-memory cache and calls `drainController.cancel()` if one is active for that namespace. The DrainController's loop checks `this.active` before each batch, so cancellation takes effect at the next batch boundary.

**Existing offline listener in `home-adapter.js`:** Retained but narrowed to only trigger when `status === 'offline'` (not draining). Serves as fallback for force-disconnect scenarios.

### Management API

All endpoints under `/api/admin/`, admin auth required.

**POST `/api/admin/namespace/drain`**

```json
// Request
{
  "namespace": "my_app",
  "batch_size": 100,
  "batch_interval": 5
}

// Response
{
  "status": "draining",
  "connected_before": 523,
  "message": "drain started, use /status to check progress"
}

// Errors
// 400: namespace not found
// 409: namespace already draining or offline
```

**POST `/api/admin/namespace/set-offline`**

```json
// Request
{
  "namespace": "my_app",
  "force": false
}

// Response (all cleared)
{ "status": "offline", "remaining": 0 }

// Response (connections remain, force=false)
{ "error": "still have 42 connections", "remaining": 42 }

// Response (force=true)
{ "status": "offline", "force_disconnected": 42, "message": "all connections force disconnected" }
```

When `force: true`, the logic node sets `status: 'offline'` and publishes via `nsp_save`. All socket nodes receive the update, their offline listener fires, and remaining connections are force-disconnected. Valid from both `draining` and `off` states.

**POST `/api/admin/namespace/set-online`**

```json
// Request
{ "namespace": "my_app" }

// Response
{ "status": "off", "message": "namespace restored to online" }
```

Cancels any active DrainController, resets status to `off`.

**GET `/api/admin/namespace/status/:key`**

```json
// Response
{
  "namespace": "my_app",
  "status": "draining",
  "offline": "off",
  "drain": {
    "active": true,
    "connected_total": 523,
    "connected_remaining": 42,
    "current_batch": 4,
    "batch_size": 100,
    "batch_interval": 5
  }
}
```

`drain` object only present when `status === 'draining'`. `connected_remaining` sourced from `SCARD c_s_{nsp}`.

### Existing API Impact

| API | Change |
|-----|--------|
| `POST /api/admin/namespace/save` | Accept `status` field; dual-write `offline` + `status` |
| `GET /api/admin/namespace/list` | Return `status` field |
| `GET /api/admin/namespace/clear/:key` | Pre-check: `status === 'offline'` (was `offline == 'on'`) |
| `GET /api/admin/namespace/flush/:key` | Pre-check: `status === 'offline'` |
| `POST /api/admin/namespace/clear-realtime-data` | Pre-check: `status === 'offline'` |
| `GET /api/auth/report/online` | No change (reads live Redis data) |

### Disconnect Callback Enhancement

Add `reason` field to `disconnect_callback` POST body:

```json
{
  "query": { "uuid": "...", "userid": "...", "platform": "..." },
  "reason": "maintenance"
}
```

Reason values:

| reason | Scenario |
|--------|----------|
| `network` | Normal network disconnection (existing default) |
| `maintenance` | Disconnected by server during draining |
| `clear` | Disconnected by clear-realtime-data |

Business systems can use `reason` to decide follow-up actions (e.g., suppress "user went offline" alerts when `reason === 'maintenance'`).

### Namespace Save Compatibility

`saveFn` behavior with `status` and `offline` fields:

- Request has no `status` field: keep current status unchanged (don't disrupt active draining)
- Request has `status` field: validate state transition
- Request has `offline: 'on'` (legacy caller): set `status: 'offline'`
- Request has `offline: 'off'` (legacy caller): set `status: 'off'`

### Cross-Node Synchronization

No new pub/sub channels needed for status sync. The existing `nsp_save` channel carries the updated namespace data (including `status`) to all nodes. Only `nsp_drain` is a new channel, used specifically to trigger drain execution.

### Online Statistics

No new Redis data structures needed. `c_s_{nsp}` (online client set) naturally decrements as each batch disconnects. Both `reportOnline` and `status` API read from the same Redis source.

### Files to Modify

| File | Changes |
|------|---------|
| `src/base/namespace.js` | Add `status` to `nspKeys`; dual-write logic in `saveFn`/`_saveFn`; add draining listener registration; update offline checks to status checks |
| `src/socket/handshake.js` | Check `status` instead of `offline` |
| `src/socket/home-adapter.js` | `delAll()` safety valve checks `status`; offline listener narrowed to `status === 'offline'` |
| `src/socket/index.js` | Subscribe to `nsp_drain` pub/sub channel |
| `src/socket/drain-controller.js` | **New file** — DrainController class |
| `src/logic/server.js` | Add 4 new API routes (drain, set-offline, set-online, status) |
| `src/logic/push.js` | Check `status` instead of `offline` |
| `src/logic/transfer.js` | Check `status` instead of `offline` |
| `src/config/index.js` | Add `nsp_drain` to Redis channel key prefix definitions |
