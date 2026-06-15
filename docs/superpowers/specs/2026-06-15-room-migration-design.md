# Room Migration Three-Phase Design

## Overview

Current room migration (`transfer`) is a single fire-and-forget operation: the logic layer updates Redis historical sets, publishes to a Redis channel, and the socket layer performs `socket.join/leave` with no visibility into impact, no audit trail, and no way to revert.

This design introduces a three-phase workflow — **Preview**, **Execute**, **Rollback** — where:

1. **Preview** reports how many users and clients will be affected, without making any changes.
2. **Execute** performs the migration, writes a migration record to Redis, and aligns all Redis keys (historical sets, online sets, user-room relationships).
3. **Rollback** reads the migration record and precisely reverses the operation for all online sockets and Redis data.

## Architecture

The system follows a **Logic-layer-driven** architecture:

- **Logic layer** (brain): validates input, queries Redis for statistics, performs all Redis writes via `MULTI/EXEC`, generates migration records, publishes commands to the Redis channel.
- **Socket layer** (muscle): subscribes to the Redis channel, performs `socket.emit` for event broadcasting, calls `socket.join/leave` which triggers adapter updates to in-memory maps and online Redis keys.

```
Preview:
  Client → Logic → Redis (read-only queries) → Client

Execute:
  Client → Logic → Redis MULTI/EXEC (all historical keys)
                  → Write migration record
                  → Publish to Redis channel
                        → Socket layer → socket.emit + socket.join/leave
                                         → Adapter updates online Redis keys + memory

Rollback:
  Client → Logic → Read migration record
                  → Redis MULTI/EXEC (reverse operations)
                  → Update record status
                  → Publish rollback to Redis channel
                        → Socket layer → reverse socket.join/leave for online sockets
```

## Data Model

### Migration Record

Stored as a Redis Hash with TTL:

```
Key:     transfer_record_{transferId}
TTL:     86400 seconds (24 hours)
Fields:
  namespace      string              e.g. "/demo"
  type           "join" | "leave"    operation type
  sourceRooms    JSON string         e.g. '["room1","room2"]'
  targetRoom     string              e.g. "room3"
  timestamp      number              Unix ms timestamp
  status         "executed" | "rolled_back"
  affectedSids   JSON string         e.g. '["sid1","sid2",...]'
  affectedUsers  JSON string         e.g. '["user1","user2",...]'
```

### Redis Key Alignment

The following Redis keys are involved in room membership. The table shows which layer is responsible for updating each key during the execute/rollback phases:

| Redis Key Pattern | Description | Layer |
|---|---|---|
| `t_r_c_s_{nsp_room}` | Historical total clients in room | Logic |
| `t_i_r_c_s_{nsp_room}` | Historical total iOS clients in room | Logic |
| `t_a_r_c_s_{nsp_room}` | Historical total Android clients in room | Logic |
| `t_c_a_r_s_{sid}` | Historical rooms a client has joined | Logic |
| `r_c_s_{nsp_room}` | Currently online clients in room | Socket (adapter) |
| `i_r_c_s_{nsp_room}` | Currently online iOS clients in room | Socket (adapter) |
| `a_r_c_s_{nsp_room}` | Currently online Android clients in room | Socket (adapter) |
| `r_u_s_{nsp_room}` | Users in room | Socket (adapter) |
| `u_r_s_{nsp_user}` | Rooms a user belongs to | Socket (adapter) |
| `r_s_{nsp}` | Room set for namespace | Socket (adapter) |
| `t_a_r_s_{nsp}` | Historical all-room set | Socket (adapter) |
| `t_c_a_r_s_{sid}` | Historical all-room set per client | Logic |

**Key change from current implementation**: The current `transfer` logic only updates `t_r_c_s_`, `t_i_r_c_s_`, and `t_a_r_c_s_`. The new design adds updates to `t_c_a_r_s_{sid}` (per-client historical room set), which was previously missing.

## API Design

### 1. Preview

```
POST /api/auth/transfer/preview
```

**Request body:**
```json
{
  "sourceRooms": ["room1", "room2"],
  "targetRoom": "room3",
  "type": "join"
}
```

**Response:**
```json
{
  "clientCount": 150,
  "userCount": 80,
  "iosClientCount": 60,
  "androidClientCount": 70,
  "sourceRooms": ["room1", "room2"],
  "targetRoom": "room3",
  "type": "join"
}
```

**Logic flow:**

1. Validate parameters (namespace existence, room name format, array lengths).
2. `SUNION` across `t_r_c_s_{nsp_sourceRoom}` for all sourceRooms → get all affected SIDs.
3. Count SIDs → `clientCount`.
4. `SUNION` across `t_i_r_c_s_{nsp_sourceRoom}` → count → `iosClientCount`.
5. `SUNION` across `t_a_r_c_s_{nsp_sourceRoom}` → count → `androidClientCount`.
6. `SUNION` across `r_u_s_{nsp_sourceRoom}` → count → `userCount`.
7. Return statistics. No writes performed.

### 2. Execute

```
POST /api/auth/transfer/execute
```

**Request body:**
```json
{
  "sourceRooms": ["room1", "room2"],
  "targetRoom": "room3",
  "type": "join"
}
```

**Response:**
```json
{
  "transferId": "a1b2c3d4-...",
  "clientCount": 150,
  "userCount": 80,
  "iosClientCount": 60,
  "androidClientCount": 70,
  "status": "executed"
}
```

**Logic flow:**

1. Validate parameters.
2. Query affected SIDs and users (same as Preview steps 2-6).
3. Generate `transferId` (UUID).
4. Build Redis `MULTI` pipeline:
   - For join: `SADD t_r_c_s_{nsp_targetRoom}` allSids
   - For leave: `SREM t_r_c_s_{nsp_targetRoom}` allSids
   - Same for `t_i_r_c_s_` with iosSids and `t_a_r_c_s_` with androidSids
   - For each SID: `SADD/SREM t_c_a_r_s_{sid}` targetRoom
5. Execute `MULTI/EXEC`. If it fails, return error — no record written, no publish.
6. Write migration record: `HMSET transfer_record_{transferId}` with all fields, `EXPIRE 86400`.
7. Publish to Redis channel `redis_room_transfer_channel`:
   ```json
   {
     "action": "execute",
     "transferId": "a1b2c3d4-...",
     "namespace": "/demo",
     "type": "join",
     "sourceRooms": ["room1", "room2"],
     "targetRoom": "room3"
   }
   ```
8. Return response with transferId and counts.

**Socket layer behavior (on receiving Redis message):**

1. Parse message, verify `action === "execute"`.
2. Look up namespace from `global._ipush_ioApp.nsps`.
3. `namespace.adapter.unionSid(sourceRooms)` → get locally connected SIDs.
4. For each SID:
   - Check if socket should actually be moved (e.g., for join: not already in targetRoom).
   - `socket.emit('joinRoom'/'leaveRoom', data)` — broadcast event to client.
   - `socket.join(roomName)` / `socket.leave(roomName)` — triggers adapter to update memory maps and online Redis keys.

### 3. Rollback

```
POST /api/auth/transfer/rollback
```

**Request body:**
```json
{
  "transferId": "a1b2c3d4-..."
}
```

**Response:**
```json
{
  "transferId": "a1b2c3d4-...",
  "rolledBackClientCount": 145,
  "skippedDisconnectedCount": 5,
  "status": "rolled_back"
}
```

**Logic flow:**

1. Read `transfer_record_{transferId}` from Redis.
2. Validate record exists and `status === "executed"`. If not, return error.
3. Parse record fields: `namespace`, `type`, `sourceRooms`, `targetRoom`, `affectedSids`, `affectedUsers`.
4. Build reverse Redis `MULTI`:
   - If original type was `join`: `SREM` affectedSids from `t_r_c_s_{nsp_targetRoom}`, etc.
   - If original type was `leave`: `SADD` affectedSids back to `t_r_c_s_{nsp_targetRoom}`, etc.
   - Reverse `t_c_a_r_s_{sid}` operations.
5. Execute `MULTI/EXEC`.
6. Update record: `HSET transfer_record_{transferId} status "rolled_back"`.
7. Publish rollback to Redis channel:
   ```json
   {
     "action": "rollback",
     "transferId": "a1b2c3d4-...",
     "namespace": "/demo",
     "type": "join",
     "sourceRooms": ["room1", "room2"],
     "targetRoom": "room3"
   }
   ```
8. Return response.

**Socket layer behavior (on receiving rollback message):**

1. Parse message, verify `action === "rollback"`.
2. Look up namespace.
3. Determine the reverse operation on `targetRoom`:
   - If original type was `join` → reverse is `socket.leave(targetRoom)` + emit `leaveRoom`.
   - If original type was `leave` → reverse is `socket.join(targetRoom)` + emit `joinRoom`.
   - SourceRooms membership is never modified by transfer, so no action needed on sourceRooms.
4. For each locally connected socket that was affected:
   - Perform reverse `socket.join/leave` on `targetRoom` only.
   - Emit reverse event to client.
5. Sockets that have disconnected since the execute are simply skipped (their Redis data was already corrected in step 4).

## Backward Compatibility

The existing `POST /api/auth/transfer` endpoint is preserved. Its internal behavior is updated to match the execute phase (including updating `t_c_a_r_s_{sid}`), but it does not write a migration record or return a transferId. This ensures existing API consumers continue to work.

## Error Handling

| Scenario | Behavior |
|---|---|
| Preview with empty sourceRooms | Returns all counts as 0 |
| Execute Redis MULTI failure | Returns error, no record written, no publish |
| Rollback with expired/missing transferId | Returns 404 error |
| Rollback with already rolled-back record | Returns error: "already rolled back" |
| Socket join/leave failure for individual socket | Log error, continue processing remaining sockets |

## Edge Cases

1. **Concurrent transfers**: Two transfers targeting the same sourceRooms may see stale preview results. This is acceptable — the execute phase reads fresh data.

2. **Disconnected sockets during rollback**: Redis data is corrected regardless. Socket layer only operates on `namespace.connected` sockets. Reconnecting clients will be handled correctly by the adapter's `addAll` on their next join.

3. **Large-scale transfers** (10,000+ SIDs): The Redis MULTI pipeline is batched in groups of 1,000 SIDs to avoid excessively large transactions. Each batch is a separate MULTI/EXEC.

4. **Leave rollback semantics**: A leave operation removes SIDs from targetRoom. Its rollback adds those SIDs back to targetRoom. SourceRooms membership is not affected by leave or its rollback.

## File Changes

| File | Changes |
|---|---|
| `src/logic/transfer.js` | Add `preview()`, `execute()`, `rollback()` functions. Retain existing `transfer()` for backward compatibility (internally delegates to execute without record). Add `t_c_a_r_s_` updates. |
| `src/logic/server.js` | Add three routes: `POST /api/auth/transfer/preview`, `POST /api/auth/transfer/execute`, `POST /api/auth/transfer/rollback`. |
| `src/socket/transfer.js` | Extend message protocol with `action` field. Refactor `transferFn` to handle both `execute` and `rollback` actions with appropriate socket operations. |
| `src/config/index.js` | Add `redis_transfer_record_prefix: 'transfer_record_'` and `transfer_record_ttl: 86400` to `defaultConfig()`. |

## What Stays the Same

- Authentication/authorization middleware (`auth.js`) — unchanged.
- Socket adapter `addAll`/`del`/`delAll` — unchanged, continues to manage online Redis keys and memory maps.
- Online statistics reporting (`report-online.js`) — unchanged, reads the same Redis keys.
- Push logic — unchanged.
- Client handshake — unchanged.
