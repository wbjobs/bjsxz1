# Offline-push APNS three-tier routing + admin load-status

- **Date:** 2026-06-15
- **Status:** Approved (pending spec review)
- **Area:** offline iOS push (APNS) in `src/worker/message.js`, namespace config in `src/base/namespace.js`, admin API in `src/logic`

## 1. Background / problem

Offline iOS pushes are delivered by the worker process `src/worker/message.js` (`postForIOS`). Today the APNS config it uses is resolved like this (`src/worker/message.js:140-161`):

- If the message carries **no** `apnsName`, it goes straight to the **global** `/` namespace's `default` apns (`namespace.data['/'].apnsObj['default']`) and ignores the message's own namespace entirely.
- If the message **does** carry an `apnsName` that does not exist in its namespace, it returns `apnsName ... not exists` and drops the iOS push.

So there is only an "explicit name, else global default" model. The business needs three configurable tiers — **namespace default**, **room override**, and **global fallback** — and there is currently no way to configure them.

Separately, APNS providers are constructed inside the worker (`apnProviders`, keyed `nspKey-apnsName`), and per `app.json` there are **2 worker processes** plus **2 logic processes** (pm2). Admin endpoints run in the *logic* process, which holds the apns *config* but not the worker's provider-build result — so today there is no way to see, from the admin API, whether a given namespace's apns configs actually loaded.

## 2. Goals

1. Replace the offline-push apns resolution with a four-step precedence (explicit → room override → namespace default → global fallback), falling through on any miss.
2. Let each namespace configure a **room → apnsName** override map, hot-reloadable through the existing namespace-save flow.
3. Use the convention that the apns entry named `default` in a namespace is that namespace's default tier (no new field).
4. Expose, via the admin API, the per-apns **load status** for a namespace, reported per worker process.
5. Fix the fail-over provider-key bug that the new routing depends on.

## 3. Non-goals (explicitly preserved, not modified)

- `no_send_apns` (per-client, per-room send suppression) — the check at `src/worker/message.js:189` stays exactly as is.
- The existing `POST /api/auth/room-apns` endpoint and `clientService.roomApns` / `roomLeaveMessage` (they edit `no_send_apns`; they are **not** provider routing). The new room override is a distinct concept with a distinct name (`room_apns_map`).
- The online-push path (`src/logic/push.js`) — it already stores `apnsName` as-is (or absent); all new resolution lives in the offline worker.
- The namespace hot-reload mechanism itself (`nsp_save` / `nsp_del` pub/sub, `apnsChangeListeners`).

## 4. Decisions (from brainstorming)

| # | Decision |
|---|----------|
| Routing order | explicit `msg.apnsName` → room override → namespace default → global default; **fall through the full chain** on any miss (including an explicit name that isn't found). |
| Namespace default | **Convention**: the apns entry named `default` in that namespace's `apns_list`. No new field. |
| Room override storage | In the **namespace config** (`room_apns_map`), saved via existing `/namespace/save`, hot-reloaded via `nsp_save`. |
| Room map update semantics | **Merge**: incoming keys merge onto the stored map; a key whose value is `''`/`null` is removed. |
| Load status | **Per-worker**: each worker writes provider-build ok/error to redis; admin aggregates and shows per-worker rows. |
| Fail-over fix | **Include it** — store the rebuilt provider under the correct `nspKey-apnsName` key. |

## 5. Detailed design

### 5.1 Resolution contract — `src/worker/apns-resolver.js` (NEW, pure module)

A side-effect-free module so it can be unit-tested without booting redis/apn:

```js
// resolveApns(msg, nspData, apnProviders) -> { nspKey, apnsName, providerKey, apnsConfig, apnProvider } | null
function resolveApns(msg, nspData, apnProviders) {
  const candidates = [];
  const nsp = nspData[msg.namespace];

  // tier 1: explicit name on the message (within the message's namespace)
  if (msg.apnsName) candidates.push([msg.namespace, msg.apnsName]);
  // tier 2: room override for the message's namespace
  if (nsp && nsp.room_apns_map && nsp.room_apns_map[msg.room]) {
    candidates.push([msg.namespace, nsp.room_apns_map[msg.room]]);
  }
  // tier 3: namespace default (convention: apns named 'default')
  candidates.push([msg.namespace, 'default']);
  // tier 4: global fallback
  candidates.push(['/', 'default']);

  for (const [nspKey, apnsName] of candidates) {
    const n = nspData[nspKey];
    const apnsConfig = n && n.apnsObj && n.apnsObj[apnsName];
    if (!apnsConfig) continue;                       // name not configured -> fall through
    const providerKey = nspKey + '-' + apnsName;
    return { nspKey, apnsName, providerKey, apnsConfig, apnProvider: apnProviders[providerKey] };
  }
  return null;
}
module.exports = { resolveApns };
```

Notes:
- A candidate whose apns name is not present in `apnsObj` is skipped; the loop continues — this is the "fall through full chain" behaviour.
- The resolver returns the resolved `apnProvider` (which may be `undefined` if the provider failed to build). The caller keeps the existing `if (!apnProvider)` guard so a missing provider is reported as before.
- Returning `null` means no tier matched any configured apns → caller records `result: 'no apns matched'` and skips iOS push (same effect as today's `no default apns`).

### 5.2 `src/worker/message.js` changes

1. **Require the resolver:** `const { resolveApns } = require('./apns-resolver');`
2. **`postForIOS` resolution block** (`:140-161`) is replaced by:
   ```js
   const resolved = resolveApns(msg, namespace.data, apnProviders);
   if (!resolved) {
     return await _redis.hmset(redis_p_m_i + msg.id, { result: 'no apns matched' });
   }
   let { nspKey, apnsName, providerKey, apnsConfig, apnProvider } = resolved;
   apnsResult += 'apnsEnv:' + apnsConfig.apns_env + '  ';
   if (!apnProvider) {
     logger.error('no apns provider namespace: ' + nspKey + '  apnsName:' + apnsName);
     return await _redis.hmset(redis_p_m_i + msg.id, { result: 'apnProvider not exists' });
   }
   ```
   Everything after this (per-client loop, the `no_send_apns` check at `:189`, `leaveMessage` / `device_token` checks, ack-set diff) is **unchanged**.
3. **`createApnProvider`** (`:62-84`) returns `{ provider, error }` instead of a bare provider, capturing the catch reason in `error` (string or `null`).
4. **apnsChangeListener** (`:46-60`) updated to record load status:
   ```js
   namespace.addApnsChangeListener(function (apns, nspKey) {
     let providerKey = nspKey + '-' + apns.name;
     let old = apnProviders[providerKey];
     if (old) { old.shutdown(); delete apnProviders[providerKey]; }
     let { provider, error } = createApnProvider(apns);
     apnProviders[providerKey] = provider;
     writeApnsLoadStatus(nspKey, apns.name, error);   // best-effort, fire-and-forget
   });
   ```
   `writeApnsLoadStatus(nspKey, apnsName, error)` does:
   ```js
   _redis.hset(
     redis_a_l_s + nspKey,
     apnsName + '@' + WORKER_ID,
     JSON.stringify({ ok: !error, error: error || null, ts: Date.now() })
   ).catch(e => logger.error('write apns load status err ' + e));
   ```
   where `WORKER_ID = (argv.n || 'na')` and `redis_a_l_s = config.redis_apns_load_status_prefix`.
5. **Fail-over fix** (`:202-205`): use the resolved `providerKey` instead of `msg.apnsName`:
   ```js
   apnProvider.shutdown();
   delete apnProviders[providerKey];
   let rebuilt = createApnProvider(apnsConfig).provider;
   apnProvider = rebuilt;
   if (apnProvider) { apnProviders[providerKey] = apnProvider; /* retry send ... */ }
   ```
   (`providerKey` is in scope from the resolver result.)

### 5.3 `src/base/namespace.js` changes (config + hot reload)

1. Add `room_apns_map` to `nspKeys` (`:41`) so it flows through `_util.pick`, `getFn`, and `saveFn`. (`nspKList` is derived from `nspKeys`, so it is covered automatically.)
2. **`getFn`** (`:244-256`): extend the JSON-parse special case so both `apns_list` **and** `room_apns_map` are `JSON.parse`d when present.
3. **`saveFn`** (`:383-438`): add `room_apns_map` handling mirroring `apns_list`:
   - If `nsp.room_apns_map` is a plain object: load the stored map (`hmget ... 'room_apns_map'`, JSON-parse, default `{}`), then for each incoming `[room, name]` — if `name` is `''`/`null` delete `stored[room]`, else `stored[room] = name`. Set `nsp.room_apns_map = JSON.stringify(stored)` before `hmset`, then assign the merged **object** back onto `nsp` before `_saveFn(nsp)` and the `nsp_save` publish (same pattern used for `apns_list` at `:434`).
   - Else (`room_apns_map` not in payload): `delete nsp.room_apns_map` so the save does not overwrite the stored value.
4. **`delFn`** (`:372-378`, `flushAll` branch): also `await _redis.del(redis_a_l_s + key)` to clear that namespace's load-status hash. Add `const redis_a_l_s = config.redis_apns_load_status_prefix;` near the other prefix consts.
5. `_saveFn` (`:440-455`) needs no change — it already copies every field (including `room_apns_map`) from the incoming nsp onto the in-memory `nspObj`. A `room_apns_map`-only change therefore propagates to all processes immediately and requires **no provider rebuild** (providers are per apns name, independent of the room map).

### 5.4 `src/config/index.js` change

Add to `defaultConfig()` (`:83-122`):
```js
redis_apns_load_status_prefix: 'apns_load_s_',   // per-namespace hash of apns build status, field <apnsName>@<workerId>
```
(ioredis auto-prepends `config.redis_prefix`, so the effective key is e.g. `p_apns_load_s_/foo`.)

### 5.5 Admin load-status service + routes

**New module `src/logic/apns-status.js`** exporting `status(key)`:
- Read config via `namespaceService.get(key)` → gives `apns_list` (array of `{name,...}`) and `room_apns_map` (object).
- `HGETALL redis_a_l_s + key`; for each field, split on the **last** `@` into `apnsName` / `workerId`, JSON-parse the value into `{ ok, error, ts }`, group by `apnsName`.
- Read the global hash `HGETALL redis_a_l_s + '/'` and pick the `default` entries for `globalFallback`.
- Build response:
  ```jsonc
  {
    "namespace": "/foo",
    "namespaceDefault": "default" | null,        // present in apns_list?
    "roomApnsMap": { "roomA": "prod" },
    "apns": [
      { "name": "default", "configured": true, "loaded": true,
        "workers": [ { "worker": "1", "ok": true,  "error": null, "ts": 1718000000000 },
                     { "worker": "2", "ok": false, "error": "ENOENT cert", "ts": 1718000000000 } ] }
    ],
    "globalFallback": { "name": "default", "loaded": true,
                        "workers": [ { "worker": "1", "ok": true, "error": null, "ts": 0 } ] }
  }
  ```
- Per-apns `loaded = workers.length > 0 && workers.every(w => w.ok)`.
- An apns that is **configured but has no status from any worker** → `{ configured: true, loaded: false, reason: "no worker reported", workers: [] }`.

**Routes in `src/logic/server.js`** (mirrors the existing `reportOnline` / `reportOnlineAdmin` self-vs-any pattern at `:29` and `:68-75`, and `currentMessageStat` at `:39`):
- `router.get('/api/auth/namespace/apns-status', apnsStatus)` → `apnsStatusService.status(ctx.state.namespace)` (caller's own namespace = "当前命名空间").
- `router.get('/api/admin/namespace/apns-status', apnsStatusAdmin)` → `apnsStatusService.status(ctx.query.key)` (any namespace).

## 6. Files to change

| File | Change |
|------|--------|
| `src/worker/apns-resolver.js` | **NEW** — pure `resolveApns(msg, nspData, apnProviders)`. |
| `src/worker/message.js` | require resolver; replace resolution block; `createApnProvider` returns `{provider,error}`; listener writes load status; fail-over uses correct `providerKey`. |
| `src/base/namespace.js` | add `room_apns_map` to `nspKeys`; parse in `getFn`; merge/`''`-delete in `saveFn`; clear status hash in `delFn(flushAll)`. |
| `src/config/index.js` | add `redis_apns_load_status_prefix`. |
| `src/logic/apns-status.js` | **NEW** — `status(key)` service. |
| `src/logic/server.js` | two new routes + handlers. |
| `test/apns-resolver.test.js` | **NEW** — unit tests for the resolver (see §7). |

## 7. Test plan

No test framework exists today (`package.json` `test` is a stub) and most modules do real redis/apn I/O. The highest-risk logic — the resolution precedence — is now a pure function, so:

- **`test/apns-resolver.test.js`** uses Node's built-in `assert` (no new deps), runnable via `node test/apns-resolver.test.js`. It builds an in-memory `nspData` (e.g. `/foo` with `apnsObj: { default, prod }` and `room_apns_map: { vip: 'prod' }`; `/` with `apnsObj: { default }`) and an `apnProviders` map, then asserts a case table:
  1. explicit `apnsName` present and configured → tier 1.
  2. explicit `apnsName` present but **not** configured → falls through to room/namespace/global.
  3. no `apnsName`, room has override → tier 2.
  4. no `apnsName`, no room override, namespace has `default` → tier 3.
  5. no `apnsName`, namespace has no `default` → tier 4 (global).
  6. nothing configured anywhere → `null`.
  7. resolved `providerKey` is `nspKey-apnsName` and picks the right entry from `apnProviders`.

Redis/APNS side effects (status writes, provider construction, the per-client send loop) are left to manual / integration verification — adding mocks or a real-redis harness is out of scope unless requested.

## 8. Risks & compatibility

- **Behaviour change:** messages with no `apnsName` that previously hit the global default may now resolve to a namespace `default` or room override if those exist. This is the intended change; namespaces without a `default` and without a room override still fall back to global, matching today.
- **Explicit-name-not-found:** previously dropped the push (`apnsName not exists`); now falls through. Intended per decision table.
- **Fail-over fix** touches the reconnect path (`:202-205`); approved.
- **Status writes** are best-effort and must never block or fail a push (errors only logged).
- Untouched: `no_send_apns`, `/api/auth/room-apns`, online push, hot-reload pub/sub.

## 9. Open questions

None.
