# Namespace Maintenance Mode Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a three-phase graceful maintenance mode for namespaces: reject new connections, batch-notify and disconnect existing clients, with management visibility into remaining connections.

**Architecture:** New `status` field on namespace (off/draining/offline) with dual-write to existing `offline` field. Drain execution via Redis pub/sub broadcast to all socket nodes, each running a DrainController that emits `maintenance_warning` events and disconnects clients in configurable batches. All internal checks switch from `offline` to `status`.

**Tech Stack:** Node.js, Socket.IO 2.3.0, ioredis 4.16.3, Koa 2.11.0

**Note:** This project has no test framework configured (`npm test` is a no-op). Changes should be verified through manual testing against a local Redis instance. A `test-manual.js` script is provided in Task 7 for smoke testing.

---

## File Structure

| File | Action | Responsibility |
|------|--------|---------------|
| `src/config/index.js` | Modify | Add `redis_nsp_drain_channel` key prefix |
| `src/base/namespace.js` | Modify | Status field, dual-write, status management APIs (drain/setOffline/setOnline/getStatus) |
| `src/socket/handshake.js` | Modify | Check `status` instead of `offline` |
| `src/logic/push.js` | Modify | Check `status` instead of `offline` |
| `src/logic/transfer.js` | Modify | Check `status` instead of `offline` |
| `src/socket/home-adapter.js` | Modify | `delAll` safety valve, offline listener narrowing, disconnect reason |
| `src/socket/drain-controller.js` | **Create** | DrainController class for batch disconnect execution |
| `src/socket/index.js` | Modify | Subscribe to `nsp_drain` channel, integrate DrainController |
| `src/logic/server.js` | Modify | Add 4 new admin API routes |

---

### Task 1: Config Channel Key

**Files:**
- Modify: `src/config/index.js:83-123`

- [ ] **Step 1: Add nsp_drain channel key to defaultConfig**

In `src/config/index.js`, inside the `defaultConfig()` return object, add the following line after the `redis_room_transfer_channel` entry (around line 117):

```js
    redis_nsp_drain_channel: 'nsp_drain',                                      //维护模式排空指令的订阅频道
```

- [ ] **Step 2: Verify config loads correctly**

Run: `node -e "const c = require('./src/config'); console.log(c.redis_nsp_drain_channel)"`
Expected: `nsp_drain`

- [ ] **Step 3: Commit**

```bash
git add src/config/index.js
git commit -m "feat: add nsp_drain channel key to config"
```

---

### Task 2: Namespace Data Layer — Status Field & Dual-Write

**Files:**
- Modify: `src/base/namespace.js:41` (nspKeys)
- Modify: `src/base/namespace.js:46` (listeners array)
- Modify: `src/base/namespace.js:71-81` (exports)
- Modify: `src/base/namespace.js:87-92` (clearRealtimeDataFn check)
- Modify: `src/base/namespace.js:153-158` (clearLegacyClientFn check)
- Modify: `src/base/namespace.js:307-312` (delFn check)
- Modify: `src/base/namespace.js:382-438` (saveFn)
- Modify: `src/base/namespace.js:440-455` (_saveFn)

- [ ] **Step 1: Add `status` to nspKeys and add drainingListeners array**

In `src/base/namespace.js`, change line 41:

```js
const nspKeys = 'key name connect_callback disconnect_callback auth_passwd apns_list update_date client_ip callback_auth offline status';
```

Add after line 46 (after `const offlineListeners = [];`):

```js
const drainingListeners = [];
```

- [ ] **Step 2: Update exports to include new functions**

Replace the `module.exports` block (lines 71-81) with:

```js
module.exports = {
  del: delFn,
  save: saveFn,
  get: getFn,
  list: listFn,
  data: nspObj,
  drain: drainFn,
  setStatus: setStatusFn,
  getStatus: getStatusFn,
  addOfflineListener: addOfflineListenerFn,
  addDrainingListener: addDrainingListenerFn,
  addApnsChangeListener: addApnsChangeListenerFn,
  clearRealtimeData: clearRealtimeDataFn,
  clearLegacyClient: clearLegacyClientFn,
}
```

- [ ] **Step 3: Update clearRealtimeDataFn offline check**

In `clearRealtimeDataFn` (line 91-92), replace:

```js
  let offline = await _redis.hmget(redis_n_s + nspName, 'offline');
  if (offline[0] !== 'on') apiError.throw('namespace must be set offline on');
```

With:

```js
  let statusArr = await _redis.hmget(redis_n_s + nspName, 'status');
  let status = statusArr[0] || 'off';
  if (status !== 'offline') apiError.throw('namespace must be set to offline status');
```

- [ ] **Step 4: Update clearLegacyClientFn offline check**

In `clearLegacyClientFn` (line 157-158), replace:

```js
  let offline = await _redis.hmget(redis_n_s + nspName, 'offline');
  if (offline[0] !== 'on') apiError.throw('namespace must be set offline on');
```

With:

```js
  let statusArr = await _redis.hmget(redis_n_s + nspName, 'status');
  let status = statusArr[0] || 'off';
  if (status !== 'offline') apiError.throw('namespace must be set to offline status');
```

- [ ] **Step 5: Update delFn offline check**

In `delFn` (line 311-312), replace:

```js
  let offline = await _redis.hmget(redis_n_s + key, 'offline');
  if (offline[0] !== 'on') apiError.throw('namespace must be set offline on');
```

With:

```js
  let statusArr = await _redis.hmget(redis_n_s + key, 'status');
  let status = statusArr[0] || 'off';
  if (status !== 'offline') apiError.throw('namespace must be set to offline status');
```

- [ ] **Step 6: Update saveFn to handle status field and dual-write**

In `saveFn` (line 382-438), make these changes:

First, change the `nsp = _util.pick(nsp, nspKeys);` line (386) — this is already correct since we added `status` to `nspKeys` in Step 1.

Then, in the new namespace block (lines 388-392), add `status` initialization:

```js
  let isExists = await _redis.exists(redis_n_s + nsp.key);
  if (!isExists) {
    await _redis.zadd(redis_n_k_z, 0, nsp.key);
    nsp.offline = 'off';
    nsp.status = 'off';
  }
```

After the `nsp.update_date = Date.now();` line (431) and before the `await _redis.hmset(...)` line (432), add dual-write logic:

```js
  nsp.update_date = Date.now();

  // Dual-write: sync status <-> offline
  if (nsp.status && !nsp.offline) {
    nsp.offline = nsp.status === 'offline' ? 'on' : 'off';
  } else if (nsp.offline && !nsp.status) {
    nsp.status = nsp.offline === 'on' ? 'offline' : 'off';
  } else if (nsp.status) {
    nsp.offline = nsp.status === 'offline' ? 'on' : 'off';
  }
  // If status not provided in this save, keep existing status unchanged
  if (!nsp.status) {
    let existingStatus = await _redis.hmget(redis_n_s + nsp.key, 'status');
    nsp.status = existingStatus[0] || (nsp.offline === 'on' ? 'offline' : 'off');
    nsp.offline = nsp.status === 'offline' ? 'on' : 'off';
  }

  await _redis.hmset(redis_n_s + nsp.key, nsp);
```

- [ ] **Step 7: Update _saveFn to check status and trigger draining listeners**

Replace the entire `_saveFn` function (lines 440-455) with:

```js
function _saveFn(nsp) {
  if (!(nsp.key in nspObj)) {
    nspObj[nsp.key] = {};
  }
  var oldNsp = nspObj[nsp.key];
  for (var k in nsp) {
    if (k == 'key') continue;
    oldNsp[k] = nsp[k];
  }
  // Backward compatibility: if status is missing, derive from offline
  if (!oldNsp.status) {
    oldNsp.status = oldNsp.offline === 'on' ? 'offline' : 'off';
  }
  if (nsp.status === 'offline') {
    offlineListeners.forEach(function (listener) {
      listener(nsp.key, nsp);
    });
  }
  if (nsp.status === 'draining') {
    drainingListeners.forEach(function (listener) {
      listener(nsp.key, nsp);
    });
  }
  createApnsObj(oldNsp);
}
```

- [ ] **Step 8: Add drainFn, setStatusFn, getStatusFn, addDrainingListenerFn**

Add these functions at the end of the file (after `addOfflineListenerFn` at line 485):

```js
function addDrainingListenerFn(listener) {
  drainingListeners.push(listener);
}

/**
 * Set namespace status with state transition validation.
 * Used by drain/set-offline/set-online admin APIs.
 */
async function setStatusFn(key, newStatus, options) {
  if (!key) apiError.throw('key is null');
  if (key.indexOf('/') != 0) key = '/' + key;

  let nspData = nspObj[key];
  if (!nspData) apiError.throw('namespace not found');

  let currentStatus = nspData.status || (nspData.offline === 'on' ? 'offline' : 'off');

  // Validate transitions
  let validTransitions = {
    'off': ['draining', 'offline'],
    'draining': ['offline', 'off'],
    'offline': ['off']
  };

  if (!validTransitions[currentStatus] || !validTransitions[currentStatus].includes(newStatus)) {
    apiError.throw('invalid status transition from ' + currentStatus + ' to ' + newStatus);
  }

  let offline = newStatus === 'offline' ? 'on' : 'off';
  await _redis.hmset(redis_n_s + key, { status: newStatus, offline: offline });

  // Update in-memory cache directly so listeners see the correct state
  nspObj[key] = nspObj[key] || {};
  nspObj[key].status = newStatus;
  nspObj[key].offline = offline;

  // Publish to nsp_save so all nodes update their cache and trigger listeners
  let fullNsp = await getFn(key);
  fullNsp.status = newStatus;
  fullNsp.offline = offline;
  _saveFn(fullNsp);
  _redis_pub.publish(nspSaveChannel, JSON.stringify(fullNsp));

  return fullNsp;
}

/**
 * Enter draining mode: reject new connections and broadcast drain command to socket nodes.
 */
async function drainFn(key, batchSize, batchInterval) {
  if (!key) apiError.throw('key is null');
  if (key.indexOf('/') != 0) key = '/' + key;
  if (!batchSize || batchSize < 1) apiError.throw('batch_size must be a positive number');
  if (!batchInterval || batchInterval < 0) apiError.throw('batch_interval must be a non-negative number');

  let nspData = nspObj[key];
  if (!nspData) apiError.throw('namespace not found');

  let currentStatus = nspData.status || (nspData.offline === 'on' ? 'offline' : 'off');
  if (currentStatus !== 'off') {
    apiError.throw('namespace must be in off status to start draining, current: ' + currentStatus);
  }

  // Get current connection count before draining
  let clientCount = await _redis.scard(redis_c_s + key);

  // Set status to draining
  await setStatusFn(key, 'draining');

  // Publish drain command to socket nodes
  _redis_pub.publish(config.redis_nsp_drain_channel, JSON.stringify({
    key: key,
    batch_size: batchSize,
    batch_interval: batchInterval
  }));

  return {
    status: 'draining',
    connected_before: clientCount
  };
}

/**
 * Get namespace maintenance status including drain progress.
 */
async function getStatusFn(key) {
  if (!key) apiError.throw('key is null');
  if (key.indexOf('/') != 0) key = '/' + key;

  let nspData = nspObj[key];
  if (!nspData) apiError.throw('namespace not found');

  let currentStatus = nspData.status || (nspData.offline === 'on' ? 'offline' : 'off');
  let clientCount = await _redis.scard(redis_c_s + key);

  let result = {
    namespace: key,
    status: currentStatus,
    offline: nspData.offline || 'off',
    connected_remaining: clientCount
  };

  return result;
}
```

- [ ] **Step 9: Verify namespace module loads**

Run: `node -e "const ns = require('./src/base/namespace'); console.log(Object.keys(ns)); console.log('drain:', typeof ns.drain); console.log('setStatus:', typeof ns.setStatus); console.log('getStatus:', typeof ns.getStatus)"`
Expected: Should print all exported function names without errors, `drain`, `setStatus`, `getStatus` should be `function`.

- [ ] **Step 10: Commit**

```bash
git add src/base/namespace.js
git commit -m "feat: add status field, dual-write, drain/setStatus/getStatus to namespace module"
```

---

### Task 3: Connection Acceptance — Status Checks

**Files:**
- Modify: `src/socket/handshake.js:35-38`
- Modify: `src/logic/push.js:54-55`
- Modify: `src/logic/transfer.js:37-38`

- [ ] **Step 1: Update handshake.js offline check**

In `src/socket/handshake.js`, replace lines 35-38:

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
    var msg = nspData.status === 'draining'
      ? 'this namespace is draining'
      : 'this namespace offline';
    return next(new Error(msg));
  }
```

- [ ] **Step 2: Update push.js offline check**

In `src/logic/push.js`, replace lines 54-55:

```js
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
```

With:

```js
  } else if (nspConfig.status === 'offline' || nspConfig.status === 'draining') {
    apiError.throw('this namespace is not available');
```

- [ ] **Step 3: Update transfer.js offline check**

In `src/logic/transfer.js`, replace lines 37-38:

```js
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
```

With:

```js
  } else if (nspConfig.status === 'offline' || nspConfig.status === 'draining') {
    apiError.throw('this namespace is not available');
```

- [ ] **Step 4: Commit**

```bash
git add src/socket/handshake.js src/logic/push.js src/logic/transfer.js
git commit -m "feat: switch connection acceptance checks from offline to status field"
```

---

### Task 4: Adapter — Safety Valve, Offline Listener, Disconnect Reason

**Files:**
- Modify: `src/socket/home-adapter.js:71-83` (offline listener)
- Modify: `src/socket/home-adapter.js:316-323` (delAll safety valve)
- Modify: `src/socket/home-adapter.js:416-436` (disconnect callback)

- [ ] **Step 1: Update delAll safety valve**

In `src/socket/home-adapter.js`, replace the safety valve in `Adapter.prototype.delAll` (lines 316-323):

```js
Adapter.prototype.delAll = async function (socket, fn) {
  const nspName = socket.nsp.name;
  //如果所属命名空间数据有问题直接中断执行
  //socket._force_disconnect 为 true 的连接为服务器强制中断的连接，这是不需要考虑命名空间的数据，强制下线
  if ((nspName == '/' || !namespace.data[nspName] || namespace.data[nspName].offline == 'on') && socket._force_disconnect !== true) {
    fn && fn();
    return;
  }
```

With:

```js
Adapter.prototype.delAll = async function (socket, fn) {
  const nspName = socket.nsp.name;
  //如果所属命名空间数据有问题直接中断执行
  //socket._force_disconnect 为 true 的连接为服务器强制中断的连接，不需要考虑命名空间的数据，强制下线
  //draining 状态下正常走清理流程（触发 disconnect_callback、更新 Redis）
  //只有 offline 状态或命名空间不存在时才跳过清理
  var nsp = namespace.data[nspName];
  var skipCleanup = (nspName == '/' || !nsp || nsp.status === 'offline') && socket._force_disconnect !== true;
  if (skipCleanup) {
    fn && fn();
    return;
  }
```

- [ ] **Step 2: Update disconnect callback to include reason**

In the `delAll` internal function (around lines 416-436), replace the disconnect callback section:

```js
  //发送下线通知到第三方服务器
  let nspData = namespace.data[nspName];
  if (nspName != '/' && nspData.disconnect_callback) {

    request({
      url: nspData.disconnect_callback,
      method: 'post',
      json: true,
      headers: {
        cookie: socket.handshake.headers.cookie,
        authorization: nspData.callback_auth,
        namespace: nspName
      },
      body: {
        query: socket.handshake.query
      }
    }, function (err, response, body) {
      //....
    });

  }
```

With:

```js
  //发送下线通知到第三方服务器
  let nspData = namespace.data[nspName];
  if (nspName != '/' && nspData.disconnect_callback) {

    request({
      url: nspData.disconnect_callback,
      method: 'post',
      json: true,
      headers: {
        cookie: socket.handshake.headers.cookie,
        authorization: nspData.callback_auth,
        namespace: nspName
      },
      body: {
        query: socket.handshake.query,
        reason: socket._disconnect_reason || 'network'
      }
    }, function (err, response, body) {
      //....
    });

  }
```

- [ ] **Step 3: Narrow offline listener to status === 'offline' only**

In the `Adapter` constructor (lines 71-83), replace the offline listener:

```js
  namespace.addOfflineListener(name => {
    if (this.nsp.name != name) return;

    let delay = Math.random() * (5000 + Object.keys(this.nsp.connected).length * 100);
    setTimeout(() => {
      Object.values(this.nsp.connected).forEach(socket => {
        socket._force_disconnect = true;
        socket.disconnect();
      });
      this.rooms = new Map();
      this.sids = new Map();
    }, Math.min(delay, 1000 * 60 * 5));//最长延迟5分钟
  })
```

With:

```js
  namespace.addOfflineListener(name => {
    if (this.nsp.name != name) return;

    // Only trigger for full offline (status === 'offline'), not draining
    let nsp = namespace.data[name];
    if (!nsp || nsp.status !== 'offline') return;

    let delay = Math.random() * (5000 + Object.keys(this.nsp.connected).length * 100);
    setTimeout(() => {
      Object.values(this.nsp.connected).forEach(socket => {
        socket._force_disconnect = true;
        socket._disconnect_reason = 'maintenance';
        socket.disconnect();
      });
      this.rooms = new Map();
      this.sids = new Map();
    }, Math.min(delay, 1000 * 60 * 5));//最长延迟5分钟
  })
```

- [ ] **Step 4: Verify adapter module loads**

Run: `node -e "const Adapter = require('./src/socket/home-adapter'); console.log('Adapter loaded:', typeof Adapter)"`
Expected: `Adapter loaded: function`

- [ ] **Step 5: Commit**

```bash
git add src/socket/home-adapter.js
git commit -m "feat: adapter safety valve uses status, disconnect callback includes reason, offline listener narrowed"
```

---

### Task 5: DrainController — New Module

**Files:**
- Create: `src/socket/drain-controller.js`

- [ ] **Step 1: Create the DrainController module**

Create `src/socket/drain-controller.js`:

```js
const log4js = require('log4js');
const logger = log4js.getLogger('drain-controller');

// Map of namespace name -> active DrainController instance
const activeControllers = new Map();

class DrainController {
  constructor(nsp) {
    this.nsp = nsp;
    this.active = false;
    this.total = 0;
    this.currentBatch = 0;
    this.batchSize = 0;
    this.batchInterval = 0;
  }

  async start(batchSize, batchInterval) {
    this.active = true;
    this.batchSize = batchSize;
    this.batchInterval = batchInterval;
    var sockets = Object.values(this.nsp.connected);
    this.total = sockets.length;

    logger.info('DrainController start: nsp=' + this.nsp.name +
      ' total=' + this.total + ' batchSize=' + batchSize + ' interval=' + batchInterval);

    for (var i = 0; i < sockets.length && this.active; i += batchSize) {
      var batch = sockets.slice(i, i + batchSize);

      // Phase 2a: Notify clients in this batch
      batch.forEach(function (socket) {
        if (socket.connected) {
          socket.emit('maintenance_warning', {
            phase: 'prepare',
            deadline: batchInterval
          });
        }
      });

      logger.info('DrainController: nsp=' + this.nsp.name +
        ' batch ' + (this.currentBatch + 1) + ' notified, count=' + batch.length);

      // Phase 2b: Wait for interval
      await _sleep(batchInterval * 1000);

      // Phase 2c: Disconnect this batch
      if (!this.active) break;

      batch.forEach(function (socket) {
        if (socket.connected) {
          socket._disconnect_reason = 'maintenance';
          socket.disconnect();
        }
      });

      this.currentBatch++;

      logger.info('DrainController: nsp=' + this.nsp.name +
        ' batch ' + this.currentBatch + ' disconnected, remaining=' +
        Object.keys(this.nsp.connected).length);
    }

    this.active = false;
    logger.info('DrainController finished: nsp=' + this.nsp.name +
      ' remaining=' + Object.keys(this.nsp.connected).length);
  }

  getStatus() {
    return {
      active: this.active,
      remaining: Object.keys(this.nsp.connected).length,
      total: this.total,
      currentBatch: this.currentBatch,
      batchSize: this.batchSize,
      batchInterval: this.batchInterval
    };
  }

  cancel() {
    logger.info('DrainController cancelled: nsp=' + this.nsp.name);
    this.active = false;
  }
}

function _sleep(ms) {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

/**
 * Start a drain for the given namespace.
 * Returns the DrainController instance.
 */
function startDrain(nsp, batchSize, batchInterval) {
  // Cancel any existing controller for this namespace
  var existing = activeControllers.get(nsp.name);
  if (existing && existing.active) {
    existing.cancel();
  }

  var controller = new DrainController(nsp);
  activeControllers.set(nsp.name, controller);
  controller.start(batchSize, batchInterval);
  return controller;
}

/**
 * Get drain status for a namespace.
 * Returns null if no active controller.
 */
function getDrainStatus(nspName) {
  var controller = activeControllers.get(nspName);
  if (!controller) return null;
  return controller.getStatus();
}

/**
 * Cancel drain for a namespace.
 */
function cancelDrain(nspName) {
  var controller = activeControllers.get(nspName);
  if (controller) {
    controller.cancel();
  }
}

module.exports = {
  startDrain: startDrain,
  getDrainStatus: getDrainStatus,
  cancelDrain: cancelDrain
};
```

- [ ] **Step 2: Verify module loads**

Run: `node -e "const dc = require('./src/socket/drain-controller'); console.log(Object.keys(dc))"`
Expected: `[ 'startDrain', 'getDrainStatus', 'cancelDrain' ]`

- [ ] **Step 3: Commit**

```bash
git add src/socket/drain-controller.js
git commit -m "feat: add DrainController module for batch disconnect execution"
```

---

### Task 6: Socket Node Pub/Sub Integration

**Files:**
- Modify: `src/socket/index.js`

- [ ] **Step 1: Add drain pub/sub subscription and namespace cache sync**

In `src/socket/index.js`, add the following after the existing `parentNsp.createChild` block (after line 61):

```js
// Subscribe to nsp_drain channel for maintenance mode batch disconnect
const drainController = require('./drain-controller');
const _drainSub = require('../util/redis-factory').getInstance();
const _drainNspSub = require('../util/redis-factory').getInstance();

_drainSub.subscribe(config.redis_nsp_drain_channel, function (err) {
  if (err) console.error('nsp_drain subscribe error:', err);
});

_drainSub.on('message', function (channel, msg) {
  if (channel !== config.redis_nsp_drain_channel) return;

  try {
    var data = JSON.parse(msg);
    var nspName = data.key;
    var nsp = global._ipush_ioApp.nsps[nspName];

    if (!nsp || Object.keys(nsp.connected).length === 0) {
      return; // No connections on this node for this namespace
    }

    drainController.startDrain(nsp, data.batch_size, data.batch_interval);
  } catch (e) {
    console.error('nsp_drain handler error:', e);
  }
});

// Listen for nsp_save to cancel drain when status changes back to 'off'
const _namespaceModule = require('../base/namespace');
_namespaceModule.addDrainingListener(function (key, nsp) {
  // When status changes away from draining (handled via _saveFn), cancel drain
  // This is handled by checking if the new status is NOT draining
});

// Subscribe to nsp_save to cancel drain controller when namespace goes back online
_drainNspSub.subscribe('nsp_save', function (err) {
  if (err) console.error('nsp_save drain-cancel subscribe error:', err);
});

_drainNspSub.on('message', function (channel, msg) {
  if (channel !== 'nsp_save') return;
  try {
    var nsp = JSON.parse(msg);
    if (nsp.status !== 'draining') {
      drainController.cancelDrain(nsp.key);
    }
  } catch (e) {
    // Ignore parse errors
  }
});
```

- [ ] **Step 2: Verify socket module still loads without errors**

This step requires a running Redis instance. If Redis is available:
Run: `node -e "require('./src/socket/index'); setTimeout(() => { console.log('socket loaded'); process.exit(0); }, 2000)"`
Expected: Should print `socket-io serving at ...` and `socket loaded` without errors.

If Redis is not available, verify syntax:
Run: `node -c src/socket/index.js`
Expected: No output (syntax OK)

- [ ] **Step 3: Commit**

```bash
git add src/socket/index.js
git commit -m "feat: socket node subscribes to nsp_drain for maintenance mode batch disconnect"
```

---

### Task 7: Management API Routes

**Files:**
- Modify: `src/logic/server.js`

- [ ] **Step 1: Add drain, set-offline, set-online, and status API routes**

In `src/logic/server.js`, add 4 new route registrations inside the `module.exports` function, after the existing routes (before the closing `}`):

```js
  router.post('/api/admin/namespace/drain', nspDrain);
  router.post('/api/admin/namespace/set-offline', nspSetOffline);
  router.post('/api/admin/namespace/set-online', nspSetOnline);
  router.get('/api/admin/namespace/status/:key', nspStatus);
```

- [ ] **Step 2: Add handler functions**

Add the following handler functions at the end of `src/logic/server.js` (after `currentMessageStat` function):

```js
async function nspDrain(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');
  if (!body.batch_size || body.batch_size < 1) ctx.throw(400, 'batch_size must be a positive number');
  if (body.batch_interval === undefined || body.batch_interval < 0) ctx.throw(400, 'batch_interval must be a non-negative number');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  ctx.body = await namespaceService.drain(key, body.batch_size, body.batch_interval);
}

async function nspSetOffline(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  let nspData = namespaceService.data[key];
  if (!nspData) ctx.throw(400, 'namespace not found');

  let currentStatus = nspData.status || (nspData.offline === 'on' ? 'offline' : 'off');

  // If force=true, allow from any state
  if (body.force === true || body.force === 'true') {
    await namespaceService.setStatus(key, 'offline');

    // Force disconnect remaining connections via Redis pub/sub
    // The offline listener on socket nodes will handle the actual disconnect
    let remaining = ctx.body = {
      status: 'offline',
      force_disconnected: true,
      message: 'namespace set to offline, socket nodes will force disconnect remaining connections'
    };
    return;
  }

  // Without force, only allow if currently draining
  if (currentStatus !== 'draining') {
    ctx.throw(409, 'namespace must be in draining status to set offline without force, current: ' + currentStatus);
  }

  // Check remaining connections
  let status = await namespaceService.getStatus(key);
  if (status.connected_remaining > 0) {
    ctx.body = {
      error: 'still have ' + status.connected_remaining + ' connections',
      remaining: status.connected_remaining
    };
    return;
  }

  await namespaceService.setStatus(key, 'offline');
  ctx.body = { status: 'offline', remaining: 0 };
}

async function nspSetOnline(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  await namespaceService.setStatus(key, 'off');
  ctx.body = { status: 'off', message: 'namespace restored to online' };
}

async function nspStatus(ctx, next) {
  let key = ctx.params.key;
  if (key.indexOf('/') != 0) key = '/' + key;

  let status = await namespaceService.getStatus(key);

  // Enrich with drain controller info if draining
  // Note: drain controller status is only available on socket nodes, not logic nodes.
  // The connected_remaining from Redis is the authoritative source across all nodes.
  ctx.body = status;
}
```

- [ ] **Step 3: Verify logic module loads**

Run: `node -e "const server = require('./src/logic/server'); console.log('server loaded:', typeof server)"`
Expected: `server loaded: function`

- [ ] **Step 4: Commit**

```bash
git add src/logic/server.js
git commit -m "feat: add maintenance mode admin APIs (drain, set-offline, set-online, status)"
```

---

### Task 8: Manual Smoke Test

**Files:**
- Create: `test-manual.js` (project root)

- [ ] **Step 1: Create manual test script**

Create `test-manual.js` in the project root:

```js
/**
 * Manual smoke test for maintenance mode.
 * Requires: Redis running at 127.0.0.1:6379
 *
 * Usage: node test-manual.js
 *
 * Tests:
 * 1. Namespace save with status field
 * 2. Status transitions (off -> draining -> offline -> off)
 * 3. Dual-write consistency
 * 4. Drain API validation
 */

const config = require('./src/config');
const namespace = require('./src/base/namespace');
const redisFactory = require('./src/util/redis-factory');
const redis = redisFactory.getInstance(true);

const TEST_KEY = '/test_maintenance_' + Date.now();

async function run() {
  console.log('=== Maintenance Mode Smoke Test ===\n');
  let passed = 0;
  let failed = 0;

  function assert(condition, msg) {
    if (condition) {
      console.log('  PASS: ' + msg);
      passed++;
    } else {
      console.log('  FAIL: ' + msg);
      failed++;
    }
  }

  try {
    // 1. Create namespace
    console.log('\n1. Create namespace with status field');
    await namespace.save({
      key: TEST_KEY,
      name: 'Test Maintenance',
      auth_passwd: 'test123'
    });

    let nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'off', 'new namespace status should be off, got: ' + nsp.status);
    assert(nsp.offline === 'off', 'new namespace offline should be off, got: ' + nsp.offline);

    // 2. Dual-write check in Redis
    console.log('\n2. Verify dual-write in Redis');
    let redisData = await redis.hgetall('p_nsp_s_' + TEST_KEY);
    assert(redisData.status === 'off', 'Redis status should be off');
    assert(redisData.offline === 'off', 'Redis offline should be off');

    // 3. Transition to draining
    console.log('\n3. Transition off -> draining');
    let drainResult = await namespace.drain(TEST_KEY, 10, 1);
    assert(drainResult.status === 'draining', 'drain result status should be draining');

    nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'draining', 'in-memory status should be draining, got: ' + nsp.status);
    assert(nsp.offline === 'off', 'in-memory offline should be off during draining, got: ' + nsp.offline);

    redisData = await redis.hgetall('p_nsp_s_' + TEST_KEY);
    assert(redisData.status === 'draining', 'Redis status should be draining');
    assert(redisData.offline === 'off', 'Redis offline should be off during draining');

    // 4. Invalid transition: draining -> draining
    console.log('\n4. Invalid transition: draining -> draining');
    try {
      await namespace.drain(TEST_KEY, 10, 1);
      assert(false, 'should have thrown error');
    } catch (e) {
      assert(e.message.includes('invalid status transition') || e.message.includes('must be in off'),
        'should throw transition error, got: ' + e.message);
    }

    // 5. Transition to offline
    console.log('\n5. Transition draining -> offline');
    await namespace.setStatus(TEST_KEY, 'offline');
    nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'offline', 'in-memory status should be offline, got: ' + nsp.status);
    assert(nsp.offline === 'on', 'in-memory offline should be on, got: ' + nsp.offline);

    redisData = await redis.hgetall('p_nsp_s_' + TEST_KEY);
    assert(redisData.status === 'offline', 'Redis status should be offline');
    assert(redisData.offline === 'on', 'Redis offline should be on');

    // 6. Transition back to off
    console.log('\n6. Transition offline -> off');
    await namespace.setStatus(TEST_KEY, 'off');
    nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'off', 'in-memory status should be off, got: ' + nsp.status);
    assert(nsp.offline === 'off', 'in-memory offline should be off, got: ' + nsp.offline);

    // 7. getStatus
    console.log('\n7. getStatus API');
    let status = await namespace.getStatus(TEST_KEY);
    assert(status.status === 'off', 'getStatus should return off');
    assert(status.namespace === TEST_KEY, 'getStatus should return correct namespace');
    assert(typeof status.connected_remaining === 'number', 'getStatus should return connected_remaining as number');

    // 8. Save with legacy offline field
    console.log('\n8. Legacy save with offline=on');
    await namespace.save({
      key: TEST_KEY,
      name: 'Test Updated',
      offline: 'on'
    });
    nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'offline', 'legacy offline=on should set status=offline, got: ' + nsp.status);
    assert(nsp.offline === 'on', 'offline should be on');

    // Reset for cleanup
    await namespace.setStatus(TEST_KEY, 'off');

    // 9. Cleanup
    console.log('\n9. Cleanup');
    await namespace.setStatus(TEST_KEY, 'offline');
    await namespace.del(TEST_KEY, true);
    assert(!namespace.data[TEST_KEY], 'namespace should be deleted');

  } catch (e) {
    console.log('\n  ERROR: ' + e.message);
    console.log(e.stack);
    failed++;
  }

  console.log('\n=== Results: ' + passed + ' passed, ' + failed + ' failed ===');

  // Clean up Redis
  try { await redis.del('p_nsp_s_' + TEST_KEY); } catch (e) {}
  try { await redis.zrem('p_nsp_z_', TEST_KEY); } catch (e) {}

  process.exit(failed > 0 ? 1 : 0);
}

// Wait for namespace init to complete
setTimeout(run, 2000);
```

- [ ] **Step 2: Run the smoke test**

Run: `node test-manual.js`
Expected: All tests pass, output ends with `=== Results: N passed, 0 failed ===`

If Redis is not available, skip this step.

- [ ] **Step 3: Commit**

```bash
git add test-manual.js
git commit -m "test: add manual smoke test for maintenance mode"
```

---

### Task 9: Update Existing Namespace Data Migration

**Files:**
- Modify: `src/base/namespace.js:236-242` (init function)

This task adds backward compatibility for existing namespaces in Redis that don't have a `status` field.

- [ ] **Step 1: Update init() to backfill status field**

In `src/base/namespace.js`, replace the `init()` function (lines 236-242):

```js
async function init() {
  let { list: nspList } = await listFn({ pageSize: 10000000000 });
  nspList.forEach(function (v) {
    createApnsObj(v);
    // Backward compatibility: derive status from offline if status is missing
    if (!v.status) {
      v.status = v.offline === 'on' ? 'offline' : 'off';
    }
    nspObj[v.key] = v;
  });
}
```

- [ ] **Step 2: Verify module still loads**

Run: `node -e "const ns = require('./src/base/namespace'); setTimeout(() => { console.log('init done, keys:', Object.keys(ns.data).length); process.exit(0); }, 2000)"`
Expected: Should print number of loaded namespaces without errors.

- [ ] **Step 3: Commit**

```bash
git add src/base/namespace.js
git commit -m "feat: backfill status field from offline for existing namespaces on init"
```

---

## Self-Review Checklist

1. **Spec coverage:**
   - Status model (off/draining/offline): Task 2
   - Dual-write: Task 2 (saveFn)
   - Handshake check: Task 3
   - Push/transfer check: Task 3
   - delAll safety valve: Task 4
   - Offline listener narrowing: Task 4
   - Disconnect callback reason: Task 4
   - DrainController: Task 5
   - Pub/sub integration: Task 6
   - Management APIs: Task 7
   - Backward compat (init backfill): Task 9
   - Namespace save compatibility: Task 2 (saveFn dual-write)
   - All spec sections covered.

2. **Placeholder scan:** No TBD, TODO, or vague steps found.

3. **Type/method consistency:**
   - `namespace.drain(key, batchSize, batchInterval)` — defined in Task 2, called in Task 7
   - `namespace.setStatus(key, status)` — defined in Task 2, called in Task 7
   - `namespace.getStatus(key)` — defined in Task 2, called in Task 7
   - `drainController.startDrain(nsp, batchSize, batchInterval)` — defined in Task 5, called in Task 6
   - `drainController.cancelDrain(nspName)` — defined in Task 5, called in Task 6
   - `drainController.getDrainStatus(nspName)` — defined in Task 5, available for Task 7
   - `socket._disconnect_reason` — set in Task 4 and Task 5, read in Task 4 (delAll callback)
   - `config.redis_nsp_drain_channel` — defined in Task 1, used in Task 2 and Task 6
   - All consistent.
