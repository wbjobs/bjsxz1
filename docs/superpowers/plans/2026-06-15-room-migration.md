# Room Migration Three-Phase Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the single fire-and-forget room transfer with a three-phase workflow (preview, execute, rollback) that provides impact visibility, audit trail, and precise reversibility.

**Architecture:** Logic-layer-driven pattern. The logic layer handles all Redis reads/writes (historical sets + migration records) and publishes commands to a Redis pub/sub channel. The socket layer subscribes to the channel and performs socket-level join/leave operations with event broadcasting. A new `collectAffected` helper is shared between preview and execute.

**Tech Stack:** Node.js, Koa, ioredis, socket.io 2.x, mocha + chai + ioredis-mock (testing)

**Spec:** `docs/superpowers/specs/2026-06-15-room-migration-design.md`

---

## File Structure

| File | Action | Responsibility |
|---|---|---|
| `src/config/index.js` | Modify | Add `redis_transfer_record_prefix` and `transfer_record_ttl` constants |
| `src/logic/transfer.js` | Modify | Add `collectAffected`, `preview`, `execute`, `rollback` functions; refactor existing `transferFn` to use shared helper |
| `src/logic/server.js` | Modify | Add 3 route handlers for preview/execute/rollback |
| `src/socket/transfer.js` | Modify | Extend Redis message protocol with `action` field; handle execute and rollback actions |
| `test/logic/transfer.test.js` | Create | Unit tests for new transfer functions using ioredis-mock |
| `package.json` | Modify | Add test script and devDependencies |

---

### Task 1: Test Framework Setup

**Files:**
- Modify: `package.json:1-30`
- Create: `test/logic/transfer.test.js`

- [ ] **Step 1: Add test dependencies to package.json**

Edit `package.json` to add the test script and devDependencies:

```json
{
  "scripts": {
    "test": "mocha 'test/**/*.test.js' --timeout 10000"
  },
  "devDependencies": {
    "mocha": "10.2.0",
    "chai": "4.3.7",
    "ioredis-mock": "8.9.0"
  }
}
```

- [ ] **Step 2: Install dev dependencies**

Run: `cd E:\claudeCoding\my-worktrees\bjsxz1-4\qwen-bench-bjsxz1-4-qwen-20260615-123913 && npm install --save-dev mocha@10.2.0 chai@4.3.7 ioredis-mock@8.9.0`
Expected: Dependencies installed successfully.

- [ ] **Step 3: Create smoke test to verify framework works**

Create `test/logic/transfer.test.js`:

```javascript
'use strict';

const { expect } = require('chai');

describe('Transfer Logic', function () {
  it('smoke test - framework works', function () {
    expect(1 + 1).to.equal(2);
  });
});
```

- [ ] **Step 4: Run test to verify framework**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: 1 passing test.

- [ ] **Step 5: Commit**

```bash
git add package.json test/logic/transfer.test.js
git commit -m "chore: set up mocha/chai test framework for transfer logic"
```

---

### Task 2: Config Constants

**Files:**
- Modify: `src/config/index.js:122-123`

- [ ] **Step 1: Add transfer record config constants**

In `src/config/index.js`, inside the `defaultConfig()` function's return object, add two new keys after `redis_home_broadcast_channel`:

```javascript
    redis_transfer_record_prefix: 'transfer_record_',                           //迁移记录的前缀
    transfer_record_ttl: 86400,                                                 //迁移记录的TTL(秒), 24小时后过期
```

The relevant section of the return object should now look like:

```javascript
    redis_room_transfer_channel: 'room_transfer',                             //客户端被动进入或者离开房间时会触发redis的订阅频道
    redis_home_broadcast_channel: 'home_broadcast',                           //发送消息时触发redis的订阅频道
    redis_transfer_record_prefix: 'transfer_record_',                           //迁移记录的前缀
    transfer_record_ttl: 86400,                                                 //迁移记录的TTL(秒), 24小时后过期
    user_room_prefix: 'user_',                                                //用户类型的房间名前缀
    room_prefix: 'room_',                                                     //房间名前缀,只是做验证防止非法用户名，保持到redis时已经去除，作用不大
```

- [ ] **Step 2: Commit**

```bash
git add src/config/index.js
git commit -m "feat: add transfer record prefix and TTL config constants"
```

---

### Task 3: collectAffected Helper + Preview Function

**Files:**
- Modify: `src/logic/transfer.js:1-82`
- Test: `test/logic/transfer.test.js`

- [ ] **Step 1: Write failing tests for collectAffected and preview**

Replace `test/logic/transfer.test.js` with:

```javascript
'use strict';

const { expect } = require('chai');
const Redis = require('ioredis-mock');

// We will test the exported functions by passing mock Redis clients directly.
// The transfer module's top-level code creates real Redis connections,
// so we require it after setting up mocks and only use the parameterized exports.

describe('Transfer Logic', function () {
  let redis;

  beforeEach(function () {
    redis = new Redis({
      data: {
        // namespace exists
        'nsp_s_/demo': { key: '/demo', offline: 'off' },
        // room_a has 3 total clients, 1 ios, 1 android
        't_r_c_s_{/demo_room_a}': new Set(['sid1', 'sid2', 'sid3']),
        't_i_r_c_s_{/demo_room_a}': new Set(['sid1']),
        't_a_r_c_s_{/demo_room_a}': new Set(['sid2']),
        // room_b has 2 total clients, 1 ios, 0 android (sid4 overlaps with room_a? no, distinct)
        't_r_c_s_{/demo_room_b}': new Set(['sid4', 'sid5']),
        't_i_r_c_s_{/demo_room_b}': new Set(['sid4']),
        't_a_r_c_s_{/demo_room_b}': new Set([]),
        // user sets for rooms
        'r_u_s_/demo_room_a': new Set(['alice', 'bob']),
        'r_u_s_/demo_room_b': new Set(['charlie']),
      }
    });
  });

  afterEach(function () {
    redis.disconnect();
  });

  describe('collectAffected', function () {
    it('should collect SIDs and users from source rooms', async function () {
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.collectAffected(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a', 'room_b'],
      });

      expect(result.allSids).to.have.length(5);
      expect(result.allSids).to.include.members(['sid1', 'sid2', 'sid3', 'sid4', 'sid5']);
      expect(result.iosSids).to.have.length(2);
      expect(result.iosSids).to.include.members(['sid1', 'sid4']);
      expect(result.androidSids).to.have.length(1);
      expect(result.androidSids).to.include.members(['sid2']);
      expect(result.users).to.have.length(3);
      expect(result.users).to.include.members(['alice', 'bob', 'charlie']);
    });

    it('should return empty arrays for empty source rooms', async function () {
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.collectAffected(redis, {
        namespace: '/demo',
        sourceRooms: ['nonexistent_room'],
      });

      expect(result.allSids).to.have.length(0);
      expect(result.iosSids).to.have.length(0);
      expect(result.androidSids).to.have.length(0);
      expect(result.users).to.have.length(0);
    });

    it('should deduplicate SIDs across source rooms', async function () {
      // Add sid1 to room_b as well to test deduplication
      await redis.sadd('t_r_c_s_{/demo_room_b}', 'sid1');
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.collectAffected(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a', 'room_b'],
      });

      // sid1 appears in both rooms but should only count once
      const sid1Count = result.allSids.filter(s => s === 'sid1').length;
      expect(sid1Count).to.equal(1);
    });
  });

  describe('preview', function () {
    it('should return counts without modifying Redis', async function () {
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.preview(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a', 'room_b'],
        targetRoom: 'room_c',
        type: 'join',
      });

      expect(result.clientCount).to.equal(5);
      expect(result.iosClientCount).to.equal(2);
      expect(result.androidClientCount).to.equal(1);
      expect(result.userCount).to.equal(3);
      expect(result.sourceRooms).to.deep.equal(['room_a', 'room_b']);
      expect(result.targetRoom).to.equal('room_c');
      expect(result.type).to.equal('join');

      // Verify no Redis keys were modified
      const targetExists = await redis.exists('t_r_c_s_{/demo_room_c}');
      expect(targetExists).to.equal(0);
    });
  });
});
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: FAIL — `transfer.collectAffected is not a function`

- [ ] **Step 3: Add config and Redis key prefix imports to transfer.js**

In `src/logic/transfer.js`, add two new Redis key prefix constants after the existing prefix declarations (after line 14):

```javascript
const redis_transfer_record_prefix = config.redis_transfer_record_prefix;
const transfer_record_ttl = config.transfer_record_ttl;
```

- [ ] **Step 4: Implement collectAffected function**

Add this function in `src/logic/transfer.js` after the existing `transferFn` (after line 81):

```javascript
async function collectAffected(redis, data) {
  const sourceKeys = data.sourceRooms.map(function (room) {
    return redis_t_r_c_s + '{' + data.namespace + '_' + room + '}';
  });
  const iosKeys = data.sourceRooms.map(function (room) {
    return redis_t_i_r_c_s + '{' + data.namespace + '_' + room + '}';
  });
  const androidKeys = data.sourceRooms.map(function (room) {
    return redis_t_a_r_c_s + '{' + data.namespace + '_' + room + '}';
  });
  const userKeys = data.sourceRooms.map(function (room) {
    return 'r_u_s_' + data.namespace + '_' + room;
  });

  const allSids = sourceKeys.length > 0 ? await redis.sunion(...sourceKeys) : [];
  const iosSids = iosKeys.length > 0 ? await redis.sunion(...iosKeys) : [];
  const androidSids = androidKeys.length > 0 ? await redis.sunion(...androidKeys) : [];
  const users = userKeys.length > 0 ? await redis.sunion(...userKeys) : [];

  return { allSids, iosSids, androidSids, users };
}

exports.collectAffected = collectAffected;
```

- [ ] **Step 5: Implement preview function**

Add this function immediately after `collectAffected` in `src/logic/transfer.js`:

```javascript
async function preview(redis, data) {
  data = _util.pick(data, 'namespace targetRoom sourceRooms type');

  const nspConfig = namespace.data[data.namespace];
  if (!nspConfig) {
    apiError.throw('this namespace lose');
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
  }

  if (!data.targetRoom
    || !Array.isArray(data.sourceRooms)
    || data.sourceRooms.length <= 0
    || !data.type || !data.namespace) {
    apiError.throw('targetRoom and sourceRooms and type and namespace can not be empty');
  } else if (data.targetRoom.length > config.room_max_length || !key_reg.test(data.targetRoom)) {
    apiError.throw('targetRoom invalid');
  } else {
    for (let i = 0; i < data.sourceRooms.length; i++) {
      const room = data.sourceRooms[i];
      if (room.length > config.room_max_length || !key_reg.test(room)) {
        apiError.throw('sourceRoom invalid');
      }
    }
  }

  const affected = await collectAffected(redis, data);

  return {
    clientCount: affected.allSids.length,
    userCount: affected.users.length,
    iosClientCount: affected.iosSids.length,
    androidClientCount: affected.androidSids.length,
    sourceRooms: data.sourceRooms,
    targetRoom: data.targetRoom,
    type: data.type,
  };
}

exports.preview = preview;
```

- [ ] **Step 6: Run tests to verify they pass**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: All tests PASS.

- [ ] **Step 7: Commit**

```bash
git add src/logic/transfer.js src/config/index.js test/logic/transfer.test.js
git commit -m "feat: add collectAffected helper and preview function for room transfer"
```

---

### Task 4: Execute Function

**Files:**
- Modify: `src/logic/transfer.js`
- Test: `test/logic/transfer.test.js`

- [ ] **Step 1: Write failing tests for execute**

Add a new `describe` block inside the `describe('Transfer Logic')` block in `test/logic/transfer.test.js`:

```javascript
  describe('execute', function () {
    it('should add SIDs to target room and write migration record', async function () {
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.execute(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'join',
      });

      expect(result.transferId).to.be.a('string').with.length.greaterThan(0);
      expect(result.clientCount).to.equal(3);
      expect(result.iosClientCount).to.equal(1);
      expect(result.androidClientCount).to.equal(1);
      expect(result.userCount).to.equal(2);
      expect(result.status).to.equal('executed');

      // Verify target room now has the SIDs
      const members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(3);
      expect(members).to.include.members(['sid1', 'sid2', 'sid3']);

      // Verify iOS set
      const iosMembers = await redis.smembers('t_i_r_c_s_{/demo_room_c}');
      expect(iosMembers).to.include('sid1');

      // Verify Android set
      const androidMembers = await redis.smembers('t_a_r_c_s_{/demo_room_c}');
      expect(androidMembers).to.include('sid2');

      // Verify migration record exists
      const record = await redis.hgetall('transfer_record_' + result.transferId);
      expect(record.namespace).to.equal('/demo');
      expect(record.type).to.equal('join');
      expect(record.status).to.equal('executed');
      expect(record.targetRoom).to.equal('room_c');

      const affectedSids = JSON.parse(record.affectedSids);
      expect(affectedSids).to.have.length(3);

      // Verify TTL was set
      const ttl = await redis.ttl('transfer_record_' + result.transferId);
      expect(ttl).to.be.greaterThan(0);
    });

    it('should remove SIDs from target room for leave type', async function () {
      // Pre-populate target room with SIDs
      await redis.sadd('t_r_c_s_{/demo_room_c}', 'sid1', 'sid2', 'sid3');
      await redis.sadd('t_i_r_c_s_{/demo_room_c}', 'sid1');

      const transfer = require('../../src/logic/transfer');
      const result = await transfer.execute(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'leave',
      });

      expect(result.status).to.equal('executed');

      // Verify SIDs were removed from target room
      const members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(0);

      // Verify record type is leave
      const record = await redis.hgetall('transfer_record_' + result.transferId);
      expect(record.type).to.equal('leave');
    });

    it('should update t_c_a_r_s_ per-client keys', async function () {
      const transfer = require('../../src/logic/transfer');
      await transfer.execute(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'join',
      });

      // Each affected SID should have room_c in their client room set
      const sid1Rooms = await redis.smembers('t_c_a_r_s_sid1');
      expect(sid1Rooms).to.include('room_c');

      const sid2Rooms = await redis.smembers('t_c_a_r_s_sid2');
      expect(sid2Rooms).to.include('room_c');
    });
  });
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: FAIL — `transfer.execute is not a function`

- [ ] **Step 3: Implement execute function**

Add this function in `src/logic/transfer.js` after the `preview` function:

```javascript
async function execute(redis, redisPub, data) {
  data = _util.pick(data, 'namespace targetRoom sourceRooms type');

  const nspConfig = namespace.data[data.namespace];
  if (!nspConfig) {
    apiError.throw('this namespace lose');
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
  }

  if (!data.targetRoom
    || !Array.isArray(data.sourceRooms)
    || data.sourceRooms.length <= 0
    || !data.type || !data.namespace) {
    apiError.throw('targetRoom and sourceRooms and type and namespace can not be empty');
  } else if (data.targetRoom.length > config.room_max_length || !key_reg.test(data.targetRoom)) {
    apiError.throw('targetRoom invalid');
  } else {
    for (let i = 0; i < data.sourceRooms.length; i++) {
      const room = data.sourceRooms[i];
      if (room.length > config.room_max_length || !key_reg.test(room)) {
        apiError.throw('sourceRoom invalid');
      }
    }
  }

  const affected = await collectAffected(redis, data);
  const nspAndRoom = data.namespace + '_' + data.targetRoom;
  const cmd = data.type === 'join' ? 'sadd' : 'srem';
  const transferId = await _util.random(20);

  // Batch Redis operations to avoid excessively large MULTI
  const BATCH_SIZE = 1000;

  if (affected.allSids.length > 0) {
    for (let i = 0; i < affected.allSids.length; i += BATCH_SIZE) {
      const batch = affected.allSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  if (affected.iosSids.length > 0) {
    for (let i = 0; i < affected.iosSids.length; i += BATCH_SIZE) {
      const batch = affected.iosSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_i_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  if (affected.androidSids.length > 0) {
    for (let i = 0; i < affected.androidSids.length; i += BATCH_SIZE) {
      const batch = affected.androidSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_a_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  // Update per-client historical room sets (t_c_a_r_s_)
  for (let i = 0; i < affected.allSids.length; i += BATCH_SIZE) {
    const batch = affected.allSids.slice(i, i + BATCH_SIZE);
    let multi = redis.multi();
    for (const sid of batch) {
      multi = multi[cmd]('t_c_a_r_s_' + sid, data.targetRoom);
    }
    await multi.exec();
  }

  // Write migration record
  await redis.hmset(redis_transfer_record_prefix + transferId, {
    namespace: data.namespace,
    type: data.type,
    sourceRooms: JSON.stringify(data.sourceRooms),
    targetRoom: data.targetRoom,
    timestamp: Date.now(),
    status: 'executed',
    affectedSids: JSON.stringify(affected.allSids),
    affectedUsers: JSON.stringify(affected.users),
  });
  await redis.expire(redis_transfer_record_prefix + transferId, transfer_record_ttl);

  // Publish to socket layer
  redisPub.publish(redis_r_t_c, JSON.stringify({
    action: 'execute',
    transferId: transferId,
    namespace: data.namespace,
    type: data.type,
    sourceRooms: data.sourceRooms,
    targetRoom: data.targetRoom,
  }));

  return {
    transferId: transferId,
    clientCount: affected.allSids.length,
    userCount: affected.users.length,
    iosClientCount: affected.iosSids.length,
    androidClientCount: affected.androidSids.length,
    status: 'executed',
  };
}

exports.execute = execute;
```

- [ ] **Step 4: Update tests to pass both redis and redisPub**

The `execute` function takes `(redis, redisPub, data)`. Update the test's `execute` calls to pass the same mock as both arguments (the mock supports both data ops and publish):

In the `describe('execute')` block, change every call from:
```javascript
const result = await transfer.execute(redis, { ... });
```
to:
```javascript
const result = await transfer.execute(redis, redis, { ... });
```

This works because ioredis-mock supports `publish` on any instance.

- [ ] **Step 5: Run tests to verify they pass**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: All tests PASS.

- [ ] **Step 6: Commit**

```bash
git add src/logic/transfer.js test/logic/transfer.test.js
git commit -m "feat: add execute function for room transfer with migration record"
```

---

### Task 5: Rollback Function

**Files:**
- Modify: `src/logic/transfer.js`
- Test: `test/logic/transfer.test.js`

- [ ] **Step 1: Write failing tests for rollback**

Add a new `describe` block inside `describe('Transfer Logic')` in `test/logic/transfer.test.js`:

```javascript
  describe('rollback', function () {
    it('should reverse a join operation', async function () {
      const transfer = require('../../src/logic/transfer');

      // First execute a join
      const execResult = await transfer.execute(redis, redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'join',
      });

      // Verify SIDs are in target room
      let members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(3);

      // Now rollback
      const rollbackResult = await transfer.rollback(redis, redis, {
        transferId: execResult.transferId,
      });

      expect(rollbackResult.status).to.equal('rolled_back');
      expect(rollbackResult.transferId).to.equal(execResult.transferId);

      // Verify SIDs were removed from target room
      members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(0);

      // Verify t_c_a_r_s_ was reversed
      const sid1Rooms = await redis.smembers('t_c_a_r_s_sid1');
      expect(sid1Rooms).to.not.include('room_c');

      // Verify record status updated
      const record = await redis.hgetall('transfer_record_' + execResult.transferId);
      expect(record.status).to.equal('rolled_back');
    });

    it('should reverse a leave operation', async function () {
      // Pre-populate target room
      await redis.sadd('t_r_c_s_{/demo_room_c}', 'sid1', 'sid2', 'sid3');

      const transfer = require('../../src/logic/transfer');

      // Execute a leave (removes SIDs from target room)
      const execResult = await transfer.execute(redis, redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'leave',
      });

      let members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(0);

      // Rollback the leave (should re-add SIDs to target room)
      const rollbackResult = await transfer.rollback(redis, redis, {
        transferId: execResult.transferId,
      });

      expect(rollbackResult.status).to.equal('rolled_back');

      members = await redis.smembers('t_r_c_s_{/demo_room_c}');
      expect(members).to.have.length(3);
      expect(members).to.include.members(['sid1', 'sid2', 'sid3']);
    });

    it('should reject rollback of already rolled-back record', async function () {
      const transfer = require('../../src/logic/transfer');

      const execResult = await transfer.execute(redis, redis, {
        namespace: '/demo',
        sourceRooms: ['room_a'],
        targetRoom: 'room_c',
        type: 'join',
      });

      await transfer.rollback(redis, redis, { transferId: execResult.transferId });

      try {
        await transfer.rollback(redis, redis, { transferId: execResult.transferId });
        expect.fail('should have thrown');
      } catch (e) {
        expect(e.message).to.include('already rolled back');
      }
    });

    it('should reject rollback of non-existent transferId', async function () {
      const transfer = require('../../src/logic/transfer');

      try {
        await transfer.rollback(redis, redis, { transferId: 'nonexistent' });
        expect.fail('should have thrown');
      } catch (e) {
        expect(e.message).to.include('transfer record not found');
      }
    });
  });
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: FAIL — `transfer.rollback is not a function`

- [ ] **Step 3: Implement rollback function**

Add this function in `src/logic/transfer.js` after the `execute` function:

```javascript
async function rollback(redis, redisPub, data) {
  if (!data.transferId) {
    apiError.throw('transferId can not be empty');
  }

  const recordKey = redis_transfer_record_prefix + data.transferId;
  const record = await redis.hgetall(recordKey);

  if (!record || !record.namespace) {
    apiError.throw('transfer record not found or expired');
  }
  if (record.status === 'rolled_back') {
    apiError.throw('transfer already rolled back');
  }

  const namespace = record.namespace;
  const type = record.type;
  const targetRoom = record.targetRoom;
  const affectedSids = JSON.parse(record.affectedSids || '[]');
  const iosSids = JSON.parse(record.iosSids || '[]');
  const androidSids = JSON.parse(record.androidSids || '[]');
  const sourceRooms = JSON.parse(record.sourceRooms || '[]');

  // Reverse the command: join -> srem, leave -> sadd
  const cmd = type === 'join' ? 'srem' : 'sadd';
  const nspAndRoom = namespace + '_' + targetRoom;
  const BATCH_SIZE = 1000;

  // Reverse total client sets
  if (affectedSids.length > 0) {
    for (let i = 0; i < affectedSids.length; i += BATCH_SIZE) {
      const batch = affectedSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  if (iosSids.length > 0) {
    for (let i = 0; i < iosSids.length; i += BATCH_SIZE) {
      const batch = iosSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_i_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  if (androidSids.length > 0) {
    for (let i = 0; i < androidSids.length; i += BATCH_SIZE) {
      const batch = androidSids.slice(i, i + BATCH_SIZE);
      let multi = redis.multi();
      multi = multi[cmd](redis_t_a_r_c_s + '{' + nspAndRoom + '}', batch);
      await multi.exec();
    }
  }

  // Reverse per-client historical room sets
  for (let i = 0; i < affectedSids.length; i += BATCH_SIZE) {
    const batch = affectedSids.slice(i, i + BATCH_SIZE);
    let multi = redis.multi();
    for (const sid of batch) {
      multi = multi[cmd]('t_c_a_r_s_' + sid, targetRoom);
    }
    await multi.exec();
  }

  // Update record status
  await redis.hset(recordKey, 'status', 'rolled_back');

  // Publish rollback to socket layer
  redisPub.publish(redis_r_t_c, JSON.stringify({
    action: 'rollback',
    transferId: data.transferId,
    namespace: namespace,
    type: type,
    sourceRooms: sourceRooms,
    targetRoom: targetRoom,
  }));

  return {
    transferId: data.transferId,
    status: 'rolled_back',
  };
}

exports.rollback = rollback;
```

**Important**: The `execute` function must also store `iosSids` and `androidSids` in the migration record for rollback to use. Update the `hmset` call in `execute` to include these fields:

In the `execute` function, find the `hmset` call and add the two new fields:

```javascript
  // Write migration record
  await redis.hmset(redis_transfer_record_prefix + transferId, {
    namespace: data.namespace,
    type: data.type,
    sourceRooms: JSON.stringify(data.sourceRooms),
    targetRoom: data.targetRoom,
    timestamp: Date.now(),
    status: 'executed',
    affectedSids: JSON.stringify(affected.allSids),
    affectedUsers: JSON.stringify(affected.users),
    iosSids: JSON.stringify(affected.iosSids),
    androidSids: JSON.stringify(affected.androidSids),
  });
```

- [ ] **Step 4: Run tests to verify they pass**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: All tests PASS.

- [ ] **Step 5: Commit**

```bash
git add src/logic/transfer.js test/logic/transfer.test.js
git commit -m "feat: add rollback function for room transfer with record verification"
```

---

### Task 6: Refactor Existing transferFn + API Routes

**Files:**
- Modify: `src/logic/transfer.js`
- Modify: `src/logic/server.js:77-81`

- [ ] **Step 1: Refactor existing transferFn to use execute internally**

Replace the existing `transferFn` in `src/logic/transfer.js` (lines 29-81) with a version that delegates to `execute` for backward compatibility. The old endpoint should behave identically to the current code (update Redis historical sets + publish), but now also updates `t_c_a_r_s_` keys. It does NOT write a migration record.

```javascript
async function transferFn(data) {

  data = _util.pick(data, 'namespace targetRoom sourceRooms type');

  //判断命名空间是否存在
  let nspConfig = namespace.data[data.namespace];
  if (!nspConfig) {
    apiError.throw('this namespace lose');
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
  }

  if (!data.targetRoom
    || !Array.isArray(data.sourceRooms)
    || data.sourceRooms.length <= 0
    || !data.type || !data.namespace) {
    apiError.throw('targetRoom and sourceRooms and type and namespace can not be empty');
  } else if (data.targetRoom.length > config.room_max_length || !key_reg.test(data.targetRoom)) {
    apiError.throw('targetRoom invalid');
  } else {
    for (let i = 0; i < data.sourceRooms.length; i++) {
      let room = data.sourceRooms[i];
      if (room.length > config.room_max_length || !key_reg.test(room)) {
        apiError.throw('sourceRoom invalid');
      }
    }
  }
  let nspAndRoom = data.namespace + '_' + data.targetRoom;

  let affected = await collectAffected(_redis, data);
  let cmd = data.type == 'join' ? 'sadd' : 'srem';

  if (affected.allSids.length > 0) {
    await _redis[cmd](redis_t_r_c_s + '{' + nspAndRoom + '}', affected.allSids);
  }
  if (affected.iosSids.length > 0) {
    await _redis[cmd](redis_t_i_r_c_s + '{' + nspAndRoom + '}', affected.iosSids);
  }
  if (affected.androidSids.length > 0) {
    await _redis[cmd](redis_t_a_r_c_s + '{' + nspAndRoom + '}', affected.androidSids);
  }

  // Update per-client historical room sets (new behavior — fixes missing t_c_a_r_s_ update)
  const BATCH_SIZE = 1000;
  for (let i = 0; i < affected.allSids.length; i += BATCH_SIZE) {
    const batch = affected.allSids.slice(i, i + BATCH_SIZE);
    let multi = _redis.multi();
    for (const sid of batch) {
      multi = multi[cmd]('t_c_a_r_s_' + sid, data.targetRoom);
    }
    await multi.exec();
  }

  redis_pub.publish(redis_r_t_c, JSON.stringify({
    action: 'execute',
    namespace: data.namespace,
    type: data.type,
    sourceRooms: data.sourceRooms,
    targetRoom: data.targetRoom,
  }));

}
```

- [ ] **Step 2: Add route handlers for new endpoints**

In `src/logic/server.js`, add three new route registrations inside the `module.exports` function, after the existing `router.post('/api/auth/transfer', transfer);` line:

```javascript
  router.post('/api/auth/transfer/preview', transferPreview);
  router.post('/api/auth/transfer/execute', transferExecute);
  router.post('/api/auth/transfer/rollback', transferRollback);
```

Then add the three handler functions at the bottom of `src/logic/server.js`, after the existing `currentMessageStat` function:

```javascript
async function transferPreview(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  ctx.body = await transferService.preview(_redis, ctx.request.body);
}

async function transferExecute(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  ctx.body = await transferService.execute(_redis, _redis_pub, ctx.request.body);
}

async function transferRollback(ctx, next) {
  ctx.body = await transferService.rollback(_redis, _redis_pub, ctx.request.body);
}
```

Also, add the `_redis` and `_redis_pub` imports at the top of `src/logic/server.js` (after the existing `require` statements):

```javascript
const redisFactory = require('../util/redis-factory');
const _redis = redisFactory.getInstance(true);
const _redis_pub = redisFactory.getInstance();
```

- [ ] **Step 3: Run all tests to verify nothing is broken**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: All tests PASS.

- [ ] **Step 4: Commit**

```bash
git add src/logic/transfer.js src/logic/server.js
git commit -m "feat: add preview/execute/rollback API routes and refactor transferFn"
```

---

### Task 7: Socket Transfer Protocol Extension

**Files:**
- Modify: `src/socket/transfer.js:1-58`

- [ ] **Step 1: Rewrite socket/transfer.js to support action field**

Replace the entire `src/socket/transfer.js` file with:

```javascript
const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');
const logger = log4js.getLogger('socket_transfer');

const redis_r_t_c = config.redis_room_transfer_channel;

//创建专门通道
const redis_sub = redisFactory.getInstance();
redis_sub.subscribe(redis_r_t_c, function (err, count) {
  if (err) logger.error('subscribe ' + redis_r_t_c + ' fail : ' + err);
});
redis_sub.on('message', redisMessage);


//*******************************************************************

/* 处理接收到的redis消息 */
function redisMessage(channel, data) {
  data = JSON.parse(data);

  if (channel === redis_r_t_c) {
    handleTransferMessage(data);
  }
}

function handleTransferMessage(data) {
  const action = data.action || 'execute'; // backward compat: no action = execute

  let namespace = global._ipush_ioApp.nsps[data.namespace];
  if (!namespace) {
    return;
  }

  if (action === 'execute') {
    applyTransfer(namespace, data);
  } else if (action === 'rollback') {
    rollbackTransfer(namespace, data);
  }
}

/**
 * Execute a transfer on the socket layer:
 * For join: affected sockets join the targetRoom.
 * For leave: affected sockets leave the targetRoom.
 */
function applyTransfer(namespace, data) {
  let mapSid = namespace.adapter.unionSid(data.sourceRooms);
  let type = data.type == 'join' ? 'join' : 'leave';

  for (let sid of mapSid.keys()) {
    let socket = namespace.connected[sid];
    if (socket === undefined) continue;

    let roomName = config.room_prefix + data.targetRoom;
    if ((data.type == 'join' && !socket.rooms[roomName]) || (data.type == 'leave' && socket.rooms[roomName])) {
      try {
        socket.emit(type + 'Room', data);
      } catch (e) {
        logger.error('socket emit ' + type + ' room error:' + e);
      }
    }

    try {
      socket[type](roomName);
    } catch (e) {
      logger.error('socket ' + type + ' room error:' + e);
    }
  }
}

/**
 * Rollback a transfer on the socket layer:
 * For a join that was executed: affected sockets leave the targetRoom (reverse).
 * For a leave that was executed: affected sockets join the targetRoom (reverse).
 * Only operates on currently connected sockets; disconnected ones are skipped.
 */
function rollbackTransfer(namespace, data) {
  let mapSid = namespace.adapter.unionSid(data.sourceRooms);
  // Reverse the type: join→leave, leave→join
  let type = data.type == 'join' ? 'leave' : 'join';

  for (let sid of mapSid.keys()) {
    let socket = namespace.connected[sid];
    if (socket === undefined) continue;

    let roomName = config.room_prefix + data.targetRoom;

    // Only act if the socket's current state needs reversing
    if ((type == 'join' && !socket.rooms[roomName]) || (type == 'leave' && socket.rooms[roomName])) {
      try {
        socket.emit(type + 'Room', data);
      } catch (e) {
        logger.error('socket emit ' + type + ' room error (rollback):' + e);
      }
    }

    try {
      socket[type](roomName);
    } catch (e) {
      logger.error('socket ' + type + ' room error (rollback):' + e);
    }
  }
}
```

Key changes from original:
1. `transferFn` renamed to `handleTransferMessage` which dispatches by `action` field.
2. `applyTransfer` replaces the original `transferFn` logic. **Bug fix**: `return` → `continue` in the loop (the original `return` would exit the entire function when encountering a single undefined socket, leaving remaining sockets unprocessed).
3. New `rollbackTransfer` function performs the reverse operation on `targetRoom`.
4. Both functions only operate on `targetRoom` (sourceRooms membership is never modified by transfer).

- [ ] **Step 2: Run tests to verify nothing is broken**

Run: `npx mocha 'test/logic/transfer.test.js' --timeout 10000`
Expected: All tests PASS. (Socket layer changes are not directly tested here since they require a running socket.io server; the logic-layer tests confirm the Redis message format is correct.)

- [ ] **Step 3: Commit**

```bash
git add src/socket/transfer.js
git commit -m "feat: extend socket transfer to support rollback action and fix loop bug"
```

---

### Task 8: Final Verification

- [ ] **Step 1: Run all tests**

Run: `npx mocha 'test/**/*.test.js' --timeout 10000`
Expected: All tests PASS.

- [ ] **Step 2: Verify the old endpoint still works**

Review that `transferFn` (the export used by the old `/api/auth/transfer` route) still exists and maintains the same external signature. It now uses `collectAffected` internally and includes `t_c_a_r_s_` updates, but the API contract (`POST /api/auth/transfer` with `{namespace, sourceRooms, targetRoom, type}`) is unchanged.

- [ ] **Step 3: Verify file changes match the design spec**

Cross-reference the files changed against `docs/superpowers/specs/2026-06-15-room-migration-design.md` "File Changes" section:

| File | Expected | Actual |
|---|---|---|
| `src/logic/transfer.js` | Added preview/execute/rollback, refactored transferFn | ✓ |
| `src/logic/server.js` | Added 3 routes | ✓ |
| `src/socket/transfer.js` | Extended protocol with action field | ✓ |
| `src/config/index.js` | Added transfer_record_prefix and TTL | ✓ |

- [ ] **Step 4: Final commit if any cleanup needed**

```bash
git status
```
If there are uncommitted changes, commit them. Otherwise, the implementation is complete.
