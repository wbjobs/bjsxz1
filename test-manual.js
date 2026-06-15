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
    let redisData = await redis.hgetall(config.redis_namespace_set_prefix + TEST_KEY);
    assert(redisData.status === 'off', 'Redis status should be off');
    assert(redisData.offline === 'off', 'Redis offline should be off');

    // 3. Transition to draining
    console.log('\n3. Transition off -> draining');
    let drainResult = await namespace.drain(TEST_KEY, 10, 1);
    assert(drainResult.status === 'draining', 'drain result status should be draining');

    nsp = namespace.data[TEST_KEY];
    assert(nsp.status === 'draining', 'in-memory status should be draining, got: ' + nsp.status);
    assert(nsp.offline === 'off', 'in-memory offline should be off during draining, got: ' + nsp.offline);

    redisData = await redis.hgetall(config.redis_namespace_set_prefix + TEST_KEY);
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

    redisData = await redis.hgetall(config.redis_namespace_set_prefix + TEST_KEY);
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
  try { await redis.del(config.redis_namespace_set_prefix + TEST_KEY); } catch (e) {}
  try { await redis.zrem(config.redis_namespace_key_z, TEST_KEY); } catch (e) {}

  process.exit(failed > 0 ? 1 : 0);
}

// Wait for namespace init to complete
setTimeout(run, 2000);
