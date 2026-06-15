'use strict';

const { expect } = require('chai');
const Redis = require('ioredis-mock');

describe('Transfer Logic', function () {
  let redis;

  beforeEach(function () {
    redis = new Redis({
      data: {
        'nsp_s_/demo': { key: '/demo', offline: 'off' },
        't_r_c_s_{/demo_room_a}': new Set(['sid1', 'sid2', 'sid3']),
        't_i_r_c_s_{/demo_room_a}': new Set(['sid1']),
        't_a_r_c_s_{/demo_room_a}': new Set(['sid2']),
        't_r_c_s_{/demo_room_b}': new Set(['sid4', 'sid5']),
        't_i_r_c_s_{/demo_room_b}': new Set(['sid4']),
        't_a_r_c_s_{/demo_room_b}': new Set([]),
        'r_u_s_/demo_room_a': new Set(['alice', 'bob']),
        'r_u_s_/demo_room_b': new Set(['charlie']),
      }
    });
    // Ensure namespace.data has /demo so preview validation passes
    const namespace = require('../../src/base/namespace');
    namespace.data['/demo'] = { key: '/demo', offline: 'off' };
  });

  afterEach(function () {
    redis.disconnect();
    const namespace = require('../../src/base/namespace');
    delete namespace.data['/demo'];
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
      await redis.sadd('t_r_c_s_{/demo_room_b}', 'sid1');
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.collectAffected(redis, {
        namespace: '/demo',
        sourceRooms: ['room_a', 'room_b'],
      });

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

      const targetExists = await redis.exists('t_r_c_s_{/demo_room_c}');
      expect(targetExists).to.equal(0);
    });
  });

  describe('execute', function () {
    it('should add SIDs to target room and write migration record', async function () {
      const transfer = require('../../src/logic/transfer');
      const result = await transfer.execute(redis, redis, {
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
      const result = await transfer.execute(redis, redis, {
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
      await transfer.execute(redis, redis, {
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
});
