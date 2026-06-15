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
});
