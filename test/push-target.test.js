const test = require('node:test');
const assert = require('node:assert');

const { assertExclusive, resolveUserRooms } = require('../src/logic/push-target');

const keyReg = /^[a-zA-Z0-9_]+$/;
const baseOpts = { userIdMaxLength: 100, keyReg: keyReg, maxLimit: 1000, userRoomPrefix: 'user_' };

test('assertExclusive throws when both room and userIds are provided', () => {
  assert.throws(() => assertExclusive('room_a', ['u1']), /mutually exclusive/);
});

test('assertExclusive allows only userIds', () => {
  assert.doesNotThrow(() => assertExclusive(undefined, ['u1']));
});

test('assertExclusive allows only room', () => {
  assert.doesNotThrow(() => assertExclusive('room_a', undefined));
});

test('assertExclusive treats empty-string room as not provided', () => {
  assert.doesNotThrow(() => assertExclusive('', ['u1']));
});

test('resolveUserRooms maps userIds to prefixed user rooms', () => {
  const r = resolveUserRooms(['u1', 'u2'], baseOpts);
  assert.deepStrictEqual(r.rooms, ['user_u1', 'user_u2']);
  assert.deepStrictEqual(r.userIds, ['u1', 'u2']);
});

test('resolveUserRooms dedups userIds preserving first-seen order', () => {
  const r = resolveUserRooms(['u1', 'u2', 'u1', 'u3', 'u2'], baseOpts);
  assert.deepStrictEqual(r.userIds, ['u1', 'u2', 'u3']);
  assert.deepStrictEqual(r.rooms, ['user_u1', 'user_u2', 'user_u3']);
});

test('resolveUserRooms throws on empty array', () => {
  assert.throws(() => resolveUserRooms([], baseOpts), /userIds can not be empty/);
});

test('resolveUserRooms throws when not an array', () => {
  assert.throws(() => resolveUserRooms('u1', baseOpts), /userIds can not be empty/);
});

test('resolveUserRooms throws when raw length exceeds maxLimit', () => {
  const many = [];
  for (let i = 0; i < 11; i++) many.push('u' + i);
  assert.throws(
    () => resolveUserRooms(many, Object.assign({}, baseOpts, { maxLimit: 10 })),
    /userIds size/
  );
});

test('resolveUserRooms throws on invalid character id', () => {
  assert.throws(() => resolveUserRooms(['bad id!'], baseOpts), /userIds invalid/);
});

test('resolveUserRooms throws on too-long id', () => {
  const longId = 'a'.repeat(101);
  assert.throws(() => resolveUserRooms([longId], baseOpts), /userIds invalid/);
});

test('resolveUserRooms throws on non-string id', () => {
  assert.throws(() => resolveUserRooms([123], baseOpts), /userIds invalid/);
});
