'use strict';

// 离线推送 APNS 路由解析的单元测试。纯函数, 不依赖 redis / apn。
// 运行: node test/apns-resolver.test.js

const assert = require('assert');
const { resolveApns } = require('../src/worker/apns-resolver');

const nspData = {
  '/':    { apnsObj: { default: { name: 'default', apns_env: 'production' } } },
  '/foo': {
    apnsObj: {
      default: { name: 'default' },
      prod:    { name: 'prod' },
      noprov:  { name: 'noprov' }   // 已配置但 worker 未建出 provider
    },
    room_apns_map: { vip: 'prod' }
  },
  '/bar': { apnsObj: { baz: { name: 'baz' } } }   // 没有名为 'default' 的 apns
};

const apnProviders = {
  '/-default':    'P_global',
  '/foo-default': 'P_foo_default',
  '/foo-prod':    'P_foo_prod',
  '/bar-baz':     'P_bar_baz'
};

function res(msg) { return resolveApns(msg, nspData, apnProviders); }

let n = 0;
function check(name, fn) { fn(); n++; console.log('ok ' + n + ' - ' + name); }

// 1. 显式 apnsName 且已配置 -> tier 1
check('explicit configured', function () {
  const r = res({ namespace: '/foo', room: 'x', apnsName: 'prod' });
  assert.strictEqual(r.nspKey, '/foo');
  assert.strictEqual(r.apnsName, 'prod');
  assert.strictEqual(r.providerKey, '/foo-prod');
  assert.strictEqual(r.apnProvider, 'P_foo_prod');
});

// 2. 显式 apnsName 未配置 -> 向下兜底到房间覆盖
check('explicit miss falls through to room override', function () {
  const r = res({ namespace: '/foo', room: 'vip', apnsName: 'ghost' });
  assert.strictEqual(r.apnsName, 'prod');         // room vip -> prod
  assert.strictEqual(r.providerKey, '/foo-prod');
});

// 3. 无 apnsName, 命中房间覆盖 -> tier 2
check('room override', function () {
  const r = res({ namespace: '/foo', room: 'vip' });
  assert.strictEqual(r.apnsName, 'prod');
});

// 4. 无 apnsName, 无房间覆盖, 命名空间默认 -> tier 3
check('namespace default', function () {
  const r = res({ namespace: '/foo', room: 'plain' });
  assert.strictEqual(r.nspKey, '/foo');
  assert.strictEqual(r.apnsName, 'default');
  assert.strictEqual(r.apnProvider, 'P_foo_default');
});

// 5. 无 apnsName, 命名空间无 default -> tier 4 全局兜底
check('global fallback', function () {
  const r = res({ namespace: '/bar', room: 'x' });
  assert.strictEqual(r.nspKey, '/');
  assert.strictEqual(r.apnsName, 'default');
  assert.strictEqual(r.apnProvider, 'P_global');
});

// 6. 任何一级都没命中 -> null
check('no match returns null', function () {
  const r = resolveApns(
    { namespace: '/foo', room: 'x' },
    { '/foo': { apnsObj: { prod: {} } } },   // 无 default, 无全局
    {}
  );
  assert.strictEqual(r, null);
});

// 7. 已配置但 provider 未建出 -> apnProvider 为 undefined, apnsConfig 仍返回
check('configured without provider', function () {
  const r = res({ namespace: '/foo', room: 'x', apnsName: 'noprov' });
  assert.strictEqual(r.apnsName, 'noprov');
  assert.ok(r.apnsConfig);
  assert.strictEqual(r.apnProvider, undefined);
});

console.log('\n' + n + ' tests passed');
