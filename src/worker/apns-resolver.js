'use strict';

/**
 * 离线推送 APNS 路由解析(纯函数, 无副作用, 方便单元测试)。
 *
 * 优先级(任意一级未命中则继续向下兜底):
 *   1. 消息显式携带的 apnsName  —— 在消息自身命名空间内查找
 *   2. 房间覆盖 room_apns_map[msg.room]
 *   3. 命名空间默认            —— 约定: 命名空间内名为 'default' 的 apns
 *   4. 全局兜底               —— '/' 命名空间下名为 'default' 的 apns
 *
 * @param {object} msg          推送消息, 需要 namespace / room / apnsName
 * @param {object} nspData      namespace.data, 形如 { '<nspKey>': { apnsObj, room_apns_map, ... } }
 * @param {object} apnProviders { '<nspKey>-<apnsName>': apnProvider }
 * @returns {{nspKey:string, apnsName:string, providerKey:string, apnsConfig:object, apnProvider:*}|null}
 */
function resolveApns(msg, nspData, apnProviders) {
  msg = msg || {};
  nspData = nspData || {};
  apnProviders = apnProviders || {};

  const nsp = nspData[msg.namespace];
  const candidates = [];

  // tier 1: 消息显式 apnsName
  if (msg.apnsName) {
    candidates.push([msg.namespace, msg.apnsName]);
  }
  // tier 2: 房间覆盖
  if (nsp && nsp.room_apns_map && nsp.room_apns_map[msg.room]) {
    candidates.push([msg.namespace, nsp.room_apns_map[msg.room]]);
  }
  // tier 3: 命名空间默认(约定名为 'default')
  candidates.push([msg.namespace, 'default']);
  // tier 4: 全局兜底
  candidates.push(['/', 'default']);

  for (let i = 0; i < candidates.length; i++) {
    const nspKey = candidates[i][0];
    const apnsName = candidates[i][1];
    const n = nspData[nspKey];
    const apnsConfig = n && n.apnsObj && n.apnsObj[apnsName];
    if (!apnsConfig) continue; // 该级未配置, 继续向下兜底

    const providerKey = nspKey + '-' + apnsName;
    return {
      nspKey: nspKey,
      apnsName: apnsName,
      providerKey: providerKey,
      apnsConfig: apnsConfig,
      apnProvider: apnProviders[providerKey]
    };
  }

  return null;
}

module.exports = { resolveApns };
