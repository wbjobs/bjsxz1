const config = require('../config');
const redisFactory = require('../util/redis-factory');
const _util = require('../util/util');
const apiError = require('../util/api-error');
const namespaceService = require('../base/namespace');

const redis_a_l_s = config.redis_apns_load_status_prefix;

const _redis = redisFactory.getInstance(true);

exports.status = statusFn;


//*******************************************************************

/*
 汇总单个命名空间下每套 apns 配置在各 worker 进程的加载状态。
 配置信息来自 namespace.get(apns_list / room_apns_map),
 加载状态来自各 worker 写入 redis 的 hash(field 为 <apnsName>@<workerId>)。
 */
async function statusFn(key) {
  if (!key) apiError.throw('can not find key');

  let nsp = await namespaceService.get(key);
  let apnsList = Array.isArray(nsp.apns_list) ? nsp.apns_list : [];
  let roomApnsMap = _util.isObject(nsp.room_apns_map) ? nsp.room_apns_map : {};

  let statusHash = await _redis.hgetall(redis_a_l_s + key);
  let byApns = groupByApns(statusHash);

  let apns = apnsList.map(function (item) {
    let workers = byApns[item.name] || [];
    if (workers.length === 0) {
      return { name: item.name, configured: true, loaded: false, reason: 'no worker reported', workers: [] };
    }
    return {
      name: item.name,
      configured: true,
      loaded: workers.every(function (w) { return w.ok; }),
      workers: workers
    };
  });

  let namespaceDefault = apnsList.some(function (item) { return item.name === 'default'; }) ? 'default' : null;

  let globalHash = await _redis.hgetall(redis_a_l_s + '/');
  let globalWorkers = groupByApns(globalHash)['default'] || [];
  let globalFallback = {
    name: 'default',
    loaded: globalWorkers.length > 0 && globalWorkers.every(function (w) { return w.ok; }),
    workers: globalWorkers
  };

  return {
    namespace: key,
    namespaceDefault: namespaceDefault,
    roomApnsMap: roomApnsMap,
    apns: apns,
    globalFallback: globalFallback
  };
}

// 把 { '<apnsName>@<workerId>': '<json>' } 的 hash 按 apnsName 分组(从最后一个 @ 切分)。
function groupByApns(hash) {
  let map = {};
  Object.keys(hash || {}).forEach(function (field) {
    let at = field.lastIndexOf('@');
    let apnsName = at === -1 ? field : field.slice(0, at);
    let worker = at === -1 ? '' : field.slice(at + 1);

    let parsed;
    try { parsed = JSON.parse(hash[field]); } catch (e) { parsed = {}; }

    if (!map[apnsName]) map[apnsName] = [];
    map[apnsName].push({
      worker: worker,
      ok: !!parsed.ok,
      error: parsed.error || null,
      ts: parsed.ts || 0
    });
  });
  return map;
}
