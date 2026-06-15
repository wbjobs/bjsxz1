const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');
const apiError = require('../util/api-error');

const logger = log4js.getLogger('logic_transfer_record');

const REC = config.redis_transfer_record_prefix;          //单条记录前缀 tf_rec_
const IDX = config.redis_transfer_record_index_prefix;    //命名空间索引前缀 tf_rec_z_
const TTL = config.transfer_record_ttl || 604800;         //记录保留秒数
const MAX = config.transfer_record_max_per_namespace || 100;

const _redis = redisFactory.getInstance(true);


exports.create = createFn;
exports.get = getFn;
exports.markRolledBack = markRolledBackFn;


//*******************************************************************

//单条记录的 key (不需要 hash tag, 始终是单 key 操作)
function recordKey(namespace, id) {
  return REC + namespace + '_' + id;
}

//命名空间下记录索引的 key
function indexKey(namespace) {
  return IDX + namespace;
}

/**
 * 落一份迁移记录, 并维护索引(按时间排序), 同时做 TTL + 数量上限淘汰
 * @param record 完整记录对象, 至少包含 id / namespace / createdAt
 */
async function createFn(record) {
  let key = recordKey(record.namespace, record.id);
  await _redis.set(key, JSON.stringify(record), 'EX', TTL);

  let zk = indexKey(record.namespace);
  await _redis.zadd(zk, record.createdAt, record.id);

  //淘汰: 先按时间(超过 TTL 的索引项), 再按数量上限
  try {
    let ageCutoff = Date.now() - TTL * 1000;
    await _redis.zremrangebyscore(zk, '-inf', '(' + ageCutoff);

    let total = await _redis.zcard(zk);
    if (total > MAX) {
      //取出最旧的若干条 id
      let overflow = await _redis.zrange(zk, 0, total - MAX - 1);
      if (Array.isArray(overflow) && overflow.length > 0) {
        //集群下多 key DEL 会 CROSSSLOT, 逐个删除
        await Promise.all(overflow.map(id => _redis.del(recordKey(record.namespace, id))));
        //同一个 zset 多成员 zrem 是单 key 操作, 安全
        await _redis.zrem(zk, overflow);
      }
    }
  } catch (e) {
    logger.error('prune transfer record fail, namespace: ' + record.namespace + ' : ' + e);
  }

  return record.id;
}

/**
 * 读取一条迁移记录, 并校验命名空间归属(防止跨命名空间回滚)
 */
async function getFn(namespace, id) {
  if (!id) {
    apiError.throw('recordId can not be empty');
  }

  let raw = await _redis.get(recordKey(namespace, id));
  if (!raw) {
    apiError.throw('transfer record not found or expired');
  }

  let record;
  try {
    record = JSON.parse(raw);
  } catch (e) {
    logger.error('parse transfer record fail, id: ' + id + ' : ' + e);
    apiError.throw('transfer record corrupted');
  }

  if (record.namespace !== namespace) {
    apiError.throw('transfer record namespace mismatch');
  }

  return record;
}

/**
 * 标记记录为已回滚, 保留原有剩余 TTL
 */
async function markRolledBackFn(record) {
  record.status = 'rolled_back';
  record.rolledBackAt = Date.now();

  let key = recordKey(record.namespace, record.id);
  let pttl = await _redis.pttl(key);
  if (pttl && pttl > 0) {
    await _redis.set(key, JSON.stringify(record), 'PX', pttl);
  } else {
    await _redis.set(key, JSON.stringify(record), 'EX', TTL);
  }

  return record;
}
