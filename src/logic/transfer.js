const log4js = require('log4js');

const config = require('../config');
const apiError = require('../util/api-error');
const redisFactory = require('../util/redis-factory');
const _util = require('../util/util');
const namespace = require('../base/namespace');
const alignService = require('./transfer-align');
const recordService = require('./transfer-record');

const logger = log4js.getLogger('logic_transfer');

const redis_r_t_c = config.redis_room_transfer_channel;

//创建专门通道(发布)
const redis_pub = redisFactory.getInstance();

const key_reg = new RegExp(config.key_reg);


//房间迁移三段式: 可预览 / 可执行(落记录) / 可回滚(按记录精确撤回)
exports.preview = previewFn;
exports.execute = executeFn;
exports.rollback = rollbackFn;


//*******************************************************************

//校验迁移入参(preview / execute 共用)
function validate(data) {
  data = _util.pick(data, 'namespace targetRoom sourceRooms type');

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
  } else if (data.type !== 'join' && data.type !== 'leave') {
    apiError.throw('type must be join or leave');
  } else {
    for (let i = 0; i < data.sourceRooms.length; i++) {
      let room = data.sourceRooms[i];
      if (room.length > config.room_max_length || !key_reg.test(room)) {
        apiError.throw('sourceRoom invalid');
      }
    }
  }

  return data;
}

//把增量(movement 或实际改动 delta)折算成"用户数 / 端数"等可读统计
function affectedCounts(d) {
  let conn = new Set();
  (d.onlineAll || []).forEach(s => conn.add(s));
  (d.histAll || []).forEach(s => conn.add(s));

  return {
    users: (d.users || []).length,
    connections: conn.size,
    online: {
      all: (d.onlineAll || []).length,
      ios: (d.onlineIos || []).length,
      android: (d.onlineAndroid || []).length,
    },
    history: {
      all: (d.histAll || []).length,
      ios: (d.histIos || []).length,
      android: (d.histAndroid || []).length,
    },
  };
}

/* 预览: 只读, 给出会动到的用户数和端数, 不做任何写入 */
async function previewFn(data) {
  data = validate(data);

  let mv = await alignService.computeDelta(data.namespace, data.targetRoom, data.sourceRooms, data.type);

  return {
    namespace: data.namespace,
    targetRoom: data.targetRoom,
    sourceRooms: data.sourceRooms,
    type: data.type,
    affected: affectedCounts(mv),
  };
}

/* 执行: 基于当前状态重算增量并对齐各集合, 落一份迁移记录, 通知 socket 侧移动在线端 */
async function executeFn(data) {
  data = validate(data);

  //执行时基于当前状态重新计算(preview 仅作参考)
  let mv = await alignService.computeDelta(data.namespace, data.targetRoom, data.sourceRooms, data.type);
  //真正对齐各集合, 返回实际改动的精确增量
  let delta = await alignService.applyDelta(data.namespace, data.targetRoom, mv, data.type);

  //落迁移记录(回滚依赖它)
  let id = await _util.random(16);
  let record = {
    id: id,
    namespace: data.namespace,
    targetRoom: data.targetRoom,
    sourceRooms: data.sourceRooms,
    type: data.type,
    status: 'applied',
    createdAt: Date.now(),
    rolledBackAt: null,
    delta: delta,
  };
  await recordService.create(record);

  //通知 socket 侧: 把记录中的在线端真正移动并广播事件
  redis_pub.publish(redis_r_t_c, JSON.stringify({
    action: 'apply',
    recordId: id,
    namespace: data.namespace,
    targetRoom: data.targetRoom,
    sourceRooms: data.sourceRooms,
    type: data.type,
    sids: delta.onlineAll,
  }));

  logger.info('transfer executed recordId: ' + id + ' namespace: ' + data.namespace + ' target: ' + data.targetRoom);

  return { recordId: id, applied: affectedCounts(delta) };
}

/* 回滚: 按记录里的精确增量撤回, 并通知 socket 侧把在线端按相反方向移动 */
async function rollbackFn(data) {
  data = _util.pick(data, 'namespace recordId');

  let nspConfig = namespace.data[data.namespace];
  if (!nspConfig) {
    apiError.throw('this namespace lose');
  } else if (nspConfig.offline == 'on') {
    apiError.throw('this namespace offline');
  }
  if (!data.recordId) {
    apiError.throw('recordId can not be empty');
  }

  //读取并校验记录归属当前命名空间
  let record = await recordService.get(data.namespace, data.recordId);
  if (record.status === 'rolled_back') {
    apiError.throw('transfer record already rolled back');
  }

  //按记录精确撤回(SREM/SADD 对缺失成员是幂等的, 半执行也能被清理)
  await alignService.revertDelta(record.namespace, record.targetRoom, record.delta, record.type);
  await recordService.markRolledBack(record);

  //通知 socket 侧: 按相反方向移动在线端并广播事件
  redis_pub.publish(redis_r_t_c, JSON.stringify({
    action: 'rollback',
    recordId: record.id,
    namespace: record.namespace,
    targetRoom: record.targetRoom,
    sourceRooms: record.sourceRooms,
    type: record.type,
    sids: (record.delta && record.delta.onlineAll) || [],
  }));

  logger.info('transfer rolled back recordId: ' + record.id + ' namespace: ' + record.namespace + ' target: ' + record.targetRoom);

  return { recordId: record.id, status: 'rolled_back' };
}
