const log4js = require('log4js');

const config = require('../config');
const apiError = require('../util/api-error');
const redisFactory = require('../util/redis-factory');
const _util = require('../util/util');
const namespace = require('../base/namespace');

const logger = log4js.getLogger('logic_transfer');

const redis_r_t_c = config.redis_room_transfer_channel;
const redis_t_r_c_s = config.redis_total_room_client_set_prefix;
const redis_t_i_r_c_s = config.redis_total_ios_room_client_set_prefix;
const redis_t_a_r_c_s = config.redis_total_android_room_client_set_prefix;
const redis_transfer_record_prefix = config.redis_transfer_record_prefix;
const transfer_record_ttl = config.transfer_record_ttl;

//创建专门通道
const redis_pub = redisFactory.getInstance();
const _redis = redisFactory.getInstance(true);

const key_reg = new RegExp(config.key_reg);


exports.transfer = transferFn;


//*******************************************************************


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

  let allList = await _redis.sunion(data.sourceRooms.map(function (item) {
    return redis_t_r_c_s + '{' + data.namespace + '_' + item + '}';
  }));
  if (Array.isArray(allList) && allList.length > 0) {
    await _redis[data.type == 'join' ? 'sadd' : 'srem'](redis_t_r_c_s + '{' + nspAndRoom + '}', allList);
  }

  let iosList = await _redis.sunion(data.sourceRooms.map(function (item) {
    return redis_t_i_r_c_s + '{' + data.namespace + '_' + item + '}';
  }));
  if (Array.isArray(iosList) && iosList.length > 0) {
    await _redis[data.type == 'join' ? 'sadd' : 'srem'](redis_t_i_r_c_s + '{' + nspAndRoom + '}', iosList);
  }

  let androidList = await _redis.sunion(data.sourceRooms.map(function (item) {
    return redis_t_a_r_c_s + '{' + data.namespace + '_' + item + '}';
  }));
  if (Array.isArray(androidList) && androidList.length > 0) {
    await _redis[data.type == 'join' ? 'sadd' : 'srem'](redis_t_a_r_c_s + '{' + nspAndRoom + '}', androidList);
  }

  redis_pub.publish(redis_r_t_c, JSON.stringify(data));

}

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
    iosSids: JSON.stringify(affected.iosSids),
    androidSids: JSON.stringify(affected.androidSids),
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

