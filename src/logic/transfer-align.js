const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');

const logger = log4js.getLogger('logic_transfer_align');

const _redis = redisFactory.getInstance(true);

//单个房间下的客户端集合(都使用 hash tag {namespace_room} 保证集群下落到同一 slot)
const redis_r_c_s = config.redis_room_client_set_prefix;            //在线-全部
const redis_i_r_c_s = config.redis_ios_room_client_set_prefix;      //在线-ios
const redis_a_r_c_s = config.redis_android_room_client_set_prefix;  //在线-android
const redis_t_r_c_s = config.redis_total_room_client_set_prefix;          //历史-全部
const redis_t_i_r_c_s = config.redis_total_ios_room_client_set_prefix;    //历史-ios
const redis_t_a_r_c_s = config.redis_total_android_room_client_set_prefix;//历史-android

const redis_r_u_s = config.redis_room_user_set_prefix;             //房间下的用户集合(无 hash tag)
const redis_u_r_s = config.redis_user_room_set_prefix;            //用户下的房间集合
const redis_r_s = config.redis_room_set_prefix;                   //命名空间下在线房间集合
const redis_t_all_r_s = config.redis_total_all_room_set_prefix;   //命名空间下历史房间集合
const redis_t_c_a_r_s = config.redis_total_client_all_room_set_prefix; //客户端曾经进入过的房间集合


//六个客户端集合的描述, field 对应记录里的字段名
const CLIENT_SETS = [
  { field: 'onlineAll', prefix: redis_r_c_s },
  { field: 'onlineIos', prefix: redis_i_r_c_s },
  { field: 'onlineAndroid', prefix: redis_a_r_c_s },
  { field: 'histAll', prefix: redis_t_r_c_s },
  { field: 'histIos', prefix: redis_t_i_r_c_s },
  { field: 'histAndroid', prefix: redis_t_a_r_c_s },
];


exports.computeDelta = computeDeltaFn;
exports.applyDelta = applyDeltaFn;
exports.revertDelta = revertDeltaFn;


//*******************************************************************

//带 hash tag 的房间客户端集合 key
function roomClientKey(prefix, namespace, room) {
  return prefix + '{' + namespace + '_' + room + '}';
}

//房间用户集合 key (无 hash tag, 与 adapter 保持一致)
function roomUserKey(namespace, room) {
  return redis_r_u_s + namespace + '_' + room;
}

//用户房间集合 key
function userRoomKey(namespace, user) {
  return redis_u_r_s + namespace + '_' + user;
}

//客户端曾进入房间集合 key
function clientAllRoomKey(sid) {
  return redis_t_c_a_r_s + sid;
}

async function sadd(key, members) {
  if (!members || members.length === 0) return 0;
  return _redis.sadd(key, members);
}

async function srem(key, members) {
  if (!members || members.length === 0) return 0;
  return _redis.srem(key, members);
}

//把多个源 key 的成员在内存中求并集(集群下避免跨 slot 的 SUNION)
async function unionMembers(keys) {
  let lists = await Promise.all(keys.map(k => _redis.smembers(k)));
  let set = new Set();
  for (let i = 0; i < lists.length; i++) {
    let list = lists[i];
    for (let j = 0; j < list.length; j++) {
      set.add(list[j]);
    }
  }
  return set;
}

//join: 源并集中目标尚未拥有的成员; leave: 源并集中目标已经拥有的成员
function movement(sourceSet, targetArr, type) {
  let targetSet = new Set(targetArr);
  let out = [];
  if (type === 'join') {
    for (let m of sourceSet) {
      if (!targetSet.has(m)) out.push(m);
    }
  } else {
    for (let m of sourceSet) {
      if (targetSet.has(m)) out.push(m);
    }
  }
  return out;
}

/**
 * 基于"当前状态"计算这次迁移会动到哪些成员(端 sid 和 用户 userid)
 * 同时供 preview(只读统计) 与 execute(执行前重算) 使用
 * 返回: { onlineAll, onlineIos, onlineAndroid, histAll, histIos, histAndroid, users }
 *       join 时为"将被加入"的成员; leave 时为"将被移除"的成员
 */
async function computeDeltaFn(namespace, targetRoom, sourceRooms, type) {
  let result = {};

  await Promise.all(CLIENT_SETS.map(async function (cs) {
    let sourceKeys = sourceRooms.map(r => roomClientKey(cs.prefix, namespace, r));
    let sourceSet = await unionMembers(sourceKeys);
    let targetArr = await _redis.smembers(roomClientKey(cs.prefix, namespace, targetRoom));
    result[cs.field] = movement(sourceSet, targetArr, type);
  }));

  let sourceUserKeys = sourceRooms.map(r => roomUserKey(namespace, r));
  let sourceUsers = await unionMembers(sourceUserKeys);
  let targetUsers = await _redis.smembers(roomUserKey(namespace, targetRoom));
  result.users = movement(sourceUsers, targetUsers, type);

  return result;
}

/**
 * 真正执行迁移并对齐所有集合, 返回"实际改动的精确增量"(用于落记录, 回滚时按此撤回)
 * join : 向目标的在线/历史/用户/命名空间房间集合中只新增真正缺失的成员
 * leave: 仅从目标的在线集合移除成员(历史"曾经在过"语义保留, 与 adapter 行为一致)
 */
async function applyDeltaFn(namespace, targetRoom, mv, type) {
  if (type === 'join') {
    return applyJoin(namespace, targetRoom, mv);
  }
  return applyLeave(namespace, targetRoom, mv);
}

async function applyJoin(namespace, targetRoom, mv) {
  let delta = {
    onlineAll: mv.onlineAll, onlineIos: mv.onlineIos, onlineAndroid: mv.onlineAndroid,
    histAll: mv.histAll, histIos: mv.histIos, histAndroid: mv.histAndroid,
    users: mv.users,
    clientAllRoom: [],
    addedTargetToRoomSet: false,
    addedTargetToAllRoomSet: false,
    removedTargetFromRoomSet: false,
  };

  //六个客户端集合: 只 SADD 真正缺失的成员
  await Promise.all(CLIENT_SETS.map(function (cs) {
    return sadd(roomClientKey(cs.prefix, namespace, targetRoom), mv[cs.field]);
  }));

  //客户端"曾进入房间"集合: 为每个新进入目标的端加入目标房间; 仅记录真正新增的端
  let addResults = await Promise.all(mv.histAll.map(sid => _redis.sadd(clientAllRoomKey(sid), targetRoom)));
  delta.clientAllRoom = mv.histAll.filter((sid, i) => addResults[i] === 1);

  //用户集合: 目标房间用户集合 + 每个用户的房间集合
  if (mv.users.length > 0) {
    await sadd(roomUserKey(namespace, targetRoom), mv.users);
    await Promise.all(mv.users.map(user => _redis.sadd(userRoomKey(namespace, user), targetRoom)));
  }

  //命名空间在线房间集合: 目标因为有了在线端而首次加入时记录
  if (mv.onlineAll.length > 0) {
    let res = await _redis.sadd(redis_r_s + namespace, targetRoom);
    delta.addedTargetToRoomSet = res === 1;
  }
  //命名空间历史房间集合: 目标因为有了历史端而首次加入时记录
  if (mv.histAll.length > 0) {
    let res = await _redis.sadd(redis_t_all_r_s + namespace, targetRoom);
    delta.addedTargetToAllRoomSet = res === 1;
  }

  logger.info('transfer join applied namespace: ' + namespace + ' target: ' + targetRoom
    + ' addOnline: ' + mv.onlineAll.length + ' addHistory: ' + mv.histAll.length + ' addUsers: ' + mv.users.length);

  return delta;
}

async function applyLeave(namespace, targetRoom, mv) {
  let delta = {
    onlineAll: mv.onlineAll, onlineIos: mv.onlineIos, onlineAndroid: mv.onlineAndroid,
    histAll: [], histIos: [], histAndroid: [],
    users: [],
    clientAllRoom: [],
    addedTargetToRoomSet: false,
    addedTargetToAllRoomSet: false,
    removedTargetFromRoomSet: false,
  };

  //仅从目标的三个在线集合移除(历史/用户/曾进入集合按"曾经在过"语义保留)
  await srem(roomClientKey(redis_r_c_s, namespace, targetRoom), mv.onlineAll);
  await srem(roomClientKey(redis_i_r_c_s, namespace, targetRoom), mv.onlineIos);
  await srem(roomClientKey(redis_a_r_c_s, namespace, targetRoom), mv.onlineAndroid);

  //目标在线端清空后, 从命名空间在线房间集合移除(与 adapter deleteRoom 行为对齐)
  if (mv.onlineAll.length > 0) {
    let remain = await _redis.scard(roomClientKey(redis_r_c_s, namespace, targetRoom));
    if (remain === 0) {
      let res = await _redis.srem(redis_r_s + namespace, targetRoom);
      delta.removedTargetFromRoomSet = res === 1;
    }
  }

  logger.info('transfer leave applied namespace: ' + namespace + ' target: ' + targetRoom
    + ' removeOnline: ' + mv.onlineAll.length);

  return delta;
}

/**
 * 按记录里的精确增量撤回, 是 applyDelta 的逆操作
 * 撤回 join: 从目标各集合精确 SREM 当初新增的成员; 命名空间房间集合在目标已空时才移除(避免误删仍存活房间)
 * 撤回 leave: 把当初移除的在线端精确 SADD 回去
 */
async function revertDeltaFn(namespace, targetRoom, delta, type) {
  if (type === 'join') {
    return revertJoin(namespace, targetRoom, delta);
  }
  return revertLeave(namespace, targetRoom, delta);
}

async function revertJoin(namespace, targetRoom, delta) {
  //六个客户端集合: 精确移除当初新增的成员
  await Promise.all(CLIENT_SETS.map(function (cs) {
    return srem(roomClientKey(cs.prefix, namespace, targetRoom), delta[cs.field]);
  }));

  //客户端"曾进入房间"集合: 只移除当初由本次迁移新增的端
  await Promise.all((delta.clientAllRoom || []).map(sid => _redis.srem(clientAllRoomKey(sid), targetRoom)));

  //用户集合
  if (delta.users && delta.users.length > 0) {
    await srem(roomUserKey(namespace, targetRoom), delta.users);
    await Promise.all(delta.users.map(user => _redis.srem(userRoomKey(namespace, user), targetRoom)));
  }

  //命名空间在线房间集合: 当初是我们加进去的, 且目标现在已无在线端才移除
  if (delta.addedTargetToRoomSet) {
    let remain = await _redis.scard(roomClientKey(redis_r_c_s, namespace, targetRoom));
    if (remain === 0) {
      await _redis.srem(redis_r_s + namespace, targetRoom);
    }
  }
  //命名空间历史房间集合: 当初是我们加进去的, 且目标现在已无历史端才移除
  if (delta.addedTargetToAllRoomSet) {
    let remain = await _redis.scard(roomClientKey(redis_t_r_c_s, namespace, targetRoom));
    if (remain === 0) {
      await _redis.srem(redis_t_all_r_s + namespace, targetRoom);
    }
  }

  logger.info('transfer join rolled back namespace: ' + namespace + ' target: ' + targetRoom);
}

async function revertLeave(namespace, targetRoom, delta) {
  //把当初移除的在线端加回目标的三个在线集合
  await sadd(roomClientKey(redis_r_c_s, namespace, targetRoom), delta.onlineAll);
  await sadd(roomClientKey(redis_i_r_c_s, namespace, targetRoom), delta.onlineIos);
  await sadd(roomClientKey(redis_a_r_c_s, namespace, targetRoom), delta.onlineAndroid);

  //命名空间在线房间集合: 当初因清空被移除, 现在加回
  if (delta.removedTargetFromRoomSet) {
    await _redis.sadd(redis_r_s + namespace, targetRoom);
  }

  logger.info('transfer leave rolled back namespace: ' + namespace + ' target: ' + targetRoom);
}
