const log4js = require('log4js');
const os = require('os');
const async = require('async');

const redisFactory = require('../util/redis-factory');
const config = require('../config');
const clientService = require('../base/client');
const _util = require('../util/util');
const logger = log4js.getLogger('socket_service');
const _redis = redisFactory.getInstance(true);
const pushService = require('../logic/push');

const redis_p_a_s = config.redis_push_ack_set_prefix;
const redis_p_m_i = config.redis_push_msg_id_prefix;
const redis_r_m_l = config.redis_room_message_log_prefix;
const redis_c_h = config.redis_client_hash_prefix;
const redis_t_c_s_s = config.redis_total_client_sort_set_prefix;

exports.addNSRegister = addNSRegisterFn;
exports.removeNSRegister = removeNSRegisterFn;
exports.joinOrleaveRoom = joinOrleaveRoomFn;

//*******************************************************************


/* 连接成功后添加不同的事件处理函数 */
async function connectionListener(socket) {
  //不在处理主命名空间下的事件处理
  if (socket.nsp.name == '/') return;
  //最后一次推送的时间，限制
  socket._lastPushTime = Date.now() - config.client_push_interval * 1000;


  //更新用户和设备信息
  try {
    await updateClientInfo(socket);
  } catch (e) {
    logger.error('updateUserAndClient socket: ' + socket.id + ' fail \n' + e);

  }

  //自动将该客户端添加到对应的用户类型的房间中,并加入上游服务器返回的房间列表
  let userRoomName = config.user_room_prefix + socket.handshake.userid;
  try {
    await joinRoomsAsync(socket, [userRoomName]);

    if (Array.isArray(socket.handshake.rooms)) {
      await joinRoomsAsync(socket, socket.handshake.rooms);
      delete socket.handshake.rooms;
    }
  } catch (e) {
    logger.error('join room on connect socket: ' + socket.id + ' fail \n' + e);
  }

  //在房间加入完成之后,补发该客户端所在房间内未确认的消息(web/ios/android统一断线补拉)
  try {
    await catchupMessage(socket);
  } catch (e) {
    logger.error('catchupMessage socket: ' + socket.id + ' fail \n' + e);
  }

  //发送连接成功消息
  socket.emit('ok', {
    system: os.hostname(),
    port: config.port,
    clientId: socket.id
  });

  //进入房间
  socket.on('joinRoom', function (rooms, callback) {
    if (!Array.isArray(rooms)) rooms = [rooms];
    joinOrleaveRoomFn(socket, rooms, true, callback);
  });

  //离开房间
  socket.on('leaveRoom', function (rooms, callback) {
    if (!Array.isArray(rooms)) rooms = [rooms];
    joinOrleaveRoomFn(socket, rooms, false, callback);
  });

  //客户端接收推送后的确认报告
  socket.on('ackPush', function (data) {
    if (!data || !data.id) return;

    let msgKey = redis_p_m_i + data.id;
    _redis.hmget(msgKey, ['namespace', 'room'], function (err, result) {
      if (err) return;

      if (!result || result.length <= 0) return;

      let platform = socket.handshake.platform;
      if (platform == 'android' || platform == 'ios' || platform == 'web') {
        let ackKey = redis_p_a_s + platform + '_{' + result[0] + '_' + result[1] + '}_' + data.id;
        _redis.sadd(ackKey, socket.id, function (err, result) {
          if (err) return;

          if (result != 1) return;

          _redis.hincrby(msgKey, 'ackCount', 1);
          if (platform == 'ios') {
            _redis.hincrby(msgKey, 'ackIOSCount', 1);
          } else if (platform == 'android') {
            _redis.hincrby(msgKey, 'ackAndroidCount', 1);
          }
        });
      }
    });
  });

  //设置或者获取ios客户端对哪些房间设置消息免打扰功能
  socket.on('apns', function (data, callback) {
    if (socket.handshake.platform != 'ios') {
      return callback && callback({ status: 403, msg: 'Forbidden' });
    }
    !data && (data = {});
    data.id = socket.id;
    clientService.apns(data).then(function (result) {
      if (result) {
        result.status = _util.isNumber(result.status) ? result.status : 200;
        result.msg = result.msg || 'ok';
        callback && callback(result);
      } else {
        callback && callback({ status: 200, msg: 'ok' });
      }
    }, function (err) {
      callback && callback({ status: err.status || 500, msg: err.msg || err.message });
    });
  });

  //客户端获取/设置信息
  socket.on('info', function (data, callback) {
    let clientId = socket.id;
    if (data && data.clientId) {
      clientId = data.clientId;
      logger.warn('socket.id: ' + socket.id + '  fake identity  clientId: ' + data.clientId);
      //注意这里可能存在安全漏洞，可以修改其它设备的信息
    }

    clientService.info(clientId, Object.assign({}, data, {
      nspName: socket.nsp.name,
      userId: socket.handshake.userid
    })).then(function (result) {
      if (result) {
        result.status = _util.isNumber(result.status) ? result.status : 200;
        result.msg = result.msg || 'ok';
        callback && callback(result);
      } else {
        callback && callback({ status: 200, msg: 'ok' });
      }
    }, function (err) {
      callback && callback({ status: err.status || 500, msg: err.msg || err.message });
    });
  });

  // 客户端主动推送消息，艰难的决定，从一开始就告诉自己绝不能开这个接口否则出问题排查起来很困难，但是没办法迫于业务的压力
  socket.on('push', function (data, callback) {
    let now = Date.now();
    if (now - socket._lastPushTime < config.client_push_interval * 1000) {
      return callback && callback({ status: 500, msg: `limited access in ${config.client_push_interval}s` });
    }

    socket._lastPushTime = now;
    let d = Object.assign({
      namespace: socket.nsp.name,
      except: socket.id,
      from: socket.id
    }, data);

    pushService.push(d).then((result) => {
      callback && callback(Object.assign({ status: 200, msg: 'ok' }, result));
    }).catch((e) => {
      callback && callback({ status: e.status || 500, msg: e.msg || e.message });
    });
  });


  // 根据当前客户端位置获取最近对客户端列表
  socket.on('discover', function (data, callback) {
    if (!callback) {
      return;
    }
    let clientId = socket.id;
    if (data && data.clientId) {
      clientId = data.clientId;
      logger.warn('socket.id: ' + socket.id + '  fake identity  clientId: ' + data.clientId);
      //注意这里可能存在安全漏洞，可以修改其它设备的信息
    }

    clientService.discover(Object.assign({}, data, {
      id: clientId,
      userId: socket.handshake.userid,
      nspName: socket.nsp.name
    })).then(function (result) {
      callback && callback({
        list: result,
        status: _util.isNumber(result.status) ? result.status : 200,
        msg: result.msg || 'ok'
      });
    }, function (err) {
      callback && callback({ status: err.status || 500, msg: err.msg || err.message });
    });
  })
}


/* 给指定命名空间添加连接成功事件的处理函数 */
function addNSRegisterFn(namespace) {
  let nsp = global._ipush_ioApp.of(namespace);

  //保证只初始化一次,避免多次事件绑定
  if (nsp.connectionListener === true) return;

  nsp.addListener('connection', connectionListener);

  nsp.connectionListener = true
}


/* 将指定命名空间的连接成功事件的处理函数移除掉 */
function removeNSRegisterFn(namespace) {
  let nsp = global._ipush_ioApp.nsps[namespace];//只查看不创建,不能调用of方法

  if (!nsp) return;

  let connListeners = nsp.listeners('connection');

  for (let i = 0; i < connListeners.length; i++) {
    if (connListeners[i] === connectionListener) {
      nsp.removeListener('connection', connectionListener);
      nsp.connectionListener = false;
    }
  }
}


/* 处理加入和离开房间操作 */
function joinOrleaveRoomFn(socket, rooms, isAdd, callback) {
  let method = isAdd ? 'join' : 'leave';

  async.each(rooms, function (room, next) {
    socket[method](config.room_prefix + room, next);
  }, function (err) {
    if (err) {
      callback && callback({ status: 500, msg: 'joinOrleaveRoom error: ' + err.toString() });
    } else {
      callback && callback({ status: 200, msg: 'ok' });
    }
  });
}

/* 更新用户和设备信息 */
async function updateClientInfo(socket) {
  let hour = Math.floor(Date.now() / (3600 * 1000));
  let client_hash_id = redis_c_h + socket.id;
  let client = {
    userid: socket.handshake.userid,
    last_connect_time: Date.now()
  };

  let isExists = await _redis.exists(client_hash_id);
  if (!(isExists = isExists > 0)) {
    client.first_connect_time = client.last_connect_time;
  }

  await _redis.hmset(client_hash_id, client);
  await _redis.zadd(redis_t_c_s_s + socket.nsp.name, hour, socket.id);
}


/* 连接成功并加入房间之后,补发该客户端在所在房间内、游标之后且尚未确认的消息(断线补拉) */
async function catchupMessage(socket) {
  //没有携带游标的连接视为不需要补拉(如全新设备首次连接)
  if (typeof socket.handshake.lastMsgId !== 'number') return;

  let cursor = socket.handshake.lastMsgId;
  let platform = socket.handshake.platform;
  let nspName = socket.nsp.name;
  let adapter = socket.nsp.adapter;

  let mapId = adapter && adapter.sids.get(socket.id);
  if (!mapId || mapId.size <= 0) return;

  //收集该客户端所在所有房间中,消息ID大于游标的候选消息
  let candidates = [];
  for (let room of mapId.keys()) {
    let nspAndRoom = nspName + '_' + room;
    let ids = await _redis.zrangebyscore(redis_r_m_l + '{' + nspAndRoom + '}', '(' + cursor, '+inf', 'LIMIT', 0, config.room_message_log_max_limit);
    for (let k = 0; k < ids.length; k++) {
      candidates.push({ id: ids[k], nspAndRoom: nspAndRoom });
    }
  }
  if (candidates.length <= 0) return;

  //按消息ID从新到旧排序,确保在超过单次上限时优先保留最新的消息
  candidates.sort(function (a, b) { return b.id - a.id; });

  let collected = [];
  for (let i = 0; i < candidates.length; i++) {
    if (collected.length >= config.catchup_message_max_limit) break;

    let c = candidates[i];
    //只补发该设备尚未确认的消息,确认集合是统计的唯一来源,这里只读不写,不影响ack统计
    let ackKey = redis_p_a_s + platform + '_{' + c.nspAndRoom + '}_' + c.id;
    let acked = await _redis.sismember(ackKey, socket.id);
    if (acked) continue;

    let msg = await _redis.hgetall(redis_p_m_i + c.id);
    //消息已过期被清除,顺手把房间日志里残留的ID清理掉
    if (!msg || !msg.id) {
      await _redis.zrem(redis_r_m_l + '{' + c.nspAndRoom + '}', c.id);
      continue;
    }
    try {
      msg.pushData = JSON.parse(msg.pushData);
    } catch (e) {
      logger.error('catchup pushData parse err ' + e);
    }
    collected.push(msg);
  }

  if (collected.length <= 0) return;

  //转为按消息ID从旧到新发送,符合客户端按序处理的预期
  collected.reverse();
  socket.emit('catchupMessage', collected);
}

/* 将基于回调的 joinOrleaveRoomFn 包装为 Promise,便于在连接流程中按序 await */
function joinRoomsAsync(socket, rooms) {
  return new Promise(function (resolve, reject) {
    joinOrleaveRoomFn(socket, rooms, true, function (result) {
      if (result.status != 200) {
        reject(new Error(result.msg));
      } else {
        resolve();
      }
    });
  });
}
