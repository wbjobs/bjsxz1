const log4js = require('log4js');
const os = require('os');
const async = require('async');

const redisFactory = require('../util/redis-factory');
const config = require('../config');
const clientService = require('../base/client');
const namespace = require('../base/namespace');
const _util = require('../util/util');
const logger = log4js.getLogger('socket_service');
const _redis = redisFactory.getInstance(true);
const pushService = require('../logic/push');
const GroupManager = require('./group-manager');

const redis_p_a_s = config.redis_push_ack_set_prefix;
const redis_p_m_i = config.redis_push_msg_id_prefix;
const redis_a_u_m_l = config.redis_android_unread_message_list;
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

  // 影子socket: 由GroupManager管理，跳过常规初始化
  if (socket._isGroupShadow) {
    const gm = socket.client._groupManager;
    if (gm) {
      gm.register(socket.nsp.name.replace(/^\//, ''), socket);

      // 更新客户端信息到子ns
      try { await updateClientInfo(socket); } catch (e) {
        logger.error('shadow updateClientInfo socket: ' + socket.id + ' fail \n' + e);
      }

      // 发送离线消息 (android)
      if (socket.handshake.platform == 'android') {
        try { await offlineMessage(socket); } catch (e) {
          logger.error('shadow offlineMessage socket: ' + socket.id + ' fail \n' + e);
        }
      }

      // 自动join user room
      let userRoomName = config.user_room_prefix + socket.handshake.userid;
      joinOrleaveRoomFn(socket, [userRoomName], true, function (result) {
        if (result.status != 200) logger.error('shadow join user room error: ' + result.msg);
      });

      // join callback rooms
      if (Array.isArray(socket.handshake.rooms)) {
        joinOrleaveRoomFn(socket, socket.handshake.rooms, true, function (result) {
          if (result.status != 200) logger.error('shadow join callback room error: ' + result.msg);
          delete socket.handshake.rooms;
        });
      }
    }
    return;
  }

  // 检查命名空间组配置，提前创建GroupManager（影子socket的connectionListener需要找到它）
  let nspName = socket.nsp.name;
  let nspData = namespace.data[nspName];
  let groupManager = null;

  if (nspData && Array.isArray(nspData.group_members) && nspData.group_members.length > 0) {
    groupManager = new GroupManager(socket, nspName);
    socket._groupManager = groupManager;
    socket.client._groupManager = groupManager;
  }

  //最后一次推送的时间，限制
  socket._lastPushTime = Date.now() - config.client_push_interval * 1000;


  //更新用户和设备信息
  try {
    await updateClientInfo(socket);
  } catch (e) {
    logger.error('updateUserAndClient socket: ' + socket.id + ' fail \n' + e);

  }

  //如果是android平台则发送离线消息列表
  if (socket.handshake.platform == 'android') {
    try {
      await offlineMessage(socket);
    } catch (e) {
      logger.error('offlineMessage socket: ' + socket.id + ' fail \n' + e);
    }
  }

  //自动将该客户端添加到对应的用户类型的房间中
  let userRoomName = config.user_room_prefix + socket.handshake.userid;
  joinOrleaveRoomFn(socket, [userRoomName], true, function (result) {
    if (result.status != 200) {
      logger.error('join user room error: ' + result.msg);
    }
  });

  //如果上游服务器返回了当前房间列表,将该socket加入这些房间
  if (Array.isArray(socket.handshake.rooms)) {
    joinOrleaveRoomFn(socket, socket.handshake.rooms, true, function (result) {
      if (result.status != 200) {
        logger.error('join user room error: ' + result.msg);
      }

      delete socket.handshake.rooms;
    });
  }

  //发送连接成功消息
  socket.emit('ok', {
    system: os.hostname(),
    port: config.port,
    clientId: socket.id
  });

  // ========== 命名空间组接入 ==========
  if (groupManager) {
    try {
      const results = await groupJoinAll(groupManager, socket, nspData.group_members);
      const joinedMembers = results.filter(r => r.success).map(r => r.nsp);
      socket.emit('groupJoined', { members: joinedMembers });
      logger.info('group:created mainNsp=' + nspName + ' clientId=' + socket.id +
        ' members=[' + joinedMembers.join(',') + ']');
    } catch (e) {
      logger.error('group:joinAll nsp=' + nspName + ' err=' + e.message);
    }
  }

  //进入房间 (支持组路由)
  socket.on('joinRoom', function (rooms, callback) {
    if (!Array.isArray(rooms)) rooms = [rooms];
    if (socket._groupManager) {
      let groupOps = [];
      for (let room of rooms) {
        let parsed = socket._groupManager.parseTarget(room);
        if (!parsed) {
          logger.warn('group:route_fail event=joinRoom room=' + room + ' reason=namespace_not_in_group');
          continue;
        }
        groupOps.push({ targetSocket: parsed.targetSocket, room: parsed.room });
      }
      if (groupOps.length === 0) {
        return callback && callback({ status: 200, msg: 'ok' });
      }
      async.each(groupOps, function (op, next) {
        joinOrleaveRoomFn(op.targetSocket, [op.room], true, function (result) {
          if (result.status != 200) logger.error('group joinRoom error: ' + result.msg);
          next();
        });
      }, function () {
        callback && callback({ status: 200, msg: 'ok' });
      });
    } else {
      joinOrleaveRoomFn(socket, rooms, true, callback);
    }
  });

  //离开房间 (支持组路由)
  socket.on('leaveRoom', function (rooms, callback) {
    if (!Array.isArray(rooms)) rooms = [rooms];
    if (socket._groupManager) {
      let groupOps = [];
      for (let room of rooms) {
        let parsed = socket._groupManager.parseTarget(room);
        if (!parsed) {
          logger.warn('group:route_fail event=leaveRoom room=' + room + ' reason=namespace_not_in_group');
          continue;
        }
        groupOps.push({ targetSocket: parsed.targetSocket, room: parsed.room });
      }
      if (groupOps.length === 0) {
        return callback && callback({ status: 200, msg: 'ok' });
      }
      async.each(groupOps, function (op, next) {
        joinOrleaveRoomFn(op.targetSocket, [op.room], false, function (result) {
          if (result.status != 200) logger.error('group leaveRoom error: ' + result.msg);
          next();
        });
      }, function () {
        callback && callback({ status: 200, msg: 'ok' });
      });
    } else {
      joinOrleaveRoomFn(socket, rooms, false, callback);
    }
  });

  //客户端接收推送后的确认报告 (支持组路由)
  socket.on('ackPush', function (data) {
    if (!data || !data.id) return;

    // 如果有 __nsp 字段且对应影子socket存在，路由到影子socket处理
    let ackSocket = socket;
    if (data.__nsp && socket._groupManager) {
      let target = socket._groupManager.getTargetByNsp(data.__nsp);
      if (target) ackSocket = target;
    }

    let msgKey = redis_p_m_i + data.id;
    _redis.hmget(msgKey, ['namespace', 'room'], function (err, result) {
      if (err) return;

      if (!result || result.length <= 0) return;

      let platform = ackSocket.handshake.platform;
      if (platform == 'android' || platform == 'ios' || platform == 'web') {
        let ackKey = redis_p_a_s + platform + '_{' + result[0] + '_' + result[1] + '}_' + data.id;
        _redis.sadd(ackKey, ackSocket.id, function (err, result) {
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

  // 客户端主动推送消息 (支持组路由)
  socket.on('push', function (data, callback) {
    let now = Date.now();
    if (now - socket._lastPushTime < config.client_push_interval * 1000) {
      return callback && callback({ status: 500, msg: `limited access in ${config.client_push_interval}s` });
    }

    socket._lastPushTime = now;

    // Determine target socket for push routing
    let pushSocket = socket;
    let pushNsp = socket.nsp.name;
    if (data && data.room && socket._groupManager) {
      let parsed = socket._groupManager.parseTarget(data.room);
      if (parsed && parsed.nspName) {
        pushSocket = parsed.targetSocket;
        pushNsp = pushSocket.nsp.name;
        data.room = parsed.room;  // Use the actual room name without prefix
      }
    }

    let d = Object.assign({
      namespace: pushNsp,
      except: pushSocket.id,
      from: pushSocket.id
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

  // 主socket断开时清理所有影子socket
  socket.on('disconnect', function (reason) {
    if (socket._groupManager && !socket._groupManager.destroyed) {
      socket._groupManager.destroy(reason);
    }
  });
}


/**
 * 执行命名空间组接入: 并行创建影子socket，带超时控制
 */
async function groupJoinAll(groupManager, mainSocket, groupMembers) {
  // Deduplicate
  const members = [...new Set(groupMembers)];
  const timeoutMs = (config.group_join_timeout || 10) * 1000;

  const promises = members.map(memberNsp => groupJoinOne(groupManager, mainSocket, memberNsp));

  // Overall timeout
  const timeoutPromise = new Promise((resolve) => {
    setTimeout(() => resolve(null), timeoutMs);
  });

  try {
    const allResults = await Promise.race([
      Promise.allSettled(promises),
      timeoutPromise.then(() => null)
    ]);

    if (allResults === null) {
      // Timeout: collect whatever completed so far
      logger.warn('group:joinAll_timeout mainNsp=' + mainSocket.nsp.name);
      return members.map(m => ({ nsp: m, success: false, reason: 'timeout' }));
    }

    return allResults.map((result, i) => {
      if (result.status === 'fulfilled') {
        return { nsp: members[i], success: true };
      } else {
        return { nsp: members[i], success: false, reason: result.reason };
      }
    });
  } catch (e) {
    logger.error('group:joinAll_error mainNsp=' + mainSocket.nsp.name + ' err=' + e.message);
    return members.map(m => ({ nsp: m, success: false, reason: e.message }));
  }
}

/**
 * 接入单个子namespace: 校验 → createChild → nsp.add → monkey-patch
 */
function groupJoinOne(groupManager, mainSocket, memberNsp) {
  return new Promise((resolve, reject) => {
    const fullNspName = '/' + memberNsp;

    // Validate: member exists, not offline, no nested groups
    const memberNspData = namespace.data[fullNspName];
    if (!memberNspData) {
      logger.warn('group:skipped mainNsp=' + mainSocket.nsp.name + ' member=' + memberNsp + ' reason=not_found');
      return reject(new Error('not_found'));
    }
    if (memberNspData.offline === 'on') {
      logger.warn('group:skipped mainNsp=' + mainSocket.nsp.name + ' member=' + memberNsp + ' reason=offline');
      return reject(new Error('offline'));
    }
    if (Array.isArray(memberNspData.group_members) && memberNspData.group_members.length > 0) {
      logger.error('group:skipped mainNsp=' + mainSocket.nsp.name + ' member=' + memberNsp + ' reason=nested_group');
      return reject(new Error('nested_group'));
    }

    // Get or create the child namespace
    const ioApp = global._ipush_ioApp;
    let nsp = ioApp.nsps[fullNspName];
    if (!nsp) {
      // createChild triggers parentNsp.createChild override (adds handshake + connectionListener)
      const parentNsp = ioApp.parentNsps.values().next().value;
      if (parentNsp) {
        nsp = parentNsp.createChild(fullNspName);
      } else {
        logger.error('group:skipped mainNsp=' + mainSocket.nsp.name + ' member=' + memberNsp + ' reason=no_parentNsp');
        return reject(new Error('no_parentNsp'));
      }
    }

    // Construct query: inherit main socket's identity + group marker
    const query = Object.assign({}, mainSocket.handshake.query, {
      __group_main: mainSocket.nsp.name
    });

    // Create shadow socket via nsp.add (runs handshake middleware)
    const shadowSocket = nsp.add(mainSocket.client, query, function () {
      // Callback fires after successful connection
      logger.info('group:joined mainNsp=' + mainSocket.nsp.name + ' memberNsp=' + memberNsp +
        ' clientId=' + mainSocket.id);
      resolve();
    });

    // Mark as group shadow BEFORE handshake runs (handshake is async via process.nextTick)
    shadowSocket._isGroupShadow = true;

    // Monkey-patch packet to suppress CONNECT packet (before onconnect fires in nextTick)
    const origPacket = shadowSocket.packet.bind(shadowSocket);
    shadowSocket.packet = function (packet, opts) {
      if (packet && packet.type === 0) return; // 0 = parser.CONNECT
      origPacket(packet, opts);
    };
  });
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


async function offlineMessage(socket) {
  let msgIdList = await _redis.lrange(redis_a_u_m_l + socket.id, 0, config.android_unread_message_list_max_limit - 1);

  if (!msgIdList || (Array.isArray(msgIdList) && msgIdList.length <= 0)) return;

  let redisMulti = _redis.multi();
  for (let i = 0; i < msgIdList.length; i++) {
    redisMulti = redisMulti.hgetall(redis_p_m_i + msgIdList[i]);
  }

  let multiResult = await redisMulti.exec();

  let msgList = [];
  for (let i = 0; i < multiResult.length; i++) {
    let msg = multiResult[i][1];
    msg.pushData = JSON.parse(msg.pushData);
    msgList.push(msg);
  }

  await _redis.del(redis_a_u_m_l + socket.id);

  socket.emit('offlineMessage', msgList);
}
