const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');
const logger = log4js.getLogger('socket_transfer');

const redis_r_t_c = config.redis_room_transfer_channel;

//创建专门通道
const redis_sub = redisFactory.getInstance();
redis_sub.subscribe(redis_r_t_c, function (err, count) {
  if (err) logger.error('subscribe ' + redis_r_t_c + ' fail : ' + err);
});
redis_sub.on('message', redisMessage);


//*******************************************************************

/* 处理接收到的redis消息 */
function redisMessage(channel, data) {
  data = JSON.parse(data);

  if (channel === redis_r_t_c) {
    handleTransferMessage(data);
  }
}

function handleTransferMessage(data) {
  const action = data.action || 'execute'; // backward compat: no action = execute

  let namespace = global._ipush_ioApp.nsps[data.namespace];
  if (!namespace) {
    return;
  }

  if (action === 'execute') {
    applyTransfer(namespace, data);
  } else if (action === 'rollback') {
    rollbackTransfer(namespace, data);
  }
}

/**
 * Execute a transfer on the socket layer:
 * For join: affected sockets join the targetRoom.
 * For leave: affected sockets leave the targetRoom.
 */
function applyTransfer(namespace, data) {
  let mapSid = namespace.adapter.unionSid(data.sourceRooms);
  let type = data.type == 'join' ? 'join' : 'leave';

  for (let sid of mapSid.keys()) {
    let socket = namespace.connected[sid];
    if (socket === undefined) continue;

    let roomName = config.room_prefix + data.targetRoom;
    if ((data.type == 'join' && !socket.rooms[roomName]) || (data.type == 'leave' && socket.rooms[roomName])) {
      try {
        socket.emit(type + 'Room', data);
      } catch (e) {
        logger.error('socket emit ' + type + ' room error:' + e);
      }
    }

    try {
      socket[type](roomName);
    } catch (e) {
      logger.error('socket ' + type + ' room error:' + e);
    }
  }
}

/**
 * Rollback a transfer on the socket layer:
 * For a join that was executed: affected sockets leave the targetRoom (reverse).
 * For a leave that was executed: affected sockets join the targetRoom (reverse).
 * Only operates on currently connected sockets; disconnected ones are skipped.
 */
function rollbackTransfer(namespace, data) {
  let mapSid = namespace.adapter.unionSid(data.sourceRooms);
  // Reverse the type: join→leave, leave→join
  let type = data.type == 'join' ? 'leave' : 'join';

  for (let sid of mapSid.keys()) {
    let socket = namespace.connected[sid];
    if (socket === undefined) continue;

    let roomName = config.room_prefix + data.targetRoom;

    // Only act if the socket's current state needs reversing
    if ((type == 'join' && !socket.rooms[roomName]) || (type == 'leave' && socket.rooms[roomName])) {
      try {
        socket.emit(type + 'Room', data);
      } catch (e) {
        logger.error('socket emit ' + type + ' room error (rollback):' + e);
      }
    }

    try {
      socket[type](roomName);
    } catch (e) {
      logger.error('socket ' + type + ' room error (rollback):' + e);
    }
  }
}
