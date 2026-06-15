const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');
const logger = log4js.getLogger('socket_transfer');

const redis_r_t_c = config.redis_room_transfer_channel;

//创建专门通道(订阅)
const redis_sub = redisFactory.getInstance();
redis_sub.subscribe(redis_r_t_c, function (err, count) {
  if (err) logger.error('subscribe ' + redis_r_t_c + ' fail : ' + err);
});
redis_sub.on('message', redisMessage);


//*******************************************************************

/* 处理接收到的 redis 消息 */
function redisMessage(channel, data) {
  if (channel !== redis_r_t_c) return;

  try {
    data = JSON.parse(data);
  } catch (e) {
    logger.error('parse transfer message fail: ' + e);
    return;
  }
  transferFn(data);
}

/*
 根据 logic 侧给出的精确在线端列表, 把目标命名空间下"本节点在线"的端真正加入/离开目标房间并广播事件
 action=apply   : 按 type 方向移动 (join => 加入, leave => 离开)
 action=rollback: 按相反方向移动 (撤回 join => 离开, 撤回 leave => 加入)
*/
function transferFn(data) {
  let nsp = global._ipush_ioApp && global._ipush_ioApp.nsps[data.namespace];
  if (!nsp) {
    return;
  }

  let sids = Array.isArray(data.sids) ? data.sids : [];
  if (sids.length === 0) {
    return;
  }

  //本次对"本节点在线端"的实际移动方向
  let effective = data.action === 'apply'
    ? (data.type === 'join' ? 'join' : 'leave')
    : (data.type === 'join' ? 'leave' : 'join');

  let roomName = config.room_prefix + data.targetRoom;

  //下发给客户端的载荷(保持与历史 joinRoom/leaveRoom 事件字段一致, 不下发内部 sids 列表)
  let payload = {
    namespace: data.namespace,
    targetRoom: data.targetRoom,
    sourceRooms: data.sourceRooms,
    type: effective,
    recordId: data.recordId,
  };

  for (let i = 0; i < sids.length; i++) {
    let socket = nsp.connected[sids[i]];
    //该端不在本节点(连在其它节点或已离线), 跳过并继续处理其余端
    if (socket === undefined) continue;

    let inRoom = !!socket.rooms[roomName];
    if ((effective === 'join' && !inRoom) || (effective === 'leave' && inRoom)) {
      try {
        socket.emit(effective + 'Room', payload);
      } catch (e) {
        logger.error('socket emit ' + effective + ' room error:' + e);
      }
    }

    try {
      socket[effective](roomName);
    } catch (e) {
      logger.error('socket ' + effective + ' room error:' + e);
    }
  }
}
