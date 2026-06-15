const log4js = require('log4js');

const config = require('../config');
const redisFactory = require('../util/redis-factory');

const logger = log4js.getLogger('socket_maintenance');

const redis_m_c = config.redis_maintenance_command_channel;

//订阅维护命令通道,logic进程下发notify/disconnect命令,各socket进程各自drain本地连接,被动式
const redis_sub = redisFactory.getInstance();
redis_sub.subscribe(redis_m_c, function (err) {
  if (err) logger.error('subscribe ' + redis_m_c + ' fail : ' + err);
});
redis_sub.on('message', redisMessage);


//*******************************************************************

/* 处理接收到的redis消息 */
function redisMessage(channel, data) {
  if (channel !== redis_m_c) return;

  let command;
  try {
    command = JSON.parse(data);
  } catch (e) {
    logger.error('maintenance command parse error: ' + e);
    return;
  }

  if (command.type === 'notify') {
    notifyFn(command);
  } else if (command.type === 'disconnect') {
    disconnectFn(command);
  }
}

/* phase2: 分批向本地在线连接emit advisory事件,告知客户端准备下线,不断开连接 */
async function notifyFn(command) {
  let nsp = _getNsp(command.namespace);
  if (!nsp) return;

  let event = command.event || config.maintenance_notify_event;
  let payload = {
    type: 'maintenance',
    namespace: command.namespace,
    graceSeconds: +command.graceSeconds || config.maintenance_default_grace_seconds
  };

  await _eachBatch(
    nsp,
    command.batchSize, config.maintenance_notify_batch_size,
    command.batchInterval, config.maintenance_notify_batch_interval,
    function (socket) { socket.emit(event, payload); },
    'notify'
  );
}

/* phase3: 分批断开本地在线连接,断开后由home-adapter.delAll正常清理并触发下线回调 */
async function disconnectFn(command) {
  let nsp = _getNsp(command.namespace);
  if (!nsp) return;

  await _eachBatch(
    nsp,
    command.batchSize, config.maintenance_disconnect_batch_size,
    command.batchInterval, config.maintenance_disconnect_batch_interval,
    function (socket) {
      socket._disconnect_reason = 'maintenance';
      socket.disconnect(true);
    },
    'disconnect'
  );
}

function _getNsp(nspName) {
  if (!nspName || !global._ipush_ioApp) return null;
  return global._ipush_ioApp.nsps[nspName] || null;
}

/* 对命名空间下在线连接的快照按批次执行action,批次之间间隔interval毫秒 */
async function _eachBatch(nsp, batchSize, defaultBatchSize, batchInterval, defaultBatchInterval, action, label) {
  let size = +batchSize > 0 ? +batchSize : defaultBatchSize;
  let interval = +batchInterval >= 0 ? +batchInterval : defaultBatchInterval;

  //快照当前在线连接id;维护态下握手已拒绝新连接,快照不会遗漏在线端
  let ids = Object.keys(nsp.connected);

  for (let i = 0; i < ids.length; i += size) {
    let batch = ids.slice(i, i + size);
    for (let j = 0; j < batch.length; j++) {
      let socket = nsp.connected[batch[j]];
      if (!socket) continue;
      try {
        action(socket);
      } catch (e) {
        logger.error('maintenance ' + label + ' socket ' + batch[j] + ' error: ' + e);
      }
    }
    if (i + size < ids.length) {
      await _sleep(interval);
    }
  }
}

function _sleep(ms) {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}
