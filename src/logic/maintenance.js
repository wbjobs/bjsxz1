const config = require('../config');
const apiError = require('../util/api-error');
const redisFactory = require('../util/redis-factory');
const _util = require('../util/util');
const namespace = require('../base/namespace');

const redis_m_c = config.redis_maintenance_command_channel;

//创建专门通道用于发布维护命令(notify/disconnect),由各 socket 进程订阅执行
const redis_pub = redisFactory.getInstance();


exports.notify = notifyFn;
exports.disconnect = disconnectFn;


//*******************************************************************

/* phase2: 通知在线端准备下线(advisory),命令广播到所有 socket 进程分批 emit */
async function notifyFn(data) {
  data = _util.pick(data || {}, 'namespace batchSize batchInterval graceSeconds');
  _check(data.namespace);

  let command = {
    type: 'notify',
    namespace: data.namespace,
    event: config.maintenance_notify_event,
    batchSize: +data.batchSize || config.maintenance_notify_batch_size,
    batchInterval: +data.batchInterval || config.maintenance_notify_batch_interval,
    graceSeconds: +data.graceSeconds || config.maintenance_default_grace_seconds
  };

  redis_pub.publish(redis_m_c, JSON.stringify(command));
  return {};
}

/* phase3: 真正分批断开在线连接,命令广播到所有 socket 进程执行 */
async function disconnectFn(data) {
  data = _util.pick(data || {}, 'namespace batchSize batchInterval');
  _check(data.namespace);

  let command = {
    type: 'disconnect',
    namespace: data.namespace,
    batchSize: +data.batchSize || config.maintenance_disconnect_batch_size,
    batchInterval: +data.batchInterval || config.maintenance_disconnect_batch_interval
  };

  redis_pub.publish(redis_m_c, JSON.stringify(command));
  return {};
}

/* 只有处于维护态(maintenance==on)的命名空间才允许批次通知/断开,防止误踢正常命名空间 */
function _check(nspName) {
  if (!nspName) apiError.throw('namespace can not be empty');

  let nspConfig = namespace.data[nspName];
  if (!nspConfig) apiError.throw('this namespace lose');
  if (nspConfig.maintenance !== 'on') apiError.throw('namespace must be in maintenance');
}
