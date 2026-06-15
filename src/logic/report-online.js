const config = require('../config');
const redisFactory = require('../util/redis-factory');
const _util = require('../util/util');
const apiError = require('../util/api-error');

const redis_c_s = config.redis_client_set_prefix;//保存单个命名空间下的客户端集合
const redis_u_s = config.redis_user_set_prefix;//保存单个命名空间下的用户集合
const redis_r_s = config.redis_room_set_prefix;//保存单个命名空间下的房间集合
const redis_r_u_s = config.redis_room_user_set_prefix;//保存单个命名空间单个房间下的用户集合
const redis_r_c_s = config.redis_room_client_set_prefix;//保存单个命名空间单个房间下的客户端集合
const redis_n_k_z = config.redis_namespace_key_z;
const redis_t_r_c_s = config.redis_total_room_client_set_prefix;
const redis_i_r_c_s = config.redis_ios_room_client_set_prefix;
const redis_t_i_r_c_s = config.redis_total_ios_room_client_set_prefix;
const redis_a_r_c_s = config.redis_android_room_client_set_prefix;
const redis_t_a_r_c_s = config.redis_total_android_room_client_set_prefix;
const redis_t_c_s = config.redis_total_client_set_prefix;
const redis_m_s_m = config.redis_message_stat_minute_prefix;
const redis_m_s_h = config.redis_message_stat_hour_prefix;
const redis_m_s_d = config.redis_message_stat_day_prefix;

const _redis = redisFactory.getInstance(true);

exports.online = onlineFn;
exports.groupOnline = groupOnlineFn;
exports.currentMessageStat = currentMessageStatFn;


//*******************************************************************

/*
 统计在线信息
 */
async function onlineFn(data) {
  //解析参数
  data = _util.pick(data || {}, 'namespace room detail');

  //统计全平台信息
  if (!data.namespace) {
    let roomCount = userCount = clientCount = 0;
    let nsTotal = await _redis.zcount(redis_n_k_z, '-inf', '+inf');
    let list = await _redis.zrange(redis_n_k_z, 0, nsTotal);
    for (let i = 0; i < list.length; i++) {
      let nsp = await namespaceOnline(list[i]);
      roomCount += nsp.roomCount;
      userCount += nsp.userCount;
      clientCount += nsp.clientCount;
    }

    return { userCount, roomCount, clientCount };
  } else if (Array.isArray(data.room) || (_util.isString(data.room) && !!data.room)) {
    let roomArr = Array.isArray(data.room) ? data.room : [data.room];
    let reportResult = [];

    for (let i = 0; i < roomArr.length; i++) {
      let report = { name: roomArr[i] };
      let nspAndRoom = data.namespace + '_' + roomArr[i];
      report.userCount = await _redis.scard(redis_r_u_s + nspAndRoom);
      report.clientCount = await _redis.scard(redis_r_c_s + '{' + nspAndRoom + '}');
      report.totalClientCount = await _redis.scard(redis_t_r_c_s + '{' + nspAndRoom + '}');
      report.iosClientCount = await _redis.scard(redis_i_r_c_s + '{' + nspAndRoom + '}');
      report.totalIOSClientCount = await _redis.scard(redis_t_i_r_c_s + '{' + nspAndRoom + '}');
      report.androidClientCount = await _redis.scard(redis_a_r_c_s + '{' + nspAndRoom + '}');
      report.totalAndroidClientCount = await _redis.scard(redis_t_a_r_c_s + '{' + nspAndRoom + '}');

      if (data.detail && report.clientCount <= config.report_online_list_max_limit) {
        report.client = await _redis.smembers(redis_r_c_s + '{' + nspAndRoom + '}');
      }
      if (data.detail && report.userCount <= config.report_online_list_max_limit) {
        report.user = await _redis.smembers(redis_r_u_s + nspAndRoom);
      }
      reportResult.push(report);
    }
    return reportResult;
  } else {
    return await namespaceOnline(data.namespace, data.detail);
  }
}

async function namespaceOnline(nsp, detail) {
  let reportResult = {};
  const nowDate = new Date();
  reportResult.roomCount = await _redis.scard(redis_r_s + nsp);
  reportResult.userCount = await _redis.scard(redis_u_s + nsp);
  reportResult.clientCount = await _redis.scard(redis_c_s + nsp);
  reportResult.totalClientCount = await _redis.scard(redis_t_c_s + nsp);

  if (detail && reportResult.roomCount <= config.report_online_list_max_limit) {
    reportResult.room = await _redis.smembers(redis_r_s + nsp);
  }
  if (detail && reportResult.clientCount <= config.report_online_list_max_limit) {
    reportResult.client = await _redis.smembers(redis_c_s + nsp);
  }
  if (detail && reportResult.userCount <= config.report_online_list_max_limit) {
    reportResult.user = await _redis.smembers(redis_u_s + nsp);
  }
  return reportResult;
}

/*
 统计命名空间组的在线信息：各成员保持独立计数，组层面做汇总。
 客户端数/房间数按成员求和（不同命名空间的连接 id 互不相同，不存在重复计数）；
 用户按同名去重（应用层 Set 并集，避免跨 slot 的 SUNION），
 当去重用户数可能超过 report_online_list_max_limit 时退化为求和并标记 userCountApprox。
 入口命名空间自身的计数单独返回，不并入组汇总。
 */
async function groupOnlineFn(data) {
  data = _util.pick(data || {}, 'namespace detail');

  // 延迟引用避免与 base/namespace 形成加载期循环依赖（namespace 在加载时 require 了本模块）
  const namespace = require('../base/namespace');

  let entry = data.namespace;
  if (!entry) apiError.throw('namespace can not be empty');

  let entryData = namespace.data[entry];
  if (!entryData || entryData.group !== 'on') apiError.throw('namespace is not a group');

  let members = Array.isArray(entryData.group_members) ? entryData.group_members : [];

  let entryOnline = await namespaceOnline(entry, data.detail);

  let memberReports = [];
  let roomCount = 0;
  let clientCount = 0;
  let totalClientCount = 0;
  let userCountSum = 0;
  let userSet = new Set();
  let userCountApprox = false;

  for (let i = 0; i < members.length; i++) {
    let m = members[i];
    let md = namespace.data[m];
    // 仅统计仍存在且未下线的成员（best-effort，与入口通告口径一致）
    if (!md || md.offline === 'on') continue;

    let report = await namespaceOnline(m, data.detail);
    report.namespace = m;
    memberReports.push(report);

    roomCount += report.roomCount;
    clientCount += report.clientCount;
    totalClientCount += report.totalClientCount;
    userCountSum += report.userCount;

    if (!userCountApprox) {
      if (userSet.size + report.userCount > config.report_online_list_max_limit) {
        userCountApprox = true;
      } else {
        let users = await _redis.smembers(redis_u_s + m);
        users.forEach(u => userSet.add(u));
      }
    }
  }

  let result = {
    entry: entry,
    entryOnline: entryOnline,
    members: memberReports,
    roomCount: roomCount,
    clientCount: clientCount,
    totalClientCount: totalClientCount,
    userCountApprox: userCountApprox,
    userCount: userCountApprox ? userCountSum : userSet.size
  };

  return result;
}

async function currentMessageStatFn(nsp) {
  const result = {};
  const nowDate = new Date();

  if (!nsp || !nsp.trim()) {
    apiError.throw('namespace can not be empty');
  }

  result.currMinuteMessageCount = (await _redis.get(redis_m_s_m + nsp + '_' + nowDate.getHours() + '_' + nowDate.getMinutes())) || 0;
  result.currHourMessageCount = (await _redis.get(redis_m_s_h + nsp + '_' + nowDate.getDate() + '_' + nowDate.getHours())) || 0;
  result.currDateMessageCount = (await _redis.get(redis_m_s_d + nsp + '_' + nowDate.getFullYear() + '_' + nowDate.getMonth() + '_' + nowDate.getDate())) || 0;

  return result;
}
