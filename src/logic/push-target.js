const apiError = require('../util/api-error');

exports.assertExclusive = assertExclusive;
exports.resolveUserRooms = resolveUserRooms;

/*------------------------------------分割线 -----------------------------*/

// room 与 userIds 互斥：二者同时提供时报错。空串 room 视为未提供。
function assertExclusive(room, userIds) {
  let hasRoom = typeof room === 'string' && room.length > 0;
  let hasUserIds = userIds != null;
  if (hasRoom && hasUserIds) {
    apiError.throw('room and userIds are mutually exclusive');
  }
}

// 校验 userIds（非空数组、数量上限、逐个字符/长度校验），去重保序，映射为 user_<id> 房间。
function resolveUserRooms(userIds, opts) {
  if (!Array.isArray(userIds) || userIds.length === 0) {
    apiError.throw('userIds can not be empty and must be an Array');
  }
  if (userIds.length > opts.maxLimit) {
    apiError.throw('userIds size must be less then ' + opts.maxLimit);
  }

  let seen = new Set();
  let dedupIds = [];
  for (let i = 0; i < userIds.length; i++) {
    let id = userIds[i];
    if (typeof id !== 'string' || id.length === 0 || id.length > opts.userIdMaxLength || !opts.keyReg.test(id)) {
      apiError.throw('userIds invalid');
    }
    if (!seen.has(id)) {
      seen.add(id);
      dedupIds.push(id);
    }
  }

  return {
    userIds: dedupIds,
    rooms: dedupIds.map(function (id) { return opts.userRoomPrefix + id; })
  };
}
