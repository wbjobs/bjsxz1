const config = require('../config');
const reportOnlineService = require('./report-online');
const reportPushService = require('./report-push');
const transferService = require('./transfer');
const pushService = require('./push');
const clientService = require('../base/client');
const namespaceService = require('../base/namespace');



module.exports = function (router) {

  router.post('/api/auth/push', push);

  router.get('/api/auth/report/push', reportPushList);
  router.get('/api/auth/report/push/:id', reportPushGet);
  router.get('/api/auth/report/online', reportOnline);

  router.post('/api/auth/transfer', transfer);

  router.post('/api/auth/client', client);
  router.post('/api/auth/room-apns', roomApns);

  router.get('/api/auth/namespace', nspGet);
  router.get('/api/admin/namespace/list', nspList);
  router.get('/api/admin/namespace/clear/:key', nspClear);
  router.get('/api/admin/namespace/flush/:key', nspFlush);
  router.post('/api/admin/namespace/save', nspSave);
  router.get('/api/admin/report/online', reportOnlineAdmin);

  router.post('/api/admin/login', login);
  router.post('/api/auth/login', login);
  router.get('/health', health);

  router.post('/api/auth/room-leave-message', roomLeaveMessage);
  router.post('/api/admin/namespace/clear-realtime-data', clearRealtimeData);
  router.post('/api/auth/namespace/save', nspUpdate);
  router.post('/api/admin/clear-legacy-client', clearLegacyClient);
  router.get('/api/auth/namespace/current-message-stat', currentMessageStat);

  router.post('/api/admin/namespace/drain', nspDrain);
  router.post('/api/admin/namespace/set-offline', nspSetOffline);
  router.post('/api/admin/namespace/set-online', nspSetOnline);
  router.get('/api/admin/namespace/status/:key', nspStatus);
}


//*******************************************************************
async function health(ctx) {
  ctx.body = 'hello';
}

async function login(ctx, next) {
  ctx.body = {};
}

async function push(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  ctx.body = await pushService.push(ctx.request.body);
}

async function reportPushList(ctx, next) {
  ctx.query.namespace = ctx.state.namespace;
  ctx.body = await reportPushService.list(ctx.query);
}

async function reportPushGet(ctx, next) {
  ctx.query.namespace = ctx.state.namespace;
  ctx.query.id = ctx.params.id;
  ctx.body = await reportPushService.get(ctx.query);
}

async function reportOnline(ctx, next) {
  ctx.query.namespace = ctx.state.namespace;
  ctx.body = await reportOnlineService.online(ctx.query);
}

async function reportOnlineAdmin(ctx) {
  ctx.body = await reportOnlineService.online(ctx.query);
}

async function transfer(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  await transferService.transfer(ctx.request.body);
  ctx.body = {};
}

async function client(ctx, next) {
  ctx.body = await clientService.info(ctx.request.body.id, ctx.request.body);
}

async function roomApns(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  await clientService.roomApns(ctx.request.body);
  ctx.body = {};
}

async function nspGet(ctx, next) {
  let key = ctx.state.namespace;
  ctx.body = await namespaceService.get(key);
}

async function nspClear(ctx, next) {
  await namespaceService.del(ctx.params.key);
  ctx.body = {};
}

async function nspFlush(ctx, next) {
  await namespaceService.del(ctx.params.key, true);
  ctx.body = {};
}

async function nspSave(ctx, next) {
  ctx.request.body.client_ip = ctx.ips;
  await namespaceService.save(ctx.request.body);
  ctx.body = {};
}

async function nspUpdate(ctx, next) {
  ctx.request.body.key = ctx.state.namespace;
  await namespaceService.save(ctx.request.body);
  ctx.body = {};
}

async function nspList(ctx, next) {
  ctx.body = await namespaceService.list(ctx.query);
}


async function roomLeaveMessage(ctx, next) {
  ctx.request.body.namespace = ctx.state.namespace;
  await clientService.roomLeaveMessage(ctx.request.body);
  ctx.body = {};
}


async function clearRealtimeData(ctx, next) {
  await namespaceService.clearRealtimeData(ctx.request.body.namespace);
  ctx.body = {};
}

async function clearLegacyClient(ctx, next) {
  ctx.body = await namespaceService.clearLegacyClient(ctx.request.body.namespace);
}

async function currentMessageStat(ctx, next) {
  ctx.body = await reportOnlineService.currentMessageStat(ctx.state.namespace);
}

async function nspDrain(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');
  if (!body.batch_size || body.batch_size < 1) ctx.throw(400, 'batch_size must be a positive number');
  if (body.batch_interval === undefined || body.batch_interval < 0) ctx.throw(400, 'batch_interval must be a non-negative number');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  ctx.body = await namespaceService.drain(key, body.batch_size, body.batch_interval);
}

async function nspSetOffline(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  let nspData = namespaceService.data[key];
  if (!nspData) ctx.throw(400, 'namespace not found');

  let currentStatus = nspData.status || (nspData.offline === 'on' ? 'offline' : 'off');

  // If force=true, allow from any state
  if (body.force === true || body.force === 'true') {
    await namespaceService.setStatus(key, 'offline');

    ctx.body = {
      status: 'offline',
      force_disconnected: true,
      message: 'namespace set to offline, socket nodes will force disconnect remaining connections'
    };
    return;
  }

  // Without force, only allow if currently draining
  if (currentStatus !== 'draining') {
    ctx.throw(409, 'namespace must be in draining status to set offline without force, current: ' + currentStatus);
  }

  // Check remaining connections
  let status = await namespaceService.getStatus(key);
  if (status.connected_remaining > 0) {
    ctx.body = {
      error: 'still have ' + status.connected_remaining + ' connections',
      remaining: status.connected_remaining
    };
    return;
  }

  await namespaceService.setStatus(key, 'offline');
  ctx.body = { status: 'offline', remaining: 0 };
}

async function nspSetOnline(ctx, next) {
  let body = ctx.request.body;
  if (!body.namespace) ctx.throw(400, 'namespace is required');

  let key = body.namespace;
  if (key.indexOf('/') != 0) key = '/' + key;

  await namespaceService.setStatus(key, 'off');
  ctx.body = { status: 'off', message: 'namespace restored to online' };
}

async function nspStatus(ctx, next) {
  let key = ctx.params.key;
  if (key.indexOf('/') != 0) key = '/' + key;

  let status = await namespaceService.getStatus(key);

  ctx.body = status;
}
