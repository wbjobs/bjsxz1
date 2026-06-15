const log4js = require('log4js');
const logger = log4js.getLogger('drain-controller');

// Map of namespace name -> active DrainController instance
const activeControllers = new Map();

class DrainController {
  constructor(nsp) {
    this.nsp = nsp;
    this.active = false;
    this.total = 0;
    this.currentBatch = 0;
    this.batchSize = 0;
    this.batchInterval = 0;
  }

  async start(batchSize, batchInterval) {
    this.active = true;
    this.batchSize = batchSize;
    this.batchInterval = batchInterval;
    var sockets = Object.values(this.nsp.connected);
    this.total = sockets.length;

    logger.info('DrainController start: nsp=' + this.nsp.name +
      ' total=' + this.total + ' batchSize=' + batchSize + ' interval=' + batchInterval);

    for (var i = 0; i < sockets.length && this.active; i += batchSize) {
      var batch = sockets.slice(i, i + batchSize);

      // Phase 2a: Notify clients in this batch
      batch.forEach(function (socket) {
        if (socket.connected) {
          socket.emit('maintenance_warning', {
            phase: 'prepare',
            deadline: batchInterval
          });
        }
      });

      logger.info('DrainController: nsp=' + this.nsp.name +
        ' batch ' + (this.currentBatch + 1) + ' notified, count=' + batch.length);

      // Phase 2b: Wait for interval
      await _sleep(batchInterval * 1000);

      // Phase 2c: Disconnect this batch
      if (!this.active) break;

      batch.forEach(function (socket) {
        if (socket.connected) {
          socket._disconnect_reason = 'maintenance';
          socket.disconnect();
        }
      });

      this.currentBatch++;

      logger.info('DrainController: nsp=' + this.nsp.name +
        ' batch ' + this.currentBatch + ' disconnected, remaining=' +
        Object.keys(this.nsp.connected).length);
    }

    this.active = false;
    logger.info('DrainController finished: nsp=' + this.nsp.name +
      ' remaining=' + Object.keys(this.nsp.connected).length);
  }

  getStatus() {
    return {
      active: this.active,
      remaining: Object.keys(this.nsp.connected).length,
      total: this.total,
      currentBatch: this.currentBatch,
      batchSize: this.batchSize,
      batchInterval: this.batchInterval
    };
  }

  cancel() {
    logger.info('DrainController cancelled: nsp=' + this.nsp.name);
    this.active = false;
  }
}

function _sleep(ms) {
  return new Promise(function (resolve) { setTimeout(resolve, ms); });
}

/**
 * Start a drain for the given namespace.
 * Returns the DrainController instance.
 */
function startDrain(nsp, batchSize, batchInterval) {
  // Cancel any existing controller for this namespace
  var existing = activeControllers.get(nsp.name);
  if (existing && existing.active) {
    existing.cancel();
  }

  var controller = new DrainController(nsp);
  activeControllers.set(nsp.name, controller);
  controller.start(batchSize, batchInterval);
  return controller;
}

/**
 * Get drain status for a namespace.
 * Returns null if no active controller.
 */
function getDrainStatus(nspName) {
  var controller = activeControllers.get(nspName);
  if (!controller) return null;
  return controller.getStatus();
}

/**
 * Cancel drain for a namespace.
 */
function cancelDrain(nspName) {
  var controller = activeControllers.get(nspName);
  if (controller) {
    controller.cancel();
  }
}

module.exports = {
  startDrain: startDrain,
  getDrainStatus: getDrainStatus,
  cancelDrain: cancelDrain
};
