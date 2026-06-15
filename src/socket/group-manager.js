const log4js = require('log4js');
const parser = require('socket.io-parser');

const config = require('../config');
const namespace = require('../base/namespace');

const logger = log4js.getLogger('group_manager');

const FORWARD_EVENTS = ['push', 'peopleJoin', 'peopleLeave', 'offlineMessage'];

class GroupManager {
  constructor(mainSocket, mainNspName) {
    this.mainSocket = mainSocket;
    this.mainNspName = mainNspName;
    this.shadowSockets = new Map();
    this.destroyed = false;
  }

  /**
   * Register a shadow socket, intercepting its output to forward through main socket.
   */
  register(nspName, shadowSocket) {
    this.shadowSockets.set(nspName, shadowSocket);

    // Intercept packet writes (adapter broadcasts use preEncoded packets through this path)
    const self = this;
    const origPacket = shadowSocket.packet.bind(shadowSocket);
    shadowSocket.packet = function (packet, opts) {
      // Suppress CONNECT packets (shadow sockets should not send CONNECT to client)
      if (packet && packet.type === parser.CONNECT) return;

      // Handle adapter broadcast packets (preEncoded)
      if (opts && opts.preEncoded) {
        try {
          const tempDecoder = new parser.Decoder();
          tempDecoder.on('decoded', function (decoded) {
            if (decoded && decoded.data && Array.isArray(decoded.data)) {
              const args = decoded.data.slice();
              const eventName = args[0];
              if (FORWARD_EVENTS.indexOf(eventName) !== -1 && args[1] && typeof args[1] === 'object') {
                args[1].__nsp = nspName;
              }
              self.mainSocket.emit.apply(self.mainSocket, args);
            }
            tempDecoder.removeAllListeners();
          });
          // packet is an array of encoded strings
          const packets = Array.isArray(packet) ? packet : [packet];
          for (let i = 0; i < packets.length; i++) {
            tempDecoder.add(packets[i]);
          }
        } catch (e) {
          logger.error('group:packet_forward_decode nsp=' + nspName + ' err=' + e.message);
        }
        return;
      }

      // Non-preEncoded, non-CONNECT packets: forward to main socket
      if (packet && packet.data && Array.isArray(packet.data)) {
        const eventName = packet.data[0];
        if (FORWARD_EVENTS.indexOf(eventName) !== -1 && packet.data[1] && typeof packet.data[1] === 'object') {
          packet.data[1].__nsp = nspName;
        }
        self.mainSocket.emit.apply(self.mainSocket, packet.data);
        return;
      }

      // Fallback: use original packet method
      origPacket(packet, opts);
    };

    // Listen for disconnect to handle sub-ns offline / force disconnect
    shadowSocket.on('disconnect', (reason) => {
      if (self.shadowSockets.has(nspName)) {
        self.shadowSockets.delete(nspName);
        logger.info('group:unregistered mainNsp=' + self.mainNspName + ' member=' + nspName + ' reason=' + reason);
        if (!self.destroyed) {
          self.mainSocket.emit('groupLeft', { member: nspName, reason: reason });
        }
      }
    });
  }

  /**
   * Parse a room string with optional namespace prefix.
   * "room1"        → { nspName: null, room: "room1", targetSocket: mainSocket }
   * "subA#room1"   → { nspName: "subA", room: "room1", targetSocket: shadowSocket }
   * "unknown#room" → null (not in group)
   */
  parseTarget(roomStr) {
    if (!roomStr) return null;
    const idx = roomStr.indexOf('#');
    if (idx === -1) {
      return { nspName: null, room: roomStr, targetSocket: this.mainSocket };
    }
    const nspName = roomStr.substring(0, idx);
    const room = roomStr.substring(idx + 1);
    const shadow = this.shadowSockets.get(nspName);
    if (!shadow) return null;
    return { nspName, room, targetSocket: shadow };
  }

  /**
   * Get the target socket for a specific namespace (by __nsp field).
   */
  getTargetByNsp(nspName) {
    if (!nspName) return this.mainSocket;
    return this.shadowSockets.get(nspName) || null;
  }

  /**
   * Unregister a shadow socket (e.g., when sub-ns goes offline).
   */
  unregister(nspName) {
    this.shadowSockets.delete(nspName);
  }

  /**
   * Destroy all shadow sockets. Called when main socket disconnects.
   */
  destroy(reason) {
    if (this.destroyed) return;
    this.destroyed = true;

    const membersDestroyed = [];
    for (const [nspName, shadowSocket] of this.shadowSockets) {
      try {
        shadowSocket._group_destroying = true;
        shadowSocket.onclose(reason);
        membersDestroyed.push(nspName);
      } catch (e) {
        logger.error('group:destroy_shadow nsp=' + nspName + ' err=' + e.message);
      }
    }

    this.shadowSockets.clear();
    this.mainSocket._groupManager = null;
    if (this.mainSocket.client) {
      this.mainSocket.client._groupManager = null;
    }

    logger.info('group:destroyed mainNsp=' + this.mainNspName +
      ' clientId=' + this.mainSocket.id +
      ' reason=' + reason +
      ' members_destroyed=' + membersDestroyed.length);
  }
}

module.exports = GroupManager;
