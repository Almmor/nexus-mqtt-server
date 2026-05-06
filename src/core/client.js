/**
 * MQTT Client Connection Manager
 * Handles individual client connections and session state
 */

const { EventEmitter } = require('events');
const { PacketType, buildPacket, ConnectReturnCode } = require('./packet');

class MQTTClient extends EventEmitter {
  constructor(socket, broker) {
    super();
    this.socket = socket;
    this.broker = broker;
    this.id = null;
    this.connected = false;
    this.cleanSession = true;
    this.keepAlive = 0;
    this.keepAliveTimer = null;
    this.lastActivity = Date.now();
    this.subscriptions = new Map(); // topic -> qos
    this.pendingPackets = new Map(); // For QoS 1/2
    this.packetIdCounter = 1;
    this.will = null; // Last will and testament

    this._setupSocket();
  }

  _setupSocket() {
    this.socket.on('data', (data) => this._handleData(data));
    this.socket.on('close', () => this._handleClose());
    this.socket.on('error', (err) => this._handleError(err));
    this.socket.on('timeout', () => this._handleTimeout());
  }

  _handleData(data) {
    this.lastActivity = Date.now();
    this.broker.packetParser.append(data);

    let packet;
    while ((packet = this.broker.packetParser.parse()) !== null) {
      this._handlePacket(packet);
    }
  }

  _handlePacket(packet) {
    this.broker.logger.debug(`Received ${packet.typeName} from ${this.id || 'unconnected'}`);

    switch (packet.type) {
      case PacketType.CONNECT:
        this._handleConnect(packet);
        break;
      case PacketType.PUBLISH:
        this._handlePublish(packet);
        break;
      case PacketType.PUBACK:
        this._handlePubAck(packet);
        break;
      case PacketType.PUBREC:
        this._handlePubRec(packet);
        break;
      case PacketType.PUBREL:
        this._handlePubRel(packet);
        break;
      case PacketType.PUBCOMP:
        this._handlePubComp(packet);
        break;
      case PacketType.SUBSCRIBE:
        this._handleSubscribe(packet);
        break;
      case PacketType.UNSUBSCRIBE:
        this._handleUnsubscribe(packet);
        break;
      case PacketType.PINGREQ:
        this._handlePingReq();
        break;
      case PacketType.DISCONNECT:
        this._handleDisconnect();
        break;
      default:
        this.broker.logger.warn(`Unknown packet type: ${packet.type}`);
    }
  }

  _handleConnect(packet) {
    // Validate protocol
    if (packet.protocolName !== 'MQTT' || packet.protocolLevel !== 4) {
      this._sendConnAck(false, ConnectReturnCode.UNACCEPTABLE_PROTOCOL_VERSION);
      this.close();
      return;
    }

    // Validate client ID
    if (!packet.clientId || packet.clientId.length === 0) {
      if (!packet.cleanSession) {
        this._sendConnAck(false, ConnectReturnCode.IDENTIFIER_REJECTED);
        this.close();
        return;
      }
      // Generate random client ID for clean session
      packet.clientId = `auto_${Date.now()}_${Math.random().toString(36).substr(2, 9)}`;
    }

    // Check if client ID already exists
    const existingClient = this.broker.clients.get(packet.clientId);
    if (existingClient) {
      if (packet.cleanSession) {
        existingClient.close(true);
      } else {
        // Take over existing session
        existingClient.close(true);
      }
    }

    this.id = packet.clientId;
    this.cleanSession = packet.cleanSession;
    this.keepAlive = packet.keepAlive * 1000; // Convert to milliseconds

    // Store will message
    if (packet.willFlag) {
      this.will = {
        topic: packet.willTopic,
        payload: packet.willMessage,
        qos: packet.willQos,
        retain: packet.willRetain
      };
    }

    // Set up keep alive timer
    if (this.keepAlive > 0) {
      this.socket.setTimeout(this.keepAlive * 2);
      this._startKeepAliveTimer();
    }

    this.connected = true;
    this.broker.registerClient(this);

    // Send CONNACK
    const sessionPresent = !packet.cleanSession && this.broker.sessions.has(this.id);
    this._sendConnAck(sessionPresent, ConnectReturnCode.ACCEPTED);

    this.broker.logger.info(`Client connected: ${this.id}`);
    this.emit('connect');
  }

  _handlePublish(packet) {
    if (!this.connected) return;

    this.broker.logger.debug(`Publish from ${this.id}: ${packet.topic}`);

    // Publish message to broker
    this.broker.publish(packet.topic, packet.payload, {
      qos: packet.qos,
      retain: packet.retain,
      client: this
    });

    // Send acknowledgment based on QoS
    if (packet.qos === 1) {
      this._sendPubAck(packet.packetId);
    } else if (packet.qos === 2) {
      this._sendPubRec(packet.packetId);
    }
  }

  _handlePubAck(packet) {
    // Remove from pending packets (QoS 1)
    this.pendingPackets.delete(packet.packetId);
  }

  _handlePubRec(packet) {
    // Received PUBREC, send PUBREL (QoS 2)
    this._sendPubRel(packet.packetId);
  }

  _handlePubRel(packet) {
    // Received PUBREL, send PUBCOMP (QoS 2)
    this._sendPubComp(packet.packetId);
  }

  _handlePubComp(packet) {
    // Remove from pending packets (QoS 2 complete)
    this.pendingPackets.delete(packet.packetId);
  }

  _handleSubscribe(packet) {
    if (!this.connected) return;

    const returnCodes = [];

    for (const sub of packet.subscriptions) {
      // Validate topic filter
      if (!this._isValidTopicFilter(sub.topic)) {
        returnCodes.push(0x80); // Failure
        continue;
      }

      // Store subscription
      this.subscriptions.set(sub.topic, sub.qos);
      this.broker.subscribe(this, sub.topic, sub.qos);

      // Return granted QoS (may be lower than requested)
      returnCodes.push(Math.min(sub.qos, 2));

      this.broker.logger.debug(`Client ${this.id} subscribed to ${sub.topic} (QoS ${sub.qos})`);
    }

    // Send SUBACK
    this._sendSubAck(packet.packetId, returnCodes);
  }

  _handleUnsubscribe(packet) {
    if (!this.connected) return;

    for (const topic of packet.topics) {
      this.subscriptions.delete(topic);
      this.broker.unsubscribe(this, topic);
      this.broker.logger.debug(`Client ${this.id} unsubscribed from ${topic}`);
    }

    // Send UNSUBACK
    this._sendUnsubAck(packet.packetId);
  }

  _handlePingReq() {
    // Send PINGRESP
    const packet = buildPacket({ type: PacketType.PINGRESP });
    this._send(packet);
  }

  _handleDisconnect() {
    this.broker.logger.info(`Client disconnected gracefully: ${this.id}`);
    this.will = null; // Don't send will on graceful disconnect
    this.close();
  }

  _handleClose() {
    this._cleanup();
  }

  _handleError(err) {
    this.broker.logger.error(`Client ${this.id} error:`, err.message);
    this._cleanup();
  }

  _handleTimeout() {
    this.broker.logger.warn(`Client ${this.id} keep alive timeout`);
    this.close();
  }

  _cleanup() {
    if (this.keepAliveTimer) {
      clearInterval(this.keepAliveTimer);
      this.keepAliveTimer = null;
    }

    if (this.id && this.broker.clients.has(this.id)) {
      this.broker.unregisterClient(this);

      // Send will message if set
      if (this.will) {
        this.broker.publish(this.will.topic, this.will.payload, {
          qos: this.will.qos,
          retain: this.will.retain
        });
      }

      this.broker.logger.info(`Client disconnected: ${this.id}`);
    }

    this.connected = false;
    this.emit('disconnect');
  }

  _startKeepAliveTimer() {
    this.keepAliveTimer = setInterval(() => {
      const elapsed = Date.now() - this.lastActivity;
      if (elapsed > this.keepAlive * 1.5) {
        this.broker.logger.warn(`Client ${this.id} keep alive timeout`);
        this.close();
      }
    }, this.keepAlive);
  }

  _isValidTopicFilter(topic) {
    // Basic topic validation
    if (!topic || topic.length === 0) return false;
    if (topic.includes('+') || topic.includes('#')) {
      // Wildcard validation
      const parts = topic.split('/');
      for (let i = 0; i < parts.length; i++) {
        if (parts[i] === '#' && i !== parts.length - 1) return false;
        if (parts[i].includes('#') && parts[i] !== '#') return false;
        if (parts[i].includes('+') && parts[i] !== '+') return false;
      }
    }
    return true;
  }

  // Send methods
  _send(data) {
    if (this.socket && !this.socket.destroyed) {
      this.socket.write(data);
    }
  }

  _sendConnAck(sessionPresent, returnCode) {
    const packet = buildPacket({
      type: PacketType.CONNACK,
      sessionPresent,
      returnCode
    });
    this._send(packet);
  }

  _sendPubAck(packetId) {
    const packet = buildPacket({
      type: PacketType.PUBACK,
      packetId
    });
    this._send(packet);
  }

  _sendPubRec(packetId) {
    const packet = buildPacket({
      type: PacketType.PUBREC,
      packetId
    });
    this._send(packet);
  }

  _sendPubRel(packetId) {
    const packet = buildPacket({
      type: PacketType.PUBREL,
      packetId
    });
    this._send(packet);
  }

  _sendPubComp(packetId) {
    const packet = buildPacket({
      type: PacketType.PUBCOMP,
      packetId
    });
    this._send(packet);
  }

  _sendSubAck(packetId, returnCodes) {
    const packet = buildPacket({
      type: PacketType.SUBACK,
      packetId,
      returnCodes
    });
    this._send(packet);
  }

  _sendUnsubAck(packetId) {
    const packet = buildPacket({
      type: PacketType.UNSUBACK,
      packetId
    });
    this._send(packet);
  }

  /**
   * Deliver a message to this client
   */
  deliver(topic, payload, options = {}) {
    if (!this.connected) return false;

    const qos = Math.min(options.qos || 0, this.subscriptions.get(topic) || 0);
    const packetId = qos > 0 ? this._nextPacketId() : undefined;

    const packet = buildPacket({
      type: PacketType.PUBLISH,
      topic,
      payload,
      qos,
      dup: false,
      retain: options.retain || false,
      packetId
    });

    this._send(packet);

    // Store for QoS 1/2 retry
    if (qos > 0) {
      this.pendingPackets.set(packetId, {
        packet,
        timestamp: Date.now(),
        retries: 0
      });
    }

    return true;
  }

  _nextPacketId() {
    this.packetIdCounter = (this.packetIdCounter % 65535) + 1;
    return this.packetIdCounter;
  }

  /**
   * Close the client connection
   */
  close(force = false) {
    if (this.socket) {
      this.socket.end();
      if (force) {
        this.socket.destroy();
      }
    }
    this._cleanup();
  }
}

module.exports = MQTTClient;
