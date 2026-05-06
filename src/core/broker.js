/**
 * Nexus MQTT Broker
 * Core broker implementation with subscription management and message routing
 */

const net = require('net');
const { EventEmitter } = require('events');
const MQTTClient = require('./client');
const { parsePacket } = require('./packet');
const Logger = require('../utils/logger');

class MQTTBroker extends EventEmitter {
  constructor(options = {}) {
    super();
    this.options = {
      port: options.port || 1883,
      host: options.host || '0.0.0.0',
      maxConnections: options.maxConnections || 10000,
      ...options
    };

    this.server = null;
    this.clients = new Map(); // clientId -> MQTTClient
    this.sessions = new Map(); // clientId -> session data
    this.subscriptions = new Map(); // topic -> Set of clients
    this.retainedMessages = new Map(); // topic -> message
    this.logger = new Logger(options.logLevel || 'info');

    // Packet parser state (per client in real implementation)
    this.packetParser = {
      buffer: Buffer.alloc(0),
      append: function(data) {
        this.buffer = Buffer.concat([this.buffer, data]);
      },
      parse: function() {
        const packet = parsePacket(this.buffer);
        if (packet) {
          // Calculate bytes consumed and remove from buffer
          const consumed = this._getPacketLength(this.buffer);
          this.buffer = this.buffer.slice(consumed);
        }
        return packet;
      },
      _getPacketLength: function(buffer) {
        // Calculate how many bytes the packet occupies
        let pos = 1;
        while (pos < buffer.length) {
          if ((buffer[pos] & 0x80) === 0) {
            pos++;
            break;
          }
          pos++;
        }
        // Read remaining length
        let multiplier = 1;
        let remainingLength = 0;
        let i = 1;
        while (i < buffer.length) {
          const byte = buffer[i++];
          remainingLength += (byte & 0x7F) * multiplier;
          multiplier *= 128;
          if ((byte & 0x80) === 0) break;
        }
        return pos + remainingLength;
      }
    };
  }

  /**
   * Start the MQTT broker
   */
  start() {
    return new Promise((resolve, reject) => {
      this.server = net.createServer((socket) => {
        this._handleConnection(socket);
      });

      this.server.on('error', (err) => {
        this.logger.error('Server error:', err.message);
        reject(err);
      });

      this.server.listen(this.options.port, this.options.host, () => {
        this.logger.info(`Nexus MQTT Server started on ${this.options.host}:${this.options.port}`);
        this.emit('started');
        resolve();
      });
    });
  }

  /**
   * Stop the MQTT broker
   */
  stop() {
    return new Promise((resolve) => {
      // Close all client connections
      for (const client of this.clients.values()) {
        client.close(true);
      }
      this.clients.clear();

      if (this.server) {
        this.server.close(() => {
          this.logger.info('Nexus MQTT Server stopped');
          this.emit('stopped');
          resolve();
        });
      } else {
        resolve();
      }
    });
  }

  /**
   * Handle new client connection
   */
  _handleConnection(socket) {
    if (this.clients.size >= this.options.maxConnections) {
      this.logger.warn('Max connections reached, rejecting new connection');
      socket.end();
      return;
    }

    const client = new MQTTClient(socket, this);
    this.logger.debug('New client connection from', socket.remoteAddress);
  }

  /**
   * Register a connected client
   */
  registerClient(client) {
    this.clients.set(client.id, client);
    this.emit('clientConnected', client);

    // Restore session subscriptions if not clean session
    if (!client.cleanSession && this.sessions.has(client.id)) {
      const session = this.sessions.get(client.id);
      for (const [topic, qos] of session.subscriptions) {
        client.subscriptions.set(topic, qos);
        this._addSubscription(client, topic);
      }
    }
  }

  /**
   * Unregister a disconnected client
   */
  unregisterClient(client) {
    // Save session if not clean session
    if (!client.cleanSession) {
      this.sessions.set(client.id, {
        subscriptions: new Map(client.subscriptions)
      });
    } else {
      // Remove subscriptions
      for (const topic of client.subscriptions.keys()) {
        this._removeSubscription(client, topic);
      }
      this.sessions.delete(client.id);
    }

    this.clients.delete(client.id);
    this.emit('clientDisconnected', client);
  }

  /**
   * Subscribe a client to a topic
   */
  subscribe(client, topicFilter, qos) {
    this._addSubscription(client, topicFilter);

    // Deliver retained messages matching this subscription
    for (const [topic, message] of this.retainedMessages) {
      if (this._topicMatches(topicFilter, topic)) {
        client.deliver(topic, message.payload, { qos: message.qos, retain: true });
      }
    }
  }

  /**
   * Unsubscribe a client from a topic
   */
  unsubscribe(client, topicFilter) {
    this._removeSubscription(client, topicFilter);
  }

  /**
   * Add subscription to internal tracking
   */
  _addSubscription(client, topicFilter) {
    if (!this.subscriptions.has(topicFilter)) {
      this.subscriptions.set(topicFilter, new Set());
    }
    this.subscriptions.get(topicFilter).add(client);
  }

  /**
   * Remove subscription from internal tracking
   */
  _removeSubscription(client, topicFilter) {
    const clients = this.subscriptions.get(topicFilter);
    if (clients) {
      clients.delete(client);
      if (clients.size === 0) {
        this.subscriptions.delete(topicFilter);
      }
    }
  }

  /**
   * Publish a message to all matching subscribers
   */
  publish(topic, payload, options = {}) {
    const { qos = 0, retain = false, client = null } = options;

    // Store retained message
    if (retain) {
      if (payload.length === 0) {
        this.retainedMessages.delete(topic);
      } else {
        this.retainedMessages.set(topic, { payload, qos });
      }
    }

    // Find matching subscribers
    const delivered = new Set();
    for (const [topicFilter, clients] of this.subscriptions) {
      if (this._topicMatches(topicFilter, topic)) {
        for (const subscriber of clients) {
          // Don't send back to publisher (unless it's a different client with same ID)
          if (subscriber !== client && !delivered.has(subscriber)) {
            subscriber.deliver(topic, payload, { qos, retain });
            delivered.add(subscriber);
          }
        }
      }
    }

    this.logger.debug(`Published to ${delivered.size} subscribers: ${topic}`);
    this.emit('message', { topic, payload, qos, retain, client });
  }

  /**
   * Check if a topic matches a topic filter (with wildcards)
   */
  _topicMatches(filter, topic) {
    const filterParts = filter.split('/');
    const topicParts = topic.split('/');

    let filterIndex = 0;
    let topicIndex = 0;

    while (filterIndex < filterParts.length && topicIndex < topicParts.length) {
      const filterPart = filterParts[filterIndex];
      const topicPart = topicParts[topicIndex];

      if (filterPart === '#') {
        // Multi-level wildcard matches everything remaining
        return true;
      } else if (filterPart === '+') {
        // Single-level wildcard matches any single level
        filterIndex++;
        topicIndex++;
      } else if (filterPart === topicPart) {
        // Exact match
        filterIndex++;
        topicIndex++;
      } else {
        return false;
      }
    }

    // Check if we've consumed all parts
    if (filterIndex === filterParts.length && topicIndex === topicParts.length) {
      return true;
    }

    // Special case: filter ends with '#' and we've matched everything before
    if (filterIndex < filterParts.length && filterParts[filterIndex] === '#') {
      return true;
    }

    return false;
  }

  /**
   * Get broker statistics
   */
  getStats() {
    return {
      clients: {
        connected: this.clients.size,
        max: this.options.maxConnections
      },
      subscriptions: this.subscriptions.size,
      retainedMessages: this.retainedMessages.size,
      sessions: this.sessions.size
    };
  }

  /**
   * Get list of connected clients
   */
  getClients() {
    return Array.from(this.clients.values()).map(client => ({
      id: client.id,
      connected: client.connected,
      subscriptions: Array.from(client.subscriptions.keys()),
      remoteAddress: client.socket.remoteAddress
    }));
  }
}

module.exports = MQTTBroker;
