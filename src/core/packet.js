/**
 * MQTT Packet Parser and Builder
 * Implements MQTT 3.1.1 protocol packet handling
 */

// MQTT Control Packet Types
const PacketType = {
  CONNECT: 1,
  CONNACK: 2,
  PUBLISH: 3,
  PUBACK: 4,
  PUBREC: 5,
  PUBREL: 6,
  PUBCOMP: 7,
  SUBSCRIBE: 8,
  SUBACK: 9,
  UNSUBSCRIBE: 10,
  UNSUBACK: 11,
  PINGREQ: 12,
  PINGRESP: 13,
  DISCONNECT: 14
};

// MQTT Connect Return Codes
const ConnectReturnCode = {
  ACCEPTED: 0,
  UNACCEPTABLE_PROTOCOL_VERSION: 1,
  IDENTIFIER_REJECTED: 2,
  SERVER_UNAVAILABLE: 3,
  BAD_USERNAME_OR_PASSWORD: 4,
  NOT_AUTHORIZED: 5
};

/**
 * Parse MQTT packet from buffer
 * @param {Buffer} buffer - Raw packet data
 * @returns {Object} Parsed packet object
 */
function parsePacket(buffer) {
  if (buffer.length < 2) {
    return null; // Incomplete packet
  }

  const byte1 = buffer[0];
  const packetType = (byte1 >> 4) & 0x0F;
  const flags = byte1 & 0x0F;

  // Parse remaining length (variable length encoding)
  let multiplier = 1;
  let remainingLength = 0;
  let pos = 1;

  while (pos < buffer.length) {
    const byte = buffer[pos++];
    remainingLength += (byte & 0x7F) * multiplier;
    multiplier *= 128;
    if ((byte & 0x80) === 0) break;
    if (multiplier > 128 * 128 * 128) {
      throw new Error('Malformed remaining length');
    }
  }

  if (buffer.length < pos + remainingLength) {
    return null; // Incomplete packet
  }

  const payload = buffer.slice(pos, pos + remainingLength);

  return parsePayload(packetType, flags, payload);
}

/**
 * Parse packet payload based on type
 */
function parsePayload(type, flags, payload) {
  const packet = {
    type,
    flags,
    typeName: getPacketTypeName(type)
  };

  let pos = 0;

  switch (type) {
    case PacketType.CONNECT:
      // Protocol name
      const protocolNameLen = payload.readUInt16BE(pos);
      pos += 2;
      packet.protocolName = payload.slice(pos, pos + protocolNameLen).toString();
      pos += protocolNameLen;

      // Protocol level
      packet.protocolLevel = payload[pos++];

      // Connect flags
      const connectFlags = payload[pos++];
      packet.cleanSession = (connectFlags & 0x02) !== 0;
      packet.willFlag = (connectFlags & 0x04) !== 0;
      packet.willQos = (connectFlags >> 3) & 0x03;
      packet.willRetain = (connectFlags & 0x20) !== 0;
      packet.passwordFlag = (connectFlags & 0x40) !== 0;
      packet.usernameFlag = (connectFlags & 0x80) !== 0;

      // Keep alive
      packet.keepAlive = payload.readUInt16BE(pos);
      pos += 2;

      // Client ID
      const clientIdLen = payload.readUInt16BE(pos);
      pos += 2;
      packet.clientId = payload.slice(pos, pos + clientIdLen).toString();
      pos += clientIdLen;

      // Will topic and message
      if (packet.willFlag) {
        const willTopicLen = payload.readUInt16BE(pos);
        pos += 2;
        packet.willTopic = payload.slice(pos, pos + willTopicLen).toString();
        pos += willTopicLen;

        const willMsgLen = payload.readUInt16BE(pos);
        pos += 2;
        packet.willMessage = payload.slice(pos, pos + willMsgLen);
        pos += willMsgLen;
      }

      // Username
      if (packet.usernameFlag) {
        const usernameLen = payload.readUInt16BE(pos);
        pos += 2;
        packet.username = payload.slice(pos, pos + usernameLen).toString();
        pos += usernameLen;
      }

      // Password
      if (packet.passwordFlag) {
        const passwordLen = payload.readUInt16BE(pos);
        pos += 2;
        packet.password = payload.slice(pos, pos + passwordLen).toString();
      }
      break;

    case PacketType.PUBLISH:
      // Extract QoS from flags
      packet.qos = (flags >> 1) & 0x03;
      packet.dup = (flags & 0x08) !== 0;
      packet.retain = flags & 0x01;

      // Topic name
      const topicLen = payload.readUInt16BE(pos);
      pos += 2;
      packet.topic = payload.slice(pos, pos + topicLen).toString();
      pos += topicLen;

      // Packet ID (only for QoS > 0)
      if (packet.qos > 0) {
        packet.packetId = payload.readUInt16BE(pos);
        pos += 2;
      }

      // Payload
      packet.payload = payload.slice(pos);
      break;

    case PacketType.PUBACK:
    case PacketType.PUBREC:
    case PacketType.PUBREL:
    case PacketType.PUBCOMP:
      packet.packetId = payload.readUInt16BE(pos);
      break;

    case PacketType.SUBSCRIBE:
      packet.packetId = payload.readUInt16BE(pos);
      pos += 2;
      packet.subscriptions = [];

      while (pos < payload.length) {
        const subTopicLen = payload.readUInt16BE(pos);
        pos += 2;
        const subTopic = payload.slice(pos, pos + subTopicLen).toString();
        pos += subTopicLen;
        const subQos = payload[pos++] & 0x03;
        packet.subscriptions.push({ topic: subTopic, qos: subQos });
      }
      break;

    case PacketType.UNSUBSCRIBE:
      packet.packetId = payload.readUInt16BE(pos);
      pos += 2;
      packet.topics = [];

      while (pos < payload.length) {
        const unsubTopicLen = payload.readUInt16BE(pos);
        pos += 2;
        packet.topics.push(payload.slice(pos, pos + unsubTopicLen).toString());
        pos += unsubTopicLen;
      }
      break;

    case PacketType.PINGREQ:
    case PacketType.PINGRESP:
    case PacketType.DISCONNECT:
      // No payload
      break;
  }

  return packet;
}

/**
 * Build MQTT packet buffer
 */
function buildPacket(packet) {
  let payload;

  switch (packet.type) {
    case PacketType.CONNACK:
      payload = Buffer.alloc(2);
      payload[0] = packet.sessionPresent ? 1 : 0;
      payload[1] = packet.returnCode;
      break;

    case PacketType.PUBLISH:
      const topicBuf = Buffer.from(packet.topic);
      const payloadLen = packet.payload ? packet.payload.length : 0;
      const hasPacketId = packet.qos > 0;
      const packetIdLen = hasPacketId ? 2 : 0;

      payload = Buffer.alloc(2 + topicBuf.length + packetIdLen + payloadLen);
      let pos = 0;

      payload.writeUInt16BE(topicBuf.length, pos);
      pos += 2;
      topicBuf.copy(payload, pos);
      pos += topicBuf.length;

      if (hasPacketId) {
        payload.writeUInt16BE(packet.packetId, pos);
        pos += 2;
      }

      if (packet.payload) {
        packet.payload.copy(payload, pos);
      }

      // Set flags
      const flags = (packet.qos << 1) | (packet.dup ? 0x08 : 0) | (packet.retain ? 0x01 : 0);
      return encodePacket(packet.type, flags, payload);

    case PacketType.PUBACK:
    case PacketType.PUBREC:
    case PacketType.PUBREL:
    case PacketType.PUBCOMP:
    case PacketType.UNSUBACK:
      payload = Buffer.alloc(2);
      payload.writeUInt16BE(packet.packetId, 0);
      break;

    case PacketType.SUBACK:
      payload = Buffer.alloc(2 + packet.returnCodes.length);
      payload.writeUInt16BE(packet.packetId, 0);
      for (let i = 0; i < packet.returnCodes.length; i++) {
        payload[2 + i] = packet.returnCodes[i];
      }
      break;

    case PacketType.PINGRESP:
      payload = Buffer.alloc(0);
      break;

    default:
      throw new Error(`Cannot build packet type: ${packet.type}`);
  }

  return encodePacket(packet.type, 0, payload);
}

/**
 * Encode packet with header
 */
function encodePacket(type, flags, payload) {
  const remainingLength = payload.length;
  const header = encodeRemainingLength(remainingLength);

  const packet = Buffer.alloc(1 + header.length + remainingLength);
  packet[0] = (type << 4) | flags;
  header.copy(packet, 1);
  payload.copy(packet, 1 + header.length);

  return packet;
}

/**
 * Encode remaining length using variable length encoding
 */
function encodeRemainingLength(length) {
  const bytes = [];
  do {
    let byte = length % 128;
    length = Math.floor(length / 128);
    if (length > 0) byte |= 0x80;
    bytes.push(byte);
  } while (length > 0);
  return Buffer.from(bytes);
}

/**
 * Get human-readable packet type name
 */
function getPacketTypeName(type) {
  const names = {
    1: 'CONNECT',
    2: 'CONNACK',
    3: 'PUBLISH',
    4: 'PUBACK',
    5: 'PUBREC',
    6: 'PUBREL',
    7: 'PUBCOMP',
    8: 'SUBSCRIBE',
    9: 'SUBACK',
    10: 'UNSUBSCRIBE',
    11: 'UNSUBACK',
    12: 'PINGREQ',
    13: 'PINGRESP',
    14: 'DISCONNECT'
  };
  return names[type] || 'UNKNOWN';
}

module.exports = {
  PacketType,
  ConnectReturnCode,
  parsePacket,
  buildPacket,
  getPacketTypeName
};
