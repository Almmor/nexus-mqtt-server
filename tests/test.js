/**
 * Nexus MQTT Server Test Suite
 * Basic tests for MQTT broker functionality
 */

const net = require('net');
const { PacketType, ConnectReturnCode } = require('../src/core/packet');

// Test configuration
const TEST_PORT = 21883; // Use different port to avoid conflicts
const TEST_HOST = '127.0.0.1';

// Test results
let testsPassed = 0;
let testsFailed = 0;

/**
 * Test helper: Create a test client connection
 */
function createClient() {
  return new Promise((resolve, reject) => {
    const socket = new net.Socket();
    socket.connect(TEST_PORT, TEST_HOST, () => {
      resolve(socket);
    });
    socket.on('error', reject);
  });
}

/**
 * Test helper: Wait for data on socket
 */
function waitForData(socket, timeout = 5000) {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      reject(new Error('Timeout waiting for data'));
    }, timeout);

    socket.once('data', (data) => {
      clearTimeout(timer);
      resolve(data);
    });
  });
}

/**
 * Build a generic packet with type and payload
 */
function buildTestPacket({ type, payload = Buffer.alloc(0), flags = 0 }) {
  const remainingLength = payload.length;
  const header = encodeRemainingLength(remainingLength);

  const packet = Buffer.alloc(1 + header.length + remainingLength);
  packet[0] = (type << 4) | flags;
  header.copy(packet, 1);
  payload.copy(packet, 1 + header.length);

  return packet;
}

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
 * Test helper: Build CONNECT packet
 */
function buildConnectPacket(clientId, options = {}) {
  const protocolName = Buffer.from('MQTT');
  const protocolLevel = 4;
  const connectFlags = 0x02; // Clean session
  const keepAlive = options.keepAlive || 60;
  const clientIdBuf = Buffer.from(clientId);

  const payload = Buffer.concat([
    Buffer.from([0, protocolName.length]),
    protocolName,
    Buffer.from([protocolLevel, connectFlags]),
    Buffer.from([(keepAlive >> 8) & 0xFF, keepAlive & 0xFF]),
    Buffer.from([(clientIdBuf.length >> 8) & 0xFF, clientIdBuf.length & 0xFF]),
    clientIdBuf
  ]);

  return buildTestPacket({ type: PacketType.CONNECT, payload });
}

/**
 * Test: Server starts and accepts connections
 */
async function testServerStart() {
  console.log('Test: Server starts and accepts connections');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    await broker.start();

    // Try to connect
    const socket = await createClient();
    socket.end();

    await broker.stop();

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Test: Client CONNECT and CONNACK
 */
async function testConnect() {
  console.log('Test: Client CONNECT and CONNACK');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    await broker.start();

    const socket = await createClient();

    // Send CONNECT
    const connectPacket = buildConnectPacket('test-client-1');
    socket.write(connectPacket);

    // Wait for CONNACK
    const data = await waitForData(socket);

    // Parse CONNACK
    const packetType = (data[0] >> 4) & 0x0F;
    const returnCode = data[data.length - 1];

    if (packetType !== PacketType.CONNACK) {
      throw new Error(`Expected CONNACK, got packet type ${packetType}`);
    }
    if (returnCode !== ConnectReturnCode.ACCEPTED) {
      throw new Error(`Connection rejected with code ${returnCode}`);
    }

    socket.end();
    await broker.stop();

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Test: PINGREQ and PINGRESP
 */
async function testPing() {
  console.log('Test: PINGREQ and PINGRESP');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    await broker.start();

    const socket = await createClient();

    // Connect first
    const connectPacket = buildConnectPacket('test-client-2');
    socket.write(connectPacket);
    await waitForData(socket); // CONNACK

    // Send PINGREQ
    const pingPacket = buildTestPacket({ type: PacketType.PINGREQ });
    socket.write(pingPacket);

    // Wait for PINGRESP
    const data = await waitForData(socket);
    const packetType = (data[0] >> 4) & 0x0F;

    if (packetType !== PacketType.PINGRESP) {
      throw new Error(`Expected PINGRESP, got packet type ${packetType}`);
    }

    socket.end();
    await broker.stop();

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Test: SUBSCRIBE and SUBACK
 */
async function testSubscribe() {
  console.log('Test: SUBSCRIBE and SUBACK');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    await broker.start();

    const socket = await createClient();

    // Connect
    const connectPacket = buildConnectPacket('test-client-3');
    socket.write(connectPacket);
    await waitForData(socket); // CONNACK

    // Build SUBSCRIBE packet
    const topic = 'test/topic';
    const topicBuf = Buffer.from(topic);
    const packetId = 1;
    const qos = 1;

    const subscribePayload = Buffer.concat([
      Buffer.from([(packetId >> 8) & 0xFF, packetId & 0xFF]),
      Buffer.from([(topicBuf.length >> 8) & 0xFF, topicBuf.length & 0xFF]),
      topicBuf,
      Buffer.from([qos])
    ]);

    const subscribePacket = buildTestPacket({
      type: PacketType.SUBSCRIBE,
      payload: subscribePayload,
      flags: 0x02 // Fixed flags for SUBSCRIBE
    });

    socket.write(subscribePacket);

    // Wait for SUBACK
    const data = await waitForData(socket);
    const packetType = (data[0] >> 4) & 0x0F;

    if (packetType !== PacketType.SUBACK) {
      throw new Error(`Expected SUBACK, got packet type ${packetType}`);
    }

    socket.end();
    await broker.stop();

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Test: Message publish and receive
 */
async function testPublish() {
  console.log('Test: Message publish and receive');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    await broker.start();

    // Create subscriber
    const subscriber = await createClient();
    const subConnectPacket = buildConnectPacket('subscriber');
    subscriber.write(subConnectPacket);
    await waitForData(subscriber); // CONNACK

    // Subscribe
    const topic = 'test/pub';
    const topicBuf = Buffer.from(topic);
    const subscribePayload = Buffer.concat([
      Buffer.from([0, 1]), // packet ID
      Buffer.from([(topicBuf.length >> 8) & 0xFF, topicBuf.length & 0xFF]),
      topicBuf,
      Buffer.from([0]) // QoS 0
    ]);
    const subscribePacket = buildTestPacket({
      type: PacketType.SUBSCRIBE,
      payload: subscribePayload,
      flags: 0x02
    });
    subscriber.write(subscribePacket);
    await waitForData(subscriber); // SUBACK

    // Create publisher
    const publisher = await createClient();
    const pubConnectPacket = buildConnectPacket('publisher');
    publisher.write(pubConnectPacket);
    await waitForData(publisher); // CONNACK

    // Publish message
    const message = 'Hello MQTT!';
    const messageBuf = Buffer.from(message);
    const publishPayload = Buffer.concat([
      Buffer.from([(topicBuf.length >> 8) & 0xFF, topicBuf.length & 0xFF]),
      topicBuf,
      messageBuf
    ]);
    const publishPacket = buildTestPacket({
      type: PacketType.PUBLISH,
      payload: publishPayload
    });
    publisher.write(publishPacket);

    // Wait for message on subscriber
    const data = await waitForData(subscriber, 2000);
    const packetType = (data[0] >> 4) & 0x0F;

    if (packetType !== PacketType.PUBLISH) {
      throw new Error(`Expected PUBLISH, got packet type ${packetType}`);
    }

    subscriber.end();
    publisher.end();
    await broker.stop();

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Test: Topic wildcard matching
 */
async function testWildcardMatching() {
  console.log('Test: Topic wildcard matching');
  try {
    const MQTTBroker = require('../src/core/broker');
    const broker = new MQTTBroker({
      port: TEST_PORT,
      host: TEST_HOST,
      logLevel: 'error'
    });

    // Test internal matching function
    const testCases = [
      { filter: 'test/topic', topic: 'test/topic', expected: true },
      { filter: 'test/+/data', topic: 'test/sensor/data', expected: true },
      { filter: 'test/+/data', topic: 'test/sensor/temp', expected: false },
      { filter: 'test/#', topic: 'test/a/b/c', expected: true },
      { filter: 'test/+/+', topic: 'test/a/b', expected: true },
      { filter: 'test/+/+', topic: 'test/a/b/c', expected: false },
      { filter: '#', topic: 'anything/here', expected: true },
      { filter: '+/status', topic: 'device1/status', expected: true },
      { filter: '+/status', topic: 'device1/data', expected: false }
    ];

    for (const tc of testCases) {
      const result = broker._topicMatches(tc.filter, tc.topic);
      if (result !== tc.expected) {
        throw new Error(`Wildcard match failed: ${tc.filter} vs ${tc.topic}, expected ${tc.expected}, got ${result}`);
      }
    }

    console.log('  ✓ PASSED');
    testsPassed++;
  } catch (err) {
    console.log('  ✗ FAILED:', err.message);
    testsFailed++;
  }
}

/**
 * Run all tests
 */
async function runTests() {
  console.log('═══════════════════════════════════════════════════');
  console.log('  Nexus MQTT Server Test Suite');
  console.log('═══════════════════════════════════════════════════\n');

  await testServerStart();
  await testConnect();
  await testPing();
  await testSubscribe();
  await testPublish();
  await testWildcardMatching();

  console.log('\n═══════════════════════════════════════════════════');
  console.log(`  Tests Passed: ${testsPassed}`);
  console.log(`  Tests Failed: ${testsFailed}`);
  console.log('═══════════════════════════════════════════════════');

  process.exit(testsFailed > 0 ? 1 : 0);
}

// Run tests
runTests().catch(err => {
  console.error('Test suite error:', err);
  process.exit(1);
});
