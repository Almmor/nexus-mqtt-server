/**
 * Nexus MQTT Server
 * Entry point for the MQTT broker application
 */

const MQTTBroker = require('./core/broker');
const fs = require('fs');
const path = require('path');

// Default configuration
const defaultConfig = {
  port: 1883,
  host: '0.0.0.0',
  maxConnections: 10000,
  logLevel: 'info'
};

/**
 * Load configuration from file or use defaults
 */
function loadConfig() {
  const configPath = path.join(__dirname, '..', 'config', 'config.json');

  try {
    if (fs.existsSync(configPath)) {
      const fileConfig = JSON.parse(fs.readFileSync(configPath, 'utf8'));
      return { ...defaultConfig, ...fileConfig };
    }
  } catch (err) {
    console.error('Error loading config file:', err.message);
  }

  return defaultConfig;
}

/**
 * Parse command line arguments
 */
function parseArgs() {
  const args = process.argv.slice(2);
  const options = {};

  for (let i = 0; i < args.length; i++) {
    const arg = args[i];
    switch (arg) {
      case '-p':
      case '--port':
        options.port = parseInt(args[++i], 10);
        break;
      case '-h':
      case '--host':
        options.host = args[++i];
        break;
      case '-l':
      case '--log-level':
        options.logLevel = args[++i];
        break;
      case '--help':
        showHelp();
        process.exit(0);
        break;
      case '-v':
      case '--version':
        showVersion();
        process.exit(0);
        break;
    }
  }

  return options;
}

function showHelp() {
  console.log(`
Nexus MQTT Server - A high-performance MQTT broker

Usage: node src/index.js [options]

Options:
  -p, --port <port>       Server port (default: 1883)
  -h, --host <host>       Server host (default: 0.0.0.0)
  -l, --log-level <level> Log level: error, warn, info, debug (default: info)
  --help                  Show this help message
  -v, --version           Show version

Examples:
  node src/index.js
  node src/index.js -p 1883 -l debug
  node src/index.js --port 8883 --host 127.0.0.1
`);
}

function showVersion() {
  const packageJson = require('../package.json');
  console.log(`Nexus MQTT Server v${packageJson.version}`);
}

/**
 * Main application entry point
 */
async function main() {
  // Load configuration
  const config = { ...loadConfig(), ...parseArgs() };

  // Create and start broker
  const broker = new MQTTBroker(config);

  // Handle process signals
  process.on('SIGINT', async () => {
    console.log('\nShutting down...');
    await broker.stop();
    process.exit(0);
  });

  process.on('SIGTERM', async () => {
    await broker.stop();
    process.exit(0);
  });

  // Handle uncaught errors
  process.on('uncaughtException', (err) => {
    console.error('Uncaught exception:', err);
    process.exit(1);
  });

  process.on('unhandledRejection', (reason, promise) => {
    console.error('Unhandled rejection at:', promise, 'reason:', reason);
  });

  // Start the broker
  try {
    await broker.start();

    // Log startup info
    console.log(`
╔══════════════════════════════════════════════════════════════╗
║                                                              ║
║           Nexus MQTT Server                                  ║
║           Version: ${require('../package.json').version}                                    ║
║                                                              ║
╚══════════════════════════════════════════════════════════════╝

Server Configuration:
  - Port: ${config.port}
  - Host: ${config.host}
  - Max Connections: ${config.maxConnections}
  - Log Level: ${config.logLevel}

Press Ctrl+C to stop the server
`);

  } catch (err) {
    console.error('Failed to start server:', err.message);
    process.exit(1);
  }
}

// Run the application
main();
