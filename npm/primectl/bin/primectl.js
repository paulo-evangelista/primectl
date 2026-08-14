#!/usr/bin/env node
'use strict';

const fs = require('node:fs');
const path = require('node:path');
const { spawn } = require('node:child_process');

const packages = {
  'darwin-arm64': '@primectl/darwin-arm64',
  'darwin-x64': '@primectl/darwin-x64',
  'linux-arm64': '@primectl/linux-arm64',
  'linux-x64': '@primectl/linux-x64'
};

function platformKey(platform = process.platform, arch = process.arch) {
  return `${platform}-${arch}`;
}

function resolveBinary(platform = process.platform, arch = process.arch) {
  const key = platformKey(platform, arch);
  const packageName = packages[key];
  if (!packageName) {
    throw new Error(
      `primectl does not support ${platform}/${arch}. Supported targets: ` +
      'darwin/arm64, darwin/x64, linux/arm64, linux/x64.'
    );
  }

  let manifest;
  try {
    manifest = require.resolve(`${packageName}/package.json`, { paths: [__dirname] });
  } catch {
    throw new Error(
      `primectl could not find its optional package ${packageName} for ${platform}/${arch}. ` +
      'Reinstall primectl with npm, ensuring optional dependencies are enabled.'
    );
  }
  const binary = path.join(path.dirname(manifest), 'bin', 'primectl');
  if (!fs.existsSync(binary)) {
    throw new Error(
      `primectl found ${packageName}, but its binary is missing at ${binary}. ` +
      'Reinstall primectl.'
    );
  }
  return binary;
}

function main() {
  let binary;
  try {
    binary = resolveBinary();
  } catch (error) {
    process.stderr.write(`error: ${error.message}\n`);
    process.exitCode = 1;
    return;
  }

  const child = spawn(binary, process.argv.slice(2), { stdio: 'inherit' });
  child.once('error', (error) => {
    process.stderr.write(`error: could not start primectl: ${error.message}\n`);
    process.exitCode = 1;
  });
  child.once('exit', (code, signal) => {
    if (signal) {
      // Re-raise the child's signal after removing forwarding handlers so the
      // Node wrapper has the same signal status as the native binary.
      process.removeAllListeners(signal);
      process.kill(process.pid, signal);
      return;
    }
    process.exitCode = code === null ? 1 : code;
  });
  for (const signal of ['SIGINT', 'SIGTERM', 'SIGHUP']) {
    process.on(signal, () => child.kill(signal));
  }
}

if (require.main === module) main();

module.exports = { platformKey, resolveBinary };
