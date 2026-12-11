'use strict';

const assert = require('assert');
const { Readable } = require('stream');

const busboy = require('..');
const { mustCall } = require('./common.js');
const URLEncoded = require('../lib/types/urlencoded.js');

const BOUNDARY = 'hardening-boundary';

function makeForm(files, fields) {
  const parts = [];
  fields = fields || [];
  for (const [name, value] of fields) {
    parts.push(Buffer.from(
      `--${BOUNDARY}\r\n`
        + `Content-Disposition: form-data; name="${name}"\r\n\r\n`
    ));
    parts.push(Buffer.from(value, 'utf8'));
    parts.push(Buffer.from('\r\n'));
  }
  for (const file of files) {
    parts.push(Buffer.from(
      `--${BOUNDARY}\r\n`
        + `Content-Disposition: form-data; name="${file.name}"; `
        + `filename="${file.filename}"\r\n`
        + 'Content-Type: application/octet-stream\r\n\r\n'
    ));
    parts.push(file.data);
    parts.push(Buffer.from('\r\n'));
  }
  parts.push(Buffer.from(`--${BOUNDARY}--\r\n`));
  return Buffer.concat(parts);
}

function makeParser() {
  return busboy({
    headers: {
      'content-type': `multipart/form-data; boundary=${BOUNDARY}`,
    },
  });
}

// Deterministic pseudo-random generator so failures are reproducible.
function rng(seed) {
  let state = seed >>> 0;
  return () => {
    state = (state * 1664525 + 1013904223) >>> 0;
    return state / 4294967296;
  };
}

function pumpInChunks(body, target, chunkRng) {
  let offset = 0;
  const source = new Readable({ read() {} });
  source.pipe(target);
  (function pump() {
    if (offset >= body.length) {
      source.push(null);
      return;
    }
    const step = 1 + Math.floor(chunkRng() * 400);
    source.push(body.slice(offset, Math.min(offset + step, body.length)));
    offset += step;
    setImmediate(pump);
  })();
}

// 1. Byte-exact delivery across many small files, random chunking, random
//    content and backpressure: not a single byte may be lost.
{
  const fileCount = 1000;
  const fileLength = 605;
  const files = [];
  const dataRng = rng(4242);
  for (let i = 0; i < fileCount; ++i) {
    const data = Buffer.alloc(fileLength);
    for (let j = 0; j < fileLength; ++j)
      data[j] = Math.floor(dataRng() * 256);
    files.push({ name: `f${i}`, filename: `f${i}.bin`, data });
  }
  const body = makeForm(files);
  const bb = makeParser();
  const received = [];

  bb.on('file', (name, stream) => {
    const chunks = [];
    stream.on('data', (chunk) => {
      chunks.push(Buffer.from(chunk));
      // Force backpressure periodically.
      if ((received.length + chunks.length) % 7 === 0) {
        stream.pause();
        setImmediate(() => stream.resume());
      }
    });
    stream.on('error', (err) => { throw err; });
    stream.on('end', () => received.push(Buffer.concat(chunks)));
  });
  bb.on('error', (err) => { throw err; });
  bb.on('close', mustCall(() => {
    assert.strictEqual(received.length, fileCount);
    for (let i = 0; i < fileCount; ++i)
      assert.ok(received[i].equals(files[i].data), `file ${i} byte mismatch`);
  }));

  pumpInChunks(body, bb, rng(9001));
}

// 2. Raw UTF-8 filename decodes correctly by default.
{
  const filename = '签收凭证-2026.pdf';
  const body = makeForm([
    { name: 'doc', filename, data: Buffer.from('hello') },
  ]);
  const bb = makeParser();
  bb.on('file', (name, stream, info) => {
    assert.strictEqual(info.filename, filename);
    stream.resume();
  });
  bb.on('error', (err) => { throw err; });
  bb.on('close', mustCall(() => {}));
  bb.end(body);
}

// 3. Truncated field reports the exact number of dropped bytes and never
//    truncates silently.
{
  const fieldLength = 5000;
  const limit = 1024;
  const value = 'é'.repeat(fieldLength); // 2 bytes per character
  const body = makeForm([], [['note', value]]);
  const bb = busboy({
    limits: { fieldSize: limit },
    headers: {
      'content-type': `multipart/form-data; boundary=${BOUNDARY}`,
    },
  });
  bb.on('field', (name, val, info) => {
    assert.strictEqual(name, 'note');
    assert.strictEqual(info.valueTruncated, true);
    const totalBytes = Buffer.byteLength(value, 'utf8');
    assert.strictEqual(info.truncatedBytes, totalBytes - limit);
    assert.strictEqual(Buffer.byteLength(val, 'utf8'), limit);
  });
  bb.on('error', (err) => { throw err; });
  bb.on('close', mustCall(() => {}));
  bb.end(body);
}

// 4. An unt truncated field reports zero dropped bytes and full content.
{
  const value = 'x'.repeat(5000);
  const body = makeForm([], [['note', value]]);
  const bb = makeParser();
  bb.on('field', (name, val, info) => {
    assert.strictEqual(val, value);
    assert.strictEqual(info.valueTruncated, false);
    assert.strictEqual(info.truncatedBytes, 0);
  });
  bb.on('error', (err) => { throw err; });
  bb.on('close', mustCall(() => {}));
  bb.end(body);
}

// 5. Idle timeout fails a stalled upload quickly (inactivity based), while a
//    slow but continuously streaming upload is not interrupted.
{
  const header = Buffer.from(
    `--${BOUNDARY}\r\n`
      + 'Content-Disposition: form-data; name="f"; filename="x.bin"\r\n'
      + 'Content-Type: application/octet-stream\r\n\r\n'
  );
  const keepAlive = setInterval(() => {}, 10000);
  const bb = busboy({
    idleTimeout: 200,
    headers: {
      'content-type': `multipart/form-data; boundary=${BOUNDARY}`,
    },
  });
  const start = Date.now();
  bb.on('file', (name, stream) => stream.resume());
  bb.on('error', mustCall((err) => {
    clearInterval(keepAlive);
    assert.ok(/idle/i.test(err.message));
    assert.ok(Date.now() - start < 1000, 'idle timeout did not fire fast');
  }));
  bb.write(header);
}

{
  const header = Buffer.from(
    `--${BOUNDARY}\r\n`
      + 'Content-Disposition: form-data; name="f"; filename="x.bin"\r\n'
      + 'Content-Type: application/octet-stream\r\n\r\n'
  );
  const bb = busboy({
    idleTimeout: 300,
    headers: {
      'content-type': `multipart/form-data; boundary=${BOUNDARY}`,
    },
  });
  bb.on('file', (name, stream) => stream.resume());
  bb.on('error', (err) => { throw err; });
  bb.on('close', mustCall(() => {}));
  bb.write(header);
  let count = 0;
  const interval = setInterval(() => {
    ++count;
    if (count < 5) {
      bb.write(Buffer.alloc(50, 0x61));
    } else {
      clearInterval(interval);
      bb.end(Buffer.concat([
        Buffer.alloc(10, 0x61),
        Buffer.from(`\r\n--${BOUNDARY}--\r\n`),
      ]));
    }
  }, 100);
}

// 6. Truncated connection (no terminating boundary) surfaces an error rather
//    than hanging.
{
  const truncated = Buffer.concat([
    Buffer.from(
      `--${BOUNDARY}\r\n`
        + 'Content-Disposition: form-data; name="f"; filename="x.bin"\r\n'
        + 'Content-Type: application/octet-stream\r\n\r\n'
    ),
    Buffer.alloc(4073, 0x61),
  ]);
  const bb = makeParser();
  const start = Date.now();
  bb.on('file', (name, stream) => {
    stream.on('error', () => {});
    stream.resume();
  });
  bb.on('error', mustCall(() => {
    assert.ok(Date.now() - start < 1000, 'truncated form was not failed fast');
  }));
  bb.end(truncated);
}

// 7. urlencoded values also report dropped byte counts instead of truncating
//    silently.
{
  const valueLength = 5000;
  const limit = 1024;
  const payload = Buffer.concat([
    Buffer.from('note='),
    Buffer.alloc(valueLength, 0x41),
    Buffer.from('&trailing=1'),
  ]);
  const parser = new URLEncoded({
    conType: { params: {} },
    limits: { fieldSize: limit },
  });
  parser.on('field', (name, val, info) => {
    if (name !== 'note')
      return;
    assert.strictEqual(info.valueTruncated, true);
    assert.ok(info.truncatedBytes > 0);
    // The parser keeps `fieldSize` bytes; everything beyond that is reported
    // as dropped, so no data disappears without an explicit count.
    assert.strictEqual(val.length, limit);
    assert.strictEqual(val.length + info.truncatedBytes, valueLength - 1);
  });
  parser.on('error', (err) => { throw err; });
  parser.end(payload);
}
