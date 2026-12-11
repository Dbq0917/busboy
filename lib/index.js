'use strict';

const { parseContentType } = require('./utils.js');

// Fail a stalled form before an external watchdog has to kill the socket.
// This is an *inactivity* timer, so slow but continuously streaming uploads
// are never cut off. Callers can override it with `idleTimeout`.
const DEFAULT_IDLE_TIMEOUT_MS = 2500;

function getInstance(cfg) {
  const headers = cfg.headers;
  const conType = parseContentType(headers['content-type']);
  if (!conType)
    throw new Error('Malformed content type');

  for (const type of TYPES) {
    const matched = type.detect(conType);
    if (!matched)
      continue;

    const instanceCfg = {
      limits: cfg.limits,
      headers,
      conType,
      highWaterMark: undefined,
      fileHwm: undefined,
      defCharset: undefined,
      defParamCharset: undefined,
      idleTimeout: undefined,
      preservePath: false,
    };
    if (cfg.highWaterMark)
      instanceCfg.highWaterMark = cfg.highWaterMark;
    if (cfg.fileHwm)
      instanceCfg.fileHwm = cfg.fileHwm;
    instanceCfg.defCharset = cfg.defCharset;
    // Browsers and modern clients send non-extended `filename`/`name`
    // parameters as raw UTF-8. Default to UTF-8 so multibyte names decode
    // correctly; callers needing the legacy RFC 2231 behavior can still pass
    // `defParamCharset: 'latin1'` explicitly.
    instanceCfg.defParamCharset = (typeof cfg.defParamCharset === 'string'
                                   && cfg.defParamCharset
                                     ? cfg.defParamCharset
                                     : 'utf8');
    instanceCfg.idleTimeout = (typeof cfg.idleTimeout === 'number'
                               && cfg.idleTimeout > 0
                                 ? cfg.idleTimeout
                                 : DEFAULT_IDLE_TIMEOUT_MS);
    instanceCfg.preservePath = cfg.preservePath;
    return new type(instanceCfg);
  }

  throw new Error(`Unsupported content type: ${headers['content-type']}`);
}

// Note: types are explicitly listed here for easier bundling
// See: https://github.com/mscdex/busboy/issues/121
const TYPES = [
  require('./types/multipart'),
  require('./types/urlencoded'),
].filter(function(typemod) { return typeof typemod.detect === 'function'; });

module.exports = (cfg) => {
  if (typeof cfg !== 'object' || cfg === null)
    cfg = {};

  if (typeof cfg.headers !== 'object'
      || cfg.headers === null
      || typeof cfg.headers['content-type'] !== 'string') {
    throw new Error('Missing Content-Type');
  }

  return getInstance(cfg);
};
