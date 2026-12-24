/**
 * server.js (ESM)
 * Native Node.js HTTP server for Anivexa-API.
 * Forwards streaming Fetch Responses (including SSE text/event-stream) directly
 * without buffering via response.arrayBuffer(), and tracks response close/aborted
 * events for clean SSE cancellation.
 */

import http from 'node:http';
import { Readable } from 'node:stream';
import { handleRequest } from './index.js';

const PORT = parseInt(process.env.PORT || '4000', 10) || 4000;
const CORS_ENABLED = String(process.env.CORS_ENABLED ?? 'true').toLowerCase() !== 'false';
const CORS_ORIGIN = process.env.CORS_ORIGIN || '*';

function resolveCorsHeaders(reqOrigin) {
  if (!CORS_ENABLED) return {};
  if (CORS_ORIGIN === '*') {
    return {
      'Access-Control-Allow-Origin': '*',
      'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization, Accept',
    };
  }
  const allowed = CORS_ORIGIN.split(',').map((s) => s.trim()).filter(Boolean);
  if (reqOrigin && allowed.includes(reqOrigin)) {
    return {
      'Access-Control-Allow-Origin': reqOrigin,
      'Access-Control-Allow-Methods': 'GET, HEAD, OPTIONS',
      'Access-Control-Allow-Headers': 'Content-Type, Authorization, Accept',
      Vary: 'Origin',
    };
  }
  return {};
}

function toFetchRequest(req, port) {
  const host = req.headers.host || `localhost:${port}`;
  const proto = req.headers['x-forwarded-proto'] || 'http';
  const url = new URL(req.url || '/', `${proto}://${host}`);
  const headers = new Headers();

  for (const [key, value] of Object.entries(req.headers)) {
    if (value === undefined) continue;
    if (Array.isArray(value)) {
      for (const item of value) headers.append(key, item);
    } else {
      headers.set(key, value);
    }
  }

  const method = req.method || 'GET';
  const hasBody = method !== 'GET' && method !== 'HEAD';

  return new Request(url.toString(), {
    method,
    headers,
    body: hasBody ? req : undefined,
    duplex: hasBody ? 'half' : undefined,
  });
}

function attachClientDisconnectSignal(res) {
  const controller = new AbortController();
  const onClose = () => {
    // Only abort if the response stream closed prematurely before finishing
    if (!res.writableFinished) {
      controller.abort(new Error('Client response stream closed'));
    }
  };
  res.on('close', onClose);
  res.on('error', onClose);
  return {
    signal: controller.signal,
    cleanup: () => {
      res.off('close', onClose);
      res.off('error', onClose);
    },
  };
}

async function writeFetchResponse(fetchRes, res, extraCorsHeaders, disconnectCleanup) {
  const status = fetchRes.status || 200;
  const headersObj = {};

  fetchRes.headers.forEach((value, key) => {
    headersObj[key] = value;
  });

  for (const [k, v] of Object.entries(extraCorsHeaders)) {
    if (!headersObj[k] && !headersObj[k.toLowerCase()]) {
      headersObj[k] = v;
    }
  }

  const contentType = String(headersObj['content-type'] || '').toLowerCase();
  const isSse = contentType.includes('text/event-stream');

  if (isSse) {
    headersObj['cache-control'] = 'no-cache, no-transform';
    headersObj['connection'] = 'keep-alive';
    headersObj['x-accel-buffering'] = 'no';
  }

  res.writeHead(status, headersObj);

  if (!fetchRes.body) {
    disconnectCleanup();
    res.end();
    return;
  }

  // Stream directly from Web ReadableStream to Node Writable without arrayBuffer() buffering
  const nodeStream = Readable.fromWeb(fetchRes.body);

  nodeStream.on('error', (err) => {
    disconnectCleanup();
    if (!res.writableEnded) {
      res.destroy(err);
    }
  });

  res.on('close', () => {
    if (!res.writableFinished) {
      nodeStream.destroy();
    }
    disconnectCleanup();
  });

  res.on('finish', () => {
    disconnectCleanup();
  });

  nodeStream.pipe(res);
}

const server = http.createServer(async (req, res) => {
  const corsHeaders = resolveCorsHeaders(req.headers.origin);

  if (req.method === 'OPTIONS') {
    res.writeHead(204, corsHeaders);
    res.end();
    return;
  }

  const { signal, cleanup } = attachClientDisconnectSignal(res);

  try {
    const fetchReq = toFetchRequest(req, PORT);
    const fetchRes = await handleRequest(fetchReq, { clientSignal: signal });
    await writeFetchResponse(fetchRes, res, corsHeaders, cleanup);
  } catch (err) {
    cleanup();
    if (!res.headersSent) {
      res.writeHead(500, { 'Content-Type': 'application/json', ...corsHeaders });
      res.end(JSON.stringify({ error: err?.message || 'Internal Server Error' }));
    } else if (!res.writableEnded) {
      res.end();
    }
  }
});

server.listen(PORT, () => {
  console.log(`[YŪGEN / Anivexa-API] Native streaming server listening on port ${PORT}`);
});
