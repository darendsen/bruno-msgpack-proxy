#!/usr/bin/env node
// bruno-ws-proxy.js
import WebSocket, { WebSocketServer } from 'ws';
import { encode, decode } from '@msgpack/msgpack';
import { URL, URLSearchParams } from 'url';

const LOCAL_PORT = Number(process.argv[2]) || 8080;

const wss = new WebSocketServer({ port: LOCAL_PORT });
console.log(`[proxy] Listening on ws://localhost:${LOCAL_PORT}`);

wss.on('connection', (client, req) => {
  // 1. Grab the ?url=... param from the path the client used
  const params = new URL(req.url, `http://${req.headers.host}`).searchParams;
  const targetUrl = params.get('url');

  if (!targetUrl) {
    client.close(1008, 'Missing ?url parameter');
    return;
  }

  console.log(`[proxy] Opening upstream → ${targetUrl}`);

  // 2. Connect to the real server
  const upstream = new WebSocket(targetUrl);

  // Bruno → upstream ( (JSON → MessagePack)
  client.on('message', (data) => {
    let json;
    try {
      json = JSON.parse(data.toString());
    } catch (e) {
      client.send(JSON.stringify({ error: 'Invalid JSON' }));
      return;
    }
    if (upstream.readyState === WebSocket.OPEN) {
      upstream.send(encode(json));
    }
  });

  // upstream → Bruno (MessagePack → JSON, with nested unwrapping)
  upstream.on('message', (msg) => {
    let obj = decode(msg);               // outer decode

    // helper: walk the tree and re-decode any Buffer
    function deepDecode(node) {
      if (node && typeof node === 'object') {
        if (Buffer.isBuffer(node)) {
          try { return decode(node); }   // nested msgpack
          catch { return node; }         // leave as-is if invalid
        }
        if (Array.isArray(node)) return node.map(deepDecode);
        Object.keys(node).forEach(k => (node[k] = deepDecode(node[k])));
      }
      return node;
    }

    obj = deepDecode(obj);

    if (client.readyState === WebSocket.OPEN) {
      client.send(JSON.stringify(obj));
    }
  });

  // tidy up
  upstream.on('close', () => client.close());
  upstream.on('error', (err) => {
    console.error('[proxy] upstream error', err.message);
    client.close(1011, 'Upstream failed');
  });
  client.on('close', () => upstream.close());
});