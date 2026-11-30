const net = require('net');
const dgram = require('dgram');
const { WebSocketServer } = require('ws');

const UUID = 'a841c0d8-5790-4e6e-a2fd-0c4327dcdd8d';
const UUID_BYTES = Buffer.from(UUID.replace(/-/g, ''), 'hex');

const wss = new WebSocketServer({ noServer: true });

function parseHeader(buf) {
  let o = 0;
  const version = buf[o++];
  const uuid = buf.subarray(o, o + 16);
  o += 16;
  const addonLen = buf[o++];
  o += addonLen;
  const command = buf[o++];
  const port = buf.readUInt16BE(o);
  o += 2;
  const addrType = buf[o++];
  let addr;
  if (addrType === 1) {
    addr = Array.from(buf.subarray(o, o + 4)).join('.');
    o += 4;
  } else if (addrType === 2) {
    const len = buf[o++];
    addr = buf.subarray(o, o + len).toString('utf8');
    o += len;
  } else if (addrType === 3) {
    const b = buf.subarray(o, o + 16);
    o += 16;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(b.readUInt16BE(i).toString(16));
    addr = parts.join(':');
  } else {
    throw new Error('bad address type');
  }
  return { version, uuid, command, port, addrType, addr, headerLen: o };
}

function handleTcp(ws, header, firstPayload) {
  const sock = net.connect(header.port, header.addr);
  let replied = false;
  const reply = () => {
    if (replied) return;
    replied = true;
    ws.send(Buffer.from([0x00, 0x00]));
  };
  sock.once('connect', () => {
    reply();
    if (firstPayload.length) sock.write(firstPayload);
  });
  sock.on('data', (chunk) => {
    if (ws.readyState === 1) ws.send(chunk);
  });
  sock.on('error', () => {
    try { ws.close(); } catch (_) {}
  });
  sock.on('close', () => {
    try { ws.close(); } catch (_) {}
  });
  ws.on('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (sock.destroyed) return;
    sock.write(buf);
  });
  ws.on('close', () => {
    sock.destroy();
  });
  ws.on('error', () => {
    sock.destroy();
  });
  setTimeout(() => {
    if (!replied) {
      try { ws.close(); } catch (_) {}
      sock.destroy();
    }
  }, 8000);
}

function handleUdp(ws, header, firstPayload) {
  const sock = dgram.createSocket('udp4');
  let replied = false;
  const reply = () => {
    if (replied) return;
    replied = true;
    ws.send(Buffer.from([0x00, 0x00]));
  };
  const sendPacket = (packet) => {
    let o = 0;
    const port = packet.readUInt16BE(o);
    o += 2;
    const addrType = packet[o++];
    let addr;
    if (addrType === 1) {
      addr = Array.from(packet.subarray(o, o + 4)).join('.');
      o += 4;
    } else if (addrType === 2) {
      const len = packet[o++];
      addr = packet.subarray(o, o + len).toString('utf8');
      o += len;
    } else if (addrType === 3) {
      const b = packet.subarray(o, o + 16);
      o += 16;
      const parts = [];
      for (let i = 0; i < 16; i += 2) parts.push(b.readUInt16BE(i).toString(16));
      addr = parts.join(':');
    } else {
      return;
    }
    const data = packet.subarray(o);
    sock.send(data, port, addr);
  };
  const onPacket = (buf) => {
    let o = 0;
    while (o + 2 <= buf.length) {
      const len = buf.readUInt16BE(o);
      o += 2;
      if (o + len > buf.length) break;
      sendPacket(buf.subarray(o, o + len));
      o += len;
    }
  };
  sock.on('message', (msg, rinfo) => {
    const addrBuf = net.isIP(rinfo.address) === 4
      ? Buffer.from(rinfo.address.split('.').map(Number))
      : Buffer.from(rinfo.address, 'utf8');
    const addrType = net.isIP(rinfo.address) === 4 ? 1 : 2;
    const head = Buffer.alloc(addrType === 1 ? 2 + 1 + 4 : 2 + 1 + 1 + addrBuf.length);
    let o = 0;
    head.writeUInt16BE(rinfo.port, o); o += 2;
    head[o++] = addrType;
    if (addrType === 1) {
      addrBuf.copy(head, o);
    } else {
      head[o++] = addrBuf.length;
      addrBuf.copy(head, o);
    }
    const body = Buffer.concat([head, msg]);
    const out = Buffer.alloc(2 + body.length);
    out.writeUInt16BE(body.length, 0);
    body.copy(out, 2);
    if (ws.readyState === 1) ws.send(out);
  });
  sock.on('error', () => {
    try { ws.close(); } catch (_) {}
  });
  ws.on('message', (data) => {
    reply();
    onPacket(Buffer.isBuffer(data) ? data : Buffer.from(data));
  });
  ws.on('close', () => {
    try { sock.close(); } catch (_) {}
  });
  ws.on('error', () => {
    try { sock.close(); } catch (_) {}
  });
  reply();
  if (firstPayload.length) onPacket(firstPayload);
}

function handleConnection(ws) {
  let header = null;
  ws.once('message', (data) => {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    try {
      header = parseHeader(buf);
    } catch (_) {
      ws.close();
      return;
    }
    if (!header.uuid.equals(UUID_BYTES)) {
      ws.close();
      return;
    }
    const firstPayload = buf.subarray(header.headerLen);
    if (header.command === 1) {
      handleTcp(ws, header, firstPayload);
    } else if (header.command === 2) {
      handleUdp(ws, header, firstPayload);
    } else {
      ws.close();
    }
  });
  ws.on('error', () => {
    try { ws.close(); } catch (_) {}
  });
}

wss.on('connection', handleConnection);

module.exports = (req, res) => {
  const upgrade = (req.headers.upgrade || '').toLowerCase();
  if (upgrade === 'websocket') {
    wss.handleUpgrade(req, req.socket, Buffer.alloc(0), (ws) => {
      wss.emit('connection', ws, req);
    });
    return;
  }
  res.setHeader('content-type', 'text/html; charset=utf-8');
  res.status(200).send('<!doctype html><html><head><meta charset="utf-8"><title>Service</title></head><body><h1>Service running</h1></body></html>');
};
