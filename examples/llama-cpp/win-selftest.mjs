// Windows 自检：不依赖 ipcprotocol 的 Node 库，直接手工组帧，验证三件事
//   1) stdio 传输能加载模型并返回 chat
//   2) --transport pipe（llama-ipc 自己当命名管道服务端）
//   3) --connect（llama-ipc 当客户端连进宿主创建的管道）
//
//   node win-selftest.mjs stdio
//   node win-selftest.mjs pipe-server
//   node win-selftest.mjs pipe-connect

import { spawn } from 'node:child_process';
import net from 'node:net';
import zlib from 'node:zlib';
import path from 'node:path';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const EXE = process.env.LLAMA_IPC_BIN || path.join(HERE, 'llama.cpp', 'build-cpu', 'bin', 'llama-ipc.exe');
const MODEL = process.env.LLAMA_MODEL || path.join(HERE, 'models', 'Qwen3.5-0.8B-Q4_0.gguf');
const MODE = process.argv[2] || 'stdio';

if (!fs.existsSync(EXE)) { console.error('找不到 exe: ' + EXE); process.exit(2); }
if (!fs.existsSync(MODEL)) { console.error('找不到模型: ' + MODEL); process.exit(2); }

const crc32 = (buf) => (typeof zlib.crc32 === 'function' ? zlib.crc32(buf) : 0) >>> 0;
const sleep = (ms) => new Promise(r => setTimeout(r, ms));

function frame(payload) {
    const hdr = Buffer.alloc(8);
    hdr.writeUInt32LE(payload.length, 0);
    hdr.writeUInt32LE(crc32(hdr.subarray(0, 4)), 4);
    const tail = Buffer.alloc(4);
    tail.writeUInt32LE(crc32(payload), 0);
    return Buffer.concat([hdr, payload, tail]);
}

function buildMsg(type, contentType, idHex, body) {
    const head = Buffer.alloc(18);
    head[0] = type; head[1] = contentType;
    Buffer.from(idHex.replace(/-/g, ''), 'hex').copy(head, 2);
    return Buffer.concat([head, Buffer.from(body, 'utf8')]);
}

const rid = () => [...Array(32)].map(() => '0123456789abcdef'[Math.floor(Math.random() * 16)]).join('');

class Frames {
    constructor(stream) {
        this.buf = Buffer.alloc(0);
        this.events = [];
        this.waiters = [];
        stream.on('data', d => { this.buf = Buffer.concat([this.buf, d]); this.parse(); });
    }
    parse() {
        for (;;) {
            if (this.buf.length < 8) return;
            if (this.buf.readUInt32LE(0) === 0xFFFFFFFF) {
                const len = this.buf.readUInt32LE(4);
                if (this.buf.length < 8 + len) return;
                this.events.push({ kind: 'protocol', text: this.buf.toString('utf8', 8, 8 + len) });
                this.buf = this.buf.subarray(8 + len);
                continue;
            }
            const len = this.buf.readUInt32LE(0);
            if (this.buf.length < len + 12) return;
            const payload = this.buf.subarray(8, 8 + len);
            this.buf = this.buf.subarray(len + 12);
            if (len === 5 && payload[0] === 0xEE) { this.events.push({ kind: 'error', code: payload[4] }); continue; }
            this.events.push({
                kind: 'msg', type: payload[0], ctype: payload[1],
                id: payload.subarray(2, 18).toString('hex'),
                body: payload.subarray(18).toString('utf8'),
            });
            for (const w of this.waiters.splice(0)) w();
        }
    }
    async next(type, timeoutMs = 120000) {
        const t0 = Date.now();
        while (true) {
            const idx = this.events.findIndex(e => e.kind === 'msg' && e.type === type);
            if (idx >= 0) return this.events.splice(idx, 1)[0];
            if (Date.now() - t0 > timeoutMs) throw new Error(`等待 type=${type} 超时`);
            await new Promise(r => { this.waiters.push(r); setTimeout(r, 200); });
        }
    }
}

async function request(stream, frames, method, params, timeoutMs = 120000) {
    const id = rid();
    stream.write(frame(buildMsg(0, 1, id, JSON.stringify({ method, params }))));
    const r = await frames.next(1, timeoutMs);
    const obj = JSON.parse(r.body || '{}');
    if (obj && obj.error) throw new Error(`RPC error: ${JSON.stringify(obj.error)}`);
    return obj;
}

async function chatOnce(stream, frames, label) {
    const t0 = Date.now();
    const health = await request(stream, frames, 'health', []);
    console.log(`✅ ${label} health`, JSON.stringify(health), `${Date.now() - t0}ms`);
    const r = await request(stream, frames, 'chat', [{
        messages: [{ role: 'user', content: '用一句话解释什么是命名管道。' }],
        max_tokens: 60, temperature: 0.3, stream: false,
    }]);
    console.log(`✅ ${label} chat  ${r.completion_tokens} tokens  stop=${r.stop_reason}`);
    console.log('   ' + r.text.replace(/\n/g, ' ⏎ ').slice(0, 120));
    return r;
}

(async () => {
    const args = ['-m', MODEL, '-c', '2048', '-t', '4'];
    let child, stream;

    if (MODE === 'stdio') {
        child = spawn(EXE, args, { stdio: ['pipe', 'pipe', 'pipe'] });
        child.stderr.on('data', d => { const s = String(d); if (!/^\s*\.+\s*$/.test(s)) process.stderr.write('[llm] ' + s); });
        stream = child.stdin;
        const f = new Frames(child.stdout);
        await chatOnce(stream, f, 'stdio');
    } else if (MODE === 'pipe-server') {
        const name = 'llama_ipc_selftest';
        child = spawn(EXE, [...args, '--transport', 'pipe', '--path', name], { stdio: ['ignore', 'ignore', 'pipe'] });
        child.stderr.on('data', d => { const s = String(d); if (!/^\s*\.+\s*$/.test(s)) process.stderr.write('[llm] ' + s); });
        const tryConnect = (p) => new Promise((res) => {
            const s = net.connect({ path: p });
            const done = (ok) => { s.removeListener('connect', c); s.removeListener('error', e); ok ? res(s) : (s.destroy(), res(null)); };
            const c = () => done(true);
            const e = () => done(false);
            s.once('connect', c);
            s.once('error', e);
        });
        let sock = null;
        for (let i = 0; i < 60 && !sock; i++) {
            await sleep(200);
            if (child.exitCode !== null) throw new Error('子进程提前退出, code=' + child.exitCode);
            sock = await tryConnect('\\\\.\\pipe\\' + name);
        }
        if (!sock) throw new Error('连不上命名管道');
        stream = sock;
        const f = new Frames(sock);
        await chatOnce(stream, f, 'pipe-server');
    } else if (MODE === 'pipe-connect') {
        const hostName = '\\\\.\\pipe\\llama_ipc_host_selftest';
        let hostSock = null;
        const server = net.createServer(s => { hostSock = s; });
        await new Promise((res, rej) => { server.listen(hostName, res); server.once('error', rej); });
        // 不设 IPC_TOKEN，验证 CreateFileW 连入路径
        const env = { ...process.env };
        delete env.IPC_TOKEN;
        child = spawn(EXE, [...args, '--connect', '--path', hostName], { stdio: ['ignore', 'ignore', 'pipe'], env });
        child.stderr.on('data', d => { const s = String(d); if (!/^\s*\.+\s*$/.test(s)) process.stderr.write('[llm] ' + s); });
        for (let i = 0; i < 80 && !hostSock; i++) await sleep(200);
        if (!hostSock) throw new Error('子进程没有连回宿主管道');
        console.log('✅ pipe-connect 子进程已连回宿主');
        const f = new Frames(hostSock);
        await chatOnce(hostSock, f, 'pipe-connect');
        server.close();
    } else {
        console.error('用法: node win-selftest.mjs stdio|pipe-server|pipe-connect');
        process.exit(2);
    }

    console.log('\n✅ 通过');
    try { child.kill(); } catch { }
    process.exit(0);
})().catch(e => { console.error('❌ FAIL:', e.message); process.exit(1); });
