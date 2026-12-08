#!/usr/bin/env node
// 无人值守验收：不启动 GUI，直接用仓库里的 nativeService.js 托起 llama-ipc 并断言协议行为。
// 可直接进 CI：退出码 0 = 全部通过。
//
//   node case.mjs
//   LLAMA_IPC_BIN=/path/to/llama-ipc LLAMA_MODEL=/path/to/model.gguf node case.mjs

import { fileURLToPath } from 'node:url';
import path from 'node:path';
import fs from 'node:fs';
import { NativeService } from '../../nativeService.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const BIN_DIR = path.dirname(path.resolve(
    process.env.LLAMA_IPC_BIN || path.join(HERE, 'llama.cpp', 'build', 'bin', 'llama-ipc')));
const EXE = process.env.LLAMA_IPC_BIN || path.join(BIN_DIR, 'llama-ipc');
const MODEL = process.env.LLAMA_MODEL || path.join(HERE, 'models', 'Qwen3.5-0.8B-Q4_0.gguf');

const sleep = (ms) => new Promise(r => setTimeout(r, ms));
const results = [];
function check(name, ok, detail = '') {
    results.push({ name, ok });
    console.log(`${ok ? '✅' : '❌'} ${name}${detail ? '  ' + detail : ''}`);
}

if (!fs.existsSync(EXE)) {
    console.error(`找不到 llama-ipc: ${EXE}\n先跑 ./scripts/build.sh`);
    process.exit(2);
}
if (!fs.existsSync(MODEL)) {
    console.error(`找不到模型: ${MODEL}\n先跑 ./scripts/build.sh --model`);
    process.exit(2);
}

// Linux 构建产物是动态链接，把 build/bin 加进库搜索路径；Windows 单文件版不需要
const env = {};
if (process.platform !== 'win32') env.LD_LIBRARY_PATH = BIN_DIR;

const svc = new NativeService('llama-ipc-case', {
    cmd: EXE,
    args: ['-m', MODEL, '-c', '2048', '-t', '2', '--connect'],
    env,
    requireAuth: true,          // 默认值，显式写出来当文档
    autoRestart: false,
    heartbeatIntervalMs: 5000,
});

const deltas = [];
svc.on('event', (m) => { if (m.content?.event === 'delta') deltas.push(m.content.text); });
svc.on('crash', (e) => console.error('[hub] crash', e));
svc.on('error', (e) => console.error('[hub] error', e.message));

const t0 = Date.now();
svc.start();
try {
    // 1. 连接 + 握手
    await svc.waitForReady(30000);
    const readyMs = Date.now() - t0;
    check('子进程连接并完成 HELLO', true, `${readyMs}ms`);

    // 2. 模型未加载完时发请求，应排队而不是返回空
    const health = await svc.sendRequest('health', [], undefined, 30000);
    check('health 在模型就绪后返回', health.status === 'ok' && health.n_ctx > 0,
        `n_ctx=${health.n_ctx}`);

    // 3. 流式 chat：EVENT 回传
    deltas.length = 0;
    const r = await svc.sendRequest('chat', [{
        messages: [{ role: 'user', content: '用一句话解释什么是命名管道。' }],
        max_tokens: 80, temperature: 0.3, streamId: 'case-1',
    }], undefined, 120000);
    check('chat 返回非空文本', typeof r.text === 'string' && r.text.length > 0,
        `${r.completion_tokens} tokens`);
    check('EVENT delta 分片回传', deltas.length > 0, `${deltas.length} 个分片`);
    check('delta 拼接 == 最终响应', deltas.join('') === r.text);
    check('stop_reason 正常', r.stop_reason === 'eog' || r.stop_reason === 'limit', r.stop_reason);

    // 4. 生成中取消
    deltas.length = 0;
    const p = svc.sendRequest('chat', [{
        messages: [{ role: 'user', content: '写一篇 300 字作文。' }],
        max_tokens: 300, streamId: 'case-2',
    }], undefined, 120000);
    await sleep(1200);
    const c = await svc.sendRequest('cancel', []);
    const rc = await p;
    check('cancel 生效', c.ok === true && rc.stop_reason === 'cancel', rc.stop_reason);

    // 5. 单 slot：两个并发请求都拿到结果（串行执行）
    const [a, b] = await Promise.all([
        svc.sendRequest('chat', [{ messages: [{ role: 'user', content: '只输出“甲”。' }], max_tokens: 12, streamId: 'case-a' }], undefined, 120000),
        svc.sendRequest('chat', [{ messages: [{ role: 'user', content: '只输出“乙”。' }], max_tokens: 12, streamId: 'case-b' }], undefined, 120000),
    ]);
    check('并发请求均返回', typeof a.text === 'string' && typeof b.text === 'string');
} catch (e) {
    check('执行异常: ' + e.message, false);
} finally {
    await svc.stop();
}

const failed = results.filter(r => !r.ok).length;
console.log(`\n${failed === 0 ? '✅ all assertions passed' : `❌ ${failed} 项失败`}  （总计 ${results.length} 项）`);
process.exit(failed === 0 ? 0 : 1);
