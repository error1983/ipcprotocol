// Electron 主进程：用 NativeService 托管 llama-ipc，并把流式 token 转发给渲染进程。
// 运行（在 examples/llama-cpp/electron 下）：npm install && npm start
// 注意：仓库根目录的 nativeService.js 是原样引用，不复制副本。

import { app, BrowserWindow, ipcMain } from 'electron';
import path from 'node:path';
import fs from 'node:fs';
import { fileURLToPath } from 'node:url';
import { NativeService } from '../../../nativeService.js';

const HERE = path.dirname(fileURLToPath(import.meta.url));
const REPO = path.resolve(HERE, '../../..');

const CANDIDATES = [
    process.env.LLAMA_IPC_BIN,
    path.join(REPO, 'examples', 'llama-cpp', 'llama.cpp', 'build', 'bin', 'llama-ipc.exe'),
    path.join(REPO, 'examples', 'llama-cpp', 'llama.cpp', 'build', 'bin', 'llama-ipc'),
].filter(Boolean);

const MODEL = process.env.LLAMA_MODEL
    || path.join(REPO, 'examples', 'llama-cpp', 'models', 'Qwen3.5-0.8B-Q4_0.gguf');

let win = null;
let svc = null;
let deltas = '';

function createWindow() {
    win = new BrowserWindow({
        width: 860,
        height: 620,
        webPreferences: { preload: path.join(HERE, 'preload.js'), contextIsolation: true },
    });
    win.loadFile(path.join(HERE, 'renderer.html'));
}

function startService() {
    const bin = CANDIDATES.find(p => fs.existsSync(p));
    if (!bin) throw new Error('找不到 llama-ipc，可设 LLAMA_IPC_BIN 环境变量');

    const env = {};
    if (process.platform !== 'win32') env.LD_LIBRARY_PATH = path.dirname(bin);

    svc = new NativeService('llm', {
        cmd: bin,
        args: ['-m', MODEL, '-c', '4096', '-t', '4', '--connect'],
        env,
        requireAuth: true,      // NativeService 会生成 token 并通过 IPC_TOKEN 注入子进程
        autoRestart: true,
        restartDelayMs: 500,
    });

    svc.on('event', (m) => {
        if (m.content?.event !== 'delta') return;
        deltas += m.content.text;
        win?.webContents.send('llm:delta', m.content.text);
    });
    svc.on('restarting', (e) => win?.webContents.send('llm:status', `重启中 ${e.attempt} 次`));
    svc.on('give-up', () => win?.webContents.send('llm:status', '推理进程已放弃重启'));

    svc.start();
}

ipcMain.handle('llm:ready', async () => {
    await svc.waitForReady(30000);
    return svc.sendRequest('health', []);
});

ipcMain.handle('llm:chat', async (_e, { messages, maxTokens = 256 }) => {
    deltas = '';
    const r = await svc.sendRequest('chat', [{
        messages,
        max_tokens: maxTokens,
        temperature: 0.7,
        streamId: 'ui',
    }], undefined, 120000);
    return r;
});

ipcMain.handle('llm:cancel', async () => svc.sendRequest('cancel', []));

app.whenReady().then(() => {
    createWindow();
    try {
        startService();
    } catch (e) {
        win?.webContents.send('llm:status', String(e.message));
    }
});

app.on('window-all-closed', async () => {
    try { await svc?.stop(); } catch { }
    app.quit();
});
