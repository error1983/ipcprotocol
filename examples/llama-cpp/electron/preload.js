// 渲染进程只看到三个方法，拿不到 ipcMain / 子进程细节。
import { contextBridge, ipcRenderer } from 'electron';

contextBridge.exposeInMainWorld('llm', {
    ready:  () => ipcRenderer.invoke('llm:ready'),
    chat:   (messages, maxTokens) => ipcRenderer.invoke('llm:chat', { messages, maxTokens }),
    cancel: () => ipcRenderer.invoke('llm:cancel'),
    onDelta:  (cb) => ipcRenderer.on('llm:delta',  (_e, text) => cb(text)),
    onStatus: (cb) => ipcRenderer.on('llm:status', (_e, text) => cb(text)),
});
