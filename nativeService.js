// modules/nativeService.js — 修复版
import { spawn, exec } from 'child_process';
import { EventEmitter } from 'events';
import { MessageStream } from './ipc/MessageStream.js';
import { RpcProtocol } from './ipc/RpcProtocol.js';
import net from 'net';
import fs from 'fs';
import { randomUUID } from 'crypto';

// 优雅退出约定：子进程需注册该 RPC，收到后自行清理并退出（rpc-tts-server 的 main.py、
// simulator-game-server 的 pipeNameServer.js 与 ipc-ws-manager.js 均已注册）。
// 之所以要走管道而不是发信号：Windows 下 proc.kill('SIGTERM') 对已打包的
// Python/Node 产物等价于 TerminateProcess，子进程根本没有清理机会，最后只能 taskkill。
export const SHUTDOWN_METHOD = '__shutdown';

/**
 * __shutdown 请求是否已经「不可能再换来优雅退出」——是就别再等 grace，直接转强制结束。
 * 注意 ETIMEDOUT 不在其中：子进程回执前可能要先停音频设备之类耗时活，慢不等于拒绝，
 * 把超时也算成失败会剥夺它自己收尾的机会（最后只能 taskkill，正是要避免的那件事）。
 */
function isShutdownUnreachable(err) {
    const code = err?.code;
    if (code === 'ETIMEDOUT') return false;
    // 会话/链路/发送本身已断：对端收不到这条请求，等下去只是拖着退出
    if (code === 'ECLOSED' || code === 'EHEARTBEAT' || code === 'ESEND' || code === 'EAUTH' || code === 'EVERSION') return true;
    // 对端明确回绝：旧版子进程没注册该方法，或它认为本端未鉴权
    return /method not found|no such method|not registered|unauthorized/i.test(err?.message || '');
}

export class NativeService extends EventEmitter {
    /**
     * 一个 NativeService = 一个本机 IPC 端点 + 一个受管子进程。
     *
     * 它负责把两边接起来：
     * 1. 在命名管道（Windows `\\.\pipe\...`）或 Unix socket 上监听，接受任意语言客户端连入；
     * 2. spawn 子进程，并通过环境变量把 `PIPE_NAME` / `IPC_TOKEN` / `IPC_REQUIRE_AUTH` 传下去，
     *    子进程据此连回来（八语言实现都会读这几个变量）；
     * 3. 子进程异常退出时按指数退避重启，并维护多客户端会话与 token 轮换。
     *
     * 注意：构造函数只做配置校验、生成 token 与管道名，**不会启动任何东西**；
     * 监听与 spawn 发生在 `start()`，连接可用性等 `waitForReady()` / `waitForConnection()`。
     *
     * @param {string} name 实例名：用于日志前缀、错误信息、默认管道名（如 `native_service_<name>_...`）。
     * @param {Object} options
     * @param {string} options.cmd 必填。子进程可执行文件，直接交给 spawn。
     * @param {string[]} [options.args=[]] 子进程参数。
     * @param {Object} [options.env={}] 额外环境变量，会与 process.env 合并后传给子进程
     *     （同名的以这里为准；PIPE_NAME/IPC_TOKEN/IPC_REQUIRE_AUTH 由本类注入，不要自己塞）。
     * @param {boolean} [options.windowsHide=true] Windows 下隐藏子进程控制台窗口。
     * @param {string[]} [options.stdio=['pipe','pipe','pipe']] spawn 的 stdio 配置；
     *     stdout/stderr 被 pipe 时由本类转发到 console，便于调试子进程输出。
     * @param {string} [options.pipeName] 覆盖监听地址。默认 Windows 为
     *     `\\.\pipe\native_service_<name>_<pid>_<时间戳>_<随机>`，Unix 为 `/tmp/native_service_<name>_...sock`；
     *     需要外部进程（非本类 spawn）连入时，指定一个固定路径。
     * @param {boolean} [options.requireAuth=true] 是否开启 HELLO 鉴权（默认开）。
     *     开启后未完成 hello 的请求一律被拒（Unauthorized），防止同机任意进程随意调用。
     * @param {string} [options.authToken=null] 指定固定 token；不传则每次随机生成（推荐）。
     *     需要自己 spawn 子进程、或让多个进程共用一个 token 时才显式指定。
     * @param {boolean} [options.autoRestart=true] 子进程非预期退出后是否自动重启。
     * @param {number} [options.restartDelayMs=500] 首次重启延迟（毫秒），此后每次翻倍。
     * @param {number} [options.maxRestartDelayMs=30000] 退避上限（毫秒）。
     * @param {number} [options.maxRestarts=Infinity] 连续重启次数上限，超过后 emit `give-up` 不再重启。
     * @param {number} [options.restartResetAfterMs=30000] 连接稳定运行超过该时长则清零重启计数，
     *     避免「偶尔崩一次」累积成永久放弃。
     * @param {number} [options.maxClients=8] 同时接入的客户端上限；首个连入者为主会话（默认路由目标）。
     * @param {number} [options.tokenGraceMs=300000] `rotateToken()` 后旧 token 的宽限期（毫秒），
     *     期内新旧 token 并存，已握手的会话不受影响。
     * @param {number} [options.heartbeatIntervalMs] 透传给每条连接的 RpcProtocol，默认 5000；0 关闭心跳。
     * @param {number} [options.heartbeatTimeoutMs] 透传，默认 15000。
     * @param {boolean} [options.heartbeatRequireCapability=false] 透传：仅当对端声明 ping 能力才发心跳。
     * @param {string} [options.binName=null] 可执行文件名。`cmd` 为 null（如找不到二进制）时用于报错提示。
     * @param {boolean} [options.gracefulShutdown=true] 停止时先经 RPC 请求子进程自行退出（默认方法
     *     `__shutdown`），宽限期内未退再 SIGTERM / taskkill 兜底；false = 直接强杀。
     * @param {number} [options.gracefulShutdownMs=1500] 优雅退出宽限期（毫秒）。
     * @param {string} [options.shutdownMethod='__shutdown'] 子进程需注册的优雅退出 RPC 方法名。
     *
     * 事件：
     * - `connect` (socket) 有客户端连入；
     * - `clientConnected` / `clientDisconnected` ({ id, socket }) 会话增删；
     * - `primaryChanged` ({ id }) 主会话切换（原主会话断开时）；
     * - `disconnect` 所有客户端都断开；
     * - `event` (message) 子进程发来的事件；
     * - `error` (err) 连接或子进程错误（内部已挂兜底监听，不会打崩进程）；
     * - `crash` ({ code, signal, crashes }) / `restarting` ({ attempt, delay }) /
     *   `restarted` ({ attempt }) / `give-up` ({ attempts, exitCode }) 守护生命周期；
     * - `gracefulExitRequested` ({ reason }) 已向子进程下发优雅退出请求（不等响应）；
     * - `stopped` 显式 stop() 完成（子进程已退出、资源已清理，stopAndWait 等的就是它）；
     * - `tokenRotated` / `tokenRevoked` 鉴权轮换。
     *
     * 停止与重启语义：
     * - `stop(timeout, reason)` 三段式兜底：RPC `shutdownMethod` 优雅退出 → SIGTERM → taskkill /T /F
     *   （非 Windows 为 SIGKILL）；子进程未注册该方法或链路已不可用则立刻转强杀，不白等宽限期；
     * - `stopAndWait(timeout, reason)` 等 `stopped` 事件再 resolve，串行重启/删除服务用它；
     * - `restart(stopTimeout, reason)` 先等旧进程停稳再启动并等待连接，避免抢注同一资源；
     * - `getProcessStatus()` 额外返回 `gracefulShutdown` 与本次停止实际走的 `stopPath`
     *   （graceful-exit / method-unsupported / grace-timeout / no-channel）。
     *
     * @example
     * import { NativeService } from './nativeService.js';
     *
     * const svc = new NativeService('py-worker', {
     *     cmd: 'python',
     *     args: ['worker.py'],          // 子进程里读 os.environ['PIPE_NAME'] / ['IPC_TOKEN'] 连回来
     *     // requireAuth 默认 true：自动生成 token 并注入子进程，业务代码无需关心
     * });
     *
     * svc.registerMethod('ping', () => 'pong');   // 供子进程反向调用
     * svc.start();                                 // 启动监听 + spawn 子进程
     * await svc.waitForReady();                    // 等子进程握手连上（默认 30s 超时）
     *
     * const sum = await svc.call.add(1, 2);         // Proxy 语法糖，等价 sendRequest('add', [1, 2])
     * svc.on('crash', ({ code }) => console.warn('子进程异常退出:', code));
     *
     * await svc.stop();                            // 显式停止：不触发 crash，也不再重启
     * // await svc.stopAndWait();                  // 需要等进程真正退出时用它（restart/删除服务前）
     */
    constructor(name, options) {
        super();
        const {
            cmd, args = [], env = {}, windowsHide = true,
            // findBinPath 找不到时 cmd 会是 null，带上文件名才能给出一句能看懂的日志
            binName = null,
            stdio = ['pipe', 'pipe', 'pipe'],
            // v1.1.2：默认鉴权 + 进程守护
            requireAuth = true,
            authToken = null,
            autoRestart = true,
            restartDelayMs = 500,
            maxRestartDelayMs = 30000,
            maxRestarts = Infinity,
            restartResetAfterMs = 30000,
            maxClients = 8,
            tokenGraceMs = 300000,          // 轮换后旧 token 的宽限期（5 分钟）
            heartbeatIntervalMs,
            heartbeatTimeoutMs,
            heartbeatRequireCapability = false,
            // 优雅退出：先经 RPC 请子进程自己退，超时再 SIGTERM / taskkill 兜底
            gracefulShutdown = true,
            gracefulShutdownMs = 1500,
            shutdownMethod = SHUTDOWN_METHOD,
        } = options;
        this.name = name;
        this.cmd = cmd;
        this.binName = binName;
        this.args = args;
        this.env = env;
        this.windowsHide = windowsHide;
        this.stdio = stdio;

        // v1.1.2：默认鉴权 —— 每实例生成独立 token，经环境变量交给子进程
        this.requireAuth = requireAuth;
        this.authToken = requireAuth ? (authToken || randomUUID().replace(/-/g, '')) : null;

        // v1.1.2：进程守护 —— 子进程异常退出后按指数退避重启
        this.autoRestart = autoRestart;
        this.restartDelayMs = restartDelayMs;
        this.maxRestartDelayMs = maxRestartDelayMs;
        this.maxRestarts = maxRestarts;
        this.restartResetAfterMs = restartResetAfterMs;
        this.heartbeatIntervalMs = heartbeatIntervalMs;
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        this.heartbeatRequireCapability = heartbeatRequireCapability;
        this.gracefulShutdown = gracefulShutdown;
        this.gracefulShutdownMs = gracefulShutdownMs;
        this.shutdownMethod = shutdownMethod;
        this._forceKillNow = null;            // stop() 期间的强制结束入口（未实现 __shutdown 时回落用）
        this._stopPath = null;                // 本次停止最终走了哪条分支，见 _markStopPath()
        this._restartTimer = null;
        this._stableTimer = null;
        this._restartAttempts = 0;
        this._intentionalStop = false;
        this._spawnFailed = false;          // spawn 直接失败，重试无益，见 start()/_scheduleRestart()
        this._crashCount = 0;

        // v1.1.2：多客户端会话
        this.maxClients = maxClients;
        this.clients = new Map();          // clientId -> { id, socket, rpc, connectedAt, pid }
        this._clientSeq = 0;
        this._primaryId = null;            // 主会话：call/sendRequest 默认路由目标

        // v1.1.2：token 热轮换
        this.tokenGraceMs = tokenGraceMs;
        this.requiredTokens = new Set(this.authToken ? [this.authToken] : []);
        this._tokenGraceTimer = null;

        this.process = null;
        this.pipeServer = null;
        this.pipeName = options.pipeName || this.generatePipeName(this.name);
        this.rpcProtocol = null;
        this.handlers = {};

        this.isConnected = false;
        this._stopping = false;
        this._connectWaiters = [];

        // 兜底：避免上层没挂 error 监听时把进程打崩
        this.on('error', (err) => console.error(`[${this.name}] error:`, err?.code || '', err?.message || err));

        this.call = new Proxy({}, {
            get: (_target, method) => {
                return async (...args) => {
                    await this.waitForConnection();
                    if (!this.rpcProtocol) throw new RpcErrorLocal(`[${this.name}] RPC session lost`);
                    if (args.length > 0 && (Buffer.isBuffer(args[0]) || args[0] instanceof Uint8Array)) {
                        const buffer = Buffer.isBuffer(args[0]) ? args[0] : Buffer.from(args[0]);
                        return this.sendRequestBinary(method, buffer, ...args.slice(1));
                    }
                    return this.sendRequest(method, args);
                };
            }
        });

        this.startServer();
    }

    generatePipeName(baseName) {
        const pid = process.pid;
        const timestamp = Date.now();
        const randomId = Math.floor(Math.random() * 10000);
        if (process.platform === 'win32') {
            const sessionId = process.env.SESSIONNAME ? `_${process.env.SESSIONNAME}` : '';
            return `\\\\.\\pipe\\native_service_${baseName}${sessionId}_${pid}_${timestamp}_${randomId}`;
        }
        return `/tmp/native_service_${baseName}_${pid}_${timestamp}_${randomId}.sock`;
    }

    // ===== 连接等待 =====
    waitForConnection(timeout = 30000) {
        if (this.isConnected) return Promise.resolve();
        return new Promise((resolve, reject) => {
            const waiter = { resolve, reject, timer: null, onConnect: null, onError: null };
            const cleanup = () => {
                clearTimeout(waiter.timer);
                this.off('connect', waiter.onConnect);
                this.off('error', waiter.onError);
                this._connectWaiters = this._connectWaiters.filter(w => w !== waiter);
            };
            waiter.onConnect = () => { cleanup(); resolve(); };
            waiter.onError = (err) => { cleanup(); reject(err); };
            waiter.timer = setTimeout(() => {
                cleanup();
                reject(new RpcErrorLocal(`[${this.name}] connection timeout after ${timeout}ms`, 'ETIMEDOUT'));
            }, timeout);
            waiter.timer.unref?.();
            this.once('connect', waiter.onConnect);
            this.once('error', waiter.onError);
            this._connectWaiters.push(waiter);
        });
    }

    async waitForReady(timeout = 30000) {
        // start() 失败返回 false，此时不去干等 30 秒连接超时，直接把失败抛给调用方
        if (!this.process && !this.start()) {
            throw new Error(`[${this.name}] 子进程未能启动`);
        }
        await this.waitForConnection(timeout);
        return true;
    }

    registerMethod(name, handler) {
        if (!name || typeof name !== 'string') {
            console.error(`[${this.name}] Invalid method name: ${name}`);
            return;
        }
        if (typeof handler !== 'function') {
            console.error(`[${this.name}] Invalid handler for: ${name}`);
            return;
        }
        this.handlers[name] = handler;
        if (this.rpcProtocol) this.rpcProtocol.registerMethod(name, handler);
    }

    // ===== 发送（失败时给 Promise，而不是 undefined） =====
    sendRequest(method, params, to, timeoutMs) {
        if (!this.rpcProtocol) return Promise.reject(new RpcErrorLocal(`[${this.name}] RPC not initialized`, 'ENOTCONN'));
        if (!method || typeof method !== 'string') return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid method`, 'EINVAL'));
        return this.rpcProtocol.sendRequest(method, params, to, timeoutMs);
    }

    /** 显式超时/二进制的调用入口，长任务用它包一层（svc.call.x 用默认 15s 超时） */
    async invoke(method, params = [], options = {}) {
        await this.waitForConnection();
        if (!this.rpcProtocol) throw new RpcErrorLocal(`[${this.name}] RPC session lost`);
        if (options.binary) {
            const buf = Buffer.isBuffer(params) ? params : Buffer.from(params);
            return this.rpcProtocol.sendRequestBinary(method, buf, [], options.timeout);
        }
        return this.rpcProtocol.sendRequest(method, params, undefined, options.timeout);
    }

    sendText(text) {
        if (!this.rpcProtocol) return Promise.reject(new RpcErrorLocal(`[${this.name}] RPC not initialized`, 'ENOTCONN'));
        if (typeof text !== 'string') return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid text`, 'EINVAL'));
        return this.rpcProtocol.sendText(text);
    }

    sendJson(data) {
        if (!this.rpcProtocol) return Promise.reject(new RpcErrorLocal(`[${this.name}] RPC not initialized`, 'ENOTCONN'));
        if (typeof data !== 'object' || data === null) return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid json`, 'EINVAL'));
        return this.rpcProtocol.sendJson(data);
    }

    sendBinary(data) {
        if (!this.rpcProtocol) return Promise.reject(new RpcErrorLocal(`[${this.name}] RPC not initialized`, 'ENOTCONN'));
        const buf = Buffer.isBuffer(data) ? data : (data instanceof Uint8Array ? Buffer.from(data) : null);
        if (!buf) return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid binary data`, 'EINVAL'));
        return this.rpcProtocol.sendBinary(buf);
    }

    sendRequestBinary(method, buffer, ...args) {
        if (!this.rpcProtocol) return Promise.reject(new RpcErrorLocal(`[${this.name}] RPC not initialized`, 'ENOTCONN'));
        if (typeof method !== 'string') return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid method`, 'EINVAL'));
        const buf = Buffer.isBuffer(buffer) ? buffer : (buffer instanceof Uint8Array ? Buffer.from(buffer) : null);
        if (!buf) return Promise.reject(new RpcErrorLocal(`[${this.name}] invalid buffer`, 'EINVAL'));
        return this.rpcProtocol.sendRequestBinary(method, buf, ...args);
    }

    // ===== 服务端 =====
    startServer() {
        if (this.pipeServer) return;

        if (process.platform !== 'win32' && fs.existsSync(this.pipeName)) {
            try { fs.unlinkSync(this.pipeName); } catch { }
        }

        const server = net.createServer((socket) => {
            // v1.1.2：多客户端会话（上限 maxClients），首个连入者为主会话
            if (this.clients.size >= this.maxClients) {
                console.warn(`[${this.name}] client limit (${this.maxClients}) reached, rejecting`);
                socket.destroy();
                return;
            }
            const clientId = `c${++this._clientSeq}`;

            socket.setNoDelay?.(true);
            const messageStream = new MessageStream({ socket });
            const rpc = new RpcProtocol(messageStream, {
                requiredTokens: [...this.requiredTokens],   // 默认鉴权；轮换期同时接受新旧 token
                heartbeatIntervalMs: this.heartbeatIntervalMs,
                heartbeatTimeoutMs: this.heartbeatTimeoutMs,
                heartbeatRequireCapability: this.heartbeatRequireCapability,
            });

            const entry = { id: clientId, socket, rpc, connectedAt: Date.now(), pid: null };
            this.clients.set(clientId, entry);
            if (!this._primaryId) {
                this._primaryId = clientId;
                this.rpcProtocol = rpc;
            }

            // 连接稳定运行 restartResetAfterMs 后才清零守护计数（否则连着崩也永远按 300ms 重启）
            if (this._stableTimer) clearTimeout(this._stableTimer);
            this._stableTimer = setTimeout(() => {
                this._stableTimer = null;
                this._restartAttempts = 0;
            }, this.restartResetAfterMs);
            this._stableTimer.unref?.();

            for (const [name, handler] of Object.entries(this.handlers)) rpc.registerMethod(name, handler);

            rpc.on('event', (message) => this.emit('event', message));
            rpc.on('error', (err) => this.emit('error', err));

            socket.on('close', () => this._removeClient(clientId, rpc));

            socket.on('error', (err) => {
                this.emit('error', err);
            });

            this.isConnected = true;
            this.emit('connect', socket);
            this.emit('clientConnected', { id: clientId, socket });

            rpc.sendText('hello from native service').catch(() => { });
        });

        server.listen(this.pipeName, () => {
            console.log(`[${this.name}] server listening on ${this.pipeName}`);
        });

        server.on('error', (err) => {
            console.error(`[${this.name}] pipe server error:`, err.message);
            this.emit('error', err);
        });

        this.pipeServer = server;
    }

    _removeClient(clientId, rpc) {
        const entry = this.clients.get(clientId);
        if (!entry || entry.rpc !== rpc) return;
        this.clients.delete(clientId);

        const wasPrimary = this._primaryId === clientId;
        if (wasPrimary) {
            this.rpcProtocol = null;
            this._primaryId = null;
            const next = this.clients.values().next().value;
            if (next) { this._primaryId = next.id; this.rpcProtocol = next.rpc; }
        }

        this.isConnected = this.clients.size > 0;
        try { rpc.destroy(); } catch { }
        this.emit('clientDisconnected', { id: clientId });
        if (wasPrimary && this._primaryId) this.emit('primaryChanged', { id: this._primaryId });
        if (this.clients.size === 0) this.emit('disconnect');
    }

    // ===== v1.1.2：多客户端会话 API =====

    /** 当前连接的客户端列表（不含 socket，避免上层误用） */
    getClients() {
        return [...this.clients.values()].map(c => ({
            id: c.id, pid: c.pid, connectedAt: c.connectedAt, primary: c.id === this._primaryId,
        }));
    }

    get clientCount() { return this.clients.size; }

    getPrimaryClientId() { return this._primaryId; }

    /** 路由到指定客户端；clientId 为 null 时用主会话 */
    sendRequestTo(clientId, method, params, to = undefined, timeoutMs = 15000) {
        const entry = clientId ? this.clients.get(clientId) : (this._primaryId ? this.clients.get(this._primaryId) : null);
        if (!entry) return Promise.reject(new RpcErrorLocal(`[${this.name}] client not connected: ${clientId}`, 'ENOTCONN'));
        return entry.rpc.sendRequest(method, params, to, timeoutMs);
    }

    /** 指定客户端的调用代理：service.callTo(clientId).foo(a, b) */
    callTo(clientId) {
        return new Proxy({}, {
            get: (_t, method) => async (...args) => {
                const entry = this.clients.get(clientId);
                if (!entry) throw new RpcErrorLocal(`[${this.name}] client not connected: ${clientId}`, 'ENOTCONN');
                if (args.length > 0 && (Buffer.isBuffer(args[0]) || args[0] instanceof Uint8Array)) {
                    const buf = Buffer.isBuffer(args[0]) ? args[0] : Buffer.from(args[0]);
                    return entry.rpc.sendRequestBinary(method, buf, ...args.slice(1));
                }
                return entry.rpc.sendRequest(method, args);
            },
        });
    }

    /** 向所有在线客户端广播一条文本事件 */
    broadcastText(text) {
        const results = [];
        for (const c of this.clients.values()) {
            results.push(c.rpc.sendText(text).then(() => true).catch(() => false));
        }
        return Promise.all(results).then(list => list.filter(Boolean).length);
    }

    // ===== v1.1.2：token 热轮换 =====

    /**
     * 生成新 token 并立即生效；旧 token 在 graceMs 内继续被接受（默认 5 分钟），之后吊销。
     * 已握手的会话不受影响（鉴权位是粘性的），只有新连接/重启的子进程需要新 token。
     */
    rotateToken({ graceMs = this.tokenGraceMs } = {}) {
        const oldToken = this.authToken;
        const newToken = randomUUID().replace(/-/g, '');
        this.authToken = newToken;
        this.requiredTokens.add(newToken);
        this._syncRequiredTokens();

        if (this._tokenGraceTimer) { clearTimeout(this._tokenGraceTimer); this._tokenGraceTimer = null; }
        if (oldToken) {
            if (graceMs > 0) {
                this._tokenGraceTimer = setTimeout(() => {
                    this._tokenGraceTimer = null;
                    this.revokeToken(oldToken);
                }, graceMs);
                this._tokenGraceTimer.unref?.();
            } else {
                this.revokeToken(oldToken);
            }
        }
        const payload = { token: newToken, oldTokenRevokedIn: graceMs };
        this.emit('tokenRotated', payload);
        return newToken;
    }

    /** 吊销指定 token（立刻生效） */
    revokeToken(token) {
        if (!token) return false;
        this.requiredTokens.delete(token);
        this._syncRequiredTokens();
        this.emit('tokenRevoked', { token });
        return true;
    }

    _syncRequiredTokens() {
        const tokens = [...this.requiredTokens];
        for (const c of this.clients.values()) c.rpc.setRequiredTokens(tokens);
    }

    cleanupRpcResources() {
        if (this._tokenGraceTimer) { clearTimeout(this._tokenGraceTimer); this._tokenGraceTimer = null; }
        for (const c of this.clients.values()) {
            try { c.rpc.destroy(); } catch { }
        }
        this.clients.clear();
        this._primaryId = null;
        this.isConnected = false;
        if (this.rpcProtocol) {
            try { this.rpcProtocol.destroy(); } catch { }
            this.rpcProtocol = null;
        }
    }

    stopServer() {
        if (!this.pipeServer) return;
        this.cleanupRpcResources();
        this.isConnected = false;
        const server = this.pipeServer;
        this.pipeServer = null;
        try {
            server.close(() => {
                if (process.platform !== 'win32' && fs.existsSync(this.pipeName)) {
                    try { fs.unlinkSync(this.pipeName); } catch { }
                }
            });
        } catch (err) {
            console.error(`[${this.name}] close server error:`, err.message);
        }
    }

    // ===== 子进程 =====
    /**
     * 启动失败的统一出口：把失败信息放到 'error' 事件里，返回 false，绝不往外抛。
     * 也要把状态回到 "从未启动过"：stop() 在 !this.process 时是直接 return 的，
     * 不在这里关掉命名管道服务就没人关它了；start() 开头会重建 pipeServer，不影响重试。
     */
    _startFailed(reason, code) {
        this.process = null;
        this.stopServer();
        const error = new Error(`[${this.name}] 子进程启动失败: ${reason}`);
        error.code = code;
        error.service = this.name;
        error.cmd = this.cmd ?? this.binName ?? null;
        this.emit('error', error);
        return false;
    }

    /**
     * 启动子进程。失败一律不往外抛：spawn 在 Windows 上是同步 throw（EPERM、路径无效、
     * 被杀软拦截），一旦冒出去就会掀掉 app.whenReady() 的回调，整个应用起不来（实测日志
     * 就是 "App threw an error during load"）。一个原生服务起不来本该只让对应功能不可用，
     * 所以这里把失败转成 'error' 事件 + false 返回值，由调用方决定怎么降级。
     * 不安排自动重启：这类失败重试无益，只会把日志刷满。
     */
    start() {
        if (this.process) {
            console.warn(`[${this.name}] already running`);
            return false;
        }
        // findBinPath 找不到可执行文件时给的是 null，这里当启动失败处理，
        // 而不是让 spawn(null) 报一句看不懂的 TypeError。
        if (!this.cmd) {
            return this._startFailed(`未找到可执行文件 ${this.binName || '(未指定 binName)'}（bin 目录缺失）`, 'ENOENT');
        }
        if (!this.pipeServer) this.startServer();

        this._intentionalStop = false;
        this._spawnFailed = false;
        const childEnv = { ...process.env, ...this.env, PIPE_NAME: this.pipeName };
        if (this.authToken) childEnv.IPC_TOKEN = this.authToken;         // 子进程凭此 token 握手
        if (this.requireAuth) childEnv.IPC_REQUIRE_AUTH = '1';

        try {
            this.process = spawn(this.cmd, this.args, {
                env: childEnv,
                windowsHide: this.windowsHide,
                stdio: this.stdio,
            });
        } catch (err) {
            return this._startFailed(err.message, err.code);
        }

        if (this.process.stdout) this.process.stdout.on('data', d => console.log(`[${this.name} stdout]:`, d.toString().trimEnd()));
        if (this.process.stderr) this.process.stderr.on('data', d => console.error(`[${this.name} stderr]:`, d.toString().trimEnd()));

        this.process.on('error', (err) => {
            // 异步报错也要带上服务名，调用方不用分同步/异步两套处理
            err.service = this.name;
            // spawn 本身失败（无效路径、被安全软件拦住）属于"这个二进制根本起不来"，
            // 重启只会把日志刷满；标记后由 _scheduleRestart 直接放弃。
            if (['ENOENT', 'EPERM', 'EACCES'].includes(err.code)) {
                this._spawnFailed = true;
            }
            this.emit('error', err);
        });
        this.process.on('close', (code, signal) => {
            console.log(`[${this.name}] exited code=${code} signal=${signal}`);
            this.process = null;
            this.isConnected = false;
            if (this.rpcProtocol) {
                try { this.rpcProtocol.destroy(); } catch { }
                this.rpcProtocol = null;
            }
            const intentional = this._intentionalStop;
            if (intentional) { this._intentionalStop = false; return; }

            this._crashCount++;
            this.emit('crash', { code, signal, crashes: this._crashCount });
            this._scheduleRestart(code);
        });
        return true;
    }

    /** 守护：指数退避重启，超过 maxRestarts 后放弃并 emit 'give-up' */
    _scheduleRestart(exitCode) {
        if (this._spawnFailed) {
            // 下次显式 start()（服务控制面板里的重启）仍然给机会，只是不再自动重试
            this._spawnFailed = false;
            this.stopServer();
            this.emit('give-up', { attempts: this._restartAttempts, exitCode, reason: 'spawn-failed' });
            return;
        }
        if (!this.autoRestart || this._stopping) {
            // 不再重启就得把命名管道服务关掉，否则它会一直挂在事件循环里：
            // 对主进程是资源泄漏，对 node --test 这种短进程则直接把它拖到不退出。
            this.stopServer();
            return;
        }
        if (this._restartAttempts >= this.maxRestarts) {
            this.stopServer();
            this.emit('give-up', { attempts: this._restartAttempts, exitCode });
            return;
        }
        this._restartAttempts++;
        const delay = Math.min(
            this.restartDelayMs * Math.pow(2, this._restartAttempts - 1),
            this.maxRestartDelayMs,
        );
        this.emit('restarting', { attempt: this._restartAttempts, delay, exitCode });
        this._restartTimer = setTimeout(() => {
            this._restartTimer = null;
            if (this._stopping) return;
            if (!this.pipeServer) this.startServer();
            if (this.start()) this.emit('restarted', { attempt: this._restartAttempts });
        }, delay);
        this._restartTimer.unref?.();
    }

    /**
     * 记下本次停止走了哪条路（第一现场算数，后续兜底动作不得改写）。
     * 有这个字段，测试就能直接断言分支而不必拿墙钟去猜是哪条定时器先动手；
     * 真机上它也是「这个子进程为什么是被杀掉的」的第一句答案。
     * 取值：graceful-exit / method-unsupported / grace-timeout / no-channel。
     */
    _markStopPath(path) {
        if (!this._stopPath) this._stopPath = path;
    }

    /**
     * 经 RPC 通知子进程自行退出（不等响应：子进程回执后马上退出，响应未必能收完）。
     * @returns {boolean} true=已发出通知，调用方等 'exit'；false=没有可用通道，需立即硬杀
     */
    _requestGracefulExit(reason) {
        if (!this.gracefulShutdown || !this.rpcProtocol || !this.isConnected) return false;
        const session = this.rpcProtocol;
        const send = () => {
            if (this.rpcProtocol !== session || !this.rpcProtocol) return;
            try {
                this.rpcProtocol
                    // 第 4 参是毫秒（与 invoke 的 options.timeout 同一口径），直接给满 grace 窗口。
                    // 早前这里误把宽限期当秒传（gracefulShutdownMs/1000），请求在 1~2ms 就被判超时，
                    // 于是一次也走不成「方法不存在」那条短路，只能赌错误帧比定时器先到。
                    .sendRequest(this.shutdownMethod, [reason], undefined, this.gracefulShutdownMs)
                    .then(() => this.emit('gracefulExitRequested', { reason }))
                    .catch((err) => {
                        // 已经结算完的停止不再改写第一现场：子进程自行退出时链路断开也会走到这里
                        if (!this._forceKillNow || !isShutdownUnreachable(err)) return;
                        // 旧版子进程没注册该方法、或链路已碎：不必白等一个 grace 周期，直接转强制结束
                        console.warn(`[${this.name}] ${this.shutdownMethod} 不可能再换来优雅退出，转为强制结束: ${err.message}`);
                        this._markStopPath('method-unsupported');
                        this._forceKillNow();
                    });
            } catch (err) {
                console.error(`[${this.name}] ${this.shutdownMethod} 下发失败:`, err.message);
            }
        };
        // 管道 accept 不等于子进程就绪：它得先 HELLO、再把 __shutdown 注册好。
        // 刚 start 就 stop 时直接发请求会命中 Method not found，白白走一次强杀，
        // 所以先等会话完成鉴权（最多等 min(grace-100, 800)ms，再不行照发不误）。
        if (session._authenticated === false) {
            const deadline = Date.now() + Math.max(100, Math.min(this.gracefulShutdownMs - 100, 800));
            const poll = setInterval(() => {
                if (this.rpcProtocol !== session) { clearInterval(poll); return; }
                if (this.rpcProtocol?._authenticated || Date.now() >= deadline) {
                    clearInterval(poll);
                    send();
                }
            }, 25);
            poll.unref?.();
        } else {
            send();
        }
        return true;
    }

    /**
     * 停止子进程：__shutdown 优雅退出 → SIGTERM → taskkill /T /F 逐层兜底。
     * @param {number} timeout 上一级手段生效后的宽限（也是 SIGTERM 到强制杀门的等待）
     * @param {string} reason 传给子进程 __shutdown 的原因，便于日志定位调用源
     */
    stop(timeout = 2000, reason = 'parent-stop') {
        if (this._stopping) return false;
        if (!this.process) return false;
        this._stopping = true;
        this._intentionalStop = true;
        this._stopPath = null;
        if (this._restartTimer) { clearTimeout(this._restartTimer); this._restartTimer = null; }
        this._restartAttempts = 0;

        const proc = this.process;
        const pid = proc.pid;
        let finished = false;
        // 这些计时器故意不 unref：应用退出时必须负责把子进程带走，
        // 否则 taskkill 还没执行完主进程就退了，会留下占着音频设备/管道的孤儿进程。
        const timers = new Set();
        const later = (fn, ms) => {
            const t = setTimeout(() => { timers.delete(t); fn(); }, ms);
            timers.add(t);
            return t;
        };

        const finish = () => {
            if (finished) return;
            finished = true;
            for (const t of timers) clearTimeout(t);
            timers.clear();
            this._forceKillNow = null;
            // RPC 会话要留着发 __shutdown，只能到这一步才统一清理
            this.cleanupRpcResources();
            this.isConnected = false;
            this._stopping = false;
            this.process = null;
            this.stopServer();
            this.emit('stopped');
        };

        const hardKill = () => {
            if (finished) return;
            try { proc.kill('SIGTERM'); } catch { }
            later(() => {
                if (finished) return;
                if (process.platform === 'win32') {
                    // PyInstaller onefile 是 bootloader 父进程 + 真身子进程，必须 /T 连树杀干净
                    exec(`taskkill /PID "${pid}" /T /F`, (err, stdout, stderr) => {
                        if (err) {
                            console.error(`[${this.name}] taskkill 失败:`, (stderr || err.message || '').trim());
                        } else if (stdout && String(stdout).trim()) {
                            console.log(`[${this.name}] taskkill:`, String(stdout).trim());
                        }
                        finish();
                    });
                } else {
                    try { proc.kill('SIGKILL'); } catch { }
                    later(finish, 500);
                }
            }, Math.max(timeout, 300));
        };
        this._forceKillNow = hardKill;

        proc.once('exit', (code, signal) => {
            console.log(`[${this.name}] 进程已退出 pid=${pid} code=${code} signal=${signal}`);
            this._markStopPath('graceful-exit');
            finish();
        });

        const notified = this._requestGracefulExit(reason);
        if (notified) {
            console.log(`[${this.name}] 已下发 ${this.shutdownMethod}(${reason})，等待子进程优雅退出`);
            later(() => {
                if (finished) return;
                console.warn(`[${this.name}] 子进程 ${this.gracefulShutdownMs}ms 内未退出，转强制结束`);
                this._markStopPath('grace-timeout');
                hardKill();
            }, this.gracefulShutdownMs);
        } else {
            this._markStopPath('no-channel');
            hardKill();
        }

        // 总上限：即使 taskkill 回调没回来也不能把 _stopping 永久卡住
        later(finish, (notified ? this.gracefulShutdownMs : 0) + timeout + 3000);
        return true;
    }

    /**
     * stop() 的异步版：等子进程真正退出（'stopped' 事件）再 resolve。
     * 串行重启/删除服务的场景用这个，避免旧进程还没走就返回、新进程抢注同一资源。
     */
    stopAndWait(timeout = 2000, reason = 'parent-stop') {
        if (!this.process) return Promise.resolve(false);
        if (!this.stop(timeout, reason)) return Promise.resolve(false);
        // 'stopped' 最迟由 stop() 里的总上限计时器触发，这里再加一层保护防止调用方悬挂
        return new Promise((resolve) => {
            const onStopped = () => { clearTimeout(timer); resolve(true); };
            const timer = setTimeout(() => {
                this.off('stopped', onStopped);
                console.warn(`[${this.name}] stopAndWait 超过 ${timeout}ms 未收到 'stopped'`);
                resolve(false);
            }, this.gracefulShutdownMs + timeout + 3500);
            timer.unref?.();
            this.once('stopped', onStopped);
        });
    }

    async restart(stopTimeout = 2000, reason = 'restart') {
        if (this.process) {
            // 等 stopped 事件或超时兜底；无论谁先到都要清掉计时器并摘掉监听，避免重复重启攒下旧监听/悬空定时器
            await new Promise((resolve) => {
                let done = false;
                let timer = null;
                const finish = () => {
                    if (done) return;
                    done = true;
                    if (timer !== null) { clearTimeout(timer); timer = null; }
                    this.off('stopped', finish);
                    resolve();
                };
                this.once('stopped', finish);
                timer = setTimeout(finish, this.gracefulShutdownMs + stopTimeout + 1500);
                timer.unref?.();
                this.stop(stopTimeout, reason);
            });
        }
        if (!this.pipeServer) this.startServer();
        if (!this.start()) return false;
        try {
            await this.waitForConnection();
            return true;
        } catch (e) {
            console.error(`[${this.name}] restart connect failed:`, e.message);
            return false;
        }
    }

    getRpc() { return this.rpcProtocol; }

    getProcessStatus() {
        const status = {
            running: !!this.process,
            pid: this.process?.pid ?? null,
            isConnected: this.isConnected,
            crashes: this._crashCount,
            restarting: !!this._restartTimer,
            restartAttempts: this._restartAttempts,
            authRequired: this.requireAuth,
            gracefulShutdown: this.gracefulShutdown,
            stopPath: this._stopPath,
            clients: this.clients.size,
            primaryClient: this._primaryId,
            acceptedTokens: this.requiredTokens.size,
        };
        if (this.process) {
            status.killed = this.process.killed ?? false;
            if (this.process.exitCode !== null) status.exitCode = this.process.exitCode;
            if (this.process.signalCode !== null) status.signalCode = this.process.signalCode;
        }
        return status;
    }
}

class RpcErrorLocal extends Error {
    constructor(message, code = 'EIPC') {
        super(message);
        this.name = 'RpcError';
        this.code = code;
    }
}
