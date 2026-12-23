// modules/ipc/RpcProtocol.js — 修复版（线格式不变）
// payload 内部结构: type(1) | contentType(1) | uuid(16 raw) | business payload
import { v4 as uuidv4 } from 'uuid';
import { EventEmitter } from 'events';

export { uuidv4 }

const DEFAULT_TIMEOUT = 15000;
const PROTOCOL_VERSION = 1;
// v1.1.2 能力协商：HELLO/HELLO_ACK 里声明，服务端据此决定是否启用心跳（PROTOCOL.md §8.4）
const CAPABILITIES = Object.freeze(['ping', 'binary', 'event']);
const IMPL_NAME = 'node';

export class RpcError extends Error {
    constructor(message, { code = 'RPC_ERROR', remote = false, data = undefined } = {}) {
        super(message);
        this.name = 'RpcError';
        this.code = code;
        this.remote = remote;
        this.data = data;
    }
}

// handler 抛出的非 Error 对象直接 String() 会变成 [object Object]，
// 对端只能看到一句没有信息含量的话；有 message 用 message，有 JSON 形状就交 JSON。
function describeRemoteError(err) {
    if (err == null) return '未知错误';
    if (typeof err === 'string') return err;
    if (typeof err?.message === 'string' && err.message) return err.message;
    if (typeof err === 'object') {
        try {
            const json = JSON.stringify(err);
            if (json && json !== '{}') return json;
        } catch {
            // 循环引用等序列化不了的情形：落到下面的 String
        }
    }
    return String(err);
}

export class RpcProtocol extends EventEmitter {
    /**
     * 在 MessageStream 之上提供 RPC 语义：请求/响应、事件、心跳、HELLO 鉴权与能力协商。
     * 一个 stream 只能配一个 RpcProtocol；构造时立刻挂上流监听，收到 HELLO/REQUEST 会自动处理。
     *
     * @param {import('./MessageStream.js').MessageStream} messageStream 已创建的流实例，必填。
     * @param {Object} [options={}] 以下全部可选，默认值即推荐配置。
     * @param {number} [options.heartbeatIntervalMs=5000] 心跳发送间隔（毫秒）；0 = 关闭心跳。
     *     心跳只在空闲时发，用来发现「静默断连」（进程被杀、管道被拔）这类收不到 EOF 的情况。
     * @param {number} [options.heartbeatTimeoutMs=15000] 超过该时长没收到任何入站消息即判定断链，
     *     结算所有在途请求（code='EHEARTBEAT'）并 destroy 流；调太小会在长任务/GC 停顿时误杀。
     * @param {boolean} [options.heartbeatSkipWhilePending=true] 有在途请求时跳过超时判定。
     *     对端在跑长任务时不一定及时回 PONG，这是正常现象，交给请求级超时兜底更准。
     * @param {string} [options.authToken=null] 客户端凭据。服务端开了鉴权时，不传或传错会在
     *     hello() 阶段被拒（返回 Unauthorized），后续业务请求也一律被拒。
     * @param {string} [options.requiredToken=null] 服务端要求客户端出示的 token（单个）。
     * @param {string[]} [options.requiredTokens] 服务端接受的 token 集合，轮换期间新旧并存；
     *     传入时优先于 requiredToken。
     * @param {string[]} [options.capabilities=['ping','binary','event']] 本端在 HELLO 里声明的能力，
     *     对端据此决定是否启用心跳/二进制/事件。
     * @param {string} [options.implName='node'] 实现名，出现在 HELLO 里，便于对端日志区分是哪个语言端。
     * @param {boolean} [options.heartbeatRequireCapability=false] 严格模式：仅当对端在 HELLO 里
     *     声明了 'ping' 才发心跳，兼容不支持心跳的旧实现。
     *
     * @example 服务端：接受子进程连接并暴露方法
     * const rpc = new RpcProtocol(new MessageStream({ socket }), { requiredToken: token });
     * rpc.registerMethod('add', (a, b) => a + b);          // 同步或 async 均可
     * rpc.on('error', (err) => console.error(err.code));
     *
     * @example 客户端：握手后调用
     * const rpc = new RpcProtocol(stream, { authToken: process.env.IPC_TOKEN });
     * await rpc.hello();                                   // 开鉴权时必须在业务请求前调用
     * const sum = await rpc.sendRequest('add', [1, 2]);    // 15s 默认超时
     * const raw = await rpc.sendRequestBinary('upload', buffer); // 二进制请求体
     */
    constructor(messageStream, options = {}) {
        if (!messageStream) throw new Error('messageStream is undefined');
        super();
        this.messageStream = messageStream;
        this.handlers = {};
        this.pendingRequests = new Map();
        this._destroyed = false;
        this._streamClosed = false;

        // v1.1：心跳与可选 HELLO 握手（PROTOCOL.md §8.1/§8.2）
        this.heartbeatIntervalMs = options.heartbeatIntervalMs ?? 5000;
        this.heartbeatTimeoutMs = options.heartbeatTimeoutMs ?? 15000;
        // 有在途请求时不断链（对端长任务/阻塞期间不回 PONG 属正常），由请求级超时兜底
        this.heartbeatSkipWhilePending = options.heartbeatSkipWhilePending ?? true;
        this.authToken = options.authToken ?? null;
        this.requiredToken = options.requiredToken ?? null;
        // v1.1.2：支持 token 轮换 —— 服务端可同时接受多个 token（旧 token 宽限期）
        this.requiredTokens = new Set(
            options.requiredTokens ?? (this.requiredToken ? [this.requiredToken] : []),
        );
        this._authenticated = this.requiredTokens.size === 0;

        // v1.1.2 能力协商
        this.capabilities = Array.isArray(options.capabilities) ? options.capabilities : CAPABILITIES.slice();
        this.implName = options.implName ?? IMPL_NAME;
        // 严格模式：必须由对端在 HELLO 里声明 "ping" 才发心跳（对旧实现最安全）
        this.heartbeatRequireCapability = options.heartbeatRequireCapability ?? false;
        this.peerCapabilities = null;      // 对端在 HELLO 里声明的能力
        this.serverCapabilities = null;    // 客户端收到 HELLO_ACK 里服务端声明的能力
        this.heartbeatDisabledReason = null;

        this._lastReceived = Date.now();
        this._heartbeatTimer = null;
        if (this.heartbeatIntervalMs > 0) {
            this._heartbeatTimer = setInterval(() => this._heartbeatTick(), this.heartbeatIntervalMs);
            this._heartbeatTimer.unref?.();
        }

        this._onMessage = (buffer) => this.handleMessage(buffer);
        this._onStreamError = (error) => {
            this.handleStreamError(error);
            this._safeEmit('error', error);
        };
        this._onSync = () => this.emit('syncComplete');   // 信息类事件，无监听器不报错
        this._onClose = () => {
            // 流被显式销毁或对端关闭：结算所有在途请求，并停掉心跳，避免残留计时器
            this._streamClosed = true;
            this.handleStreamError(new RpcError('stream closed', { code: 'ECLOSED' }));
            if (this._heartbeatTimer) { clearInterval(this._heartbeatTimer); this._heartbeatTimer = null; }
        };

        this.messageStream.on('message', this._onMessage);
        this.messageStream.on('error', this._onStreamError);
        this.messageStream.on('syncComplete', this._onSync);
        this.messageStream.on('close', this._onClose);
    }

    _safeEmit(event, payload) {
        if (this.listenerCount(event) > 0) this.emit(event, payload);
        else console.error(`[RpcProtocol] unhandled '${event}':`, payload?.code || payload?.message || payload);
    }

    // ========== 协议定义 ==========
    static TYPES = { REQUEST: 0, RESPONSE: 1, EVENT: 2, PING: 3, PONG: 4, HELLO: 5, HELLO_ACK: 6 };
    static CONTENT_TYPES = { TEXT: 0, JSON: 1, BINARY: 2 };

    static serialize(type, contentType, id, data) {
        const header = Buffer.alloc(1 + 1 + 16);
        header.writeUInt8(type, 0);
        header.writeUInt8(contentType, 1);
        const idBuffer = Buffer.from(id.replace(/-/g, ''), 'hex');
        idBuffer.copy(header, 2);

        let payload;
        if (contentType === RpcProtocol.CONTENT_TYPES.TEXT) payload = Buffer.from(data, 'utf8');
        else if (contentType === RpcProtocol.CONTENT_TYPES.JSON) payload = Buffer.from(JSON.stringify(data), 'utf8');
        else if (contentType === RpcProtocol.CONTENT_TYPES.BINARY) payload = Buffer.from(data);
        else throw new Error(`Unsupported content type: ${contentType}`);

        return Buffer.concat([header, payload]);
    }

    static deserialize(buffer) {
        if (!Buffer.isBuffer(buffer) || buffer.length < 18) {
            throw new RpcError(`message too short (${buffer?.length})`, { code: 'EMALFORMED' });
        }
        const type = buffer.readUInt8(0);
        const contentType = buffer.readUInt8(1);
        // ★ 不再用正则格式化 uuid：直接按 8-4-4-4-12 切分，长度固定可控
        const hex = buffer.subarray(2, 18).toString('hex');
        const id = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;

        const payload = buffer.subarray(18);
        let content;
        if (contentType === RpcProtocol.CONTENT_TYPES.TEXT) content = payload.toString('utf8');
        else if (contentType === RpcProtocol.CONTENT_TYPES.JSON) content = JSON.parse(payload.toString('utf8'));
        else if (contentType === RpcProtocol.CONTENT_TYPES.BINARY) content = payload;
        else throw new RpcError(`invalid contentType ${contentType}`, { code: 'EMALFORMED' });

        return { type, contentType, id, content };
    }

    static encodeBinaryRequest(method, params, binaryData) {
        const methodBuffer = Buffer.from(method, 'utf8');
        const methodLength = methodBuffer.length;
        const paramsJson = JSON.stringify(params);
        const paramsBuffer = Buffer.from(paramsJson, 'utf8');
        const paramsLength = paramsBuffer.length;

        const totalLength = 4 + methodLength + 4 + paramsLength + binaryData.length;
        const result = Buffer.alloc(totalLength);
        let offset = 0;
        result.writeUInt32BE(methodLength, offset); offset += 4;
        methodBuffer.copy(result, offset); offset += methodLength;
        result.writeUInt32BE(paramsLength, offset); offset += 4;
        paramsBuffer.copy(result, offset); offset += paramsLength;
        Buffer.from(binaryData).copy(result, offset);
        return result;
    }

    static decodeBinaryRequest(buffer) {
        let offset = 0;
        if (buffer.length < 8) throw new RpcError('binary request too short', { code: 'EMALFORMED' });
        const methodLength = buffer.readUInt32BE(offset); offset += 4;
        if (offset + methodLength + 4 > buffer.length) throw new RpcError('binary request truncated', { code: 'EMALFORMED' });
        const method = buffer.toString('utf8', offset, offset + methodLength); offset += methodLength;
        const paramsLength = buffer.readUInt32BE(offset); offset += 4;
        if (offset + paramsLength > buffer.length) throw new RpcError('binary request params truncated', { code: 'EMALFORMED' });
        const paramsJson = buffer.toString('utf8', offset, offset + paramsLength);
        const params = JSON.parse(paramsJson);
        offset += paramsLength;
        return { method, params, binaryData: buffer.subarray(offset) };
    }

    // ========== 请求处理 ==========
    async handleRequest(id, request) {
        let method, params, args;

        if (Buffer.isBuffer(request)) {
            const decoded = RpcProtocol.decodeBinaryRequest(request);
            method = decoded.method;
            params = decoded.params;
            args = [decoded.binaryData, ...params];
        } else {
            method = request?.method;
            params = request?.params;
            if (Array.isArray(params)) args = [...params];
            else if (params === null || params === undefined) args = [];
            else args = [params];
        }

        const handler = this.handlers?.[method];
        if (!handler) {
            this.sendResponse(id, { error: `Method not found: ${method}` }, RpcProtocol.CONTENT_TYPES.JSON).catch(() => { });
            return;
        }

        try {
            const result = await handler(...args);
            let contentType = RpcProtocol.CONTENT_TYPES.JSON;
            let responseData = result;

            if (result === undefined || result === null) {
                responseData = null;
                contentType = RpcProtocol.CONTENT_TYPES.JSON;
            } else if (typeof result === 'string') {
                contentType = RpcProtocol.CONTENT_TYPES.TEXT;
            } else if (Buffer.isBuffer(result)) {
                contentType = RpcProtocol.CONTENT_TYPES.BINARY;
            }
            await this.sendResponse(id, responseData, contentType);
        } catch (err) {
            await this.sendResponse(id, { error: describeRemoteError(err) }, RpcProtocol.CONTENT_TYPES.JSON).catch(() => { });
        }
    }

    handleMessage(buffer) {
        if (this._destroyed) return;
        this._lastReceived = Date.now();   // 任何入站消息都刷新心跳活动时刻
        let parsed;
        try {
            parsed = RpcProtocol.deserialize(buffer);
        } catch (err) {
            this._safeEmit('error', new RpcError(`failed to deserialize: ${err.message}`, { code: 'EMALFORMED' }));
            // 尽量回一个错误响应，避免对方永久等待
            try {
                if (buffer.length >= 18 && buffer.readUInt8(0) === RpcProtocol.TYPES.REQUEST) {
                    const hex = buffer.subarray(2, 18).toString('hex');
                    const id = `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
                    this.sendResponse(id, { error: 'Invalid request payload' }, RpcProtocol.CONTENT_TYPES.JSON).catch(() => { });
                }
            } catch { }
            return;
        }

        const { type, id, content, contentType } = parsed;

        if (!Object.values(RpcProtocol.TYPES).includes(type) || !Object.values(RpcProtocol.CONTENT_TYPES).includes(contentType)) {
            this._safeEmit('error', new RpcError(`invalid type/contentType ${type}/${contentType}`, { code: 'EMALFORMED' }));
            return;
        }

        if (type === RpcProtocol.TYPES.REQUEST) {
            if (this.requiredTokens.size > 0 && !this._authenticated) {
                // 未鉴权：回错误但不断链（允许随后 hello 重试）；连续 5 次才强制断开
                this._unauthorizedHits = (this._unauthorizedHits || 0) + 1;
                this.sendResponse(id, { error: 'Unauthorized' }, RpcProtocol.CONTENT_TYPES.JSON).catch(() => { });
                if (this._unauthorizedHits >= 5) this.destroy();
                return;
            }
            this._unauthorizedHits = 0;
            this.handleRequest(id, content).catch(err => {
                this._safeEmit('error', new RpcError(`handler failure: ${err.message}`, { code: 'EHANDLER' }));
            });
        } else if (type === RpcProtocol.TYPES.RESPONSE) {
            this.handleResponse(id, content);
        } else if (type === RpcProtocol.TYPES.EVENT) {
            if (this.requiredTokens.size > 0 && !this._authenticated) {
                // 未鉴权事件丢弃。只丢不响是个排查黑洞：子进程若没握手（Python 侧一度只在首次
                // 发业务请求时才惰性 HELLO，而它全程只应答请求、从不主动发），事件会整条静默消失，
                // 上层只能看到「一条也没收到」。每个会话提示一次，不刷日志。
                if (!this._unauthEventWarned) {
                    this._unauthEventWarned = true;
                    console.warn("[RpcProtocol] 收到未握手对端的事件，已丢弃（子进程需先 HELLO 握手）");
                }
                return;
            }
            this.emit('event', { contentType, content });
        } else if (type === RpcProtocol.TYPES.PING) {
            this.sendRaw(RpcProtocol.TYPES.PONG, RpcProtocol.CONTENT_TYPES.TEXT, id, '').catch(() => { });
        } else if (type === RpcProtocol.TYPES.PONG) {
            // 仅刷新 lastReceived，不交付应用层
        } else if (type === RpcProtocol.TYPES.HELLO) {
            this.handleHello(id, content);
        } else if (type === RpcProtocol.TYPES.HELLO_ACK) {
            this.handleHelloAck(id, content);
        }
    }

    // ========== 心跳（§8.1） ==========
    _heartbeatTick() {
        if (this._destroyed || this.heartbeatDisabledReason) return;
        // 能力协商：严格模式下，对端没声明 "ping" 就不做任何心跳探测/超时判定
        if (this.heartbeatRequireCapability && !(this.peerCapabilities || []).includes('ping')) return;
        const silent = Date.now() - this._lastReceived;
        const busy = this.heartbeatSkipWhilePending && this.pendingRequests.size > 0;
        if (!busy && this.heartbeatTimeoutMs > 0 && silent >= this.heartbeatTimeoutMs) {
            const err = new RpcError(`heartbeat timeout: no data for ${silent}ms`, { code: 'EHEARTBEAT' });
            this._rejectAll(err);
            this._safeEmit('error', err);
            this.destroy();
            return;
        }
        if (silent >= this.heartbeatIntervalMs) {
            this.sendRaw(RpcProtocol.TYPES.PING, RpcProtocol.CONTENT_TYPES.TEXT, uuidv4(), '').catch(() => { });
        }
    }

    /** v1.1.2：热轮换 token —— 新 token 立即生效，旧 token 可在宽限期内继续被接受 */
    setRequiredTokens(tokens) {
        this.requiredTokens = new Set(Array.isArray(tokens) ? tokens.filter(Boolean) : []);
        this.requiredToken = [...this.requiredTokens][0] ?? null;
    }

    _disableHeartbeat(reason) {
        if (this.heartbeatDisabledReason) return;
        this.heartbeatDisabledReason = reason;
        if (this._heartbeatTimer) { clearInterval(this._heartbeatTimer); this._heartbeatTimer = null; }
        this.emit('heartbeatDisabled', reason);   // 信息类事件，无监听不报错
    }

    // ========== HELLO 握手（§8.2） + 能力协商（§8.4） ==========
    handleHello(id, content) {
        const version = content?.version;
        let ack, fail = false;
        if (version !== PROTOCOL_VERSION) {
            ack = { error: `unsupported protocol version: ${version}` }; fail = true;
        } else if (this.requiredTokens.size > 0 && !this.requiredTokens.has(content?.token)) {
            ack = { error: 'unauthorized' }; fail = true;
        } else {
            this._authenticated = true;
            // 记录对端能力；对端声明了能力但不支持 PING → 本端不再做心跳，避免误杀
            const caps = Array.isArray(content?.caps) ? content.caps : null;
            this.peerCapabilities = caps;
            if (caps && !caps.includes('ping')) {
                this._disableHeartbeat(`peer ${content?.impl || 'unknown'} declares no "ping" capability`);
            }
            ack = {
                version: PROTOCOL_VERSION, ok: true,
                caps: this.capabilities, impl: this.implName,
            };
        }
        this.sendRaw(RpcProtocol.TYPES.HELLO_ACK, RpcProtocol.CONTENT_TYPES.JSON, id, ack)
            .then(() => { if (fail) this._failAndClose(); })
            .catch(() => { if (fail) this._failAndClose(); });
    }

    /** 握手失败：先让 ack 落到对端，再断开（直接 destroy 会把未刷出的帧丢掉，对端只见 ECLOSED） */
    _failAndClose(delayMs = 300) {
        const timer = setTimeout(() => this.destroy(), delayMs);
        timer.unref?.();
    }

    handleHelloAck(id, content) {
        const pending = this.pendingRequests?.get(id);
        if (!pending) return;
        this.pendingRequests.delete(id);
        if (pending.timer) clearTimeout(pending.timer);
        if (content && typeof content === 'object' && content.error) {
            pending.reject(new RpcError(String(content.error), { code: 'EAUTH', remote: true, data: content.error }));
        } else if (!content || content.version !== PROTOCOL_VERSION) {
            pending.reject(new RpcError(`unsupported protocol version: ${content?.version}`, { code: 'EVERSION', remote: true }));
        } else {
            // 记录服务端能力；服务端不支持 PING → 客户端主动停掉心跳
            const caps = Array.isArray(content.caps) ? content.caps : null;
            this.serverCapabilities = caps;
            if (caps && !caps.includes('ping')) {
                this._disableHeartbeat(`server ${content.impl || 'unknown'} declares no "ping" capability`);
            }
            pending.resolve(content);
        }
    }

    /** 显式握手：启用鉴权时调用方必须先 await hello() 再发业务请求；同时完成能力协商 */
    hello(timeoutMs = DEFAULT_TIMEOUT) {
        const id = uuidv4();
        const payload = { version: PROTOCOL_VERSION, caps: this.capabilities, impl: this.implName };
        if (this.authToken) payload.token = this.authToken;
        return this._sendAndTrack(id, RpcProtocol.TYPES.HELLO, RpcProtocol.CONTENT_TYPES.JSON, payload, timeoutMs, 'hello');
    }

    handleResponse(id, response) {
        const pending = this.pendingRequests?.get(id);
        if (!pending) return;
        this.pendingRequests.delete(id);
        if (pending.timer) clearTimeout(pending.timer);

        if (response && typeof response === 'object' && 'error' in response && response.error) {
            // ★ 统一用 Error 对象，保留远程错误信息
            const message = typeof response.error === 'string' ? response.error : JSON.stringify(response.error);
            pending.reject(new RpcError(message, { code: 'EREMOTE', remote: true, data: response.error }));
        } else {
            pending.resolve(response);
        }
    }

    handleStreamError(error) {
        // 连接级错误：所有在途请求必须结算，否则永久泄漏
        this._rejectAll(new RpcError(`stream error: ${error?.message || error}`, { code: error?.code || 'ESTREAM' }));
    }

    _rejectAll(err) {
        if (!this.pendingRequests) return;
        for (const [, pending] of this.pendingRequests) {
            if (pending.timer) clearTimeout(pending.timer);
            try { pending.reject(err); } catch { }
        }
        this.pendingRequests.clear();
    }

    // ========== 发送 ==========
    sendRaw(type, contentType, id, data) {
        if (this._destroyed) return Promise.reject(new RpcError('RPC Protocol destroyed', { code: 'ECLOSED' }));
        if (this._streamClosed) return Promise.reject(new RpcError('stream closed', { code: 'ECLOSED' }));
        if (!this.messageStream) return Promise.reject(new RpcError('messageStream is not initialized', { code: 'ECLOSED' }));
        const message = RpcProtocol.serialize(type, contentType, id, data);
        return this.messageStream.send(message);
    }

    _track(id, timeoutMs, method) {
        return new Promise((resolve, reject) => {
            if (this._destroyed || !this.pendingRequests) {
                reject(new RpcError('RPC Protocol destroyed', { code: 'ECLOSED' }));
                return;
            }
            if (this._streamClosed) {
                reject(new RpcError('stream closed', { code: 'ECLOSED' }));
                return;
            }
            const pending = {
                resolve: (v) => { if (pending.timer) clearTimeout(pending.timer); resolve(v); },
                reject: (e) => { if (pending.timer) clearTimeout(pending.timer); reject(e); },
                timer: null,
            };
            if (timeoutMs && timeoutMs > 0) {
                pending.timer = setTimeout(() => {
                    if (this.pendingRequests?.delete(id)) {
                        reject(new RpcError(`RPC timeout after ${timeoutMs}ms: ${method}`, { code: 'ETIMEDOUT' }));
                    }
                }, timeoutMs);
                pending.timer.unref?.();
            }
            this.pendingRequests.set(id, pending);
        });
    }

    _sendAndTrack(id, type, contentType, data, timeoutMs, method) {
        if (this._destroyed || !this.pendingRequests) {
            return Promise.reject(new RpcError('RPC Protocol destroyed', { code: 'ECLOSED' }));
        }
        if (this._streamClosed) {
            return Promise.reject(new RpcError('stream closed', { code: 'ECLOSED' }));
        }
        const p = this._track(id, timeoutMs, method);
        Promise.resolve(this.sendRaw(type, contentType, id, data)).catch(err => {
            const pending = this.pendingRequests?.get(id);
            if (pending) {
                this.pendingRequests.delete(id);
                if (pending.timer) clearTimeout(pending.timer);
                pending.reject(new RpcError(`send failed: ${err?.message || err}`, { code: err?.code || 'ESEND' }));
            }
        });
        return p;
    }

    sendRequest(method, params, to = undefined, timeoutMs = DEFAULT_TIMEOUT) {
        const id = uuidv4();
        return this._sendAndTrack(id, RpcProtocol.TYPES.REQUEST, RpcProtocol.CONTENT_TYPES.JSON,
            { method, params, to }, timeoutMs, method);
    }

    // 兼容旧调用：第三个参数若是数字，视为超时（毫秒），而不是业务参数
    sendRequestBinary(method, buffer, ...args) {
        let timeoutMs = DEFAULT_TIMEOUT;
        let extraArgs = args;
        if (args.length === 1 && typeof args[0] === 'number') { timeoutMs = args[0]; extraArgs = []; }
        else if (args.length === 2 && Array.isArray(args[0]) && typeof args[1] === 'number') { extraArgs = args[0]; timeoutMs = args[1]; }
        const args2 = extraArgs;
        const id = uuidv4();
        const binaryRequest = RpcProtocol.encodeBinaryRequest(method, args2, buffer);
        return this._sendAndTrack(id, RpcProtocol.TYPES.REQUEST, RpcProtocol.CONTENT_TYPES.BINARY,
            binaryRequest, timeoutMs, method);
    }

    sendResponse(id, response, contentType = RpcProtocol.CONTENT_TYPES.JSON) {
        return this.sendRaw(RpcProtocol.TYPES.RESPONSE, contentType, id, response);
    }

    onEvent(listener) { this.on('event', listener); }

    registerMethod(name, handler) { this.handlers[name] = handler; }

    sendText(text) { return this.sendRaw(RpcProtocol.TYPES.EVENT, RpcProtocol.CONTENT_TYPES.TEXT, uuidv4(), text); }
    sendBinary(data) { return this.sendRaw(RpcProtocol.TYPES.EVENT, RpcProtocol.CONTENT_TYPES.BINARY, uuidv4(), data); }
    sendJson(data) { return this.sendRaw(RpcProtocol.TYPES.EVENT, RpcProtocol.CONTENT_TYPES.JSON, uuidv4(), data); }

    destroy() {
        if (this._destroyed) return;
        this._destroyed = true;
        if (this._heartbeatTimer) { clearInterval(this._heartbeatTimer); this._heartbeatTimer = null; }
        this._rejectAll(new RpcError('RPC Protocol destroyed', { code: 'ECLOSED' }));
        this.pendingRequests = null;
        try { this.messageStream?.off('message', this._onMessage); } catch { }
        try { this.messageStream?.off('error', this._onStreamError); } catch { }
        try { this.messageStream?.off('syncComplete', this._onSync); } catch { }
        try { this.messageStream?.off('close', this._onClose); } catch { }
        try { this.messageStream?.destroy(); } catch { }
        this.messageStream = null;
        this.handlers = null;
        this.removeAllListeners();
    }
}
