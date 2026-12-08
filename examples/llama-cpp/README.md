# 案例：本地大模型（llama.cpp）无端口接入

> 这不是一个"玩具 RPC demo"。它把一个**真实的 C/C++ 计算密集型服务**（llama.cpp 推理）整体接进 IPC 协议：
> 无 TCP、无端口、子进程托管、默认 token 鉴权、流式 token 逐条回传。
> 用来回答一个问题：**这套协议除了能传 RPC，能不能托住一个真正的本地推理服务？** 答案是能。

## 结论先行

| 指标 | 结果 |
|---|---|
| 子进程连接 + HELLO 握手 | **51 ms** |
| 模型加载（Qwen3.5-0.8B Q4_0，2 核 VM） | 0.56 s |
| 生成速度（2 核纯 CPU） | 29.4 tok/s |
| 端口 | **0 个** |
| 传输 | stdio / Unix socket / Windows 命名管道 |
| 协议改造量 | 0 行 —— `MessageStream` / `RpcProtocol` 原样复用 |

覆盖到的协议特性：帧层 CRC32 + 损坏重同步、HELLO 预共享 token 鉴权、能力协商、PING/PONG 心跳、
EVENT 单向流、请求/响应按 UUID 关联、单 slot 串行化、取消。

## 架构

```
Electron 主进程
  │  NativeService（宿主：监听 + 生成 token + 守护 + 重启）
  │     ├─ 监听 /tmp/native_service_*.sock 或 \\.\pipe\native_service_*
  │     └─ spawn  llama-ipc.exe，注入 PIPE_NAME / IPC_TOKEN / IPC_REQUIRE_AUTH
  ▼
llama-ipc（子进程，IPC 客户端）
  │  ipc::MessageStream + ipc::RpcProtocol  ← 就是本仓库 cpp/ 的两个头文件
  │  registerMethod("chat" / "completion" / "cancel" / "health")
  ▼
libllama（llama.cpp，未改动任何一行）
```

**为什么不是给 llama-server 加个管道传输**：llama-server 外层是 httplib（路由、SSE、多端点全绑在一起），
改造它等于重写协议栈，之后每次同步上游都要解冲突。
这里的做法是从零写一个瘦客户端工具，只依赖 `llama.h` 公开 C API —— 上游怎么变都不影响。

## 5 分钟跑通

```bash
# 1) 拉 llama.cpp（固定到已验证的 commit）+ 打补丁 + 编译
cd examples/llama-cpp
./scripts/build.sh              # Windows: .\scripts\build.ps1

# 2) 下模型（约 537 MB）
./scripts/build.sh --model     # 或手动放到 models/Qwen3.5-0.8B-Q4_0.gguf

# 3) 跑案例（纯 Node，无需 GUI，可直接进 CI）
node case.mjs
```

输出：

```
[hub] connected in 51ms
[hub] health { status: 'ok', n_ctx: 2048, ... }
命名管道是一种用于实现异步 I/O 的机制……
[hub] done stop=eog tokens=57
✅ all assertions passed
```

## 三处关键代码

### 1. 子进程反向连接 + 立即握手

`NativeService` 是"宿主监听、子进程连回"，所以 llama-ipc 用 `--connect` 当 IPC 客户端：

```cpp
// 读宿主注入的环境变量，而不是自己监听
if (args.path.empty()) if (const char* e = std::getenv("PIPE_NAME")) args.path = e;
if (args.required_token.empty()) if (const char* e = std::getenv("IPC_TOKEN")) args.required_token = e;

// 作为客户端构造 RpcProtocol：第 4 个参数是 authToken
auto rpc = std::make_shared<ipc::RpcProtocol>(ms, 5000, 15000, args.required_token, std::string());
rpc->hello(15000);   // 必须早于宿主发来的第一个请求
```

### 2. 宿主调用子进程注册的方法

```cpp
rpc->registerMethod("chat", [&](const std::vector<ipc::Json> & args) {
    engine.wait_ready();                    // 模型还没加载完时排队，而不是返回空
    const ipc::Json p = args[0];            // { messages, max_tokens, streamId, ... }
    const GenResult g = engine.generate(...);
    return ipc::Json::object().set("text", ipc::Json::ofStr(g.text));
});
```

宿主侧就是普通调用：

```js
const r = await svc.sendRequest('chat', [{ messages, max_tokens: 128, streamId: 'c1' }]);
```

### 3. 流式 token 通过 EVENT 帧回传

```cpp
ipc::Json ev = ipc::Json::object();
ev.set("event", ipc::Json::ofStr("delta"));
ev.set("streamId", ipc::Json::ofStr(o.stream_id));   // handler 拿不到请求 id，用客户端自带的 streamId 关联
ev.set("text", ipc::Json::ofStr(piece));
rpc->sendJson(ev);
```

```js
svc.on('event', (m) => { if (m.content?.event === 'delta') win.webContents.send('llm:delta', m.content.text); });
```

## 实测过的用例

| 用例 | 结果 |
|---|---|
| `nativeService.js` 原样接入（自动 token、事件回传、`stop()`） | 通过 |
| stdio 传输（直接 spawn，不走 socket） | 通过 |
| Unix socket 传输 | 通过 |
| 生成中 `cancel` | 通过，`stop_reason=cancel` |
| 并发两个 chat | 通过，串行化且每次清 KV 无串扰 |
| 长度 CRC 损坏 → 错误包 → `RESET_CONFIRM` | 通过，重同步后继续服务 |
| 错误 token 握手 | 通过，`EAUTH Unauthorized` |

## Windows 打包（单文件取向）

```bat
cmake -B build -G "Visual Studio 17 2022" -A x64 ^
  -DBUILD_SHARED_LIBS=OFF -DGGML_CUDA=OFF -DGGML_VULKAN=OFF ^
  -DLLAMA_BUILD_SERVER=OFF -DLLAMA_BUILD_EXAMPLES=OFF -DLLAMA_BUILD_TESTS=OFF ^
  -DLLAMA_CURL=OFF -DCMAKE_MSVC_RUNTIME_LIBRARY=MultiThreaded
cmake --build build --config Release --target llama-ipc
dumpbin /dependents build\bin\llama-ipc.exe
```

`BUILD_SHARED_LIBS=OFF` 后不再依赖同目录 `ggml*.dll` / `llama.dll`，只剩系统 DLL。

## 文件清单

```
examples/llama-cpp/
├── README.md                      # 本文
├── case.mjs                       # 无 GUI 的一键验收（CI 可跑）
├── electron/                      # 最小 Electron 接入示例
│   ├── main.js                    # NativeService + ipcMain 桥接
│   ├── preload.js                 # contextBridge 暴露 chat / onDelta
│   ├── renderer.html
│   └── package.json
├── scripts/
│   ├── build.sh                   # 拉代码 + 打补丁 + 编译（Linux/macOS）
│   └── build.ps1                  # 同上（Windows）
└── patches/
    └── 0001-add-llama-ipc.patch   # 加到 llama.cpp 的补丁（固定 commit 已验证）
```

## 注意

- 补丁基于 llama.cpp commit `4f4b5b2`（2026-12）。上游改动频繁，`scripts/build.sh` 会先切到该 commit 再打补丁。
- `llama-ipc` 的 Windows 命名管道分支（监听与 `--connect` 打开管道）在 Linux 环境无法实测，代码已写好并含重试与 `_O_BINARY`，首次上 Windows 请跑 `case.mjs` 确认。
- 单 slot：同一时刻跑一个生成，后续请求排队。0.8B 场景够用；要多路并发开多实例（`NativeService` 的 `maxClients` 管的是 IPC 客户端，不是推理并发）。
