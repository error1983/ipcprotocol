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

## Windows 构建（实测）

本机环境：VS2025（18.x）+ 自带 cmake 4.3 / ninja，纯 CPU，无 GPU。

```powershell
.\scripts\build.ps1          # 自动定位 VS、vcvars64、cmake、ninja；产物 llama.cpp\build-cpu\bin\llama-ipc.exe
node win-selftest.mjs stdio         # 或 pipe-server / pipe-connect
```

三个坑，都已在 `scripts/build.ps1` 里规避掉：

1. **生成器**：脚本里的 `-G "Visual Studio 17 2022"` 在只装了 VS2025 的机器上直接失败（miniconda 的 cmake 列表也最高到 2022）。改用 `-G Ninja` + VS 自带 ninja，配置时用 `-S` / `-B` 显式给源目录和构建目录。
2. **min/max 宏**：`main.cpp` 里 `std::min/std::max` 在 MSVC 下会被 `windows.h` 的宏打成 C2589，需要 `#define NOMINMAX`（Linux 不暴露这个问题）。已修。
3. **OpenMP 运行库**：`GGML_OPENMP` 默认开，产出的 exe 会依赖 `VCOMP140.DLL`（要装 VC 运行库）。加 `-DGGML_OPENMP=OFF` 后只剩：

```
KERNEL32.dll
ADVAPI32.dll
```

6.93 MB，真正单文件；性能差异在 0.8B 小模型上可忽略。

### 命名管道必须用重叠 I/O（Windows 上真实踩到的 bug）

首版用同步句柄（`PIPE_ACCESS_DUPLEX` + `ReadFile/WriteFile` 阻塞调用），表现是：**连接成功、请求也收到了，但响应永远发不出去**。
原因是同步句柄上同一时刻只允许一个未完成的 I/O —— 读线程挂在 `ReadFile` 等下一帧，另一个线程的 `WriteFile` 就会被串行化卡死，形成自锁。
修法是句柄加 `FILE_FLAG_OVERLAPPED`，每次读写带独立 `OVERLAPPED` + 事件：

```cpp
CreateNamedPipeW(name, PIPE_ACCESS_DUPLEX | FILE_FLAG_OVERLAPPED, ...);
// 单次 I/O：提交 → ERROR_IO_PENDING 则等事件 → GetOverlappedResult 取结果
// close 时先 CancelIoEx，再 DisconnectNamedPipe，否则会等对端读完
```

`--connect` 一侧的 `CreateFileW` 同样要带 `FILE_FLAG_OVERLAPPED`。

### Windows 实测

| 用例 | 结果 |
|---|---|
| `stdio`（spawn + 手工组帧） | 通过，health 517 ms |
| `--transport pipe`（llama-ipc 当管道服务端） | 通过，health 519 ms |
| `--connect`（连进宿主创建的管道，Node 当服务端） | 通过，health 323 ms |
| chat 生成（Q4_0 / 4 线程 / n_ctx 2048） | 通过，41–55 tokens，`stop=eog` |

`--connect` 这条就是 Electron `nativeService.js` 的形态：宿主监听 + 环境变量 `PIPE_NAME` 注入，代码零改动。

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
- Windows 命名管道两条分支（`--transport pipe` 监听、`--connect` 连入宿主）已在 Windows 实测通过；同步句柄会死锁，必须保留 `FILE_FLAG_OVERLAPPED`，详见上节。
- 单 slot：同一时刻跑一个生成，后续请求排队。0.8B 场景够用；要多路并发开多实例（`NativeService` 的 `maxClients` 管的是 IPC 客户端，不是推理并发）。
