# NebulaRPC

Linux / C++20 的 RPC 框架：epoll Reactor + Protobuf 自定义帧 + C++20 协程，从 TCP 字节流一路做到 timeout / cancel / 背压 / 可观测。

**实测 228 万 QPS，P99 1.45 ms，6000 万次请求 0 失败。**
条件：4 条连接 × 每连接 512 在途，128 B payload，loopback，Release 构建。

---

## 性能数据

| 场景 | QPS | P50 | P99 | P999 | 失败 |
|---|---|---|---|---|---|
| 协程 client + 协程 server，4 conn × window 512 | 2,277,705 | 0.75 ms | 1.45 ms | 1.90 ms | 0 |
| 同形态，window 1024（在途 4096） | 3,351,427 | 1.15 ms | 2.04 ms | 2.37 ms | 0 |

测试条件（每次跑都写进 `environment.txt`）：

- server 绑 CPU 0-3，client 绑 CPU 4-7，同一台 8 逻辑核机器，走 loopback
- Release（`-O2`）、GCC 12、总请求 6000 万、payload 128 B、固定在途（closed loop）
- 原始数据：`perf-profiles/timing_wheel_window512_20261028_111418/…/client.csv`（第一行）、`perf-profiles/fixed_inflight_sweep_512_4096.csv`（第二行）

**口径警告**：两行不是同一次运行；loopback + 同机分 CPU，数字只代表"单机闭环上限"，不能拿去和 gRPC / bRPC 的官方 benchmark 直接比。

---

## 已实现

| 层 | 能力 |
|---|---|
| net | epoll Reactor（EventLoop / Channel / Poller / EPollPoller）、eventfd 跨线程唤醒、RunInLoop / QueueInLoop 双缓冲复用容量、readv 读扩展、partial write + EPOLLOUT 续写、Acceptor / TcpServer、EventLoopThread(Pool) 支持每个 IO Loop 的初始化回调与 Loop 独占 context、TcpClient / Connector 指数退避重连（100 ms ×2 封顶 5 s）、TCP keepalive（10 s / 3 s / 3 次） |
| timer | 四级时间轮（1 / 10 / 100 / 1000 ms，每层 10 格），timerfd 1 ms tick，没有 timer 时自动停表，slot 复用 + generation 防止旧 TimerId 误取消 |
| rpc | 自有帧格式（frame_size / meta_size / RpcMeta / payload）、request_id + trace_id、CAS 保证 exactly-once（response / timeout / cancel / disconnect 只允许一条赢）、Deadline / Timeout、Cancel、应用层心跳（3 s 一次，连丢 3 次判死）、优雅关闭（等在途清零，上限 10 s） |
| coroutine | `coro::Task<T>`、`co_await` 直接发 RPC（`RpcAwaiter` / `CoCall` / `RpcResult`）、`CoroutineStub`、`CoroutineService`（handler 返回 `Task<Response>`）、`SleepFor` / `Yield` |
| 背压 | 在途闸门 `SetMaxPendingCalls`、输出软水位（越线通知一次）+ 硬上限（越线 ForceClose）、输入水位（残留越线断连）、可挂降级钩子 |
| 观测 | 结构化日志（request_id / trace_id / outcome / latency_ms / error）、固定桶直方图（1/5/10/50/100/500/1000 ms + 溢出桶）出 P50/P95/P99、周期 QPS 上报 |

测试：`ctest` 下 12 个用例，覆盖编解码、超时、取消竞争、协程链路、重连、背压、时间轮顺序与取消、IO Loop 初始化。

---

## 架构

```text
                        ┌───────────── EventLoopThreadPool ─────────────┐
                        │  IO Loop #1      IO Loop #2      …            │
                        └───────┬──────────────┬────────────────────────┘
                                │              │
client ──▶ Acceptor ──▶ TcpConnection ──▶ RpcServer ──▶ Service / CoroutineService
             (accept)     │  input/output buffer      │
                          ▼                           ▼
                       RpcCodec ──▶ RpcFrame ──▶ dispatch ──▶ Response
                          ▲
client side：RpcChannel ──▶ pending_calls_（request_id → 调用）
                          ├── RpcCall CAS：抢占完成权
                          ├── TimerQueue：timeout 定时器
                          └── coroutine handle：完成后 resume
```

线程模型：一个线程一个 EventLoop，对象归属某个 loop，跨线程只走 `RunInLoop` / `QueueInLoop`，不用 mutex 修补归属问题。

---

## 构建

```bash
sudo apt update
sudo apt install -y cmake ninja-build g++ protobuf-compiler libprotobuf-dev libspdlog-dev

cmake --preset linux-release
cmake --build --preset build-linux-release
ctest --preset test-linux-release
```

另有 `linux-debug` / `linux-asan` / `linux-ubsan` 三套 preset。**只支持 Linux**（`CMakeLists.txt:5-7` 硬性拦截）。

---

## 跑一个 echo

```bash
# 服务端：端口 9000，第二个参数是 IO 线程数
./build/linux-release/bin/nebula_rpc_echo_coroutine_server 9000 4

# 协程客户端
./build/linux-release/bin/nebula_rpc_echo_coroutine_client 127.0.0.1 9000

# 回调客户端（同一套协议，走 RpcClosure 兼容路径）
./build/linux-release/bin/nebula_rpc_echo_client 127.0.0.1 9000
```

## 压测

```bash
./build/linux-release/bin/nebula_rpc_echo_fixed_inflight_client \
    --host 127.0.0.1 --port 9000 \
    --workers 4 --window 512 \
    --requests 60000000 --payload-bytes 128 \
    --csv result.csv
```

`--help` 有全部参数（`--timeout-ms`、`--connect-timeout-ms`、`--max-seconds`、`--warmup-requests` 等）。

---

## 目录

```text
NebulaRPC/
├── nebula/
│   ├── base/        日志、Noncopyable
│   ├── coro/        Task<T> / DetachedTask
│   ├── net/         Reactor、TCP、时间轮、协程 awaiter
│   └── rpc/         codec、channel、server、controller、metrics、协程接口
├── examples/
│   ├── echo/        裸 TCP echo
│   └── rpc_echo/    RPC echo、协程版、压测客户端、可观测性演示
├── tests/           12 个 ctest 用例
├── playground/      单知识点探针（不进 ctest）
└── notes/           实现记录与面试知识点
```

---

## 边界与未做

- 性能数字只覆盖 echo + 小 payload 场景；大 payload、多机、真实业务负载没测
- 内存曲线（heaptrack）没跑；ASan / UBSan preset 齐了但没做过完整回归
- 对照实验只做到 bRPC 火焰图层面，gRPC 对照与完整数据矩阵还没做
- 服务端没有 metrics（超时是客户端概念），trace_id 没有"透传上游"的入口

---

## 文档

- `notes/00_Roadmap.md`：13 节能力地图与每节落地细节
- `notes/README.md`：全部笔记索引
- `notes/knowledge/`：协程、TCP 连接生命周期等通用知识点
