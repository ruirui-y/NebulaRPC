#pragma once

#include <cstddef>
#include <functional>
#include <memory>

namespace nebula::net
{

class Buffer;
class EventLoop;
class TcpConnection;
using TcpConnectionPtr = std::shared_ptr<TcpConnection>;
using EventLoopInitCallback = std::function<void(EventLoop*)>;  // 每个负责处理连接的 Loop 启动前调用一次

using ConnectionCallback = std::function<void(const TcpConnectionPtr&)>;
using MessageCallback = std::function<void(const TcpConnectionPtr&, Buffer*)>;
using WriteCompleteCallback = std::function<void(const TcpConnectionPtr&)>;
using CloseCallback = std::function<void(const TcpConnectionPtr&)>;
// 第二个参数是越过水位时的待发字节数
using HighWatermarkCallback = std::function<void(const TcpConnectionPtr&, std::size_t)>;

// 协程用的一次性钩子：有数据时给输入缓冲，连接先断时给 nullptr；触发前自动摘除
using OneShotReadCallback = std::function<void(Buffer*)>;
// 协程用的一次性钩子：待发缓冲排空给 true，连接先断给 false；触发前自动摘除
using OneShotWriteCallback = std::function<void(bool)>;

}  // namespace nebula::net
