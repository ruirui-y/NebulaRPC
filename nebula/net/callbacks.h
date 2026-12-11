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
// 第二个参数是刚越过软水位时的待发字节数；软水位只通知，不限制上限
using SoftOutputWatermarkCallback = std::function<void(const TcpConnectionPtr&, std::size_t)>;

}  // namespace nebula::net
