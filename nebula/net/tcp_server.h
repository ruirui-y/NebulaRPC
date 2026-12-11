#pragma once

#include "nebula/base/noncopyable.h"
#include "nebula/net/acceptor.h"
#include "nebula/net/callbacks.h"
#include "nebula/net/event_loop_thread_pool.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

namespace nebula::net
{

class EventLoop;

class TcpServer final : private base::Noncopyable
{
public:
    TcpServer(EventLoop* loop, std::string ip, std::uint16_t port, bool reuse_port = true);
    ~TcpServer();

    void SetConnectionCallback(ConnectionCallback cb)
    {
        connection_callback_ = std::move(cb);
    }
    void SetMessageCallback(MessageCallback cb)
    {
        message_callback_ = std::move(cb);
    }
    void SetWriteCompleteCallback(WriteCompleteCallback cb)
    {
        write_complete_callback_ = std::move(cb);
    }

    // 以下三个配置在 NewConnection 时逐条应用到新建连接
    void SetSoftOutputWatermark(SoftOutputWatermarkCallback cb, std::size_t soft_output_watermark)
    {
        soft_output_callback_ = std::move(cb);
        soft_output_watermark_ = soft_output_watermark;
    }
    void SetHardOutputLimit(std::size_t limit) noexcept
    {
        hard_output_limit_ = limit;
    }
    void SetInputBufferLimit(std::size_t limit) noexcept
    {
        input_buffer_limit_ = limit;
    }

    void SetIoLoopInitCallback(EventLoopInitCallback callback);  // 设置每个处理连接的 Loop 启动前要做的准备工作
    void Start(std::size_t io_thread_count = 0);

    // 停止接受新连接；已在册的连接不动，由 CloseAllConnections 收尾
    void Stop();

    // 逐个 Shutdown（FIN 排在待发缓冲之后），连接全部退场后回调；可在任意线程调用
    void CloseAllConnections(std::function<void()> on_all_closed);

private:
    void StopInLoop();
    void CloseAllConnectionsInLoop(std::function<void()> on_all_closed);
    void CheckAllClosedInLoop();

    void NewConnection(int socket_fd);
    void RemoveConnection(const TcpConnectionPtr& conn);
    void RemoveConnectionInLoop(const TcpConnectionPtr& conn);

    EventLoop* loop_;
    std::unique_ptr<Acceptor> acceptor_;
    std::unique_ptr<EventLoopThreadPool> thread_pool_;
    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    WriteCompleteCallback write_complete_callback_;
    SoftOutputWatermarkCallback soft_output_callback_;
    EventLoopInitCallback io_loop_init_callback_;
    std::size_t soft_output_watermark_{0};
    std::size_t hard_output_limit_{0};
    std::size_t input_buffer_limit_{0};
    bool started_{false};
    bool stopping_{false};
    bool closing_{false};
    std::function<void()> all_closed_callback_;
    std::uint64_t next_connection_id_{1};
    std::unordered_map<std::string, TcpConnectionPtr> connections_;
};

}  // namespace nebula::net
