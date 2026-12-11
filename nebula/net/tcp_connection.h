#pragma once

#include "nebula/base/noncopyable.h"
#include "nebula/net/buffer.h"
#include "nebula/net/callbacks.h"
#include "nebula/net/socket.h"

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

namespace nebula::net
{

class Channel;
class EventLoop;

class TcpConnection final : public std::enable_shared_from_this<TcpConnection>,
                            private base::Noncopyable
{
public:
    TcpConnection(EventLoop* loop, int socket_fd, std::string name);
    ~TcpConnection();

    [[nodiscard]] EventLoop* Loop() const noexcept
    {
        return loop_;
    }

    [[nodiscard]] const std::string& Name() const noexcept
    {
        return name_;
    }

    [[nodiscard]] bool Connected() const noexcept;

    // Write 只入待发缓冲；Flush 由上层决定批次边界并主动提交。
    void Write(std::string data);
    void Flush();
    void Shutdown();
    void ForceClose();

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

    void SetCloseCallback(CloseCallback cb)
    {
        close_callback_ = std::move(cb);
    }

    // 软水位：待发字节首次越线只通知一次，不丢数据也不断连，要重新收到通知得靠
    // WriteCompleteCallback 把待发量压回线下；它不是上限，上限见下一行
    void SetSoftOutputWatermark(SoftOutputWatermarkCallback cb, std::size_t soft_output_watermark);
    // 硬上限：待发字节越线即丢这一条并断连（保护进程内存），0 表示不限制
    void SetHardOutputLimit(std::size_t limit) noexcept;
    // 输入水位：单次读事件后残留的可读字节仍越线即断连（防对端只发不读），0 表示不限制
    void SetInputBufferLimit(std::size_t limit) noexcept;

    // 业务数据槽：挂一份跟这条连接同生命周期的对象，框架不认识它的类型所以是 void。
    // 谁挂谁取，都在连接自己的 loop 线程上，框架不做跨线程保护。
    void SetContext(std::shared_ptr<void> context);
    [[nodiscard]] std::shared_ptr<void> GetContext() const noexcept;

    // 只能在所属 loop 线程读
    [[nodiscard]] std::size_t PendingOutputBytes() const noexcept;
    [[nodiscard]] std::uint64_t SoftWatermarkCount() const noexcept;
    [[nodiscard]] std::uint64_t OverloadCloseCount() const noexcept;

    void ConnectEstablished();
    void ConnectDestroyed();

private:
    enum class State
    {
        kConnecting,
        kConnected,
        kDisconnecting,
        kDisconnected
    };

    void SetState(State state) noexcept
    {
        state_.store(state);
    }

    void HandleRead();
    void HandleWrite();
    void HandleClose();
    void HandleError();

    void WriteInLoop(std::string data);
    void FlushInLoop();
    void WriteOutputBufferInLoop();

    void ShutdownInLoop();
    void ForceCloseInLoop();
    void NotifySoftWatermark(std::size_t before, std::size_t after);

    EventLoop* loop_;
    const std::string name_;
    std::atomic<State> state_{State::kConnecting};
    Socket socket_;
    std::unique_ptr<Channel> channel_;

    Buffer input_buffer_;
    Buffer output_buffer_;

    ConnectionCallback connection_callback_;
    MessageCallback message_callback_;
    WriteCompleteCallback write_complete_callback_;
    CloseCallback close_callback_;
    SoftOutputWatermarkCallback soft_output_callback_;
    std::shared_ptr<void> context_;                                                             // 业务挂上来的数据，框架只负责跟着连接释放

    std::size_t soft_output_watermark_{0};
    std::size_t hard_output_limit_{0};
    std::size_t input_buffer_limit_{0};
    std::atomic_uint64_t soft_watermark_count_{0};
    std::atomic_uint64_t overload_close_count_{0};
};

}  // namespace nebula::net
