#pragma once

#include "nebula/net/event_loop.h"
#include "nebula/net/tcp_connection.h"
#include "nebula/net/timer_id.h"

#include <atomic>
#include <chrono>
#include <coroutine>
#include <memory>

namespace nebula::net
{

class SleepAwaiter final
{
public:
    SleepAwaiter(EventLoop* loop, std::chrono::milliseconds delay)
        : loop_(loop),
          delay_(delay)
    {
    }

    SleepAwaiter(const SleepAwaiter&) = delete;
    SleepAwaiter& operator=(const SleepAwaiter&) = delete;

    ~SleepAwaiter()
    {
        Cancel();
    }

    bool await_ready() const noexcept
    {
        return delay_.count() <= 0;
    }

    void await_suspend(std::coroutine_handle<> handle)
    {
        loop_->AssertInLoopThread();

        state_ = std::make_shared<State>();
        state_->loop = loop_;
        state_->handle.store(handle, std::memory_order_release);

        const std::weak_ptr<State> weak_state = state_;
        state_->timer = loop_->RunAfter(delay_, [weak_state]
            {
                const auto state = weak_state.lock();
                if (state == nullptr)
                {
                    return;
                }

                EventLoop* loop = state->loop;
                loop->QueueInLoop([state]
                    {
                        if (const std::coroutine_handle<> resumed =
                                state->handle.exchange(nullptr, std::memory_order_acq_rel);
                            resumed != nullptr)
                        {
                            resumed.resume();
                        }
                    });
            });
    }

    void await_resume() noexcept
    {
    }

private:
    struct State
    {
        EventLoop* loop{};
        TimerId timer{};
        std::atomic<std::coroutine_handle<>> handle{};
    };

    void Cancel() noexcept
    {
        if (state_ == nullptr)
        {
            return;
        }

        const std::coroutine_handle<> pending =
            state_->handle.exchange(nullptr, std::memory_order_acq_rel);

        if (pending != nullptr && state_->timer.Valid() && state_->loop->IsInLoopThread())
        {
            state_->loop->CancelTimer(state_->timer);
        }

        state_.reset();
    }

    EventLoop* loop_;
    std::chrono::milliseconds delay_;
    std::shared_ptr<State> state_;
};

[[nodiscard]] inline SleepAwaiter SleepFor(EventLoop* loop,
                                           std::chrono::milliseconds delay)
{
    return SleepAwaiter(loop, delay);
}

class YieldAwaiter final
{
public:
    explicit YieldAwaiter(EventLoop* loop)
        : loop_(loop)
    {
    }

    YieldAwaiter(const YieldAwaiter&) = delete;
    YieldAwaiter& operator=(const YieldAwaiter&) = delete;

    ~YieldAwaiter()
    {
        if (state_ != nullptr)
        {
            state_->handle.exchange(nullptr, std::memory_order_acq_rel);
        }
    }

    bool await_ready() const noexcept
    {
        return false;
    }

    void await_suspend(std::coroutine_handle<> handle)
    {
        loop_->AssertInLoopThread();

        state_ = std::make_shared<State>();
        state_->handle.store(handle, std::memory_order_release);

        const auto state = state_;
        loop_->QueueInLoop([state]
            {
                if (const std::coroutine_handle<> resumed =
                        state->handle.exchange(nullptr, std::memory_order_acq_rel);
                    resumed != nullptr)
                {
                    resumed.resume();
                }
            });
    }

    void await_resume() const noexcept
    {
    }

private:
    struct State
    {
        std::atomic<std::coroutine_handle<>> handle{};
    };

    EventLoop* loop_;
    std::shared_ptr<State> state_;
};

[[nodiscard]] inline YieldAwaiter Yield(EventLoop* loop)
{
    return YieldAwaiter(loop);
}

// 等对端发数据；拿到的 Buffer* 由协程自己拆包并 Retrieve，连接先断则返回 nullptr
class ReadAwaiter final
{
public:
    explicit ReadAwaiter(TcpConnectionPtr conn)
        : conn_(std::move(conn))
    {
    }

    ReadAwaiter(const ReadAwaiter&) = delete;
    ReadAwaiter& operator=(const ReadAwaiter&) = delete;

    ~ReadAwaiter()
    {
        Detach();
    }

    // 缓冲里现成有货就不用挂起，省一次队列调度
    bool await_ready() const noexcept
    {
        return conn_ == nullptr || conn_->PendingInputBytes() > 0;
    }

    void await_suspend(std::coroutine_handle<> handle)
    {
        conn_->Loop()->AssertInLoopThread();

        auto state = std::make_shared<State>();
        state->conn = conn_;
        state->handle.store(handle, std::memory_order_release);
        state_ = state;

        EventLoop* loop = conn_->Loop();
        const std::weak_ptr<State> weak_state = state;

        // 读回调里只记下缓冲就返回，resume 推到下一轮队列：协程体不会再嵌在 epoll 处理里跑
        conn_->SetOneShotReadCallback([weak_state, loop](Buffer* buffer)
            {
                const auto locked = weak_state.lock();
                if (locked == nullptr)
                {
                    return;
                }

                locked->buffer.store(buffer, std::memory_order_release);
                loop->QueueInLoop([locked]
                    {
                        if (const std::coroutine_handle<> resumed =
                                locked->handle.exchange(nullptr, std::memory_order_acq_rel);
                            resumed != nullptr)
                        {
                            resumed.resume();
                        }
                    });
            });
    }

    [[nodiscard]] Buffer* await_resume() const noexcept
    {
        if (conn_ == nullptr)
        {
            return nullptr;
        }

        if (state_ != nullptr)
        {
            if (Buffer* received = state_->buffer.load(std::memory_order_acquire); received != nullptr)
            {
                return received;
            }
        }

        // 没走钩子说明是 ready 命中；缓冲也空就是连接先断了
        return conn_->PendingInputBytes() > 0 ? conn_->GetInputBuffer() : nullptr;
    }

private:
    struct State
    {
        TcpConnectionPtr conn;
        std::atomic<std::coroutine_handle<>> handle{};
        std::atomic<Buffer*> buffer{nullptr};
    };

    // 协程被提前销毁时摘掉钩子，免得到时候 resume 一个已经没了的协程
    void Detach() noexcept
    {
        if (conn_ != nullptr && conn_->Loop()->IsInLoopThread())
        {
            conn_->ClearOneShotReadCallback();
        }

        state_.reset();
    }

    TcpConnectionPtr conn_;
    std::shared_ptr<State> state_;
};

// 等这一批数据从待发缓冲排空；返回 false 表示连接先断了、数据没发全
class WriteAwaiter final
{
public:
    explicit WriteAwaiter(TcpConnectionPtr conn)
        : conn_(std::move(conn))
    {
    }

    WriteAwaiter(const WriteAwaiter&) = delete;
    WriteAwaiter& operator=(const WriteAwaiter&) = delete;

    ~WriteAwaiter()
    {
        Detach();
    }

    // Flush 当场发完的情况在这里命中，不挂起
    bool await_ready() const noexcept
    {
        return conn_ == nullptr || conn_->PendingOutputBytes() == 0;
    }

    void await_suspend(std::coroutine_handle<> handle)
    {
        conn_->Loop()->AssertInLoopThread();

        auto state = std::make_shared<State>();
        state->conn = conn_;
        state->handle.store(handle, std::memory_order_release);
        state_ = state;

        EventLoop* loop = conn_->Loop();
        const std::weak_ptr<State> weak_state = state;

        conn_->SetOneShotWriteCallback([weak_state, loop](bool ok)
            {
                const auto locked = weak_state.lock();
                if (locked == nullptr)
                {
                    return;
                }

                locked->ok.store(ok, std::memory_order_release);
                loop->QueueInLoop([locked]
                    {
                        if (const std::coroutine_handle<> resumed =
                                locked->handle.exchange(nullptr, std::memory_order_acq_rel);
                            resumed != nullptr)
                        {
                            resumed.resume();
                        }
                    });
            });
    }

    [[nodiscard]] bool await_resume() const noexcept
    {
        if (conn_ == nullptr)
        {
            return false;
        }

        if (state_ != nullptr)
        {
            return state_->ok.load(std::memory_order_acquire);
        }

        return conn_->PendingOutputBytes() == 0 && conn_->Connected();
    }

private:
    struct State
    {
        TcpConnectionPtr conn;
        std::atomic<std::coroutine_handle<>> handle{};
        std::atomic<bool> ok{false};
    };

    void Detach() noexcept
    {
        if (conn_ != nullptr && conn_->Loop()->IsInLoopThread())
        {
            conn_->ClearOneShotWriteCallback();
        }

        state_.reset();
    }

    TcpConnectionPtr conn_;
    std::shared_ptr<State> state_;
};

// 挂起等对端发数据；必须在连接所属 loop 线程里 co_await
[[nodiscard]] inline ReadAwaiter AsyncRead(TcpConnectionPtr conn)
{
    return ReadAwaiter(std::move(conn));
}

// 先把数据放进待发缓冲并立刻提交，再等排空；当场发完就不挂起
[[nodiscard]] inline WriteAwaiter AsyncWrite(TcpConnectionPtr conn, std::string data)
{
    if (conn != nullptr)
    {
        conn->Write(std::move(data));
        conn->Flush();
    }

    return WriteAwaiter(std::move(conn));
}

}  // namespace nebula::net
