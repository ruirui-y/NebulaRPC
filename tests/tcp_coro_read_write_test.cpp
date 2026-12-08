#include "nebula/coro/task.h"
#include "nebula/net/buffer.h"
#include "nebula/net/coroutine_awaiters.h"
#include "nebula/net/event_loop.h"
#include "nebula/net/tcp_connection.h"
#include "nebula/net/tcp_server.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

namespace
{

constexpr std::uint16_t kPort = 39010;                  // 独占端口，避免与其它用例撞车
constexpr int kRoundCount = 1000;                       // 小包往返轮数
constexpr std::size_t kFrameBytes = 64;                 // 每轮帧长
constexpr std::size_t kBigBytes = 4U * 1024U * 1024U;   // 4MB：故意撑满发送缓冲，逼写侧真的挂起
constexpr int kPollMs = 20;                             // 收尾轮询间隔
constexpr int kWatchdogMs = 10000;                      // 看门狗，防止 ctest 卡死

std::atomic_int g_echo_calls{0};                        // 协程完成的「读到一批、写回一批」次数
std::atomic<std::size_t> g_echo_bytes{0};               // 协程回显的总字节数
std::atomic_bool g_coro_saw_eof{false};                 // 连接先断时协程是否拿到 nullptr 并退出
std::atomic_bool g_client_ok{false};                    // 客户端两条用例是否全过
std::atomic_bool g_client_done{false};                  // 客户端线程是否已经收工

// 一条连接一个协程：读到什么原样写回，对端不发就一直挂着
nebula::coro::DetachedTask EchoLoop(nebula::net::TcpConnectionPtr conn)
{
    while (true)
    {
        nebula::net::Buffer* buffer = co_await nebula::net::AsyncRead(conn);

        // 连接先断：钩子给的是 nullptr
        if (buffer == nullptr)
        {
            g_coro_saw_eof.store(true);
            co_return;
        }

        std::string payload = buffer->RetrieveAllAsString();

        // 空包理论上来不了，真来了就跳过，免得白转一趟
        if (payload.empty())
        {
            continue;
        }

        // 写不出去只可能是连接先断了，不再重试
        if (!co_await nebula::net::AsyncWrite(conn, payload))
        {
            g_coro_saw_eof.store(true);
            co_return;
        }

        g_echo_bytes.fetch_add(payload.size());
        g_echo_calls.fetch_add(1);
    }
}

int ConnectBlocking()
{
    const int fd = ::socket(AF_INET, SOCK_STREAM, 0);

    if (fd < 0)
    {
        return -1;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(kPort);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0)
    {
        ::close(fd);
        return -1;
    }

    // 卡死时别让整条用例无限等：收发都给 5 秒上限，超时按失败走
    timeval timeout{};
    timeout.tv_sec = 5;
    ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
    ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));

    return fd;
}

// 阻塞 socket 上读满指定长度，对端先关或超时都返回 false
bool ReadExact(int fd, char* out, std::size_t need)
{
    std::size_t got = 0;

    while (got < need)
    {
        const ssize_t n = ::recv(fd, out + got, need - got, 0);

        if (n <= 0)
        {
            return false;
        }

        got += static_cast<std::size_t>(n);
    }

    return true;
}

bool WriteAll(int fd, const char* data, std::size_t size)
{
    std::size_t sent = 0;

    while (sent < size)
    {
        const ssize_t n = ::send(fd, data + sent, size - sent, 0);

        if (n <= 0)
        {
            return false;
        }

        sent += static_cast<std::size_t>(n);
    }

    return true;
}

// 小包往返：1000 轮 64 字节，逐轮比对回显内容
bool RunSmallRoundTrip(int fd)
{
    for (int round = 0; round < kRoundCount; ++round)
    {
        std::string frame(kFrameBytes, '\0');
        std::memcpy(frame.data(), &round, sizeof(round));

        for (std::size_t i = sizeof(round); i < kFrameBytes; ++i)
        {
            frame[i] = static_cast<char>('a' + (round + static_cast<int>(i)) % 26);
        }

        if (!WriteAll(fd, frame.data(), frame.size()))
        {
            return false;
        }

        std::string echo(kFrameBytes, '\0');

        if (!ReadExact(fd, echo.data(), echo.size()) || echo != frame)
        {
            return false;
        }
    }

    return true;
}

// 大块往返：收、发各占一个线程，制造「对端发缓冲满、写侧必须挂起再恢复」的局面
bool RunBigRoundTrip(int fd)
{
    std::vector<char> sent(kBigBytes);
    std::vector<char> received(kBigBytes);

    for (std::size_t i = 0; i < kBigBytes; ++i)
    {
        sent[i] = static_cast<char>((i * 31U + 7U) % 251U);
    }

    std::atomic_bool read_ok{false};
    std::thread reader([fd, &received, &read_ok]
        {
            read_ok.store(ReadExact(fd, received.data(), received.size()));
        });

    const bool write_ok = WriteAll(fd, sent.data(), sent.size());
    reader.join();

    return write_ok && read_ok.load() && received == sent;
}

// 客户端整套流程：先小包、再大块，最后关连接让服务端协程走 nullptr 分支
void RunClient()
{
    // 等服务端把监听挂起来，免得 connect 撞在 listen 之前
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    const int small_fd = ConnectBlocking();
    bool ok = small_fd >= 0 && RunSmallRoundTrip(small_fd);

    if (small_fd >= 0)
    {
        ::close(small_fd);
    }

    const int big_fd = ConnectBlocking();
    ok = ok && big_fd >= 0 && RunBigRoundTrip(big_fd);

    if (big_fd >= 0)
    {
        ::close(big_fd);
    }

    g_client_ok.store(ok);
    g_client_done.store(true);
}

}  // namespace

int main()
{
    nebula::net::EventLoop loop;
    nebula::net::TcpServer server(&loop, "127.0.0.1", kPort);

    server.SetConnectionCallback([](const nebula::net::TcpConnectionPtr& conn)
        {
            // 建立和销毁都会进来一次，只在连上那一刻起协程
            if (conn->Connected())
            {
                EchoLoop(conn);
            }
        });

    server.Start(0);

    std::thread client(RunClient);

    // 客户端收工后先停监听，再等连接清空，最后退循环
    auto poll = std::make_shared<std::function<void()>>();
    *poll = [&loop, &server, poll]()
    {
        if (g_client_done.load())
        {
            server.Stop();
            server.CloseAllConnections([&loop]
                {
                    loop.Quit();
                });
            return;
        }

        loop.RunAfter(std::chrono::milliseconds(kPollMs), [poll]
            {
                (*poll)();
            });
    };

    loop.RunAfter(std::chrono::milliseconds(kPollMs), [poll]
        {
            (*poll)();
        });

    loop.RunAfter(std::chrono::milliseconds(kWatchdogMs), [&loop]
        {
            std::cerr << "watchdog fired: client or echo loop stalled\n";
            loop.Quit();
        });

    loop.Loop();
    client.join();

    const bool ok = g_client_ok.load() && g_echo_calls.load() > 0 && g_coro_saw_eof.load();

    if (!ok)
    {
        std::cerr << "coroutine echo failed: client_ok=" << g_client_ok.load()
                  << " echo_calls=" << g_echo_calls.load()
                  << " echo_bytes=" << g_echo_bytes.load()
                  << " saw_eof=" << g_coro_saw_eof.load() << '\n';
        return 1;
    }

    std::cout << "coroutine read/write awaiters passed: calls=" << g_echo_calls.load()
              << " bytes=" << g_echo_bytes.load() << '\n';
    return 0;
}