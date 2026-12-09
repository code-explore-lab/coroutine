#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <chrono>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
using tcp = asio::ip::tcp;

// 进程启动至今的毫秒数，用来观察异步回调的真实先后顺序
static unsigned long long now_ms() {
  using namespace std::chrono;
  static const auto t0 = steady_clock::now();
  return static_cast<unsigned long long>(
      duration_cast<milliseconds>(steady_clock::now() - t0).count());
}

// 把对端地址格式化成 127.0.0.1:54321 这种形式  IP:PORT
static std::string peer_of(tcp::socket &socket) {
  std::error_code ec;
  auto ep = socket.remote_endpoint(ec);
  if (ec) {
    return "<unknown>";
  }
  return ep.address().to_string() + ":" + std::to_string(ep.port());
}

// 收到的字节转成可读形式：不可见字符打成 '.'，过长截断
static std::string preview(const char *data, size_t n, size_t limit = 60) {
  std::string s;
  for (size_t i = 0; i < n && i < limit; i++) {
    unsigned char c = static_cast<unsigned char>(data[i]);
    s += (c >= 32 && c < 127) ? static_cast<char>(c) : '.';
  }
  return s;
}

// 统一日志出口：全程序只在这里碰 std::cout
// 好处：换输出目标（cout→clog/文件）、加时间戳、加锁，都只改这一处
template <typename... Args> static void log(Args &&...args) {
  std::ostringstream os;
  os << '+' << now_ms() << "ms ";
  (os << ... << args); // C++17 折叠表达式，参数按顺序流进 os
  std::cout << os.str() << '\n' << std::flush; // 逐行 flush，kill 也不丢
}
class Session : public std::enable_shared_from_this<Session> {
public:
  Session(tcp::socket socket) : socket_(std::move(socket)) {
    // 对端一断开 remote_endpoint 就查不到了，所以在 socket 还活着时先存下来
    peer_ = peer_of(socket_);
  }
  void start() {
    log("[+] ", peer_, " connected");
    do_read();
  }

private:
  void do_read() {
    auto self = shared_from_this();
    socket_.async_read_some(
        asio::buffer(data_), [self](std::error_code ec, std::size_t len) {
          if (!ec) {
            log("[<] ", self->peer_, " in=", len, " data=\"",
                preview(self->data_.data(), len), "\"");
            self->do_write(len);
          } else {
            log("[-] ", self->peer_, " read closed (ec=", ec.value(), ": ",
                ec.message(), ")");
            // 回调结束 self 释放，Session 析构自动关 socket
          }
        });
  }
  void do_write(std::size_t len) {
    auto self = shared_from_this();
    asio::async_write(socket_, asio::buffer(data_, len),
                      [self, len](std::error_code ec, std::size_t) {
                        if (!ec) {
                          log("[>] ", self->peer_, " out=", len);
                          self->do_read();
                        } else {
                          log("[!] ", self->peer_,
                              " write failed (ec=", ec.value(), ": ",
                              ec.message(), ")");
                        }
                      });
  }
  tcp::socket socket_;
  std::string peer_; // 缓存对端地址，断开后也能打印
  std::array<char, 1024> data_;
};
class Server {
public:
  Server(asio::io_context &io, unsigned short port)
      : acceptor_(io, tcp::endpoint(tcp::v4(), port)) {
    do_accept();
  }

private:
  void do_accept() {
    acceptor_.async_accept([this](std::error_code ec, tcp::socket socket) {
      if (!ec) {
        std::make_shared<Session>(std::move(socket))->start();
      } else {
        log("[!] accept failed (ec=", ec.value(), ": ", ec.message(), ")");
      }
      do_accept();
    });
  }
  tcp::acceptor acceptor_;
};
int main() {
  try {
    asio::io_context io;
    Server srv(io, 8080);
    // 必须在 run() 之前：run() 会一直阻塞
    log("listening on 0.0.0.0:8080");
    io.run();
  } catch (const std::exception &e) {
    log("Fatal: ", e.what());
  }
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
//
// g++ -std=c++17 t2.cpp -o t2.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./t2.exe
//
// 用 clang++ 也行，参数一字不改（已实测：编译通过，echo 回显正常）：
// clang++ -std=c++17 t2.cpp -o t2.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 每个参数为什么需要：
//   -I..\third_party\asio\include 仓库里 vendored 的 standalone Asio 1.39.0（本机没装 Boost）
//   -D_WIN32_WINNT=0x0601         告诉 asio 目标系统至少是 Win7，否则部分 Win32 API 不启用
//   -lws2_32 -lmswsock            MinGW 必须显式链 WinSock；MSVC 有 #pragma comment 会自动链
//   -std=c++17                    用了折叠表达式（log 模板），C++17 起支持
//
// 客户端：go run test.go（或同目录的 test.exe），服务器监听 8080
// ---------------------------------------------------------------------