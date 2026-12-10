// connect_server.cpp —— 专门用来测 connect.cpp 的测试服务端（9000 端口）。
//
// 三种模式：
//   hold        接了就沉默：不收不关，用来逼客户端触发 idle_timeout
//   pong        收到 0x02 ping 就回 0x03 pong：用来证明心跳链路通、连接不会被判死
//   drop <ms>   每条连接活 ms 毫秒后强制关闭：用来观察客户端的重连与退避曲线
//
// 用法：connect_server.exe hold
//       connect_server.exe pong
//       connect_server.exe drop 400

#include <asio.hpp>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <iostream>
#include <memory>
#include <string>

using asio::ip::tcp;
using error_code = std::error_code;

enum class Mode { Hold, Pong, Drop };

static Mode g_mode = Mode::Hold;
static int g_drop_ms = 500;
static std::chrono::steady_clock::time_point g_t0;

static double now_s() {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - g_t0)
      .count();
}

// 统一日志出口：带秒级相对时间戳，cerr 不缓冲，进程被杀也不丢行。
static void log(const std::string &msg) {
  char ts[40];
  std::snprintf(ts, sizeof ts, "[%7.3fs]", now_s());
  std::cerr << ts << ' ' << msg << std::endl;
}

static std::string peer_of(tcp::socket &socket) {
  error_code ec;
  auto ep = socket.remote_endpoint(ec);
  if (ec)
    return "<unknown>";
  return ep.address().to_string() + ":" + std::to_string(ep.port());
}

struct Conn : std::enable_shared_from_this<Conn> {
  tcp::socket sock_;
  int id_;
  asio::steady_timer drop_timer_;
  std::array<std::uint8_t, 1024> buf_{};
  std::uint64_t in_{0};

  Conn(tcp::socket sock, int id)
      : sock_(std::move(sock)), id_(id), drop_timer_(sock_.get_executor()) {}

  void start() {
    if (g_mode == Mode::Drop)
      arm_drop();
    do_read();
  }

  void arm_drop() {
    drop_timer_.expires_after(std::chrono::milliseconds(g_drop_ms));
    drop_timer_.async_wait([self = shared_from_this()](error_code ec) {
      if (ec)
        return;
      log("conn " + std::to_string(self->id_) + ": test closes it after " +
          std::to_string(g_drop_ms) + "ms");
      error_code ignored;
      self->sock_.close(ignored);
    });
  }

  void do_read() {
    sock_.async_read_some(
        asio::buffer(buf_), [self = shared_from_this()](error_code ec,
                                                        std::size_t n) {
          if (ec) {
            log("conn " + std::to_string(self->id_) + ": gone (" + ec.message() +
                "), received " + std::to_string(self->in_) + "B");
            return;
          }
          self->in_ += n;
          const bool ping = (n == 1 && self->buf_[0] == 0x02);
          log("conn " + std::to_string(self->id_) + ": recv " +
              std::to_string(n) + "B" + (ping ? " <- ping" : ""));
          if (ping && g_mode == Mode::Pong)
            self->send_pong();
          self->do_read();
        });
  }

  void send_pong() {
    auto pkt = std::make_shared<std::array<std::uint8_t, 1>>();
    (*pkt)[0] = 0x03;
    asio::async_write(sock_, asio::buffer(*pkt),
                      [self = shared_from_this(), pkt](error_code ec,
                                                       std::size_t) {
                        if (ec)
                          log("conn " + std::to_string(self->id_) +
                              ": pong failed (" + ec.message() + ")");
                      });
  }
};

struct Server {
  tcp::acceptor acc_;
  int next_id_{1};

  Server(asio::io_context &ioc, unsigned short port)
      : acc_(ioc, tcp::endpoint(tcp::v4(), port)) {}

  void do_accept() {
    acc_.async_accept([this](error_code ec, tcp::socket sock) {
      if (!ec) {
        const int id = next_id_++;
        log("accept #" + std::to_string(id) + " from " + peer_of(sock));
        std::make_shared<Conn>(std::move(sock), id)->start();
      }
      do_accept();
    });
  }
};

// Windows 允许两个进程同时 bind 同一端口，所以先探一下，别静悄悄跑成僵尸。
static bool port_in_use(unsigned short port) {
  asio::io_context ioc;
  tcp::socket probe(ioc);
  error_code ec;
  probe.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port), ec);
  return !ec;
}

int main(int argc, char **argv) {
  g_t0 = std::chrono::steady_clock::now();

  std::string mode = argc > 1 ? argv[1] : "hold";
  if (mode == "drop") {
    g_mode = Mode::Drop;
    if (argc > 2)
      g_drop_ms = std::atoi(argv[2]);
  } else if (mode == "pong") {
    g_mode = Mode::Pong;
  } else {
    mode = "hold";
    g_mode = Mode::Hold;
  }

  constexpr unsigned short kPort = 9000;
  if (port_in_use(kPort)) {
    log("port 9000 is already in use, kill the old process first "
        "(netstat -ano | findstr :9000)");
    return 1;
  }

  asio::io_context ioc;
  Server srv(ioc, kPort);
  log("listening on 9000, mode=" + mode +
      (g_mode == Mode::Drop ? " " + std::to_string(g_drop_ms) + "ms" : ""));
  srv.do_accept();
  ioc.run();
  return 0;
}

// 编译（在仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行）：
// g++ -std=c++17 -O2 -Wall -Wextra connect_server.cpp -o connect_server.exe -Ithird_party/asio/include -DASIO_STANDALONE -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
