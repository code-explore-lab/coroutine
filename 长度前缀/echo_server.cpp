#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

using asio::ip::tcp;

static constexpr std::size_t KHeaderSize = 4;
static constexpr std::size_t KMaxPayload = 10 * 1024 * 1024; // 10MB
inline void write_u32(std::string &out, std::uint32_t v) {
  out.push_back(static_cast<char>(v >> 24));
  out.push_back(static_cast<char>(v >> 16));
  out.push_back(static_cast<char>(v >> 8));
  out.push_back(static_cast<char>(v));
}
inline std::uint32_t read_u32(const char *p) {
  return (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[0])) << 24) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[1])) << 16) |
         (static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[2])) << 8) |
         static_cast<std::uint32_t>(static_cast<std::uint8_t>(p[3]));
}
class Session : public std::enable_shared_from_this<Session> {
public:
  explicit Session(tcp::socket socket) : socket_(std::move(socket)) {}

  void start() { do_read_header(); }

  // 线程不安全：只能在 Session 内部或 io_context 线程调用
  void send(std::string payload) {
    auto frame = std::make_shared<std::string>();
    write_u32(*frame, static_cast<std::uint32_t>(payload.size()));
    frame->append(payload);
    bool was_empty = write_queue_.empty();
    write_queue_.push_back(std::move(frame));
    if (was_empty)
      do_write();
  }

private:
  void on_error(const asio::error_code &ec) {
    std::cout << "session [" << this << "] closed: " << ec.message() << std::endl;
    // 关键：必须显式关掉 socket。
    // 否则写方向出错时，读方向的 async_read 还挂着、还持有 self，
    // Session 不会被析构，这条连接就一直泄漏到对端主动断开为止。
    // close 之后挂起的读会以 operation_aborted 完成，释放最后一个 self。
    socket_.close();
  }

  void on_message(const std::string &msg) {
    // echo 回去
    // 注意用 std::endl：重定向到文件时 cout 是全缓冲，用 "\n" 的话
    // 进程被 Ctrl-C 掉，这些日志一行都留不下来
    std::cout << "recv " << msg.size() << " bytes: "
              << (msg.size() < 64 ? msg : msg.substr(0, 64) + "...")
              << std::endl;
    send(msg);
  }

  // -------- 读: 两次 async_read --------
  void do_read_header() {
    auto self = shared_from_this();
    asio::async_read(socket_, asio::buffer(header_),
                     [self](const std::error_code &ec, std::size_t) {
                       if (ec) {
                         self->on_error(ec);
                         return;
                       }
                       auto len = read_u32(self->header_.data());
                       if (len > KMaxPayload) {
                         std::cerr << "payload too large: " << len << std::endl;
                         self->socket_.close();
                         return;
                       }
                       self->payload_.resize(len);
                       if (len == 0) {
                         self->on_message("");
                         self->do_read_header();
                       } else {
                         self->do_read_payload();
                       }
                     });
  }

  void do_read_payload() {
    auto self = shared_from_this();
    asio::async_read(socket_, asio::buffer(payload_),
                     [self](const std::error_code &ec, std::size_t) {
                       if (ec) {
                         self->on_error(ec);
                         return;
                       }
                       std::string msg(self->payload_.data(),
                                       self->payload_.size());
                       self->on_message(msg);
                       self->do_read_header(); // 接下一帧
                     });
  }

  // -------- 写: 队列 + 串行 --------
  void do_write() {
    auto self = shared_from_this();
    auto frame = write_queue_.front(); // shared_ptr, 保活
    asio::async_write(socket_, asio::buffer(*frame),
                      [self, frame](const asio::error_code &ec, std::size_t) {
                        if (ec) {
                          self->on_error(ec);
                          return;
                        }
                        self->write_queue_.pop_front(); // 完成才 pop
                        if (!self->write_queue_.empty())
                          self->do_write();
                      });
  }

  tcp::socket socket_;
  std::array<char, KHeaderSize> header_;
  std::vector<char> payload_;
  std::deque<std::shared_ptr<std::string>> write_queue_;
};

class Server {
public:
  Server(asio::io_context &io, unsigned short port) : acceptor_(io) {
    tcp::endpoint ep(tcp::v4(), port);
    acceptor_.open(ep.protocol());
    acceptor_.set_option(tcp::acceptor::reuse_address(true));
    acceptor_.bind(ep);
    acceptor_.listen();
    do_accept();
  }

private:
  void do_accept() {
    acceptor_.async_accept(
        [this](const asio::error_code &ec, tcp::socket socket) {
          if (!ec) {
            auto s = std::make_shared<Session>(std::move(socket));
            std::cout << "new session: " << s.get() << std::endl;
            s->start();
          } else {
            std::cerr << "accept error: " << ec.message() << std::endl;
          }
          do_accept();
        });
  }
  tcp::acceptor acceptor_;
};

int main() {
  try {
    asio::io_context io;
    Server server(io, 8080);
    std::cout << "listening on 8080" << std::endl;
    io.run();
  } catch (const std::exception &e) {
    std::cerr << "exception: " << e.what() << std::endl;
  }
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
//
// g++ -std=c++17 echo_server.cpp -o echo_server.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./echo_server.exe
//
// 客户端（同目录，Go）：
// go run test.go
//
// 协议：每帧 = 4 字节大端长度 N + N 字节负载（N 可为 0，上限 10MB）
// ---------------------------------------------------------------------