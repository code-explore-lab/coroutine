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
static constexpr std::size_t KReadSomeBufSize = 4096;

enum class ParseState { kHeader, kPayload };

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

  void start() { do_read_some(); }

  // 只在 io_context 线程调用
  void send(std::string payload) {
    auto frame = std::make_shared<std::string>();
    write_u32(*frame, static_cast<std::uint32_t>(payload.size()));
    frame->append(payload);

    bool was_empty = write_queue_.empty();
    write_queue_.push_back(std::move(frame));
    if (was_empty) {
      do_write();
    }
  }

private:
  void on_error(const asio::error_code &ec) {
    // close() 会让挂起的读写立刻以 operation_aborted 完成，
    // 那不是真正的错误，别刷屏
    if (ec == asio::error::operation_aborted) {
      return;
    }
    std::cout << "session [" << this << "] closed: " << ec.message()
              << std::endl;
    socket_.close();
  }

  void on_message(const std::string &msg) {
    std::cout << "recv " << msg.size() << " bytes: "
              << (msg.size() < 64 ? msg : msg.substr(0, 64) + "...")
              << std::endl;
    send(msg);
  }

  // 核心：累积缓冲区 + 状态机解析
  // 返回 false = 这条连接已经废了（比如帧头声明的长度超限），别再继续读了
  bool parse_buffer() {
    while (true) {
      if (state_ == ParseState::kHeader) {
        if (in_buf_.size() < KHeaderSize) {
          break; // 半包，等下一次 read_some
        }
        std::uint32_t len = read_u32(in_buf_.data());
        if (len > KMaxPayload) {
          std::cerr << "payload too large: " << len << std::endl;
          socket_.close();
          return false; // 关键：告诉调用方不要再去 arm 下一次读
        }
        expect_payload_ = len;
        state_ = ParseState::kPayload;
        // 移除已经消费掉的头部
        in_buf_.erase(in_buf_.begin(), in_buf_.begin() + KHeaderSize);
      } else if (state_ == ParseState::kPayload) {
        if (in_buf_.size() < expect_payload_) {
          break;
        }
        // 取出完整 payload
        // 用迭代器构造，而不是 (data(), n)：n == 0 且 buffer 恰好为空时，
        // data() 可能是 nullptr，std::string(nullptr, 0) 是未定义行为
        std::string msg(in_buf_.begin(), in_buf_.begin() + expect_payload_);
        on_message(msg);
        // 消费 payload
        in_buf_.erase(in_buf_.begin(), in_buf_.begin() + expect_payload_);
        state_ = ParseState::kHeader;
        expect_payload_ = 0;
      }
    }
    return true; // 数据不够一帧，正常等下一次读
  }

  void do_read_some() {
    auto self = shared_from_this();
    auto buf = std::make_shared<std::array<char, KReadSomeBufSize>>();
    socket_.async_read_some(asio::buffer(*buf), [self, buf](
                                                    const asio::error_code &ec,
                                                    std::size_t n) {
      if (ec) {
        self->on_error(ec);
        return;
      }
      // 读到的数据追加到累积 buffer
      self->in_buf_.insert(self->in_buf_.end(), buf->data(), buf->data() + n);
      if (!self->parse_buffer()) {
        return; // 解析器说这条连接已经废了，别再 arm 读
      }
      // 继续读下一块
      self->do_read_some();
    });
  }

  void do_write() {
    auto self = shared_from_this();
    auto frame = write_queue_.front();
    asio::async_write(socket_, asio::buffer(*frame),
                      [self, frame](const asio::error_code &ec, std::size_t) {
                        if (ec) {
                          self->on_error(ec);
                          return;
                        }
                        self->write_queue_.pop_front();
                        if (!self->write_queue_.empty()) {
                          self->do_write();
                        }
                      });
  }

  tcp::socket socket_;
  std::vector<char> in_buf_; // 累积缓冲区
  ParseState state_{ParseState::kHeader};
  std::size_t expect_payload_{0};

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
// g++ -std=c++17 echo_server.cpp -o echo_server.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./echo_server.exe
//
// 客户端：client.cpp（交互式，逐行发帧）或 test.go（一次性发一帧）
// 协议：4 字节大端长度 N + N 字节负载，上限 10MB
// ---------------------------------------------------------------------
