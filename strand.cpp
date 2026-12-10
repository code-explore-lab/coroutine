#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <cstdint>
#include <deque>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <vector>

using asio::ip::tcp;
namespace asio = asio;

static constexpr std::size_t kHeaderSize = 4;
static constexpr std::uint32_t kMaxPayload = 10 * 1024 * 1024;
inline void write_u32(std::string &out, std::uint32_t v) {
  unsigned char buf[4];
  buf[0] = static_cast<unsigned char>((v >> 24) & 0xff);
  buf[1] = static_cast<unsigned char>((v >> 16) & 0xff);
  buf[2] = static_cast<unsigned char>((v >> 8) & 0xff);
  buf[3] = static_cast<unsigned char>(v & 0xff);
  out.append(buf, 4);
}

inline std::uint32_t read_u32(const char *p) {
  const auto *up = reinterpret_cast<const unsigned char *>(p);
  return (static_cast<std::uint32_t>(up[0]) << 24) |
         (static_cast<std::uint32_t>(up[1]) << 16) |
         (static_cast<std::uint32_t>(up[2]) << 8) |
         static_cast<std::uint32_t>(up[3]);
}

class Session : public std::enable_shared_from_this<Session> {
public:
  // ★ 关键：socket 用 strand 构造，后续所有 handler 自动串行
  explicit Session(asio::strand<asio::io_context::executor_type> strand)
      : socket_(strand) {}

  tcp::socket &socket() { return socket_; }

  void start() { do_read_header(); }

  // 可以从任意线程调用
  void send(std::string payload) {
    auto self = shared_from_this();
    asio::post(socket_.get_executor(),
               [self, payload = std::move(payload)]() mutable {
                 self->do_send(std::move(payload));
               });
  }

private:
  void do_read_header() {
    auto self = shared_from_this();
    asio::async_read(socket_, asio::buffer(header_),
                     [self](const system::error_code &ec, std::size_t) {
                       if (ec)
                         return;
                       auto len = read_u32(self->header_.data());
                       if (len > kMaxPayload) {
                         self->socket_.close();
                         return;
                       }
                       self->payload_.resize(len);
                       if (len == 0) {
                         self->on_message(""); // 写入一条空消息，触发回调
                         self->do_read_header();
                       } else {
                         self->do_read_payload();
                       }
                     });
  }

  void do_read_payload() {
    auto self = shared_from_this();
    asio::async_read(socket_, asio::buffer(payload_),
                     [self](const system::error_code &ec, std::size_t) {
                       if (ec)
                         return;
                       self->on_message(std::string(self->payload_.data(),
                                                    self->payload_.size()));
                       self->do_read_header();
                     });
  }

  void on_message(const std::string &msg) {
    send(msg); // echo 回去；send 内部会再 post 一次，但已经在 strand 上，
               // post 到 strand 仍是串行的，安全
  }

  void do_send(std::string payload) {
    auto frame = std::make_shared<std::string>();
    write_u32(*frame, static_cast<std::uint32_t>(payload.size()));
    frame->append(std::move(payload));
    bool was_empty = write_queue_.empty();
    write_queue_.push_back(std::move(frame));
    if (was_empty)
      do_write();
  }

  void do_write() {
    auto self = shared_from_this();
    auto frame = write_queue_.front();
    asio::async_write(socket_, asio::buffer(*frame),
                      [self, frame](const system::error_code &ec, std::size_t) {
                        if (ec)
                          return;
                        self->write_queue_.pop_front();
                        if (!self->write_queue_.empty())
                          self->do_write();
                      });
  }

  tcp::socket socket_;
  std::array<char, kHeaderSize> header_;
  std::vector<char> payload_;
  std::deque<std::shared_ptr<std::string>> write_queue_;
};

class Server {
public:
  Server(asio::io_context &io, unsigned short port) : acceptor_(io) {
    tcp::endpoint ep(asio::ip::address::from_string("127.0.0.1"), port);
    acceptor_.open(ep.protocol());
    acceptor_.set_option(tcp::acceptor::reuse_address(true));
    acceptor_.bind(ep);
    acceptor_.listen();
    do_accept();
  }

private:
  void do_accept() {
    acceptor_.async_accept(
        [this](const system::error_code &ec, tcp::socket socket) {
          if (!ec) {
            // 为新连接创建专属 strand
            auto strand = asio::make_strand(acceptor_.get_executor());
            auto session = std::make_shared<Session>(strand);
            session->socket() = std::move(socket); // 转移已建立的连接
            session->start();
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

    unsigned int n = std::max(2u, std::thread::hardware_concurrency());
    std::cout << "listening on 8080 with " << n << " io threads\n";

    std::vector<std::thread> threads;
    for (unsigned int i = 0; i < n; ++i)
      threads.emplace_back([&io] { io.run(); });
    for (auto &t : threads)
      t.join();
  } catch (std::exception &e) {
    std::cerr << "exception: " << e.what() << "\n";
  }
}