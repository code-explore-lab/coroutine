#define ASIO_STANDALONE 1
#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

using namespace std::chrono_literals;
using asio::ip::tcp;
using Strand = asio::strand<asio::io_context::executor_type>;
using error_code = std::error_code;

enum class State { Open, Closing, Closed };

enum class CloseReason { idle_timeout, normal, protocol_error, force };

std::string_view reason_str(CloseReason r) {
  switch (r) {
  case CloseReason::idle_timeout:
    return "idle_timeout";
  case CloseReason::normal:
    return "normal";
  case CloseReason::protocol_error:
    return "protocol_error";
  case CloseReason::force:
    return "force";
  }
  return "unknown";
}

// 统一日志出口：cerr 默认无缓冲，进程被 kill 也不丢最后几行。
void log(const std::string &msg) { std::cerr << msg << std::endl; }

// 生产默认值；测试时用 -DPING_MS=200 -DIDLE_MS=700 之类覆盖，不用改代码。
#ifndef PING_MS
#define PING_MS 30000
#endif
#ifndef IDLE_MS
#define IDLE_MS 90000
#endif
#ifndef LINGER_MS
#define LINGER_MS 3000
#endif

struct Session : std::enable_shared_from_this<Session> {
  static constexpr auto kPingInterval = std::chrono::milliseconds(PING_MS);
  static constexpr auto kIdleTimeout = std::chrono::milliseconds(IDLE_MS);
  static constexpr auto kLingerTime = std::chrono::milliseconds(LINGER_MS);

  // strand 只是可拷贝的 handle，存值比存引用安全：引用会让 Session 的
  // 存活期被 Client 绑死，Client 先析构就是悬空引用。
  Strand strand_;
  tcp::socket socket_;
  asio::steady_timer heartbeat_timer_;
  asio::steady_timer linger_timer_;

  State state_{State::Open};
  std::chrono::steady_clock::time_point last_activity_;
  std::deque<std::vector<uint8_t>> write_queue_;
  std::function<void(CloseReason)> on_close_;
  CloseReason close_reason_{CloseReason::normal};
  std::uint64_t bytes_in_{0};
  std::uint64_t bytes_out_{0};

  Session(tcp::socket sock, const Strand &st)
      : strand_(st), socket_(std::move(sock)), heartbeat_timer_(strand_),
        linger_timer_(strand_) {}

  void start() {
    touch();
    arm_heartbeat();
    do_read();
  }

  void touch() { last_activity_ = std::chrono::steady_clock::now(); }

  void arm_heartbeat() {
    heartbeat_timer_.expires_after(kPingInterval);
    heartbeat_timer_.async_wait(asio::bind_executor(
        strand_, [self = shared_from_this()](error_code ec) {
          self->on_heartbeat(ec);
        }));
  }

  void on_heartbeat(error_code ec) {
    if (ec == asio::error::operation_aborted)
      return;
    if (ec) {
      do_force_close(CloseReason::force);
      return;
    }
    if (state_ != State::Open)
      return;

    auto now = std::chrono::steady_clock::now();
    if (now - last_activity_ > kIdleTimeout) {
      do_force_close(CloseReason::idle_timeout);
      return;
    }
    send_ping();
    arm_heartbeat();
  }

  void send_ping() {
    // 这里你可以改成独立心跳队列，避免被业务写阻塞
    std::vector<uint8_t> ping{0x02};
    enqueue_write(std::move(ping));
  }

  void enqueue_write(std::vector<uint8_t> buf) {
    if (state_ == State::Closed)
      return;
    bool idle = write_queue_.empty();
    write_queue_.push_back(std::move(buf));
    if (idle) {
      do_write_next();
    }
  }

  void do_write_next() {
    if (write_queue_.empty()) {
      if (state_ == State::Closing) {
        do_shutdown_send();
      }
      return;
    }
    auto &pkt = write_queue_.front();
    asio::async_write(
        socket_, asio::buffer(pkt),
        asio::bind_executor(
            strand_, [self = shared_from_this()](error_code ec, std::size_t n) {
              self->on_write(ec, n);
            }));
  }

  void on_write(error_code ec, std::size_t n) {
    write_queue_.pop_front();
    bytes_out_ += n;
    if (ec) {
      do_force_close(CloseReason::force);
      return;
    }
    // 这里不 touch()：自己写出去的 ping 不能算"对端还活着"，
    // 否则只要本端还在写，idle_timeout 永远不会触发。
    do_write_next();
  }

  void do_read() {
    auto buf = std::make_shared<std::array<uint8_t, 1024>>();
    socket_.async_read_some(
        asio::buffer(*buf),
        asio::bind_executor(strand_, [self = shared_from_this(),
                                      buf](error_code ec, std::size_t n) {
          self->on_read(ec, n, buf->data());
        }));
  }

  void on_read(error_code ec, std::size_t n, const uint8_t *data) {
    if (state_ == State::Closing && ec == asio::error::eof) {
      do_final_close();
      return;
    }
    if (ec) {
      if (state_ == State::Closing) {
        do_final_close();
      } else {
        do_force_close(CloseReason::force);
      }
      return;
    }

    touch();
    bytes_in_ += n;
    (void)data; // 帧解析入口：data[0..n) 就是本次收到的字节
    // 此处插入你的帧解析：区分 PING/PONG/业务帧
    do_read();
  }

  void graceful_close(CloseReason reason = CloseReason::normal) {
    if (state_ != State::Open)
      return;
    state_ = State::Closing;
    close_reason_ = reason;
    heartbeat_timer_.cancel();

    linger_timer_.expires_after(kLingerTime);
    linger_timer_.async_wait(asio::bind_executor(
        strand_, [self = shared_from_this()](error_code ec) {
          if (!ec && self->state_ != State::Closed) {
            self->do_force_close(CloseReason::force);
          }
        }));

    if (write_queue_.empty()) {
      do_shutdown_send();
    }
  }

  void do_shutdown_send() {
    error_code ec;
    socket_.shutdown(tcp::socket::shutdown_send, ec);
  }

  void do_final_close() {
    state_ = State::Closed;
    linger_timer_.cancel();
    heartbeat_timer_.cancel();
    error_code ec;
    socket_.close(ec);
    if (on_close_)
      on_close_(close_reason_);
  }

  void do_force_close(CloseReason reason) {
    if (state_ == State::Closed)
      return;
    state_ = State::Closed;
    heartbeat_timer_.cancel();
    linger_timer_.cancel();

    error_code ec;
    socket_.cancel(ec);
    socket_.close(ec);

    if (on_close_)
      on_close_(reason);
  }
};

struct Client : std::enable_shared_from_this<Client> {
  static constexpr auto kBaseDelay = 500ms;
  static constexpr auto kMaxDelay = 30s;

  Strand strand_;
  tcp::endpoint ep_;
  asio::steady_timer reconnect_timer_;
  std::shared_ptr<Session> session_;
  std::mt19937 rng_{std::random_device{}()};
  int attempt_{0};
  bool wanted_{true};

  Client(Strand st, tcp::endpoint e)
      : strand_(std::move(st)), ep_(e), reconnect_timer_(strand_) {}

  std::string ep_str() const {
    return ep_.address().to_string() + ":" + std::to_string(ep_.port());
  }

  // 自测/上层调用用：拿到当前会话（可能为空）
  std::shared_ptr<Session> session() const { return session_; }

  void start() {
    asio::post(strand_, [self = shared_from_this()] { self->do_start(); });
  }

  // 任意线程都能调：所有状态只在 strand 上改。
  void stop() {
    asio::post(strand_, [self = shared_from_this()] { self->do_stop(); });
  }

  void do_start() {
    wanted_ = true;
    do_connect();
  }

  void do_stop() {
    wanted_ = false;
    reconnect_timer_.cancel();
    // 先拷一份 shared_ptr：do_force_close 会触发 on_close_ 把 session_ 置空，
    // 直接 session_->do_force_close() 可能在本体销毁后继续执行成员函数。
    if (auto s = session_)
      s->do_force_close(CloseReason::normal);
  }

  void do_connect() {
    auto sock = std::make_shared<tcp::socket>(strand_);
    sock->async_connect(
        ep_, asio::bind_executor(strand_, [self = shared_from_this(),
                                           sock](error_code ec) {
          if (ec) {
            log("connect " + self->ep_str() + " failed: " + ec.message());
            self->schedule_reconnect();
            return;
          }
          self->attempt_ = 0;
          self->session_ =
              std::make_shared<Session>(std::move(*sock), self->strand_);
          log("connected to " + self->ep_str());
          self->session_->on_close_ = [self](CloseReason r) {
            auto s = self->session_;
            if (s) {
              log("closed: " + std::string(reason_str(r)) +
                  " in=" + std::to_string(s->bytes_in_) +
                  "B out=" + std::to_string(s->bytes_out_) + "B");
            } else {
              log("closed: " + std::string(reason_str(r)));
            }
            self->session_.reset();
            if (self->wanted_)
              self->schedule_reconnect();
          };
          self->session_->start();
        }));
  }

  void schedule_reconnect() {
    if (!wanted_)
      return;
    ++attempt_;
    // attempt_=1 时 1s，之后 2s / 4s / 8s …，封顶 kMaxDelay。
    auto shift = std::min(attempt_, 6);
    auto delay = kBaseDelay * (1 << shift);
    if (delay > kMaxDelay)
      delay = kMaxDelay;

    std::uniform_int_distribution<int> jitter(
        0, static_cast<int>(delay.count() / 5));
    delay += std::chrono::milliseconds(jitter(rng_));

    log("reconnect #" + std::to_string(attempt_) + " in " +
        std::to_string(static_cast<long long>(delay.count())) + "ms");

    reconnect_timer_.expires_after(delay);
    reconnect_timer_.async_wait(asio::bind_executor(
        strand_, [self = shared_from_this()](error_code ec) {
          if (ec)
            return;
          self->do_connect();
        }));
  }
};

int main() {
  asio::io_context ioc;
  Strand strand(ioc.get_executor());
  tcp::endpoint ep(asio::ip::make_address("127.0.0.1"), 9000);

  auto cli = std::make_shared<Client>(strand, ep);
  cli->start();

#ifdef AUTO_CLOSE_MS
  // 自测用：连上以后过 AUTO_CLOSE_MS 毫秒主动走优雅关闭，
  // 观察 linger 兜底和关闭原因是否正确（应报 normal 而不是 force）。
  asio::steady_timer close_timer(ioc);
  close_timer.expires_after(std::chrono::milliseconds(AUTO_CLOSE_MS));
  close_timer.async_wait(asio::bind_executor(strand, [cli](error_code ec) {
    if (ec)
      return;
    if (auto s = cli->session())
      s->graceful_close(CloseReason::normal);
  }));
#endif

  ioc.run();
  return 0;
}

// clang-format off
// 编译（在仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行）：
// g++ -std=c++17 -O2 connect.cpp -o connect.exe -Ithird_party/asio/include -DASIO_STANDALONE -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 把心跳/超时压到毫秒级做自测（不用改代码）：
// g++ -std=c++17 -O2 connect.cpp -o connect_fast.exe -DPING_MS=200 -DIDLE_MS=700 -DLINGER_MS=300 -Ithird_party/asio/include -DASIO_STANDALONE -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 自测优雅关闭（连上 600ms 后主动 graceful_close）：
// g++ -std=c++17 -O2 connect.cpp -o connect_graceful.exe -DAUTO_CLOSE_MS=600 -DPING_MS=200 -DIDLE_MS=5000 -DLINGER_MS=300 -Ithird_party/asio/include -DASIO_STANDALONE -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// clang-format on
