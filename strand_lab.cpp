// strand 实验：多 io 线程下，靠 strand 保证"同一个 Session 的 handler 绝不并发"。
// （strand.cpp 的实验版：原文件保持不动，这里用编译开关切换四个实验）
//
//   实验 1  串行性验证     ：SerialGuard 统计"同时处于同一个 Session 临界区的线程数"
//            -DNO_STRAND   ：去掉 strand 重编，观察报警是否出现
//   实验 2  分层串行       ：Registry::broadcast —— Registry 的 strand 遍历表，
//                           每个 Session::send 再 post 到各自的 strand
//   实验 3  dispatch 实验  ：-DUSE_DISPATCH，send 里改用 asio::dispatch
//   实验 4  跨线程竞争     ：客户端发 "ext N" → 服务器起独立 std::thread 调 N 次 send()
//            -DUNSAFE_SEND ：send() 不 post，直接在调用者线程碰 write_queue_
#define ASIO_STANDALONE 1
#include <array>
#include <asio.hpp>
#include <atomic>
#include <cstdint>
#include <deque>
#include <iostream>
#include <map>
#include <memory>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

using asio::ip::tcp;

static constexpr std::size_t kHeaderSize = 4;
static constexpr std::uint32_t kMaxPayload = 10 * 1024 * 1024;

inline void write_u32(std::string &out, std::uint32_t v) {
  char buf[4];
  buf[0] = static_cast<char>((v >> 24) & 0xff);
  buf[1] = static_cast<char>((v >> 16) & 0xff);
  buf[2] = static_cast<char>((v >> 8) & 0xff);
  buf[3] = static_cast<char>(v & 0xff);
  out.append(buf, 4);
}

inline std::uint32_t read_u32(const char *p) {
  const auto *up = reinterpret_cast<const unsigned char *>(p);
  return (static_cast<std::uint32_t>(up[0]) << 24) |
         (static_cast<std::uint32_t>(up[1]) << 16) |
         (static_cast<std::uint32_t>(up[2]) << 8) |
         static_cast<std::uint32_t>(up[3]);
}

class Registry;

class Session : public std::enable_shared_from_this<Session> {
public:
  // socket 的 executor 决定它所有完成 handler 在哪里、以什么方式被调用。
  // 用 strand 构造 socket，后续 handler 就自动串行。
  explicit Session(tcp::socket socket, std::weak_ptr<Registry> registry,
                   int id)
      : socket_(std::move(socket)), registry_(std::move(registry)), id_(id) {}

  void start();
  int id() const { return id_; }

  // 可以从任意线程调用：io 线程、Registry 的 strand、甚至独立的 std::thread
  void send(std::string payload) {
    auto self = shared_from_this();
#if defined(UNSAFE_SEND)
    // 实验 4 的反面教材：不 post，直接在"调用者所在线程"动 write_queue_
    self->do_send(std::move(payload));
#elif defined(USE_DISPATCH)
    // 实验 3：已经在 strand 里就就地执行，否则排队 —— 少一次入队
    asio::dispatch(socket_.get_executor(),
                   [self, payload = std::move(payload)]() mutable {
                     self->do_send(std::move(payload));
                   });
#else
    asio::post(socket_.get_executor(),
               [self, payload = std::move(payload)]() mutable {
                 self->do_send(std::move(payload));
               });
#endif
  }

private:
  // ---------------- 实验 1：串行性探针（每个 Session 一份计数）----------------
  // active_ = 此刻有多少个线程正在这个 Session 的临界区里。
  // 注意计数必须是"每个 Session 一个"，不能是 static 全局的：
  // 不同 Session 本来就允许并发（这正是多线程 io 的意义），全局计数会误报。
  std::atomic<int> active_{0};

  struct Guard {
    explicit Guard(Session &s) : s_(s) {
      // 同一线程可以嵌套进入（dispatch 就地执行时 on_message 里调 do_send），
      // 用 thread_local 深度区分"重入"和"真的并发"
      if (depth_++ == 0) {
        int now = s_.active_.fetch_add(1) + 1;
        int prev = max_seen_.load();
        while (now > prev && !max_seen_.compare_exchange_weak(prev, now)) {
        }
        if (now != 1) {
          violations_.fetch_add(1);
          if (!reported_.exchange(true))
            std::cerr << "*** STRAND VIOLATION: session " << s_.id_ << " has "
                      << now << " threads inside it at once ***" << std::endl;
        }
      }
    }
    ~Guard() {
      if (--depth_ == 0)
        s_.active_.fetch_sub(1);
    }
    Session &s_;
    inline static std::atomic<int> max_seen_{0};
    inline static std::atomic<int> violations_{0};
    inline static std::atomic<bool> reported_{false};
    static thread_local int depth_;
  };
  friend struct Guard;

public:
  static int max_seen() { return Guard::max_seen_.load(); }
  static bool violated() { return Guard::violations_.load() > 0; }

private:
  void on_error(const std::error_code &ec) {
    if (ec == asio::error::operation_aborted)
      return;
    std::cout << "session " << id_ << " closed: " << ec.message() << " ("
              << ec.value() << ")" << std::endl;
    retire();
    std::error_code ignore;
    socket_.close(ignore);
  }

  // 从 Registry 摘掉自己。Registry 有自己的 strand，所以要 post 过去，
  // 不能直接改它的 map —— "分层串行"：每层只在自己的 strand 上动自己的状态
  // （定义放在 Registry 之后：这里需要它的完整类型）
  void retire();

  // 广播：post 到 Registry 的 strand，由它遍历（定义同样放在 Registry 之后）
  void broadcast_via_registry(const std::string &body);

  void do_read_header() {
    auto self = shared_from_this();
    asio::async_read(socket_, asio::buffer(header_),
                     [self](std::error_code ec, std::size_t) {
                       Guard g(*self);
                       if (ec) {
                         self->on_error(ec);
                         return;
                       }
                       auto len = read_u32(self->header_.data());
                       if (len > kMaxPayload) {
                         std::cerr << "session " << self->id_
                                   << ": payload too large, closing"
                                   << std::endl;
                         self->retire();
                         std::error_code ignore;
                         self->socket_.close(ignore);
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
                     [self](std::error_code ec, std::size_t) {
                       Guard g(*self);
                       if (ec) {
                         self->on_error(ec);
                         return;
                       }
                       self->on_message(std::string(self->payload_.data(),
                                                    self->payload_.size()));
                       self->do_read_header();
                     });
  }

  void on_message(const std::string &msg) {
    if (msg.rfind("ext ", 0) == 0) {
      // 实验 4：起一个完全不受 io_context 管的线程，从外面疯狂调 send()
      int times = 0;
      try {
        times = std::stoi(msg.substr(4));
      } catch (const std::exception &) {
        return;
      }
      if (times < 1 || times > 100000)
        return;
      auto self = shared_from_this();
      std::thread([self, times] {
        for (int i = 0; i < times; ++i)
          self->send("x");
      }).detach();
      return;
    }
    if (msg.rfind("B ", 0) == 0) {
      // 实验 2：Registry 在自己的 strand 上遍历，再逐个投递到 Session 的 strand
      broadcast_via_registry(msg.substr(2));
      return;
    }
    send(msg); // echo：post 到 socket_ 的 executor（即本 Session 的 strand）
  }

  void do_send(std::string payload) {
    Guard g(*this);
    auto frame = std::make_shared<std::string>();
    write_u32(*frame, static_cast<std::uint32_t>(payload.size()));
    frame->append(payload);
    bool was_empty = write_queue_.empty();
    write_queue_.push_back(std::move(frame));
    if (was_empty)
      do_write();
  }

  void do_write() {
    auto self = shared_from_this();
    auto frame = write_queue_.front();
    asio::async_write(socket_, asio::buffer(*frame),
                      [self, frame](std::error_code ec, std::size_t) {
                        Guard g(*self);
                        if (ec) {
                          self->on_error(ec);
                          return;
                        }
                        self->write_queue_.pop_front();
                        if (!self->write_queue_.empty())
                          self->do_write();
                      });
  }

  tcp::socket socket_;
  std::array<char, kHeaderSize> header_{};
  std::vector<char> payload_;
  std::deque<std::shared_ptr<std::string>> write_queue_;
  std::weak_ptr<Registry> registry_; // weak：Registry 持有 Session，反向不能成环
  int id_;
};
thread_local int Session::Guard::depth_ = 0;

// ---------------- 实验 2：Registry + broadcast ----------------
// Registry 的状态（sessions_）只允许在 strand_ 上访问。
// broadcast 路径：调用者线程 → post 到 Registry strand → 遍历 map →
//                Session::send → post 到该 Session 的 strand → do_send。
// 两层 strand 各管各的状态，互不越界。
class Registry : public std::enable_shared_from_this<Registry> {
public:
  using Strand = asio::strand<asio::io_context::executor_type>;

  explicit Registry(asio::io_context &io) : strand_(asio::make_strand(io)) {}
  Strand &strand() { return strand_; }

  // 任意线程可调：先 post 到自己的 strand
  void add(std::shared_ptr<Session> s) {
    auto self = shared_from_this();
    asio::post(strand_, [self, s] { self->sessions_[s->id()] = s; });
  }
  // 只能在 strand_ 上调用
  void remove(int id) { sessions_.erase(id); }
  // 只能在 strand_ 上调用
  void broadcast(const std::string &msg) {
    for (auto &kv : sessions_)
      kv.second->send(msg);
  }

private:
  Strand strand_;
  std::map<int, std::shared_ptr<Session>> sessions_;
};

void Session::start() { do_read_header(); }

void Session::retire() {
  auto reg = registry_.lock();
  if (!reg)
    return;
  auto self = shared_from_this();
  asio::post(reg->strand(), [reg, self] { reg->remove(self->id()); });
}

void Session::broadcast_via_registry(const std::string &body) {
  auto reg = registry_.lock();
  if (!reg)
    return;
  asio::post(reg->strand(), [reg, body] { reg->broadcast(body); });
}

class Server {
public:
  Server(asio::io_context &io, unsigned short port,
         std::shared_ptr<Registry> registry)
      : acceptor_(io), registry_(std::move(registry)) {
    tcp::endpoint ep(tcp::v4(), port);
    acceptor_.open(ep.protocol());
    acceptor_.set_option(tcp::acceptor::reuse_address(true));
    acceptor_.bind(ep);
    acceptor_.listen();
    do_accept();
  }

private:
  void do_accept() {
    auto registry = registry_;
    // 为新连接建专属 strand，让 socket 直接用它构造。
    // 不能"先建普通 socket 再 move 赋值"：move 赋值会把 executor 一起换掉，
    // strand 就悄悄丢了。
    // peer 用 shared_ptr 持有：async_accept(peer&) 要求它是左值，且要活到
    // 完成 handler 执行；handler 是 const 的，只能经由指针把 socket move 走
#if defined(NO_STRAND)
    auto peer = std::make_shared<tcp::socket>(acceptor_.get_executor());
#else
    auto peer = std::make_shared<tcp::socket>(
        asio::make_strand(acceptor_.get_executor()));
#endif
    // 注意两点 asio 的硬性规定：
    //   1) async_accept(peer&, h) 的完成签名是 void(error_code) —— 只有一个参数，
    //      接受到的连接是"原地写进 peer"，不是作为 handler 参数传进来的
    //   2) handler 不能写 mutable：asio 要求它能作为 const 对象被调用
    acceptor_.async_accept(*peer, [this, registry, peer](std::error_code ec) {
      if (!ec) {
        int id = next_id_.fetch_add(1);
        auto session =
            std::make_shared<Session>(std::move(*peer), registry, id);
        registry->add(session);
        session->start();
      }
      do_accept();
    });
  }
  tcp::acceptor acceptor_;
  std::shared_ptr<Registry> registry_;
  std::atomic<int> next_id_{1};
};

// 启动自检：Windows 允许多个进程 bind 同一端口，第二个进程"看起来活着"却接不到连接
static bool port_in_use(unsigned short port) {
  try {
    asio::io_context io;
    tcp::socket probe(io);
    probe.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    probe.close();
    return true;
  } catch (const std::exception &) {
    return false;
  }
}

int main(int argc, char **argv) {
  unsigned short port = 8080;
  if (argc > 1)
    port = static_cast<unsigned short>(std::stoi(argv[1]));

  if (port_in_use(port)) {
    std::cerr << "port " << port
              << " is ALREADY in use. check: netstat -ano | findstr :" << port
              << std::endl;
    return 1;
  }

  try {
    asio::io_context io;
    auto registry = std::make_shared<Registry>(io);
    Server server(io, port, registry);

    unsigned int n = std::max(2u, std::thread::hardware_concurrency());
    std::cout << "listening on " << port << " with " << n << " io threads"
              << "  [strand=";
#if defined(NO_STRAND)
    std::cout << "OFF";
#else
    std::cout << "ON";
#endif
#if defined(USE_DISPATCH)
    std::cout << " dispatch";
#endif
#if defined(UNSAFE_SEND)
    std::cout << " UNSAFE_SEND";
#endif
    std::cout << "]" << std::endl;

    std::vector<std::thread> threads;
    threads.reserve(n);
    for (unsigned int i = 0; i < n; ++i)
      threads.emplace_back([&io] { io.run(); });
    for (auto &t : threads)
      t.join();
  } catch (std::exception &e) {
    std::cerr << "exception: " << e.what() << std::endl;
  }
  return 0;
}

// ------------------- 编译与运行（先 cd 到本文件所在目录 = 仓库根）-------------------
// 基础版（strand ON，实验 1/2/4）：
// g++ -std=c++17 strand_lab.cpp -o strand_lab.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./strand_lab.exe
//
// 实验 1 对照组（去掉 strand）：
// g++ -std=c++17 strand_lab.cpp -DNO_STRAND -o strand_lab_no.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 实验 3（dispatch 替换）：
// g++ -std=c++17 strand_lab.cpp -DUSE_DISPATCH -o strand_lab_dispatch.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 实验 4 反面教材（send 不 post；要叠加 NO_STRAND 才真正撞上竞争）：
// g++ -std=c++17 strand_lab.cpp -DNO_STRAND -DUNSAFE_SEND -o strand_lab_unsafe.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 协议：[4B 大端 len][payload]
//   普通消息   → 原样 echo
//   "B xxx"   → 广播 xxx 给所有连接（不回 echo）
//   "ext N"   → 服务器起独立线程调 N 次 send("x")，客户端收到 N 个 "x"
// 客户端：strand_client.cpp
// ---------------------------------------------------------------------------
