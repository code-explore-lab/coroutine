/*
- 增加 `std::deque<std::shared_ptr<OutPacket>> write_queue_` 作为待发队列；
- 限制单次 `async_write` 最多写出 8192 字节（MAX_WRITE_CHUNK）；
- 标记 `writing_` 布尔：**正在发送时不启动新写**，写完回调再继续消费队列；
- 每片进度用 `off` 记录，而不是每次 erase：vector 头部 erase 是 O(n)，
  1MB 的包切 128 片就要白搬 128MB 数据；
- 本版把 body 上限放宽到 1MB，专门用来观察"一个大包被切成很多片"。
*/
#define ASIO_STANDALONE 1
#include <algorithm>
#include <array>
#include <asio.hpp>
#include <chrono>
#include <cstdint>
#include <ctime>
#include <deque>
#include <iostream>
#include <memory>
#include <string>
#include <vector>

using asio::ip::tcp;

constexpr std::size_t HEAD_LEN = 4;
constexpr std::size_t MAX_WRITE_CHUNK = 8192; // 单次最多发 8KB

// 协议：[4B 大端 body_len][1B type][body_len-1 字节 payload]
// 本版是"大包实验版"，上限放宽到 1MB（Len_type_payload.cpp 是 64KB）
constexpr std::uint32_t MIN_BODY = 1; // body 至少含 1 字节 type
constexpr std::uint32_t MAX_BODY = 1024 * 1024;

// 待发的一帧：data 是完整帧，off 是"已经发出多少字节"
struct OutPacket {
  std::vector<char> data;
  std::size_t off = 0;
  std::size_t chunks = 0; // 这一帧被切成了几片（只用于打日志）
};

class Session : public std::enable_shared_from_this<Session> {
public:
  explicit Session(tcp::socket sock) : sock_(std::move(sock)) {}

  void start() { do_read(); }

  // 上层只负责"给我一整帧"，切多大片、发多少次全部归这一层管
  void send_msg(std::vector<char> pkt) {
    auto p = std::make_shared<OutPacket>();
    p->data = std::move(pkt);
    write_queue_.push_back(std::move(p));
    do_write(); // 正在写的话会被 writing_ 挡掉，由回调接手继续
  }

private:
  void on_error(const std::error_code &ec) {
    if (ec == asio::error::operation_aborted)
      return; // 自己 close 引发的，不算错误
    std::cout << "session [" << this << "] closed: " << ec.message() << " ("
              << ec.value() << ")" << std::endl;
    shutdown_socket();
  }

  // 收摊：清队列 + 复位 writing_ + 关 socket。
  // 不清队列的话，下一次 send_msg 看到"队列非空"就再也不会启动写，
  // 连接还在、消息永远发不出去，而且没有任何报错
  void shutdown_socket() {
    write_queue_.clear();
    writing_ = false;
    std::error_code ignore;
    sock_.close(ignore);
  }

  void do_read() {
    auto self = shared_from_this();
    sock_.async_read_some(
        asio::buffer(buf_), [this, self](std::error_code ec, std::size_t n) {
          if (ec) {
            on_error(ec);
            return;
          }
          in_buf_.insert(in_buf_.end(), buf_.begin(), buf_.begin() + n);
          if (!parse())
            return; // 连接已判死，别再 arm 读
          do_read();
        });
  }

  // 返回 false = 这条连接不能再用了
  bool parse() {
    while (in_buf_.size() >= HEAD_LEN) {
      std::uint32_t body_len =
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in_buf_[0]))
           << 24) |
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in_buf_[1]))
           << 16) |
          (static_cast<std::uint32_t>(static_cast<std::uint8_t>(in_buf_[2]))
           << 8) |
          static_cast<std::uint32_t>(static_cast<std::uint8_t>(in_buf_[3]));

      // 先校验再取值：body_len 为 0 时 in_buf_[HEAD_LEN] 已越界，
      // 后面的 std::string 还会拿到反向区间，抛 length_error 打穿 io.run()
      if (body_len < MIN_BODY || body_len > MAX_BODY) {
        std::cerr << "bad body_len: " << body_len << ", closing" << std::endl;
        // 这里不走 on_error：它会再打一行 "closed: ..."，同一件事记两次
        shutdown_socket();
        return false;
      }

      if (in_buf_.size() < HEAD_LEN + body_len)
        break; // 半包

      std::uint8_t type = static_cast<std::uint8_t>(in_buf_[HEAD_LEN]);
      std::string payload(in_buf_.begin() + HEAD_LEN + 1,
                          in_buf_.begin() + HEAD_LEN + body_len);

      std::string resp_payload;
      if (type == 1) {
        resp_payload = payload;
      } else if (type == 2) {
        auto now = std::chrono::system_clock::to_time_t(
            std::chrono::system_clock::now());
        resp_payload = std::ctime(&now);
        // ctime 自带结尾的 '\n'，去掉免得客户端以为消息没结束
        if (!resp_payload.empty() && resp_payload.back() == '\n')
          resp_payload.pop_back();
      } else {
        resp_payload = "unknown type";
      }

      // 构造回包：4B len + 1B type + payload
      std::vector<char> out;
      std::uint32_t out_body_len =
          static_cast<std::uint32_t>(1 + resp_payload.size());
      out.push_back(static_cast<char>((out_body_len >> 24) & 0xff));
      out.push_back(static_cast<char>((out_body_len >> 16) & 0xff));
      out.push_back(static_cast<char>((out_body_len >> 8) & 0xff));
      out.push_back(static_cast<char>(out_body_len & 0xff));
      out.push_back(static_cast<char>(type));
      out.insert(out.end(), resp_payload.begin(), resp_payload.end());

      send_msg(std::move(out));

      in_buf_.erase(in_buf_.begin(), in_buf_.begin() + HEAD_LEN + body_len);
    }
    return true;
  }

  void do_write() {
    if (writing_ || write_queue_.empty())
      return;
    writing_ = true;

    auto self = shared_from_this();
    // 拿 shared_ptr 而不是引用：buffer 必须活到回调执行完，
    // 用 shared_ptr 把"谁保证它还活着"写在类型里，比靠 deque 的
    // "push_back 不失效引用"这条规则更结实
    auto pkt = write_queue_.front();
    std::size_t remain = pkt->data.size() - pkt->off;
    std::size_t send_sz = std::min(remain, MAX_WRITE_CHUNK);
    ++pkt->chunks;

    const bool is_big = pkt->data.size() > MAX_WRITE_CHUNK;
    if (is_big && (pkt->chunks == 1 || send_sz == remain))
      std::cout << "[chunk #" << pkt->chunks << "] " << pkt->off << ".."
                << (pkt->off + send_sz) << " / " << pkt->data.size()
                << std::endl;

    asio::async_write(
        sock_, asio::buffer(pkt->data.data() + pkt->off, send_sz),
        [this, self, pkt, send_sz,
         is_big](std::error_code ec, std::size_t /*wrote*/) {
          if (ec) {
            // 注意：这里必须先让 writing_ 复位，on_error 里有做
            on_error(ec);
            return;
          }
          pkt->off += send_sz;
          if (pkt->off >= pkt->data.size()) {
            if (is_big)
              std::cout << "[frame] " << pkt->data.size() << " bytes in "
                        << pkt->chunks << " writes" << std::endl;
            write_queue_.pop_front();
          }
          writing_ = false;
          do_write(); // 队列空了会立刻 return
        });
  }

  tcp::socket sock_;
  std::array<char, 2048> buf_{};
  std::vector<char> in_buf_;

  std::deque<std::shared_ptr<OutPacket>> write_queue_;
  bool writing_ = false;
};

class Server : public std::enable_shared_from_this<Server> {
public:
  static std::shared_ptr<Server> create(asio::io_context &io, short port) {
    auto p = std::shared_ptr<Server>(new Server(io, port));
    p->do_accept();
    return p;
  }

private:
  Server(asio::io_context &io, short port)
      : acceptor_(io, tcp::endpoint(tcp::v4(), port)) {}

  void do_accept() {
    auto self = shared_from_this();
    acceptor_.async_accept([this, self](std::error_code ec, tcp::socket sock) {
      if (!ec) {
        std::make_shared<Session>(std::move(sock))->start();
      } else {
        std::cerr << "accept error: " << ec.message() << std::endl;
      }
      do_accept();
    });
  }
  tcp::acceptor acceptor_;
};

// 启动自检：Windows 上多个进程可以同时 bind 同一个端口，
// 结果就是"新启动的这个以为自己起来了，其实连接全被老进程接走"，
// 表现成"改了代码但行为没变 / 日志一行都没有"。
// 这里先主动连一下自己的端口：连得上，就说明已经有人在听了。
static bool port_in_use(short port) {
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
  short port = 8080;
  if (argc > 1)
    port = static_cast<short>(std::stoi(argv[1]));

  if (port_in_use(port)) {
    std::cerr << "port " << port
              << " is ALREADY in use (a stale server is probably still "
                 "running).\n"
                 "refusing to start: otherwise this process looks alive while\n"
                 "another one serves every client, and its logs go elsewhere.\n"
                 "check:  netstat -ano | findstr :"
              << port << "\nkilled by:  taskkill /F /PID <pid>" << std::endl;
    return 1;
  }

  try {
    asio::io_context io;
    auto server = Server::create(io, port); // 接住返回值：生命周期不再靠 lambda 兜
    std::cout << "listening on " << port << ", chunk = " << MAX_WRITE_CHUNK
              << " bytes/write" << std::endl;
    io.run();
  } catch (const std::exception &e) {
    std::cerr << "server: " << e.what() << std::endl;
  }
  return 0;
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
// g++ -std=c++17 do_write_8kb_Limit.cpp -o do_write_8kb_Limit.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./do_write_8kb_Limit.exe          （默认 8080）
// ./do_write_8kb_Limit.exe 8081     （换端口）
//
// 启动会自动探测端口：如果已经有人在听，直接拒绝启动并提示怎么查占用者。
// 这一条是为了防"旧进程还占着 8080，新进程看起来活着但请求都被旧进程接走"。
//
// 协议：每帧 = [4B 大端 body_len N][1B type][N-1 字节 payload]，1 <= N <= 1MB
// 客户端：同目录 do_write_8kb_Limit_client.cpp
//   big            → 发最大合法 payload（1048575），逐字节校验回显
//   big 100000     → 发指定大小的包
// ---------------------------------------------------------------------
