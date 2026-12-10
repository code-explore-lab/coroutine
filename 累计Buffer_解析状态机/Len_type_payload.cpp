#define ASIO_STANDALONE 1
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
// body = [1 字节 type][payload]，所以 N 至少是 1；上限防住恶意长度
constexpr std::uint32_t MAX_BODY = 64 * 1024;
// 一个合法的 body 至少要有 type 字节，否则下面取 in_buf_[HEAD_LEN] 就越界
constexpr std::uint32_t MIN_BODY = 1;

class Session : public std::enable_shared_from_this<Session> {
public:
  explicit Session(tcp::socket sock) : sock_(std::move(sock)) {}

  void start() { do_read(); }

private:
  void on_error(const std::error_code &ec) {
    if (ec == asio::error::operation_aborted)
      return; // 自己 close 引发的，不算错误
    std::cout << "session [" << this << "] closed: " << ec.message()
              << std::endl;
    sock_.close();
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

  // 返回 false = 这条连接不能再用了（长度非法，已 close）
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

      // 先校验再取值：body_len 为 0 时 in_buf_[HEAD_LEN] 已经越界，
      // 后面的 std::string 还会拿到一个反向区间（begin()+5 > begin()+4），
      // 直接抛 std::length_error 把整个 io.run() 打穿
      if (body_len < MIN_BODY || body_len > MAX_BODY) {
        std::cerr << "bad body_len: " << body_len << ", closing" << std::endl;
        sock_.close();
        return false;
      }

      if (in_buf_.size() < HEAD_LEN + body_len)
        break; // 半包

      // 取出 type + payload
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

      // 构造回包：同样 [4B len][1B type][payload]，回包 type 沿用请求 type
      std::vector<char> out;
      std::uint32_t out_body_len =
          static_cast<std::uint32_t>(1 + resp_payload.size());
      out.push_back(static_cast<char>((out_body_len >> 24) & 0xff));
      out.push_back(static_cast<char>((out_body_len >> 16) & 0xff));
      out.push_back(static_cast<char>((out_body_len >> 8) & 0xff));
      out.push_back(static_cast<char>(out_body_len & 0xff));
      out.push_back(static_cast<char>(type));
      out.insert(out.end(), resp_payload.begin(), resp_payload.end());

      // 关键：不能在这里调同步 asio::write。
      // 那会阻塞整个 io_context 线程（所有连接一起卡住），
      // 而且写失败会抛异常，直接冲出 io.run()，把整个服务器带走
      send_frame(std::move(out));

      // 消费已解析数据
      in_buf_.erase(in_buf_.begin(), in_buf_.begin() + HEAD_LEN + body_len);
    }
    return true;
  }

  // 写队列：任何时刻只允许一个 async_write 在飞
  void send_frame(std::vector<char> frame) {
    bool idle = write_queue_.empty();
    write_queue_.push_back(
        std::make_shared<std::vector<char>>(std::move(frame)));
    if (idle)
      do_write();
  }

  void do_write() {
    auto self = shared_from_this();
    auto frame = write_queue_.front();
    asio::async_write(sock_, asio::buffer(*frame),
                      [self, frame](const std::error_code &ec, std::size_t) {
                        if (ec) {
                          self->on_error(ec);
                          return;
                        }
                        self->write_queue_.pop_front();
                        if (!self->write_queue_.empty())
                          self->do_write();
                      });
  }

  tcp::socket sock_;
  std::array<char, 2048> buf_{};
  std::vector<char> in_buf_;
  std::deque<std::shared_ptr<std::vector<char>>> write_queue_;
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

int main() {
  try {
    asio::io_context io;
    Server::create(io, 8080);
    std::cout << "listening on 8080" << std::endl;
    io.run();
  } catch (const std::exception &e) {
    std::cerr << "server: " << e.what() << std::endl;
  }
  return 0;
}

// ------------------- 编译与运行（先 cd 到本文件所在目录）-------------------
// g++ -std=c++17 Len_type_payload.cpp -o Len_type_payload.exe -I..\third_party\asio\include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./Len_type_payload.exe
//
// 协议：每帧 = 4 字节大端 body 长度 N + 1 字节 type + (N-1) 字节 payload
//   type=1  回显 payload
//   type=2  返回服务器当前时间（ASCII）
//   其他    "unknown type"
//   约束：1 <= N <= 64KB，越界直接断开该连接
// 客户端：同目录 ltp_client.cpp（C++ 版，支持 文本/time/t=N/raw 四种输入）
//         同目录 ltp_client.go（Go 版，只能发 type=1 和 type=2）
// ---------------------------------------------------------------------
