#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <iostream>
#include <memory>
#include <string>

using tcp = asio::ip::tcp;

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

// 连接会话，单独管理一个 client 的读写
// 用共享指针， 可以拿到自己的shared_ptr，保证在异步回调中不会被销毁
class Session : public std::enable_shared_from_this<Session> {
public:
  // tcp::socket是一个TCO连接的句柄
  Session(tcp::socket sock) : socket_(std::move(sock)) {
    // 在 accept 的 handler 里 socket 还是活的，先把对端地址存下来；
    // 等到 do_read/do_write 里对端断开，remote_endpoint 就查不到了
    peer_ = peer_of(socket_);
  }

  void start() {
    std::cout << "[+] " << peer_ << " connected" << std::endl;
    do_read();
  }

private:
  void do_read() {
    //`elf(shared_from_this())` 是**把自己这个 Session 的引用计数
    //+1**，保证异步回调跑起来的时候，`Session` 对象还活着，不会提前析构。
    auto self(shared_from_this());
    // 所有异步操作都要注册到io_context
    //`async_read_some` 只是注册事件，函数立刻返回。
    socket_.async_read_some(asio::buffer(buf_),
                            [this, self](std::error_code ec, std::size_t n) {
                              if (ec) {
                                // EOF / 错误：自动销毁 Session，socket 关闭
                                std::cout << "[-] " << peer_ << " closed (ec="
                                          << ec.value() << ": " << ec.message()
                                          << ")" << std::endl;
                                return;
                              }
                              std::cout << "[<] " << peer_ << " in=" << n
                                        << " data=\"" << preview(buf_, n) << "\""
                                        << std::endl;
                              do_write(n);
                            });
  }

  void do_write(std::size_t len) {
    auto self(shared_from_this());
    asio::async_write(socket_, asio::buffer(buf_, len),
                      [this, self, len](std::error_code ec, std::size_t /*n*/) {
                        if (ec) {
                          std::cout << "[!] " << peer_ << " write failed (ec="
                                    << ec.value() << ": " << ec.message() << ")"
                                    << std::endl;
                          return;
                        }
                        std::cout << "[>] " << peer_ << " out=" << len
                                  << std::endl;
                        do_read(); // 写完继续等下一包
                      });
  }

  tcp::socket socket_;
  std::string peer_; // 缓存对端地址，断开后也能打印
  char buf_[1024];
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
      if (ec) {
        std::cout << "[!] accept failed (ec=" << ec.value() << ": "
                  << ec.message() << ")" << std::endl;
      } else {
        // 新建会话，交给回调管理
        std::make_shared<Session>(std::move(socket))->start();
      }
      // 不管成功失败，继续等下一个连接
      do_accept();
    });
  }

  tcp::acceptor acceptor_;
};

int main() {
  try {
    asio::io_context io;
    Server srv(io, 8080);
    // 注意：这句必须在 run() 之前。run() 会一直阻塞，写在它后面永远执行不到
    std::cout << "listening on 0.0.0.0:8080" << std::endl;
    io.run(); // 事件循环，阻塞在这里跑所有异步回调
  } catch (const std::exception &e) {
    std::cerr << "Exception: " << e.what() << "\n";
  }
  return 0;
}

// 编译（在本目录下）：
// g++ -std=c++17 t1.cpp -o t1.exe -I..\third_party\asio\include
// -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
