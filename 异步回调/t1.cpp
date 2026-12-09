#include <asio.hpp>
#include <iostream>
#include <memory>

using tcp = asio::ip::tcp;

// 连接会话，单独管理一个 client 的读写
// 用共享指针， 可以拿到自己的shared_ptr，保证在异步回调中不会被销毁
class Session : public std::enable_shared_from_this<Session> {
public:
  Session(tcp::socket sock) : socket_(std::move(sock)) {}

  void start() { do_read(); }

private:
  void do_read() {
    //`elf(shared_from_this())` 是**把自己这个 Session 的引用计数
    //+1**，保证异步回调跑起来的时候，`Session` 对象还活着，不会提前析构。
    auto self(shared_from_this());
    // 所有异步操作都要注册到io_context
    //`async_read_some` 只是注册事件，函数立刻返回。
    socket_.async_read_some(asio::buffer(buf_),
                            [this, self](std ::error_code ec, std::size_t n) {
                              if (!ec) {
                                do_write(n);
                              }
                              // EOF / 错误：自动销毁 Session，socket 关闭
                            });
  }

  void do_write(std::size_t len) {
    auto self(shared_from_this());
    asio::async_write(socket_, asio::buffer(buf_, len),
                      [this, self](std : error_code ec, std::size_t /*n*/) {
                        if (!ec) {
                          do_read(); // 写完继续等下一包
                        }
                      });
  }

  tcp::socket socket_;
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
      if (!ec) {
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
    io.run(); // 事件循环，阻塞在这里跑所有异步回调
  } catch (const std::exception &e) {
    std::cerr << "Exception: " << e.what() << "\n";
  }
  return 0;
}
