#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <functional>
#include <iostream>
#include <string>
#include <thread>

using asio::ip::tcp;

int main() {
  asio::io_context io;

  asio::ip::tcp::acceptor acceptor(
      io, asio::ip::tcp::endpoint(asio::ip::tcp::v4(), 8080));

  auto strand = asio::make_strand(io);

  // 用 std::function 让处理函数能继续挂下一次 accept；
  // 原来的写法只 accept 一次，接完就再也不接了。
  std::function<void()> do_accept;
  do_accept = [&] {
    acceptor.async_accept(asio::bind_executor(
        strand, [&](const std::error_code &ec, tcp::socket socket) {
          if (ec) {
            std::cerr << "accept failed: " << ec.message() << '\n';
            return;
          }

          std::error_code pec;
          auto peer = socket.remote_endpoint(pec);
          std::cout << "accepted from "
                    << (pec ? std::string("?") : peer.address().to_string())
                    << "  handler thread=" << std::this_thread::get_id()
                    << "  on_strand="
                    << (strand.running_in_this_thread() ? "yes" : "no")
                    << std::endl; // 用 endl 不用 '\n'：重定向到文件时 cout 是全缓冲

          do_accept(); // 继续等下一条连接
        }));
  };
  do_accept();

  std::thread t1([&] { io.run(); });
  std::thread t2([&] { io.run(); });

  t1.join();
  t2.join();
}

/*
编译命令（在仓库根目录 C:\Users\WK112\syloe1\coroutine 下执行，整行粘贴）：
g++ -std=c++17 -Wall -Wextra bind.cpp -o bind.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock

第 1 行已经 #define ASIO_STANDALONE 1，所以命令行不用再加 -DASIO_STANDALONE；
但 -I 不能省，asio 在仓库的 third_party 里，不在编译器默认搜索路径中。

跑法：先起 bind.exe，再用另一个窗口连 127.0.0.1:8080（可连多次）：
  PowerShell: 1..3 | % { (New-Object Net.Sockets.TcpClient('127.0.0.1',8080)).Close() }
每接一次都会打印 handler 所在线程和 on_strand=yes，说明 handler 确实被 strand 接管。
*/