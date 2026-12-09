// 与 Boost 版只有三处差异：
//   #include <boost/asio.hpp>   -> #include <asio.hpp>（standalone 头文件）
//   boost::asio::...           -> asio::...
//   boost::system::error_code  -> std::error_code
#define ASIO_STANDALONE 1
#include <asio.hpp>

#include <iostream>
#include <string>
using asio::ip::tcp;

// 把对端地址格式化成 127.0.0.1:54321 这种形式
static std::string peer_of(tcp::socket &socket) {
  std::error_code ec;
  auto ep = socket.remote_endpoint(ec);
  if (ec)
    return "<unknown>";
  return ep.address().to_string() + ":" + std::to_string(ep.port());
}

// 收到的字节转成可读形式：不可见字符打成 '.'，过长截断
static std::string preview(const char *data, size_t n, size_t limit = 60) {
  std::string s;
  for (size_t i = 0; i < n && i < limit; ++i) {
    unsigned char c = static_cast<unsigned char>(data[i]);
    s += (c >= 32 && c < 127) ? static_cast<char>(c) : '.';
  }
  if (n > limit)
    s += "...";
  return s;
}

//**Asio（standalone）最简同步阻塞回显（echo）server，带诊断输出**
int main() {
  try {
    // 事件循环
    asio::io_context io;
    // acceptor是接收新连接
    tcp::acceptor acceptor(io, tcp::endpoint(tcp::v4(), 8080));
    std::cout << "listening on 0.0.0.0:8080\n" << std::flush;

    for (;;) {
      // socket是tcp连接
      tcp::socket socket(io);
      acceptor.accept(socket);

      const std::string peer = peer_of(socket);
      std::cout << "[client " << peer << "] connected\n" << std::flush;

      char buf[1024];
      std::error_code err;
      size_t n = socket.read_some(asio::buffer(buf), err);

      size_t sent = 0;
      if (!err) {
        sent = asio::write(socket, asio::buffer(buf, n), err);
      }

      if (err) {
        // 客户端连上就走、或半路断开，都会走到这里（常见是 EOF）
        std::cout << "[client " << peer << "] error: " << err.message() << "\n"
                  << std::flush;
      } else {
        std::cout << "[client " << peer << "] in=" << n << " out=" << sent
                  << " data=\"" << preview(buf, n) << "\"\n"
                  << std::flush;
      }

      socket.close();
    }
  } catch (std::exception &e) {
    std::cerr << e.what() << "\n";
  }
}

// 编译（在本目录下）：
// g++ -std=c++17 t1.cpp -o t1.exe -I..\third_party\asio\include -lws2_32
// -lmswsock
