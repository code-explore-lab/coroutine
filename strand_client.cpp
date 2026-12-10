// strand_lab.cpp 的配套客户端：多连接并发压测，验证 echo 的完整性与顺序。
// 协议：[4B 大端 len][payload]
//   strand_client.exe                      → 4 个连接 × 每个 500 条（echo 模式）
//   strand_client.exe 8 2000 64            → 8 个连接 × 2000 条，payload 64 字节
//   strand_client.exe bc 6 20              → 广播模式：6 个连接，1 个发 20 轮，全部应收到 20 条
//   strand_client.exe ext 2 2000           → 竞争模式：每个连接发 "ext 2000"，应各收到 2000 个 "x"
#define ASIO_STANDALONE 1
#include <asio.hpp>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

using asio::ip::tcp;

static void put_u32(std::string &out, std::uint32_t v) {
  char b[4] = {static_cast<char>((v >> 24) & 0xff), static_cast<char>((v >> 16) & 0xff),
               static_cast<char>((v >> 8) & 0xff), static_cast<char>(v & 0xff)};
  out.append(b, 4);
}

static std::string frame(const std::string &payload) {
  std::string f;
  put_u32(f, static_cast<std::uint32_t>(payload.size()));
  f += payload;
  return f;
}

static std::int64_t now_ms() {
  using namespace std::chrono;
  return duration_cast<milliseconds>(steady_clock::now().time_since_epoch())
      .count();
}

// 读一帧；连接断了抛 system_error（eof / reset）
static std::string read_frame(tcp::socket &s) {
  char hdr[4];
  asio::read(s, asio::buffer(hdr));
  std::uint32_t n = (static_cast<std::uint32_t>(static_cast<unsigned char>(hdr[0])) << 24) |
                    (static_cast<std::uint32_t>(static_cast<unsigned char>(hdr[1])) << 16) |
                    (static_cast<std::uint32_t>(static_cast<unsigned char>(hdr[2])) << 8) |
                    static_cast<std::uint32_t>(static_cast<unsigned char>(hdr[3]));
  std::string body(n, '\0');
  if (n)
    asio::read(s, asio::buffer(&body[0], n));
  return body;
}

struct Result {
  std::size_t expected = 0;
  std::size_t ok = 0;
  std::size_t wrong = 0;
  std::size_t first_bad = 0;
  std::string first_bad_detail;
  bool dropped = false;
  std::string drop_reason;
};

// echo 模式：把 M 帧一次性全部写出去（流水线，不逐条等回包），再按顺序读 M 帧比对。
// 顺序也必须正确：同一条连接上的回包应严格等于发送顺序。
static void echo_worker(unsigned short port, int cid, int msgs, int payload_len,
                        Result &r) {
  try {
    asio::io_context io;
    tcp::socket s(io);
    s.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));

    std::vector<std::string> sent(msgs);
    std::string blob;
    for (int j = 0; j < msgs; ++j) {
      std::string tag = "c" + std::to_string(cid) + "-m" + std::to_string(j);
      sent[j] = tag + std::string(static_cast<std::size_t>(
                                    payload_len > static_cast<int>(tag.size())
                                        ? payload_len - static_cast<int>(tag.size())
                                        : 0),
                                  'a');
      blob += frame(sent[j]);
    }
    asio::write(s, asio::buffer(blob));

    r.expected = static_cast<std::size_t>(msgs);
    for (int j = 0; j < msgs; ++j) {
      std::string got;
      try {
        got = read_frame(s);
      } catch (const std::system_error &e) {
        r.dropped = true;
        r.drop_reason = e.code().message();
        break;
      }
      if (got == sent[j]) {
        ++r.ok;
      } else {
        if (!r.wrong) {
          r.first_bad = static_cast<std::size_t>(j);
          r.first_bad_detail = "len " + std::to_string(got.size());
        }
        ++r.wrong;
      }
    }
    std::error_code ignore;
    s.close(ignore);
  } catch (const std::exception &e) {
    r.dropped = true;
    r.drop_reason = e.what();
  }
}

// 广播模式：C 个连接全部就绪后，0 号发 R 轮 "B msg-k"，每个连接都应收到 R 条且内容正确
static void bc_worker(unsigned short port, int cid, int rounds,
                      std::atomic<int> &ready, int total, Result &r) {
  try {
    asio::io_context io;
    tcp::socket s(io);
    s.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    ++ready;
    while (ready.load() < total)
      std::this_thread::sleep_for(std::chrono::milliseconds(2));

    if (cid == 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(300)); // 等服务端把连接登记进 Registry
      std::string blob;
      for (int k = 0; k < rounds; ++k)
        blob += frame("B msg-" + std::to_string(k));
      asio::write(s, asio::buffer(blob));
    }

    r.expected = static_cast<std::size_t>(rounds);
    for (int k = 0; k < rounds; ++k) {
      std::string got;
      try {
        got = read_frame(s);
      } catch (const std::system_error &e) {
        r.dropped = true;
        r.drop_reason = e.code().message();
        break;
      }
      if (got == "msg-" + std::to_string(k))
        ++r.ok;
      else {
        if (!r.wrong) {
          r.first_bad = static_cast<std::size_t>(k);
          r.first_bad_detail = "\"" + got + "\"";
        }
        ++r.wrong;
      }
    }
    std::error_code ignore;
    s.close(ignore);
  } catch (const std::exception &e) {
    r.dropped = true;
    r.drop_reason = e.what();
  }
}

// 竞争模式：每个连接发一条 "ext N"，应收到 N 个 "x"（数量必须正好是 N）
static void ext_worker(unsigned short port, int /*cid*/, int times, Result &r) {
  try {
    asio::io_context io;
    tcp::socket s(io);
    s.connect(tcp::endpoint(asio::ip::make_address("127.0.0.1"), port));
    asio::write(s, asio::buffer(frame("ext " + std::to_string(times))));

    r.expected = static_cast<std::size_t>(times);
    for (int k = 0; k < times; ++k) {
      std::string got;
      try {
        got = read_frame(s);
      } catch (const std::system_error &e) {
        r.dropped = true;
        r.drop_reason = e.code().message();
        break;
      }
      if (got == "x")
        ++r.ok;
      else
        ++r.wrong;
    }
    std::error_code ignore;
    s.close(ignore);
  } catch (const std::exception &e) {
    r.dropped = true;
    r.drop_reason = e.what();
  }
}

static void report(const char *mode, std::vector<Result> &rs, std::int64_t ms) {
  std::size_t expected = 0, ok = 0, wrong = 0;
  int dropped = 0;
  for (auto &r : rs) {
    expected += r.expected;
    ok += r.ok;
    wrong += r.wrong;
    if (r.dropped) {
      ++dropped;
      if (dropped <= 3)
        std::cout << "  dropped: " << r.drop_reason << std::endl;
    }
    if (r.wrong && r.wrong < 5)
      std::cout << "  wrong frame at #" << r.first_bad << " (got "
                << r.first_bad_detail << ")" << std::endl;
  }
  std::cout << mode << ": expected=" << expected << " ok=" << ok
            << " wrong=" << wrong << " dropped_conns=" << dropped << " time="
            << ms << "ms" << std::endl;
  std::cout << (ok == expected ? "RESULT: PASS" : "RESULT: FAIL") << std::endl;
}

int main(int argc, char **argv) {
  std::string mode = "echo";
  int a = 4, b = 500;
  if (argc > 1)
    mode = argv[1];
  if (mode == "echo") {
    if (argc > 2) a = std::stoi(argv[2]);
    if (argc > 3) b = std::stoi(argv[3]);
  } else {
    if (argc > 2) a = std::stoi(argv[2]);
    if (argc > 3) b = std::stoi(argv[3]);
  }
  unsigned short port = 8080;
  int payload_len = 32;

  try {
    std::vector<Result> rs(a);
    std::vector<std::thread> ts;
    std::int64_t t0 = now_ms();

    if (mode == "echo") {
      if (argc > 4) payload_len = std::stoi(argv[4]);
      std::cout << "echo mode: " << a << " clients x " << b
                << " msgs, payload " << payload_len << "B" << std::endl;
      for (int i = 0; i < a; ++i)
        ts.emplace_back([&, i] { echo_worker(port, i, b, payload_len, rs[i]); });
    } else if (mode == "bc") {
      std::atomic<int> ready{0};
      std::cout << "broadcast mode: " << a << " clients, " << b << " rounds"
                << std::endl;
      for (int i = 0; i < a; ++i)
        ts.emplace_back(
            [&, i] { bc_worker(port, i, b, ready, a, rs[i]); });
    } else if (mode == "ext") {
      std::cout << "ext mode: " << a << " clients x " << b
                << " sends from a foreign thread" << std::endl;
      for (int i = 0; i < a; ++i)
        ts.emplace_back([&, i] { ext_worker(port, i, b, rs[i]); });
    } else {
      std::cerr << "unknown mode: " << mode << std::endl;
      return 1;
    }

    for (auto &t : ts)
      t.join();
    report(mode.c_str(), rs, now_ms() - t0);
  } catch (const std::exception &e) {
    std::cerr << "client exception: " << e.what() << std::endl;
    return 1;
  }
  return 0;
}

// ------------------- 编译与运行（先 cd 到本文件所在目录 = 仓库根）-------------------
// g++ -std=c++17 strand_client.cpp -o strand_client.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// ./strand_client.exe            # echo：4 x 500
// ./strand_client.exe bc 6 20    # 广播
// ./strand_client.exe ext 2 2000 # 外部线程狂发 send()
// ---------------------------------------------------------------------------
