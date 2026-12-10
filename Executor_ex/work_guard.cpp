// 实验 3：理解 work guard
//
// 要观察的四件事：
//   1) 创建 work guard，让 run() 在没有任务时也不返回；
//   2) 提交一个任务，看它是否被执行；
//   3) 调用 guard.reset()；
//   4) 看 run() 是否退出。
//
// 注意：只有 io_context 是"队列空了 run() 就返回"的模型，才会需要 work guard。
// 没有它，run() 调用瞬间就可能返回，你的 io 线程会静悄悄全部退掉。

#define ASIO_STANDALONE 1
#include <asio.hpp>

#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>

using namespace std::chrono_literals;

static std::chrono::steady_clock::time_point g_t0;

// 任务可能在 worker 线程里执行，输出统一走这把锁，免得整行被别的线程插进来。
static std::mutex g_logMutex;

static long long now_ms() {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now() - g_t0)
      .count();
}

static void log(const std::string &msg) {
  std::lock_guard<std::mutex> lock(g_logMutex);
  std::cout << '[' << std::setw(5) << now_ms() << "ms] " << msg << std::endl;
}

static std::string tid_str(std::thread::id id) {
  std::ostringstream oss;
  oss << id;
  return oss.str();
}

static std::string b2s(bool v) { return v ? "true" : "false"; }

// ---------------------------------------------------------------- 场景 1
// 没有 work guard，队列空着，run() 立刻返回。
static void without_guard() {
  asio::io_context io;
  log("场景 1：没有 work guard，队列里没有任务，直接调 io.run()");

  const auto begin = std::chrono::steady_clock::now();
  const std::size_t handled = io.run();
  const auto cost = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - begin)
                        .count();

  log("  io.run() 返回了：处理 handler 数=" + std::to_string(handled) +
      "，用时 " + std::to_string(cost) + "ms");
  log("  队列一空就返回，这就是没有 guard 时的默认行为");
}

// ---------------------------------------------------------------- 场景 2
// 有 work guard：队列空了 run() 也不退；post 的任务照样被执行；
// guard.reset() 之后队列一空 run() 才返回。
static void with_guard() {
  asio::io_context io;

  // make_work_guard 给 context 挂一份"假工作"，让 run() 认为还有活要等。
  auto guard = asio::make_work_guard(io);

  std::atomic<bool> runReturned{false};
  std::atomic<std::size_t> handled{0};

  log("场景 2：make_work_guard(io) 之后，起一个线程跑 io.run()");
  std::thread worker([&io, &runReturned, &handled] {
    handled = io.run(); // 队列空了也不会立刻返回，因为 guard 撑着
    runReturned = true;
  });

  std::this_thread::sleep_for(300ms);
  log("  等了 300ms，队列一直是空的：runReturned=" +
      b2s(runReturned.load()) + "（false = run() 还挂在里面）");

  log("  提交一个任务");
  asio::post(io, [] {
    log("  >>> 任务被执行了，执行它的线程 tid=" +
        tid_str(std::this_thread::get_id()));
  });

  std::this_thread::sleep_for(200ms);
  log("  任务跑完，队列又空了：runReturned=" + b2s(runReturned.load()) +
      "（仍然 false，guard 还撑着）");

  log("  调用 guard.reset()");
  guard.reset();

  worker.join();
  log("  run() 已返回，worker 线程已 join，累计处理 handler 数=" +
      std::to_string(handled.load()));
}

// ---------------------------------------------------------------- 场景 3
// run() 因为没活而返回时，会把 io_context 置成 stopped 状态；
// 之后 post 的任务不会自己跑，再调 run() 也会立刻返回 —— 必须先 restart()。
static void post_after_run_returned() {
  asio::io_context io;
  auto guard = asio::make_work_guard(io);
  guard.reset(); // 从头就没活，run() 会立刻返回

  std::thread worker([&io] { io.run(); });
  worker.join();

  std::atomic<int> ran{0};
  log("场景 3：run() 返回之后再 post 一个任务");
  asio::post(io, [&ran] { ++ran; });
  std::this_thread::sleep_for(100ms);
  log("  等了 100ms：ran=" + std::to_string(ran.load()) +
      "（没人跑 run()，任务就躺在队列里）");

  std::size_t n = io.run();
  log("  直接再调 io.run()：处理了 " + std::to_string(n) +
      " 个 handler，ran=" + std::to_string(ran.load()) +
      "（run() 退出时把自己置成 stopped，所以这次直接返回）");

  io.restart();
  log("  调用 io.restart() 之后再 run()");
  n = io.run();
  log("  io.run() 处理了 " + std::to_string(n) +
      " 个 handler，ran=" + std::to_string(ran.load()) + "（任务没丢，只是要 restart）");
}

// ---------------------------------------------------------------- 场景 4
// guard.reset() 和 io.stop() 的区别：前者等队列跑完，后者立刻不取新任务。
static void spin_ms(int ms) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(ms);
  while (std::chrono::steady_clock::now() < deadline) {
  }
}

static void reset_vs_stop() {
  constexpr int kTasks = 5;
  constexpr int kTaskMs = 20; // 每个任务忙等 20ms，便于中途打断

  // 4a：队列里还有任务时 reset —— 不丢任务，跑完才返回
  {
    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    std::atomic<int> done{0};

    for (int i = 0; i < kTasks; ++i) {
      asio::post(io, [&done, i] {
        spin_ms(kTaskMs);
        ++done;
        log("  [4a] task " + std::to_string(i) + " 完成");
      });
    }

    log("场景 4a：队列里已有 " + std::to_string(kTasks) +
        " 个任务（各忙等 20ms），起线程 run()，10ms 后 guard.reset()");
    std::thread worker([&io] { io.run(); });
    std::this_thread::sleep_for(10ms);
    guard.reset();
    worker.join();
    log("  run() 返回，已完成任务=" + std::to_string(done.load()) +
        "（reset 只是放开，排队的任务照样跑完）");
  }

  // 4b：同样的任务，改成 io.stop()
  // 注意：Windows 上 io_context 由 win_iocp_io_context 实现，它的 run() 循环
  // 从完成队列取任务，stopped_ 只在特定的唤醒路径上检查，所以 stop() 之后
  // 已经排队的 handler 仍然会跑完。Linux 上的 scheduler 实现是每个 handler
  // 前都检查 stopped_，会直接丢弃队列 —— 同一份代码两个平台行为不同。
  {
    asio::io_context io;
    auto guard = asio::make_work_guard(io);
    std::atomic<int> done{0};

    for (int i = 0; i < kTasks; ++i) {
      asio::post(io, [&done, i] {
        spin_ms(kTaskMs);
        ++done;
        log("  [4b] task " + std::to_string(i) + " 完成");
      });
    }

    log("场景 4b：同样 " + std::to_string(kTasks) +
        " 个任务，10ms 后调 io.stop()");
    std::thread worker([&io] { io.run(); });
    std::this_thread::sleep_for(10ms);
    io.stop();
    worker.join();
    log("  run() 返回，已完成任务=" + std::to_string(done.load()) +
        "（Windows/IOCP 实现下，已排队的任务照样跑完，stop 不丢弃队列）");

    // 剩下的任务没丢，还在队列里；先放开 guard 再 restart + run 才能跑完，
    // 否则 guard 一直持有工作，run() 跑到队列空会挂住不退。
    guard.reset();
    io.restart();
    log("  guard.reset() + io.restart() 之后再 run()");
    io.run();
    log("  已完成任务=" + std::to_string(done.load()) + "（此时队列已经空了）");
  }
}

int main() {
  g_t0 = std::chrono::steady_clock::now();
  log("main tid=" + tid_str(std::this_thread::get_id()));

  without_guard();
  with_guard();
  post_after_run_returned();
  reset_vs_stop();

  log("结束：真实服务器里通常是 main 持有 guard 防止 io 线程提前退，");
  log("      优雅退出用 reset()，强制退出用 stop()。");
  return 0;
}

// clang-format off
// 编译（在 Executor_ex 目录里执行）：
// g++ -std=c++17 -Wall -Wextra work_guard.cpp -o work_guard.exe -I../third_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 在仓库根目录执行则改用：
// g++ -std=c++17 -Wall -Wextra Executor_ex/work_guard.cpp -o Executor_ex/work_guard.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 预期现象：
//   场景 1：队列空，run() 用时 0ms 就返回，handler 数 0；
//   场景 2：300ms 后 runReturned 仍是 false；post 的任务被执行（打印 worker 线程 id）；
//           任务跑完队列再次为空，runReturned 仍是 false；reset() 之后 run() 才返回；
//   场景 3：run() 返回后 post 的任务不会执行，ran 保持 0；此时直接再 run() 会返回 0 个
//           handler（context 已被置为 stopped），调用 io.restart() 之后再 run() 才能跑掉。
//   场景 4：reset 时队列里剩下的 5 个任务全部跑完才返回；
//           stop() 在 Windows/IOCP 实现下同样会把已排队的 5 个跑完（与文档描述不同，
//           Linux 的 scheduler 实现会直接丢弃队列），之后必须 restart() 才能再用。
// clang-format on
