// 实验 2：理解多线程调度
//
// 4 个线程同时跑 io.run()，提交 100 个任务，观察三件事：
//   1) 任务是否由多个线程执行？
//   2) 同一个线程是否会执行多个任务？
//   3) 不同任务是否可能并发执行？
//
// 光看打印很难回答 2 和 3，所以这里顺手统计了"每个线程执行了几个任务"和
// "同时执行的任务数峰值"。峰值 > 1 就说明真的并发过。
//
// 最后附一个对照：同样的 4 线程环境，把任务体整段锁住，峰值会掉回 1 ——
// 说明并发不是线程给的，是代码允许的。

#define ASIO_STANDALONE 1
#include <asio.hpp>

#include <atomic>
#include <chrono>
#include <iomanip>
#include <iostream>
#include <map>
#include <mutex>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace std::chrono_literals;

// 4 个线程同时写 std::cout 会把一行拆散，所以输出统一走这把锁。
static std::mutex g_logMutex;

static void log(const std::string &msg) {
  std::lock_guard<std::mutex> lock(g_logMutex);
  std::cout << msg << std::endl; // endl 顺便 flush
}

static std::string tid_str(std::thread::id id) {
  std::ostringstream oss;
  oss << id;
  return oss.str();
}

// 观测数据：谁执行的、同时有几个在执行、峰值多少
struct Stats {
  std::mutex mtx;
  std::map<std::thread::id, int> per_thread; // 线程 -> 执行任务数
  int executing{0};                          // 此刻正在执行的任务数
  int max_executing{0};                      // 历史峰值
  int overlapped{0};                         // 进入时发现已有别的任务在跑的次数
};

static Stats g_stats;

static void run_task(int index) {
  const auto tid = std::this_thread::get_id();

  // 进入时在同一把锁里完成"计数 + 读当前并发数"，保证观测本身是原子的。
  int now = 0;
  {
    std::lock_guard<std::mutex> lock(g_stats.mtx);
    now = ++g_stats.executing;
    if (now > g_stats.max_executing)
      g_stats.max_executing = now;
    ++g_stats.per_thread[tid];
    if (now > 1)
      ++g_stats.overlapped;
  }

  {
    std::ostringstream oss;
    oss << "[task " << std::setw(3) << index << "] tid=" << tid
        << "  进入时并发数=" << now;
    log(oss.str());
  }

  // 忙等而不是 sleep：sleep_for 的精度受系统时钟粒度影响（Windows 上常见 15ms
  // 量级），任务时长会被抹平。忙等的时长是准的，任务长短才有真实差异。
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(1 + (index * 7) % 9);
  while (std::chrono::steady_clock::now() < deadline) {
  }

  {
    std::lock_guard<std::mutex> lock(g_stats.mtx);
    --g_stats.executing;
  }
}

// 对照实验：同样 4 个线程抢任务，但任务体整段被一把锁罩住，并发峰值应该只有 1。
static void demo_serialized(int taskCount) {
  asio::io_context io;
  std::mutex bodyMutex;
  std::atomic<int> executing{0};
  std::atomic<int> peak{0};

  for (int i = 0; i < taskCount; ++i) {
    asio::post(io, [&] {
      std::lock_guard<std::mutex> guard(bodyMutex);
      const int now = ++executing;
      int old = peak.load();
      while (now > old && !peak.compare_exchange_weak(old, now)) {
      }
      std::this_thread::sleep_for(1ms);
      --executing;
    });
  }

  std::vector<std::thread> threads;
  for (int i = 0; i < 4; ++i)
    threads.emplace_back([&io] { io.run(); });
  for (auto &t : threads)
    t.join();

  log("对照：4 线程 + 任务体加锁串行，taskCount=" + std::to_string(taskCount) +
      "，同时执行峰值=" + std::to_string(peak.load()));
}

int main() {
  constexpr int kThreads = 4;
  constexpr int kTasks = 100;

  asio::io_context io;

  // 关键顺序：先把任务全部 post 进队列，再起线程。
  // 反过来的话，先起的线程可能发现队列是空的、run() 立刻返回直接退出。
  for (int i = 0; i < kTasks; ++i) {
    asio::post(io, [i] { run_task(i); });
  }

  log("main tid=" + tid_str(std::this_thread::get_id()));
  log("启动 " + std::to_string(kThreads) + " 个线程跑 io.run()，任务数 " +
      std::to_string(kTasks));

  const auto t0 = std::chrono::steady_clock::now();
  std::vector<std::thread> threads;
  threads.reserve(kThreads);
  for (int i = 0; i < kThreads; ++i)
    threads.emplace_back([&io] { io.run(); });
  for (auto &t : threads)
    t.join();
  const auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - t0)
                      .count();

  // ---- 汇总：直接回答那三个问题 ----
  int maxPerThread = 0;
  std::size_t busyThreads = 0;
  {
    std::lock_guard<std::mutex> lock(g_stats.mtx);

    log("");
    log("==== 汇总 ====");
    log("任务总数 " + std::to_string(kTasks) + "，4 线程全部 join 完成，耗时 " +
        std::to_string(ms) + "ms");
    log("执行过任务的线程数：" + std::to_string(g_stats.per_thread.size()) +
        "（io.run() 的线程数 " + std::to_string(kThreads) + "）");

    log("每个线程执行的任务数：");
    for (const auto &[tid, count] : g_stats.per_thread) {
      log("  tid=" + tid_str(tid) + "  ->  " + std::to_string(count) + " 个");
      if (count > maxPerThread)
        maxPerThread = count;
      if (count > 0)
        ++busyThreads;
    }

    log("同时执行任务数峰值：" + std::to_string(g_stats.max_executing));
    log("进入时已有别的任务在跑的次数：" + std::to_string(g_stats.overlapped));
    log("");
    log("==== 结论 ====");
    log(std::string("1) 是否多线程执行：") +
        (busyThreads > 1 ? "是，" + std::to_string(busyThreads) + " 个线程都抢到了任务"
                         : "否，只有一个线程干活"));
    log(std::string("2) 同一线程是否执行多个任务：") +
        (maxPerThread > 1 ? "是，最多的一个线程执行了 " +
                                std::to_string(maxPerThread) + " 个"
                          : "否，每个线程最多一个"));
    log(std::string("3) 不同任务是否并发执行：") +
        (g_stats.max_executing > 1
             ? "是，峰值 " + std::to_string(g_stats.max_executing) + " 个任务同时在跑"
             : "否，任意时刻最多 1 个"));
  }

  log("");
  demo_serialized(20);
  log("说明：io_context 只负责把任务分给空闲线程，能不能并发由任务体决定。");

  return 0;
}

// clang-format off
// 编译（在 Executor_ex 目录里执行）：
// g++ -std=c++17 -Wall -Wextra multi_thread_scheduling.cpp -o multi_thread_scheduling.exe -I../third_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
// 在仓库根目录执行则改用：
// g++ -std=c++17 -Wall -Wextra Executor_ex/multi_thread_scheduling.cpp -o Executor_ex/multi_thread_scheduling.exe -Ithird_party/asio/include -D_WIN32_WINNT=0x0601 -lws2_32 -lmswsock
//
// 预期现象（具体数字每次都不同，线程数分布也不均）：
//   - 4 个线程都会出现在 per_thread 里，但每个线程的任务数不相等，比如 31/27/22/20；
//   - 单线程任务数一般远大于 1；
//   - 同时执行峰值接近 4（任务体里有 1ms sleep，足够重叠）；
//   - 对照实验的峰值稳定是 1，因为整段任务体被同一把锁罩住了。
// clang-format on
