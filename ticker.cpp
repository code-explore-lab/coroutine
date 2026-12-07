
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <iostream>
#include <mutex>
#include <thread>


using namespace std::chrono_literals;

struct Task {
  struct promise_type {
    std::atomic<bool> finished{false};
    std::mutex mtx;
    std::condition_variable cv;

    Task get_return_object() {
      return Task{std::coroutine_handle<promise_type>::from_promise(*this)};
    }

    std::suspend_never initial_suspend() noexcept { return {}; }

    std::suspend_always final_suspend() noexcept { return {}; }

    void return_void() noexcept {
      finished.store(true);
      cv.notify_one();
    }

    void unhandled_exception() { std::terminate(); }
  };

  std::coroutine_handle<promise_type> handle;

  void wait() {
    auto &promise = handle.promise();

    std::unique_lock lock(promise.mtx);
    promise.cv.wait(lock, [&] { return promise.finished.load(); });
  }

  ~Task() {
    if (handle) {
      handle.destroy();
    }
  }
};

struct SleepAwaiter {
  std::chrono::seconds duration;

  bool await_ready() const noexcept { return duration.count() <= 0; }

  void await_suspend(std::coroutine_handle<> handle) {
    std::thread([handle, duration = duration]() {
      std::this_thread::sleep_for(duration);

      std::cout << "Timer expired!\n";

      handle.resume();
    }).detach();
  }

  void await_resume() noexcept {}
};

SleepAwaiter sleep_for(std::chrono::seconds duration) {
  return SleepAwaiter{duration};
}

Task myCoroutine() {
  std::cout << "Coroutine: start\n";

  co_await sleep_for(2s);

  std::cout << "Coroutine: resumed\n";
}

int main() {
  std::cout << "Main: start\n";

  {
    auto task = myCoroutine();

    task.wait();
  }

  std::cout << "Main: exit\n";
}
