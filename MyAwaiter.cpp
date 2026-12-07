#include <coroutine>
#include <iostream>
#include <utility>

struct Task {
  struct promise_type {
    Task get_return_object() { return Task{}; }
    std::suspend_never initial_suspend() { return {}; }
    std::suspend_always final_suspend() noexcept { return {}; }
    void return_void() {}
    void unhandled_exception() { std::terminate(); }
  };

  struct MyAwaiter {
    bool await_ready() const noexcept {
      std::cout << "await_ready\n";
      return false;
    }
    void await_suspend(std::coroutine_handle<> h) const noexcept {
      (void)h; // 消除 unused 参数警告
      std::cout << "await_suspend\n";
      // 这里没有 resume，协程挂住
    }
    void await_resume() const noexcept { std::cout << "await_resume\n"; }
  };
};

Task foo() {
  std::cout << "A\n";
  co_await Task::MyAwaiter{};
  std::cout << "B\n";
}

int main() {
  std::cout << "main start\n";
  foo();
  std::cout << "main end\n";
}
