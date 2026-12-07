#include <coroutine>
#include <iostream>
#include <utility>
struct Task {
  struct promise_type {
    Task get_return_object() { return {}; }
    std::suspend_never initial_suspend() { return {}; }
    std::suspend_never final_suspend() noexcept { return {}; }
    void return_void() {}
    void unhandled_exception() { std::terminate(); }
  };
};
Task task() {
  std::cout << "A\n";
  //**协程挂起，交出控制权**
  co_await std::suspend_always{};
  std::cout << "B\n";
}
int main() { task(); }