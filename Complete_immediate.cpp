
#include <coroutine>
#include <iostream>

struct AsyncAwaiter {
    bool await_ready() noexcept {
        std::cout << "1. await_ready\n";
        return true;
    }

    void await_suspend(std::coroutine_handle<> handle) noexcept {
        std::cout << "2. await_suspend\n";
    }

    void await_resume() noexcept {
        std::cout << "3. await_resume\n";
    }
};

struct Task {
    struct promise_type {
        Task get_return_object() {
            return {};
        }

        std::suspend_never initial_suspend() noexcept {
            return {};
        }

        std::suspend_never final_suspend() noexcept {
            return {};
        }

        void return_void() noexcept {}
        void unhandled_exception() {
            std::terminate();
        }
    };
};

Task myCoroutine() {
    std::cout << "Coroutine: before co_await\n";

    co_await AsyncAwaiter{};

    std::cout << "Coroutine: after co_await\n";
}

int main() {
    myCoroutine();
    std::cout << "Main: finished\n";
}
