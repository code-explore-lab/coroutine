## Asio core

```cpp
io_context：

是 Asio 的核心，提供事件循环

io_context.run() 阻塞运行，处理完成事件

所有异步操作都要注册到 io_context

acceptor：

绑定 endpoint（地址+端口）

用于监听新连接

socket：

表示一个 TCP 连接

异步操作需要 executor（来自 io_context）

async_accept：

非阻塞，接受连接后调用 handler

handler 签名 void(boost::system::error_code, tcp::socket)

Session 生命周期：

异步操作期间对象必须存活

用 shared_ptr + enable_shared_from_this

注意 handler 捕获 shared_from_this()
```

## 自定义协议

- 长度前缀[len][pay] vs 输出到一块缓冲区， 循环读
