# Beryl 示例程序

## Echo Server

启动 echo 服务器：

```bash
cargo run --example echo_server
```

服务器将在 `0.0.0.0:8888` 上监听连接。

## Echo Client

运行 echo 客户端测试：

```bash
# 使用默认地址 (127.0.0.1:8888)
cargo run --example echo_client

# 指定服务器地址
cargo run --example echo_client -- 192.168.1.100:8888
```

## 测试内容

客户端会执行以下测试：

1. **简单回显测试** - 发送 "Hello, Beryl!" 并验证回显
2. **多条消息测试** - 发送多条消息并逐一验证
3. **大消息测试** - 发送 8KB 数据并验证完整性
4. **二进制数据测试** - 发送 0-255 字节序列并验证
5. **并发写入测试** - 连续发送 10 条消息并验证全部回显

## 快速测试

在一个终端启动服务器：

```bash
cargo run --example echo_server
```

在另一个终端运行客户端：

```bash
cargo run --example echo_client
```

或者使用测试脚本（自动启动服务器和客户端）：

```bash
./test_echo.sh
```

## 预期输出

客户端成功时会显示：

```
Connecting to echo server at 127.0.0.1:8888...
✓ Connected to 127.0.0.1:8888

[Test 1] Simple echo test
Sent: Hello, Beryl!
Received: Hello, Beryl!
✓ Test 1 passed: Echo successful

[Test 2] Multiple messages test
...

✅ All tests passed!
```

