# 固定响应基准

`fixed_response_bench` 直接使用 Runtime、非阻塞 accept 和异步读写。每条连接使用一个 fd 和 4 KiB 接收缓冲区。它仅用于无请求体的 `GET / HTTP/1.1` 压测，识别请求头边界和 `Connection: close`，跳过 HTTP 解析器、路由和动态响应构造。

在项目根目录构建并启动服务。两个可选参数依次是 Worker 数和端口，默认使用 1 个 Worker，监听 `127.0.0.1:8081`。

```sh
cmake --preset release
cmake --build --preset release --target fixed_response_bench
./build/release/test/fixed_response_bench 4 8081
```

在另一个终端运行长、短连接测试。每组预热 3 秒，正式计时 30 秒。

```sh
for mode in keep-alive close; do
    for connections in 100 1000; do
        wrk -t4 -c "$connections" -d3s -H "Connection: $mode" http://127.0.0.1:8081/
        wrk -t4 -c "$connections" -d30s --latency -H "Connection: $mode" http://127.0.0.1:8081/
    done
done
```

用 Ctrl+C 结束服务。测试完整 HTTP 处理流程时使用 `main_test`。
