function(nexio_executable name)
    add_executable(${name} ${ARGN})
    target_link_libraries(${name} PRIVATE nexio::nexio)
endfunction()

# 示例和基准单独运行，避免在回归测试中启动常驻服务。
nexio_executable(test task_test.cpp)
nexio_executable(main_test main.cpp)
nexio_executable(fixed_response_bench fixed_response_bench.cpp)
nexio_executable(stream_write_bench stream_write_bench.cpp)
target_link_options(stream_write_bench PRIVATE "LINKER:--wrap=epoll_wait")

set(nexio_tests
    runtime_test
    ready_queue_test
    task_migration_test
    cancel_test
    when_any_test
    notify_test
    mpsc_test
    expected_await_test
    io_test
    logger_test
    tcp_test
    buffer_test
    http_request_test
    http_server_test
    sse_test
    radix_tree_test
    stream_test
    server_test
)

add_custom_target(check)
foreach(name IN LISTS nexio_tests)
    nexio_executable(${name} ${name}.cpp)
    add_custom_command(TARGET check POST_BUILD
        COMMAND ${CMAKE_COMMAND} -E echo "Running ${name}"
        COMMAND $<TARGET_FILE:${name}>
        VERBATIM)
endforeach()

target_sources(ready_queue_test PRIVATE scheduler_test.cpp idle_test.cpp)
target_link_options(ready_queue_test PRIVATE "LINKER:--wrap=epoll_wait")
target_link_options(server_test PRIVATE
    "LINKER:--wrap=accept4" "LINKER:--wrap=epoll_create1" "LINKER:--wrap=epoll_wait")
