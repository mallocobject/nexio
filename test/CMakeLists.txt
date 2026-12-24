add_executable(test task_test.cpp)

target_link_libraries(test PRIVATE vexio::vexio)

target_compile_definitions(test PRIVATE
LOG_PATH="${CMAKE_CURRENT_SOURCE_DIR}/logs/")

add_executable(runtime_test runtime_test.cpp)
target_link_libraries(runtime_test PRIVATE vexio::vexio)

add_executable(ready_queue_test
    ready_queue_test.cpp
    scheduler_test.cpp
    idle_test.cpp
)
target_link_libraries(ready_queue_test PRIVATE vexio::vexio)
target_link_options(ready_queue_test PRIVATE "LINKER:--wrap=epoll_wait")

add_executable(task_migration_test task_migration_test.cpp)
target_link_libraries(task_migration_test PRIVATE vexio::vexio)

add_executable(cancel_test cancel_test.cpp)
target_link_libraries(cancel_test PRIVATE vexio::vexio)

add_executable(when_any_test when_any_test.cpp)
target_link_libraries(when_any_test PRIVATE vexio::vexio)

add_executable(expected_await_test expected_await_test.cpp)
target_link_libraries(expected_await_test PRIVATE vexio::vexio)

add_executable(logger_test logger_test.cpp)
target_link_libraries(logger_test PRIVATE vexio::vexio)

add_executable(tcp_test tcp_test.cpp)
target_link_libraries(tcp_test PRIVATE vexio::vexio)

add_executable(buffer_test buffer_test.cpp)
target_link_libraries(buffer_test PRIVATE vexio::vexio)

add_executable(http_request_test http_request_test.cpp)
target_link_libraries(http_request_test PRIVATE vexio::vexio)

add_executable(http_server_test http_server_test.cpp)
target_link_libraries(http_server_test PRIVATE vexio::vexio)

add_executable(sse_test sse_test.cpp)
target_link_libraries(sse_test PRIVATE vexio::vexio)

add_executable(radix_tree_test radix_tree_test.cpp)
target_link_libraries(radix_tree_test PRIVATE vexio::vexio)

add_executable(stream_test stream_test.cpp)
target_link_libraries(stream_test PRIVATE vexio::vexio)

add_executable(stream_write_bench stream_write_bench.cpp)
target_link_libraries(stream_write_bench PRIVATE vexio::vexio)
target_link_options(stream_write_bench PRIVATE "LINKER:--wrap=epoll_wait")

add_executable(server_test server_test.cpp)
target_link_libraries(server_test PRIVATE vexio::vexio)
target_link_options(server_test PRIVATE
    "LINKER:--wrap=accept4" "LINKER:--wrap=epoll_create1" "LINKER:--wrap=epoll_wait")

add_executable(main_test main.cpp)
target_link_libraries(main_test PRIVATE vexio::vexio)

add_executable(fixed_response_bench fixed_response_bench.cpp)
target_link_libraries(fixed_response_bench PRIVATE vexio::vexio)
