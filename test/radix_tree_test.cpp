#include "vexio/http/radix_tree.hpp"
#include <algorithm>
#include <array>
#include <memory>
#include <stdexcept>
#include <string_view>

namespace {
using vexio::util::FieldMap;
using Tree = vexio::http::detail::RadixTree<int>;

void check(bool ok, const char *message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

void expect(const Tree &tree, std::string_view path, int value) {
    FieldMap params;
    auto *result = tree.search(path, params);
    check(result && *result == value, "wrong route");
}

void miss(const Tree &tree, std::string_view path) {
    FieldMap params;
    auto *result = tree.search(path, params);
    check(!result && params.empty(), "unexpected match or parameters");
}

void test_splits() {
    // 分叉点可能位于段内、段间，或恰好是新路由的终点。
    constexpr std::string_view paths[] = {
        "/api/v1/users", "/api/v1/usage", "/api/v1", "/api/v2/items", "/app"};
    std::array order{0, 1, 2, 3, 4};
    do {
        Tree tree;
        for (int i : order) {
            check(tree.insert(paths[i], i), "static insert failed");
        }
        for (int i : order) {
            expect(tree, paths[i], i);
        }
        miss(tree, "/api/v1/us");
        miss(tree, "/api");
        miss(tree, "/api/v1/users/extra");
        miss(tree, "/API/v1");
    } while (std::next_permutation(order.begin(), order.end()));
}

void test_precedence_and_fallback() {
    Tree tree;
    check(tree.insert("/users/me/info/:key/end", 1) &&
              tree.insert("/users/:id/info/:post", 2) &&
              tree.insert("/users/*", 3) && tree.insert("/users/me", 4) &&
              tree.insert("/users/:id", 5) && tree.insert("/user", 6),
          "route insert failed");

    expect(tree, "/user", 6);
    expect(tree, "/users/me", 4);
    FieldMap params;
    auto *result = tree.search("/users/me/info/AbC", params);
    check(result && *result == 2 && params.get("id") == "me" &&
              params.get("post") == "AbC" && params.size() == 2 &&
              params.begin()->first == "id",
          "fallback to parameter route failed");
    result = tree.search("/users/me/info/AbC/end", params);
    check(result && *result == 1 && params.get("key") == "AbC" &&
              params.size() == 1,
          "static branch must win");
    result = tree.search("/users/me/info/AbC/other", params);
    check(result && *result == 3 && params.empty(),
          "wildcard inherited parameters from a failed branch");
    miss(tree, "/users");
    miss(tree, "/usersX/me");
    check(!tree.insert("/users/:name", 7), "conflicting parameter accepted");
    expect(tree, "/users/42", 5);
}

void test_special_paths() {
    Tree tree;
    check(!tree.insert("/:bad/*/tail", 1) && !tree.insert("/:", 2),
          "invalid pattern accepted");
    check(tree.insert("/:id/:file", 3), "invalid insertion left a parameter");
    miss(tree, "/single");
    check(tree.insert("/", 4) && tree.insert("/*", 5), "root insert failed");
    expect(tree, "/", 4);
    expect(tree, "///", 4);
    expect(tree, "/single", 5);
    expect(tree, "/a/b/c", 5);
    check(tree.insert("assets//icons///", 6), "repeated slash insert failed");
    expect(tree, "//assets///icons/", 6);
    check(tree.insert("/assets/icons", 7), "overwrite failed");
    expect(tree, "assets/icons", 7);
    FieldMap params;
    auto *result = tree.search("/Alice//Page/", params);
    check(result && *result == 3 && params.get("id") == "Alice" &&
              params.get("file") == "Page",
          "adjacent parameters or slash handling failed");
}

void test_reuse_params() {
    Tree tree;
    check(tree.insert("/users/:id/posts/:post", 1) && tree.insert("/status", 2),
          "route insert failed");

    FieldMap params;
    check(tree.search("/users/A/posts/B", params) && params.size() == 2,
          "missing path parameters");
    const auto capacity = params.capacity();
    check(tree.search("/status", params) && params.empty(),
          "static route retained old parameters");
    check(tree.search("/users/C/posts/D", params) && params.get("id") == "C" &&
              params.get("post") == "D",
          "stale parameter values");
    check(!tree.search("/users/E/posts", params) && params.empty(),
          "failed lookup retained parameters");
    check(params.capacity() == capacity, "lookup discarded parameter storage");
}

void test_move_only() {
    vexio::http::detail::RadixTree<std::unique_ptr<int>> tree;
    check(tree.insert("/long/static/path", std::make_unique<int>(42)),
          "move-only route insert failed");
    FieldMap params;
    auto *before = tree.search("/long/static/path", params);
    check(tree.insert("/long/status", std::make_unique<int>(1)),
          "move-only split failed");
    auto *after = tree.search("/long/static/path", params);
    check(before == after && after && **after == 42,
          "split moved existing value");
}
} // namespace

int main() {
    test_splits();
    test_precedence_and_fallback();
    test_special_paths();
    test_reuse_params();
    test_move_only();
}
