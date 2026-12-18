#pragma once

#include "vexio/util/field_map.hpp"
#include <algorithm>
#include <cstddef>
#include <cstring>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>

namespace vexio::http::detail {
/// 静态边按字节压缩，可跨越多个路径段。:name 捕获一段，末尾的 * 匹配剩余路径。
template <typename T>
class RadixTree {
  private:
    struct Node {
        using Ptr = std::unique_ptr<Node>;
        using Branches = std::unordered_map<char, Ptr>;

        explicit Node(std::string_view label = {}) : label(label) {
        }

        // 静态边保存完整前缀，参数边保存参数名。
        std::string label;
        std::optional<T> value;
        Ptr param;
        Ptr wildcard;

        // 静态子节点只有一个时直接持有，首次分叉时才创建索引。
        Ptr child;
        std::unique_ptr<Branches> branches;

        Ptr *find_child(char first) {
            if (branches) {
                auto it = branches->find(first);
                return it == branches->end() ? nullptr : &it->second;
            }
            return child && child->label.front() == first ? &child : nullptr;
        }

        void add_child(Ptr next) {
            if (!branches) {
                if (!child) {
                    child = std::move(next);
                    return;
                }
                branches = std::make_unique<Branches>();
                branches->emplace(child->label.front(), std::move(child));
            }
            branches->emplace(next->label.front(), std::move(next));
        }
    };

  public:
    /// 路径长度上限，与解析器的 kMaxUrlPathLen 取同一个值
    inline static constexpr size_t kMaxPathLen = 1024;

    RadixTree() : root_(std::make_unique<Node>()) {
    }

    RadixTree(RadixTree &&) = default;
    ~RadixTree() = default;

    /// 跳过空路径段，不分配临时容器。
    /// visit 返回 false 表示提前停下。
    template <typename Visit>
    static void for_each_segment(std::string_view path, Visit &&visit) {
        size_t start = 0;
        while (start < path.size()) {
            size_t end = path.find('/', start);
            if (end == std::string_view::npos) {
                end = path.size();
            }
            if (end > start && !visit(path.substr(start, end - start))) {
                return;
            }
            start = end + 1;
        }
    }

    /// 就地归一化：折叠 "."、".." 和重复的 '/'。
    ///
    /// 结果只会更短（不以 '/' 开头时先补一个），所以能在原缓冲上重写 ——
    /// 原实现建一个 deque<string_view> 再拼一个新字符串，每请求两次分配。
    /// 多出来的 ".." 直接丢弃，不允许逃出根目录。
    static void normalize_in_place(std::string &path) {
        // 超过上限、或含内嵌 NUL 的路径一律折算成根。前者解析层已经挡过，
        // 这里是兜底；后者防的是下游把 url_path 直接拼成文件路径 ——
        // C 接口遇 NUL 会截断，归一化就白做了。
        if (path.size() > kMaxPathLen || path.find('\0') != std::string::npos) {
            path.assign("/");
            return;
        }

        if (path.empty()) {
            path = "/";
            return;
        }
        if (path[0] != '/') {
            path.insert(0, 1, '/');
        }

        constexpr size_t npos = std::string::npos;
        const size_t n = path.size();
        size_t r = 0; // 读指针
        size_t w = 0; // 写指针；恒有 w < r，写不会踩到还没读的字节

        while (r < n) {
            while (r < n && path[r] == '/') {
                ++r;
            }
            if (r == n) {
                break;
            }

            size_t end = path.find('/', r);
            if (end == npos) {
                end = n;
            }
            const std::string_view seg{path.data() + r, end - r};

            if (seg == ".") {
                // 丢掉
            } else if (seg == "..") {
                while (w > 0 && path[w - 1] != '/') {
                    --w; // 退到本段段首
                }
                if (w > 0) {
                    --w; // 连那个 '/' 一起删掉
                }
            } else {
                path[w++] = '/';
                if (w != r) {
                    std::memmove(path.data() + w, path.data() + r, seg.size());
                }
                w += seg.size();
            }

            r = end;
        }

        if (w == 0) {
            path.assign("/");
            return;
        }
        path.resize(w);
    }

    [[nodiscard]] static std::string normalize_path(std::string_view path) {
        std::string out{path};
        normalize_in_place(out);
        return out;
    }

    /// 同一路由重复注册时覆盖旧值。同一位置的参数名必须一致。
    template <typename V>
    [[nodiscard]] bool insert(std::string_view path, V &&val) {
        // 先校验模式，避免非法路由留下孤立的参数分支。
        bool valid = true;
        bool wildcard = false;
        for_each_segment(path, [&](std::string_view seg) {
            valid = !wildcard && seg != ":";
            wildcard = seg == "*";
            return valid;
        });
        if (!valid) {
            return false;
        }

        Node *cur = root_.get();
        std::string prefix;
        bool first = true;
        for_each_segment(path, [&](std::string_view seg) {
            if (!first) {
                prefix += '/';
            }
            first = false;
            if (seg == "*") {
                return false;
            }
            if (!seg.starts_with(':')) {
                prefix += seg;
                return true;
            }

            cur = insert_static(cur, prefix);
            prefix.clear();
            const auto name = seg.substr(1);
            if (!cur->param) {
                cur->param = std::make_unique<Node>(name);
            } else if (cur->param->label != name) {
                valid = false;
                return false;
            }
            cur = cur->param.get();
            return true;
        });
        if (!valid) {
            return false;
        }

        cur = insert_static(cur, prefix);
        if (wildcard) {
            if (!cur->wildcard) {
                cur->wildcard = std::make_unique<Node>();
            }
            cur = cur->wildcard.get();
        }
        cur->value.emplace(std::forward<V>(val));
        return true;
    }

    /// 覆盖上次匹配的路径参数并复用容量。未命中时返回 nullptr，参数为空。
    [[nodiscard]] T *search(std::string_view path,
                            util::FieldMap &params) const {
        // 与 for_each_segment 一致，忽略首尾和重复的斜杠。保留字面量 . 和 ..。
        const auto first = path.find_first_not_of('/');
        if (first == std::string_view::npos) {
            path = {};
        } else {
            path = path.substr(first, path.find_last_not_of('/') - first + 1);
        }
        std::string collapsed;
        if (path.contains("//")) {
            collapsed.reserve(path.size());
            for_each_segment(path, [&](std::string_view seg) {
                if (!collapsed.empty()) {
                    collapsed += '/';
                }
                collapsed += seg;
                return true;
            });
            path = collapsed;
        }

        params.clear();
        auto *value = match(*root_, path, params);
        // 回溯成功时从最深处写入参数，恢复 URL 中的顺序。
        std::reverse(params.begin(), params.end());
        return value;
    }

  private:
    static Node *insert_static(Node *cur, std::string_view prefix) {
        while (!prefix.empty()) {
            auto *edge = cur->find_child(prefix.front());
            if (!edge) {
                auto next = std::make_unique<Node>(prefix);
                auto *leaf = next.get();
                cur->add_child(std::move(next));
                return leaf;
            }

            auto &label = (*edge)->label;
            const auto mismatch = std::ranges::mismatch(label, prefix);
            if (mismatch.in1 != label.end()) {
                const auto common =
                    static_cast<size_t>(mismatch.in1 - label.begin());
                // 原子树整体下移，保留已注册的值、参数和通配符。
                auto branch = std::make_unique<Node>(prefix.substr(0, common));
                label.erase(0, common);
                branch->child = std::move(*edge);
                *edge = std::move(branch);
            }
            cur = edge->get();
            prefix.remove_prefix(cur->label.size());
        }
        return cur;
    }

    static T *match(Node &node, std::string_view path, util::FieldMap &params) {
        if (path.empty()) {
            return node.value ? &*node.value : nullptr;
        }

        // 只在完整匹配时返回。静态分支失败后仍可尝试参数和通配符。
        if (auto *edge = node.find_child(path.front());
            edge && path.starts_with((*edge)->label)) {
            auto &next = **edge;
            if (auto *value =
                    match(next, path.substr(next.label.size()), params)) {
                return value;
            }
        }
        if (node.param) {
            const auto segment = path.substr(0, path.find('/'));
            if (auto *value =
                    match(*node.param, path.substr(segment.size()), params)) {
                // 成功后再复制参数，失败的分支不会污染结果。同名参数以后者为准。
                auto &param = params[node.param->label];
                if (param.empty()) {
                    param = segment;
                }
                return value;
            }
        }
        return node.wildcard ? &*node.wildcard->value : nullptr;
    }

    std::unique_ptr<Node> root_;
};
} // namespace vexio::http::detail
