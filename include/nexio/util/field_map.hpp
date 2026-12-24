#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace nexio::util {
class FieldMap {
  public:
    using Item = std::pair<std::string, std::string>;
    using iterator = std::vector<Item>::iterator;
    using const_iterator = std::vector<Item>::const_iterator;

    std::string &operator[](std::string_view key) {
        if (auto it = find(key); it != items_.end()) {
            return it->second;
        }
        items_.emplace_back(std::string{key}, std::string{});
        return items_.back().second;
    }

    [[nodiscard]] std::optional<std::string_view>
    get(std::string_view key) const {
        if (auto it = find(key); it != end()) {
            return it->second;
        }
        return std::nullopt;
    }

    [[nodiscard]] bool contains(std::string_view key) const {
        return find(key) != items_.end();
    }

    [[nodiscard]] iterator find(std::string_view key) {
        for (auto it = items_.begin(); it != items_.end(); ++it) {
            if (it->first == key) {
                return it;
            }
        }
        return items_.end();
    }

    [[nodiscard]] const_iterator find(std::string_view key) const {
        for (auto it = items_.begin(); it != items_.end(); ++it) {
            if (it->first == key) {
                return it;
            }
        }
        return items_.end();
    }

    [[nodiscard]] size_t size() const noexcept {
        return items_.size();
    }

    [[nodiscard]] size_t capacity() const noexcept {
        return items_.capacity();
    }

    [[nodiscard]] bool empty() const noexcept {
        return items_.empty();
    }

    void clear() noexcept {
        items_.clear();
    }

    [[nodiscard]] iterator begin() noexcept {
        return items_.begin();
    }
    [[nodiscard]] iterator end() noexcept {
        return items_.end();
    }
    [[nodiscard]] const_iterator begin() const noexcept {
        return items_.begin();
    }
    [[nodiscard]] const_iterator end() const noexcept {
        return items_.end();
    }

  private:
    std::vector<Item> items_;
};
} // namespace nexio::util