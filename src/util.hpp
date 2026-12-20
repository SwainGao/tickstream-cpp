#pragma once

#include <string>
#include <string_view>

namespace tickstream::detail {

inline bool is_ascii_alnum(unsigned char c) noexcept {
  return (c >= '0' && c <= '9') || (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z');
}

inline unsigned char ascii_to_upper(unsigned char c) noexcept {
  return (c >= 'a' && c <= 'z') ? static_cast<unsigned char>(c - ('a' - 'A')) : c;
}

inline unsigned char ascii_to_lower(unsigned char c) noexcept {
  return (c >= 'A' && c <= 'Z') ? static_cast<unsigned char>(c + ('a' - 'A')) : c;
}

inline std::string to_upper_ascii(std::string_view s) {
  std::string out;
  out.resize(s.size());
  for (std::size_t i = 0; i < s.size(); ++i) {
    out[i] = static_cast<char>(ascii_to_upper(static_cast<unsigned char>(s[i])));
  }
  return out;
}

inline std::string to_lower_ascii(std::string_view s) {
  std::string out;
  out.resize(s.size());
  for (std::size_t i = 0; i < s.size(); ++i) {
    out[i] = static_cast<char>(ascii_to_lower(static_cast<unsigned char>(s[i])));
  }
  return out;
}

inline void url_encode_to(std::string& out, std::string_view s) {
  static constexpr char kHex[] = "0123456789ABCDEF";
  for (char ch : s) {
    const unsigned char c = static_cast<unsigned char>(ch);
    if (is_ascii_alnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
      out.push_back(static_cast<char>(c));
    } else {
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0f]);
    }
  }
}

inline std::string url_encode(std::string_view s) {
  std::string out;
  out.reserve(s.size());
  url_encode_to(out, s);
  return out;
}

inline bool has_crlf(std::string_view s) noexcept {
  for (char c : s) {
    if (c == '\r' || c == '\n') return true;
  }
  return false;
}

}  // namespace tickstream::detail
