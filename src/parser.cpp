#include "mini_redis/parser.hpp"

#include <cctype>

namespace mini_redis {

ParseError::ParseError(const std::string& message) : std::runtime_error(message) {}

std::string toUpperAscii(std::string_view value) {
    std::string out;
    out.reserve(value.size());
    for (const auto ch : value) {
        out.push_back(static_cast<char>(std::toupper(static_cast<unsigned char>(ch))));
    }
    return out;
}

std::vector<std::string> parseCommandLine(std::string_view line) {
    std::vector<std::string> tokens;
    std::string token;
    bool inside_quotes = false;
    char quote_char = '\0';
    bool after_backslash = false;
    // This is distinct from token.empty() so SET x "" keeps the empty value.
    bool have_token = false;

    auto flush = [&]() {
        if (have_token) {
            tokens.push_back(std::move(token));
            token.clear();
            have_token = false;
        }
    };

    for (const char ch : line) {
        if (after_backslash) {
            switch (ch) {
                case 'n':
                    token.push_back('\n');
                    break;
                case 'r':
                    token.push_back('\r');
                    break;
                case 't':
                    token.push_back('\t');
                    break;
                default:
                    token.push_back(ch);
                    break;
            }
            after_backslash = false;
            have_token = true;
            continue;
        }

        if (ch == '\\') {
            after_backslash = true;
            have_token = true;
            continue;
        }

        if (inside_quotes) {
            if (ch == quote_char) {
                inside_quotes = false;
            } else {
                token.push_back(ch);
            }
            have_token = true;
            continue;
        }

        if (ch == '"' || ch == '\'') {
            inside_quotes = true;
            quote_char = ch;
            have_token = true;
            continue;
        }

        if (std::isspace(static_cast<unsigned char>(ch))) {
            flush();
            continue;
        }

        token.push_back(ch);
        have_token = true;
    }

    if (after_backslash) {
        token.push_back('\\');
        have_token = true;
    }
    if (inside_quotes) {
        throw ParseError("unterminated quoted string");
    }
    flush();
    return tokens;
}

} // namespace mini_redis
