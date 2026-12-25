#pragma once

#include <initializer_list>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

namespace unit {

inline void check(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

struct Case {
    std::string_view name;
    void (*body)();
};

inline int run(std::initializer_list<Case> cases) {
    int failed = 0;
    for (const auto& test : cases) {
        try {
            test.body();
            std::cout << "PASS " << test.name << '\n';
        } catch (const std::exception& error) {
            ++failed;
            std::cerr << "FAIL " << test.name << ": " << error.what() << '\n';
        }
    }
    return failed ? 1 : 0;
}

}  // namespace unit

namespace ffsys::test {

inline std::vector<::unit::Case>& Registry() {
    static std::vector<::unit::Case> cases;
    return cases;
}

struct Registrar {
    Registrar(std::string_view name, void (*fn)()) {
        Registry().push_back(::unit::Case{name, fn});
    }
};

inline int RunAllTests() {
    int failed = 0;
    for (const auto& test : Registry()) {
        try {
            test.body();
            std::cout << "PASS " << test.name << '\n';
        } catch (const std::exception& error) {
            ++failed;
            std::cerr << "FAIL " << test.name << ": " << error.what() << '\n';
        }
    }
    return failed ? 1 : 0;
}

}  // namespace ffsys::test

#define FFS_TEST(Name)                                                                       \
    static void FfsTestBody_##Name();                                                        \
    static ::ffsys::test::Registrar FfsTestReg_##Name(#Name, &FfsTestBody_##Name);           \
    static void FfsTestBody_##Name()

#define FFS_EXPECT_TRUE(cond)                                                                \
    do {                                                                                     \
        if (!(cond)) {                                                                       \
            std::ostringstream _oss;                                                         \
            _oss << __FILE__ << ":" << __LINE__ << " expected true: " << #cond;              \
            throw std::runtime_error(_oss.str());                                            \
        }                                                                                    \
    } while (0)

#define FFS_EXPECT_EQ(a, b)                                                                  \
    do {                                                                                     \
        const auto _va = (a);                                                                \
        const auto _vb = (b);                                                                \
        if (!(_va == _vb)) {                                                                 \
            std::ostringstream _oss;                                                         \
            _oss << __FILE__ << ":" << __LINE__ << " expected equal: " << #a << " == " << #b; \
            throw std::runtime_error(_oss.str());                                            \
        }                                                                                    \
    } while (0)

#define FFS_EXPECT_OK(st)                                                                    \
    do {                                                                                     \
        const auto _st = (st);                                                               \
        if (!_st.ok()) {                                                                     \
            std::ostringstream _oss;                                                         \
            _oss << __FILE__ << ":" << __LINE__ << " expected OK (" << #st << "), got: "     \
                 << _st.message();                                                           \
            throw std::runtime_error(_oss.str());                                            \
        }                                                                                    \
    } while (0)
