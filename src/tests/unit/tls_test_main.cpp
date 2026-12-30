// main() for test programs that use gRPC with TLS. Like kvstore-node, it leaves
// without the exit handlers of libraries: gRPC threads that are still ending use
// the state that OpenSSL frees there, which crashed the program after its tests
// had passed.
#include <gtest/gtest.h>

#include <cstdio>
#include <cstdlib>

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    const int rc = RUN_ALL_TESTS();
    std::fflush(nullptr);
    std::_Exit(rc);
}
