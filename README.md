# Index Fixtures

This repository is a collection of fixtures for testing index implementations.

## Build Options

- `DBGROUP_TEST_DISABLE_RECORD_MERGING`: Make Write/Upsert/Update operations overwrite records (default `ON`).
- `DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST`: Disable scan verification (avoiding phantom read) tests (default `ON`).
- `DBGROUP_TEST_THREAD_NUM`: The maximum number of threads to perform unit tests (default `2`).
- `DBGROUP_TEST_EXEC_NUM`: The number of executions per a thread (default `1E5`).
- `DBGROUP_TEST_PAGE_SIZE`: The page size for indexes whose builders have `SetPageSize` (default `0`, i.e., the default page size of each index).
- `DBGROUP_TEST_MAX_VARLEN_KEY_SIZE`: The expected maximum size of a variable-length key (default `32`).
- `DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE`: The expected maximum size of a variable-length payload (default `32`).
- `DBGROUP_TEST_RANDOM_SEED`: A fixed seed value to reproduce unit tests (default `0`).
- `DBGROUP_TEST_OVERRIDE_MIMALLOC`: Override entire memory allocation with mimalloc (default `OFF`).

### Additional Build Options for Distributed Indexes

- `DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_NUM`: The number of servers in a cluster (default `1`).
- `DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_ID`: The ID of this server in a cluster (default `0`).

## Usage

The unit tests are provided as type-parameterized tests of GoogleTest. Include a fixture header and instantiate its tests with your index and its key/payload types.

```cpp
// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index_fixtures/index_fixture.hpp>
#include <dbgroup/index_fixtures/utility.hpp>

// local sources
#include "your_index.hpp"

namespace dbgroup::index::test
{
template <class Key, class Payload, class Comp>
using Index = YourIndex<Key, Payload, Comp>;

using TestTargets = ::testing::Types<  //
    IndexInfo<Index, UInt8, UInt8>,    // fixed-length keys/payloads
    IndexInfo<Index, Var, VarPay>      // variable-length keys/payloads
    >;
INSTANTIATE_TYPED_TEST_SUITE_P(YourIndex, IndexFixture, TestTargets);

}  // namespace dbgroup::index::test
```

Use `index_fixture_multi_thread.hpp` and `IndexMultiThreadFixture` for multi-threaded tests. The names of tests have a given prefix (e.g., `YourIndex/IndexFixture/0.ReadWithEmptyIndexFail`). Tests are skipped if your index does not provide the APIs used in them. See the `test` directory for sample files.
