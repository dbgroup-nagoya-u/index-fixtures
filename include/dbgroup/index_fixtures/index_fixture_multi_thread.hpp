/*
 * Copyright 2021 Database Group, Nagoya University
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#ifndef DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_MULTI_THREAD_HPP
#define DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_MULTI_THREAD_HPP

// C++ standard libraries
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <random>
#include <thread>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>
#include <dbgroup/thread/id_manager.hpp>

// local sources
#include "dbgroup/index_fixtures/index_wrapper.hpp"
#include "dbgroup/index_fixtures/utility.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Fixture class definition
 *############################################################################*/

template <class IndexInfo>
class IndexMultiThreadFixture : public testing::Test
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = typename IndexInfo::Key::Data;
  using Payload = typename IndexInfo::Payload::Data;
  using Comp = typename IndexInfo::Key::Comp;
  using Index = typename IndexInfo::Index;
  using IndexWrapper_t = IndexWrapper<IndexInfo>;

 protected:
  /*##########################################################################*
   * Internal constants
   *##########################################################################*/

  /// @brief The number of records read by each scan in concurrent SMO tests.
  static constexpr size_t kScanSize = 1000;

  /// @brief The payload value after all the workers write each key once.
  static constexpr uint32_t kInitVal = kDisableRecordMerging ? 1 : kWorkerNum;

  /// @brief The increment of payload values after all the workers update each key.
  static constexpr uint32_t kUpdDelta = kDisableRecordMerging ? 0 : kWorkerNum;

  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  static void
  SetUpTestSuite()
  {
    dbgroup::thread::IDManager::SetMaxThreadNum(dbgroup::kMaxThreadCapacity);

    keys = PrepareTestData<Key>(kExecNum + 1);

    forward.reserve(kExecNum);
    for (size_t i = 0; i < kExecNum; ++i) {
      forward.emplace_back(i);
    }

    backward = forward;
    std::reverse(backward.begin(), backward.end());

    random = forward;
    std::mt19937_64 rand_engine{kRandomSeed};
    std::shuffle(random.begin(), random.end(), rand_engine);
  }

  static void
  TearDownTestSuite()
  {
    forward = {};
    backward = {};
    random = {};
    ReleaseTestData(keys);
  }

  void
  SetUp() override
  {
    ready_num_ = 0;
    is_ready_ = false;
  }

  void
  TearDown() override
  {
    index_ = nullptr;
  }

  /*##########################################################################*
   * Utility functions
   *##########################################################################*/

  void
  Preprocess(  //
      const AccessPattern pattern)
  {
    index_ = std::make_unique<IndexWrapper_t>(keys);
    pattern_ = pattern;
  }

  void
  PrepareTargetIDs(  //
      const size_t rec_num = kExecNum)
  {
    if (pattern_ == kSequential) {
      target_ids = &forward;
      pos = 0;
    } else if (pattern_ == kReverse) {
      target_ids = &backward;
      pos = 0;
    } else {  // pattern == kRandom
      target_ids = &random;
      pos = std::random_device{}() % kExecNum;
    }
    exec_num = rec_num;

    ++ready_num_;
    while (!is_ready_) {
      std::this_thread::yield();
    }
  }

  static auto
  GetID()  //
      -> size_t
  {
    const auto id = target_ids->at(pos);
    if (++pos >= exec_num) [[unlikely]] {
      pos = 0;
    }
    return id;
  }

  void
  RunMT(  //
      const std::function<void(size_t)>& func)
  {
    std::vector<std::thread> threads{};
    threads.reserve(kThreadNum);
    for (size_t i = 0; i < kThreadNum; ++i) {
      threads.emplace_back(func, i);
    }
    while (ready_num_ < kThreadNum) {
      std::this_thread::yield();
    }
    is_ready_ = true;
    for (auto&& t : threads) {
      t.join();
    }

    is_ready_ = false;
    ready_num_ = 0;
    index_->Barrier();
  }

  /*##########################################################################*
   * Functions for verification
   *##########################################################################*/

  void
  VerifyRead(  //
      const bool expect_success,
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasRead) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        const auto& ret = index_->Read(id);
        if (HasFailure()) return;

        if (expect_success) {
          ASSERT_TRUE(ret) << "[Read: RC]";
          ASSERT_EQ(static_cast<uint32_t>(ret.value()), expected_val) << "[Read: returned value]";
        } else {
          ASSERT_FALSE(ret) << "[Read: RC]";
        }
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] read...\n";
    RunMT(mt_worker);
  }

  void
  VerifyScanForward(  //
      [[maybe_unused]] const bool expect_success,
      [[maybe_unused]] const uint32_t expected_val)
  {
    if (!HasScan<Index, Key, Payload>()) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&](const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        auto id = GetID();
        if (id % kThreadNum != w_id || id > kExecNum - kThreadNum) continue;
        const auto end_id = id + kThreadNum;
        auto&& iter = index_->Scan(id, kClosed, end_id, kOpen);
        if (expect_success) {
          if constexpr (!kDisableScanVerifyTest) {
            iter.PrepareVerifier();
          }
          for (; iter; ++iter, ++id) {
            if (HasFailure()) return;
            const auto& [key, _] = *iter;
            ASSERT_TRUE(Equal<Comp>(key, keys[id])) << "[Scan: key]";
            ASSERT_EQ(GetPayloadValue<Payload>(iter), expected_val) << "[Scan: payload]";
          }
          if constexpr (!kDisableScanVerifyTest) {
            ASSERT_TRUE(iter.VerifySnapshot()) << "[Scan: snapshot read]";
            ASSERT_TRUE(iter.VerifyNoPhantom()) << "[Scan: phantom avoidance]";
          }
          ASSERT_EQ(id, end_id) << "[Scan: # of scanned records]";
        }
        ASSERT_FALSE(iter) << "[Scan: iterator reach end]";
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] scan forward...\n";
    RunMT(mt_worker);
  }

  void
  VerifyScanBackward(  //
      [[maybe_unused]] const bool expect_success,
      [[maybe_unused]] const uint32_t expected_val)
  {
    if (!HasScanBackward<Index, Key, Payload>()) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&](const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        auto id = GetID();
        if (id % kThreadNum != w_id || id < kThreadNum) continue;
        const auto begin_id = id - kThreadNum;
        auto&& iter = index_->ScanBackward(begin_id, kOpen, id, kClosed);
        if (expect_success) {
          if constexpr (!kDisableScanVerifyTest) {
            iter.PrepareVerifier();
          }
          for (; iter; ++iter, --id) {
            if (HasFailure()) return;
            const auto& [key, _] = *iter;
            ASSERT_TRUE(Equal<Comp>(key, keys[id])) << "[ScanBackward: key]";
            ASSERT_EQ(GetPayloadValue<Payload>(iter), expected_val) << "[ScanBackward: payload]";
          }
          if constexpr (!kDisableScanVerifyTest) {
            ASSERT_TRUE(iter.VerifySnapshot()) << "[ScanBackward: snapshot read]";
            ASSERT_TRUE(iter.VerifyNoPhantom()) << "[ScanBackward: phantom avoidance]";
          }
          ASSERT_EQ(id, begin_id) << "[ScanBackward: # of scanned records]";
        }
        ASSERT_FALSE(iter) << "[ScanBackward: iterator reach end]";
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] scan backward...\n";
    RunMT(mt_worker);
  }

  void
  VerifyWrite()
  {
    if (!IndexWrapper_t::kHasWrite) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        index_->Write(id);
        if (HasFailure()) return;
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] write...\n";
    RunMT(mt_worker);
  }

  void
  VerifyUpsert(  //
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasUpsert) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        const auto& ret = index_->Upsert(id);
        if (HasFailure()) return;

        if (ret) {
          ASSERT_LE(static_cast<uint32_t>(ret.value()), expected_val) << "[Upsert: returned value]";
        }
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] upsert...\n";
    RunMT(mt_worker);
  }

  void
  VerifyInsert(  //
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasInsert) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        const auto& ret = index_->Insert(id);
        if (HasFailure()) return;

        if (ret) {
          ASSERT_EQ(static_cast<uint32_t>(ret.value()), expected_val) << "[Insert: returned value]";
        }
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] insert...\n";
    RunMT(mt_worker);
  }

  void
  VerifyUpdate(  //
      const bool expect_success,
      const uint32_t max_expected_val)
  {
    if (!IndexWrapper_t::kHasUpdate) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        const auto& ret = index_->Update(id);
        if (HasFailure()) return;

        if (expect_success) {
          ASSERT_TRUE(ret) << "[Update: RC]";
          ASSERT_LE(static_cast<uint32_t>(ret.value()), max_expected_val)
              << "[Update: returned value]";
        } else {
          ASSERT_FALSE(ret) << "[Update: RC]";
        }
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] update...\n";
    RunMT(mt_worker);
  }

  void
  VerifyDelete(  //
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasDelete) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    auto mt_worker = [&]([[maybe_unused]] const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        const auto& ret = index_->Delete(id);
        if (HasFailure()) return;

        if (ret) {
          ASSERT_EQ(static_cast<uint32_t>(ret.value()), expected_val) << "[Delete: returned value]";
        }
      }
      index_->TearDown();
    };

    std::cout << "  [dbgroup] delete...\n";
    RunMT(mt_worker);
  }

  /*##########################################################################*
   * Functions for test definitions
   *##########################################################################*/

  void
  VerifyWriteWith(  //
      const bool write_twice,
      const bool with_delete,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasWrite                        //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = !with_delete || write_twice;
    Preprocess(pattern);

    const auto upd_delta = with_delete ? kInitVal : kUpdDelta;
    uint32_t expected_val = kInitVal;
    VerifyWrite();

    if (with_delete) {
      VerifyDelete(expected_val);
      expected_val = 0;
    }

    if (write_twice) {
      expected_val += upd_delta;
      VerifyWrite();
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(expect_success, expected_val);
    VerifyScanBackward(expect_success, expected_val);
  }

  void
  VerifyUpsertWith(  //
      const bool write_twice,
      const bool with_delete,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasUpsert                       //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = !with_delete || write_twice;
    Preprocess(pattern);

    const auto upd_delta = with_delete ? kInitVal : kUpdDelta;
    uint32_t expected_val = kInitVal;
    VerifyUpsert(expected_val);

    if (with_delete) {
      VerifyDelete(expected_val);
      expected_val = 0;
    }

    if (write_twice) {
      expected_val += upd_delta;
      VerifyUpsert(expected_val);
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(expect_success, expected_val);
    VerifyScanBackward(expect_success, expected_val);
  }

  void
  VerifyInsertWith(  //
      const bool write_twice,
      const bool with_delete,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasInsert                       //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = !with_delete || write_twice;
    Preprocess(pattern);

    const uint32_t expected_val = 1;
    VerifyInsert(expected_val);

    if (with_delete) {
      VerifyDelete(expected_val);
    }

    if (write_twice) {
      VerifyInsert(expected_val);
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(expect_success, expected_val);
    VerifyScanBackward(expect_success, expected_val);
  }

  void
  VerifyUpdateWith(  //
      const bool with_write,
      const bool with_delete,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasUpdate                       //
        || (with_write && !IndexWrapper_t::kHasWrite)     //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = with_write && !with_delete;
    Preprocess(pattern);

    uint32_t expected_val = 0;
    if (with_write) {
      expected_val = kInitVal;
      VerifyWrite();
    }

    if (with_delete) {
      VerifyDelete(expected_val);
    }

    expected_val += kUpdDelta;
    VerifyUpdate(expect_success, expected_val);

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(expect_success, expected_val);
    VerifyScanBackward(expect_success, expected_val);
  }

  void
  VerifyDeleteWith(  //
      const bool with_write,
      const bool with_delete,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasDelete                     //
        || (with_write && !IndexWrapper_t::kHasWrite))  //
    {
      GTEST_SKIP();
    }

    Preprocess(pattern);

    uint32_t expected_val = 0;
    if (with_write) {
      VerifyWrite();
      expected_val = kInitVal;
    }

    if (with_delete) {
      VerifyDelete(expected_val);
    }

    VerifyDelete(expected_val);

    VerifyRead(kExpectFailed, expected_val);
    VerifyScanForward(kExpectFailed, expected_val);
    VerifyScanBackward(kExpectFailed, expected_val);
  }

  void
  VerifyConcurrentSMOs()
  {
    constexpr size_t kRepeatNum = 5;
    constexpr size_t kDeleteThread = kThreadNum * 1 / 4;
    constexpr size_t kReadThread = kThreadNum * 2 / 4;
    constexpr size_t kScanThread = kThreadNum * 3 / 4;
    constexpr size_t kMaxVal = kRepeatNum * kWorkerNum;
    std::atomic_size_t counter{};

    if (!IndexWrapper_t::kHasWrite           //
        || !IndexWrapper_t::kHasDelete       //
        || !HasScan<Index, Key, Payload>())  //
    {
      GTEST_SKIP();
    }

    auto mt_worker = [&](const size_t w_id) -> void {
      PrepareTargetIDs();
      index_->SetUp();
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto id = GetID();
        if (w_id >= kScanThread) {
          auto&& iter = index_->Scan(id);
          for (size_t i = 0; iter && i < kScanSize; ++iter, ++i) {
            const auto& val = GetPayloadValue<Payload>(iter);
            ASSERT_GE(val, 0) << "[Scan: read value]";
            ASSERT_LE(val, kMaxVal) << "[Scan: read value]";
            if (HasFailure() || counter >= kScanThread) return;
          }
        } else if (w_id >= kReadThread) {
          const auto& ret = index_->Read(id);
          if (ret) {
            const auto& val = *ret;
            ASSERT_GE(val, 0) << "[Read: read value]";
            ASSERT_LE(val, kMaxVal) << "[Read: read value]";
          }
        } else if (w_id >= kDeleteThread) {
          index_->Delete(id);
        } else {
          index_->Write(id);
        }
        if (HasFailure()) break;
      }
      counter += 1;
      index_->TearDown();
    };

    Preprocess(kRandom);
    std::cout << "  [dbgroup] initialization...\n";
    for (size_t i = 0; i < kRepeatNum && !HasFailure(); ++i) {
      std::cout << "  [dbgroup] repeat #" << i << "...\n";
      counter = 0;
      RunMT(mt_worker);
    }
  }

  void
  VerifyBulkloadWith(  //
      const WriteOperation write_ops,
      const AccessPattern pattern)
  {
    if (!HasBulkload<Index, Key, Payload>()                        //
        || (write_ops == kWrite && !IndexWrapper_t::kHasWrite)     //
        || (write_ops == kUpsert && !IndexWrapper_t::kHasUpsert)   //
        || (write_ops == kInsert && !IndexWrapper_t::kHasInsert)   //
        || (write_ops == kUpdate && !IndexWrapper_t::kHasUpdate)   //
        || (write_ops == kDelete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    Preprocess(pattern);
    auto expect_success = true;
    uint32_t expected_val = 1;

    std::cout << "  [dbgroup] bulkload...\n";
    index_->Bulkload();
    switch (write_ops) {
      case kWrite:
        expected_val += kUpdDelta;
        VerifyWrite();
        break;
      case kUpsert:
        expected_val += kUpdDelta;
        VerifyUpsert(expected_val);
        break;
      case kInsert:
        VerifyInsert(expected_val);
        break;
      case kUpdate:
        expected_val += kUpdDelta;
        VerifyUpdate(kExpectSuccess, expected_val);
        break;
      case kDelete:
        VerifyDelete(expected_val);
        expect_success = false;
        break;
      case kWithoutWrite:
      default:
        break;
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(expect_success, expected_val);
    VerifyScanBackward(expect_success, expected_val);
  }

  /*##########################################################################*
   * Static member variables
   *##########################################################################*/

  /// @brief Actual keys.
  static inline std::vector<Key> keys;

  /// @brief Target IDs for sequential accesses in forward order.
  static inline std::vector<size_t> forward;

  /// @brief Target IDs for sequential accesses in backward order.
  static inline std::vector<size_t> backward;

  /// @brief Target IDs for random accesses.
  static inline std::vector<size_t> random;

  /// @brief Record IDs for testing.
  static thread_local inline const std::vector<size_t>* target_ids;

  /// @brief The current position on `target_ids`.
  static thread_local inline size_t pos;

  /// @brief The number of executions.
  static thread_local inline size_t exec_num;

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief An index for testing
  std::unique_ptr<IndexWrapper_t> index_{};

  /// @brief The number of threads that are ready for testing.
  std::atomic_size_t ready_num_{};

  /// @brief A flag for indicating ready.
  std::atomic_bool is_ready_{};

  /// @brief An access pattern for testing.
  AccessPattern pattern_{};
};

/*############################################################################*
 * Declaration of type-parameterized tests
 *############################################################################*/

TYPED_TEST_SUITE_P(IndexMultiThreadFixture);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

/*----------------------------------------------------------------------------*
 * Write operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, SequentialWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Upsert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Insert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, SequentialInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Update operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Delete operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, SequentialDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, SequentialDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, ReverseDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, RandomDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Concurrent Split/Merge
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, ConcurrentMixedOperationsSucceed)
{
  TestFixture::VerifyConcurrentSMOs();
}

/*----------------------------------------------------------------------------*
 * Bulkload operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithoutAdditionalWriteOperations)
{
  TestFixture::VerifyBulkloadWith(kWithoutWrite, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithSequentialWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithSequentialInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithSequentialUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithSequentialDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kSequential);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithReverseWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithReverseInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithReverseUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithReverseDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kReverse);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithRandomWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithRandomInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithRandomUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kRandom);
}

TYPED_TEST_P(IndexMultiThreadFixture, BulkloadWithRandomDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kRandom);
}

/*############################################################################*
 * Registration of type-parameterized tests
 *############################################################################*/

REGISTER_TYPED_TEST_SUITE_P(  //
    IndexMultiThreadFixture,
    SequentialWriteWithUniqueKeysSucceed,
    SequentialWriteWithDuplicateKeysSucceed,
    SequentialWriteWithDeletedKeysSucceed,
    ReverseWriteWithUniqueKeysSucceed,
    ReverseWriteWithDuplicateKeysSucceed,
    ReverseWriteWithDeletedKeysSucceed,
    RandomWriteWithUniqueKeysSucceed,
    RandomWriteWithDuplicateKeysSucceed,
    RandomWriteWithDeletedKeysSucceed,
    SequentialUpsertWithUniqueKeysSucceed,
    SequentialUpsertWithDuplicateKeysSucceed,
    SequentialUpsertWithDeletedKeysSucceed,
    ReverseUpsertWithUniqueKeysSucceed,
    ReverseUpsertWithDuplicateKeysSucceed,
    ReverseUpsertWithDeletedKeysSucceed,
    RandomUpsertWithUniqueKeysSucceed,
    RandomUpsertWithDuplicateKeysSucceed,
    RandomUpsertWithDeletedKeysSucceed,
    SequentialInsertWithUniqueKeysSucceed,
    SequentialInsertWithDuplicateKeysFail,
    SequentialInsertWithDeletedKeysSucceed,
    ReverseInsertWithUniqueKeysSucceed,
    ReverseInsertWithDuplicateKeysFail,
    ReverseInsertWithDeletedKeysSucceed,
    RandomInsertWithUniqueKeysSucceed,
    RandomInsertWithDuplicateKeysFail,
    RandomInsertWithDeletedKeysSucceed,
    SequentialUpdateWithDuplicateKeysSucceed,
    SequentialUpdateWithNotInsertedKeysFail,
    SequentialUpdateWithDeletedKeysFail,
    ReverseUpdateWithDuplicateKeysSucceed,
    ReverseUpdateWithNotInsertedKeysFail,
    ReverseUpdateWithDeletedKeysFail,
    RandomUpdateWithDuplicateKeysSucceed,
    RandomUpdateWithNotInsertedKeysFail,
    RandomUpdateWithDeletedKeysFail,
    SequentialDeleteWithDuplicateKeysSucceed,
    SequentialDeleteWithNotInsertedKeysFail,
    SequentialDeleteWithDeletedKeysFail,
    ReverseDeleteWithDuplicateKeysSucceed,
    ReverseDeleteWithNotInsertedKeysFail,
    ReverseDeleteWithDeletedKeysFail,
    RandomDeleteWithDuplicateKeysSucceed,
    RandomDeleteWithNotInsertedKeysFail,
    RandomDeleteWithDeletedKeysFail,
    ConcurrentMixedOperationsSucceed,
    BulkloadWithoutAdditionalWriteOperations,
    BulkloadWithSequentialWrite,
    BulkloadWithSequentialInsert,
    BulkloadWithSequentialUpdate,
    BulkloadWithSequentialDelete,
    BulkloadWithReverseWrite,
    BulkloadWithReverseInsert,
    BulkloadWithReverseUpdate,
    BulkloadWithReverseDelete,
    BulkloadWithRandomWrite,
    BulkloadWithRandomInsert,
    BulkloadWithRandomUpdate,
    BulkloadWithRandomDelete);

}  // namespace dbgroup::index::test

#endif  // DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_MULTI_THREAD_HPP
