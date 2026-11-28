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

#ifndef DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_HPP
#define DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_HPP

// C++ standard libraries
#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <random>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_fixtures/index_wrapper.hpp"
#include "dbgroup/index_fixtures/utility.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Fixture class definition
 *############################################################################*/

template <class IndexInfo>
class IndexFixture : public ::testing::Test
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

  static constexpr size_t kRecNumWithoutSMOs = 10;
  static constexpr size_t kRecNumWithLeafSMOs = 1000;
  static constexpr size_t kRecNumWithInternalSMOs = 30000;
  static constexpr uint32_t kUpdDelta = kDisableRecordMerging ? 0 : 1;

  /*##########################################################################*
   * Setup/Teardown
   *##########################################################################*/

  static void
  SetUpTestSuite()
  {
    keys = PrepareTestData<Key>(kExecNum);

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
  }

  void
  TearDown() override
  {
    if (index_) {
      index_->TearDown();
      index_ = nullptr;
    }
  }

  /*##########################################################################*
   * Utility functions
   *##########################################################################*/

  void
  Preprocess(  //
      const AccessPattern pattern = kSequential,
      const size_t rec_num = kExecNum)
  {
    index_ = std::make_unique<IndexWrapper_t>(keys);
    index_->SetUp();
    exec_num_ = rec_num;
    if (pattern == kSequential) {
      target_ids_ = &forward;
    } else if (pattern == kReverse) {
      target_ids_ = &backward;
    } else {  // pattern == kRandom
      target_ids_ = &random;
    }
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

    std::cout << "  [dbgroup] read...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->Read(id);
      if (HasFailure()) return;

      if (expect_success) {
        ASSERT_TRUE(ret) << "[Read: RC]";
        ASSERT_EQ(ret, expected_val) << "[Read: returned value]";
      } else {
        ASSERT_FALSE(ret) << "[Read: RC]";
      }
    }
  }

  void
  VerifyScanForward(  //
      [[maybe_unused]] const size_t rec_num,
      [[maybe_unused]] const bool expect_success,
      [[maybe_unused]] const uint32_t expected_val)
  {
    if (!HasScan<Index, Key, Payload>()) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] scan forward...\n";
    auto&& iter = index_->Scan();
    if (expect_success) {
      if constexpr (!kDisableScanVerifyTest) {
        iter.PrepareVerifier();
      }

      size_t i = 0;
      for (; !HasFailure() && iter && i < rec_num; ++iter, ++i) {
        const auto& [key, _] = *iter;
        ASSERT_TRUE(Equal<Comp>(key, keys[i])) << "[Scan: key]";
        ASSERT_EQ(GetPayloadValue<Payload>(iter), expected_val) << "[Scan: payload]";
      }
      ASSERT_EQ(i, rec_num) << "[Scan: # of records]";

      if constexpr (!kDisableScanVerifyTest) {
        ASSERT_TRUE(iter.VerifySnapshot()) << "[Scan: snapshot read]";
        ASSERT_TRUE(iter.VerifyNoPhantom()) << "[Scan: phantom avoidance]";
      }
    }
    ASSERT_FALSE(iter) << "[Scan: iterator]";
  }

  void
  VerifyScanBackward(  //
      [[maybe_unused]] const size_t rec_num,
      [[maybe_unused]] const bool expect_success,
      [[maybe_unused]] const uint32_t expected_val)
  {
    if (!HasScanBackward<Index, Key, Payload>()) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] scan backward...\n";
    auto&& iter = index_->ScanBackward();
    if (expect_success) {
      if constexpr (!kDisableScanVerifyTest) {
        iter.PrepareVerifier();
      }

      auto i = static_cast<int32_t>(rec_num - 1);
      for (; !HasFailure() && iter && i >= 0; ++iter, --i) {
        const auto& [key, _] = *iter;
        ASSERT_TRUE(Equal<Comp>(key, keys[i])) << "[ScanBackward: key]";
        ASSERT_EQ(GetPayloadValue<Payload>(iter), expected_val) << "[ScanBackward: payload]";
      }
      ASSERT_EQ(i, -1) << "[ScanBackward: # of records]";

      if constexpr (!kDisableScanVerifyTest) {
        ASSERT_TRUE(iter.VerifySnapshot()) << "[ScanBackward: snapshot read]";
        ASSERT_TRUE(iter.VerifyNoPhantom()) << "[ScanBackward: phantom avoidance]";
      }
    }
    ASSERT_FALSE(iter) << "[ScanBackward: iterator]";
  }

  void
  VerifyWrite()
  {
    if (!IndexWrapper_t::kHasWrite) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] write...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      index_->Write(id);
      if (HasFailure()) return;
    }
  }

  void
  VerifyUpsert(  //
      const bool expect_insert = true,
      const uint32_t expected_val = 0)
  {
    if (!IndexWrapper_t::kHasUpsert) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] upsert...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->Upsert(id);
      if (HasFailure()) return;

      if (expect_insert) {
        ASSERT_FALSE(ret) << "[Upsert: RC]";
      } else {
        ASSERT_TRUE(ret) << "[Upsert: RC]";
        ASSERT_EQ(ret, expected_val) << "[Upsert: returned value]";
      }
    }
  }

  void
  VerifyInsert(  //
      const bool expect_success,
      const uint32_t expected_val = 0)
  {
    if (!IndexWrapper_t::kHasInsert) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] insert...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->Insert(id);
      if (HasFailure()) return;

      if (expect_success) {
        ASSERT_FALSE(ret) << "[Insert: RC]";
      } else {
        ASSERT_TRUE(ret) << "[Insert: RC]";
        ASSERT_EQ(ret, expected_val) << "[Insert: returned value]";
      }
    }
  }

  void
  VerifyUpdate(  //
      const bool expect_success,
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasUpdate) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] update...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->Update(id);
      if (HasFailure()) return;

      if (expect_success) {
        ASSERT_TRUE(ret) << "[Update: RC]";
        ASSERT_EQ(ret, expected_val) << "[Update: returned value]";
      } else {
        ASSERT_FALSE(ret) << "[Update: RC]";
      }
    }
  }

  void
  VerifyDelete(  //
      const bool expect_success,
      const uint32_t expected_val)
  {
    if (!IndexWrapper_t::kHasDelete) {
      GTEST_SKIP() << "[" << __func__ << ": not implemented]";
    }
    if (HasFailure()) return;

    std::cout << "  [dbgroup] delete...\n";
    for (size_t i = 0; i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->Delete(id);
      if (HasFailure()) return;

      if (expect_success) {
        ASSERT_TRUE(ret) << "[Delete: RC]";
        ASSERT_EQ(ret, expected_val) << "[Delete: returned value]";
      } else {
        ASSERT_FALSE(ret) << "[Delete: RC]";
      }
    }
  }

  /**
   * @param begin The first ID.
   * @param end The ID just after the last one.
   * @param step The step between IDs.
   * @return IDs in [begin, end) with a given step.
   */
  static auto
  MakeIDs(  //
      const size_t begin,
      const size_t end,
      const size_t step = 1)  //
      -> std::vector<size_t>
  {
    std::vector<size_t> ids{};
    for (auto id = begin; id < end; id += step) {
      ids.emplace_back(id);
    }
    return ids;
  }

  /**
   * @brief Write (or insert) records with given IDs.
   *
   * @param ids Target IDs.
   * @param val A payload value.
   */
  void
  WriteRecords(  //
      const std::vector<size_t>& ids,
      const uint32_t val = 1)
  {
    std::cout << "  [dbgroup] initialization...\n";
    for (const auto id : ids) {
      if (HasFailure()) return;
      if constexpr (IndexWrapper_t::kHasWrite) {
        index_->Write(id, val);
      } else {
        index_->Insert(id, val);
      }
    }
  }

  /**
   * @brief Delete records with given IDs.
   *
   * @param ids Target IDs.
   */
  void
  DeleteRecords(  //
      const std::vector<size_t>& ids)
  {
    for (const auto id : ids) {
      if (HasFailure()) return;
      ASSERT_TRUE(index_->Delete(id)) << "[Delete: RC]";
    }
  }

  /**
   * @brief Verify a range scan with given boundary keys.
   *
   * @param forward A flag for scanning in forward order.
   * @param b_id The ID of a begin key (if exist).
   * @param b_closed A flag for including the begin key.
   * @param e_id The ID of an end key (if exist).
   * @param e_closed A flag for including the end key.
   * @param expected_ids The IDs of records to be scanned in ascending order.
   * @param expected_val The expected value of scanned payloads.
   */
  void
  VerifyScanRange(  //
      const bool forward,
      const std::optional<size_t>& b_id,
      const bool b_closed,
      const std::optional<size_t>& e_id,
      const bool e_closed,
      const std::vector<size_t>& expected_ids,
      const uint32_t expected_val = 1)
  {
    if (HasFailure()) return;

    auto verify = [&](auto&& iter) {
      const auto num = expected_ids.size();
      size_t n = 0;
      for (; !HasFailure() && iter && n < num; ++iter, ++n) {
        const auto id = expected_ids[forward ? n : num - 1 - n];
        const auto& [key, _] = *iter;
        ASSERT_TRUE(Equal<Comp>(key, keys[id])) << "[Scan: key]";
        ASSERT_EQ(GetPayloadValue<Payload>(iter), expected_val) << "[Scan: payload]";
      }
      ASSERT_EQ(n, num) << "[Scan: # of records]";
      ASSERT_FALSE(iter) << "[Scan: iterator]";
    };
    if (forward) {
      verify(index_->Scan(b_id, b_closed, e_id, e_closed));
    } else {
      verify(index_->ScanBackward(b_id, b_closed, e_id, e_closed));
    }
  }

  /**
   * @param ids The IDs of stored records in ascending order.
   * @param b_id The ID of a begin key (if exist).
   * @param b_closed A flag for including the begin key.
   * @param e_id The ID of an end key (if exist).
   * @param e_closed A flag for including the end key.
   * @return The IDs of stored records in a given range.
   */
  static auto
  FilterIDs(  //
      const std::vector<size_t>& ids,
      const std::optional<size_t>& b_id,
      const bool b_closed,
      const std::optional<size_t>& e_id,
      const bool e_closed)  //
      -> std::vector<size_t>
  {
    std::vector<size_t> ret{};
    for (const auto id : ids) {
      if (b_id && (id < *b_id || (id == *b_id && !b_closed))) continue;
      if (e_id && (id > *e_id || (id == *e_id && !e_closed))) continue;
      ret.emplace_back(id);
    }
    return ret;
  }

  /**
   * @retval true If this index cannot perform scans in a given direction.
   * @retval false Otherwise.
   */
  static constexpr auto
  CannotScan(  //
      const bool forward) noexcept
  {
    return (forward ? !HasScan<Index, Key, Payload>() : !HasScanBackward<Index, Key, Payload>())
           || (!IndexWrapper_t::kHasWrite && !IndexWrapper_t::kHasInsert);
  }

  /*##########################################################################*
   * Functions for test definitions
   *##########################################################################*/

  void
  VerifyReadEmptyIndex()
  {
    Preprocess();
    VerifyRead(kExpectFailed, 0);
  }

  void
  VerifyScanForwardWith(  //
      const bool closed)
  {
    if (!HasScan<Index, Key, Payload>()                                  //
        || (!IndexWrapper_t::kHasWrite && !IndexWrapper_t::kHasInsert))  //
    {
      GTEST_SKIP();
    }

    Preprocess();

    std::cout << "  [dbgroup] initialization...\n";
    for (size_t i = 0; !HasFailure() && i < kExecNum; ++i) {
      if constexpr (IndexWrapper_t::kHasWrite) {
        index_->Write(i);
      } else {
        index_->Insert(i);
      }
    }

    std::cout << "  [dbgroup] scan forward...\n";
    const size_t rec_num = kExecNum - (closed ? 0 : 1);
    auto&& iter = index_->Scan(0, closed, kExecNum - 1, closed);
    size_t i = closed ? 0 : 1;
    for (; !HasFailure() && iter && i < rec_num; ++iter, ++i) {
      const auto& [key, _] = *iter;
      ASSERT_TRUE(Equal<Comp>(key, keys[i])) << "[Scan: key]";
      ASSERT_EQ(GetPayloadValue<Payload>(iter), 1) << "[Scan: payload]";
    }
    ASSERT_EQ(i, rec_num) << "[Scan: # of records]";
    ASSERT_FALSE(iter) << "[Scan: iterator]";
  }

  void
  VerifyScanBackwardWith(  //
      const bool closed)
  {
    if (!HasScanBackward<Index, Key, Payload>()                          //
        || (!IndexWrapper_t::kHasWrite && !IndexWrapper_t::kHasInsert))  //
    {
      GTEST_SKIP();
    }

    Preprocess();

    std::cout << "  [dbgroup] initialization...\n";
    for (size_t i = 0; !HasFailure() && i < kExecNum; ++i) {
      if constexpr (IndexWrapper_t::kHasWrite) {
        index_->Write(i);
      } else {
        index_->Insert(i);
      }
    }

    std::cout << "  [dbgroup] scan backward...\n";
    const int32_t end_pos = closed ? -1 : 0;
    auto&& iter = index_->ScanBackward(0, closed, kExecNum - 1, closed);
    auto i = static_cast<int32_t>(kExecNum - (closed ? 1 : 2));
    for (; !HasFailure() && iter && i > end_pos; ++iter, --i) {
      const auto& [key, _] = *iter;
      ASSERT_TRUE(Equal<Comp>(key, keys[i])) << "[ScanBackward: key]";
      ASSERT_EQ(GetPayloadValue<Payload>(iter), 1) << "[ScanBackward: payload]";
    }
    ASSERT_EQ(i, end_pos) << "[ScanBackward: # of records]";
    ASSERT_FALSE(iter) << "[ScanBackward: iterator]";
  }

  void
  VerifyWriteWith(  //
      const bool write_twice,
      const bool with_delete,
      const AccessPattern pattern,
      const size_t ops_num = kExecNum)
  {
    if (!IndexWrapper_t::kHasWrite                        //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = !with_delete || write_twice;
    Preprocess(pattern, ops_num);

    const auto upd_delta = with_delete ? 1 : kUpdDelta;
    uint32_t expected_val = 1;
    VerifyWrite();

    if (with_delete) {
      VerifyDelete(kExpectSuccess, expected_val);
      expected_val = 0;
    }

    if (write_twice) {
      VerifyWrite();
      expected_val += upd_delta;
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(ops_num, expect_success, expected_val);
    VerifyScanBackward(ops_num, expect_success, expected_val);
  }

  void
  VerifyUpsertWith(  //
      const bool write_twice,
      const bool with_delete,
      const AccessPattern pattern,
      const size_t ops_num = kExecNum)
  {
    if (!IndexWrapper_t::kHasUpsert                       //
        || (with_delete && !IndexWrapper_t::kHasDelete))  //
    {
      GTEST_SKIP();
    }

    const auto expect_success = !with_delete || write_twice;
    Preprocess(pattern, ops_num);

    const auto upd_delta = with_delete ? 1 : kUpdDelta;
    uint32_t expected_val = 1;
    VerifyUpsert();

    if (with_delete) {
      VerifyDelete(kExpectSuccess, expected_val);
      expected_val = 0;
    }

    if (write_twice) {
      VerifyUpsert(with_delete, expected_val);
      expected_val += upd_delta;
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(ops_num, expect_success, expected_val);
    VerifyScanBackward(ops_num, expect_success, expected_val);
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
    VerifyInsert(kExpectSuccess, expected_val);

    if (with_delete) {
      VerifyDelete(kExpectSuccess, expected_val);
    }

    if (write_twice) {
      VerifyInsert(with_delete, expected_val);
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(kExecNum, expect_success, expected_val);
    VerifyScanBackward(kExecNum, expect_success, expected_val);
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
      VerifyWrite();
      expected_val = 1;
    }

    if (with_delete) {
      VerifyDelete(with_write, expected_val);
    }

    VerifyUpdate(expect_success, expected_val);
    if (expect_success) {
      expected_val += kUpdDelta;
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(kExecNum, expect_success, expected_val);
    VerifyScanBackward(kExecNum, expect_success, expected_val);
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

    const auto expect_success = with_write && !with_delete;
    Preprocess(pattern);

    uint32_t expected_val = 0;
    if (with_write) {
      VerifyWrite();
      expected_val = 1;
    }

    if (with_delete) {
      VerifyDelete(with_write, expected_val);
    }

    VerifyDelete(expect_success, expected_val);

    VerifyRead(kExpectFailed, expected_val);
    VerifyScanForward(kExecNum, kExpectFailed, expected_val);
    VerifyScanBackward(kExecNum, kExpectFailed, expected_val);
  }

  void
  VerifyScanWithEmptyIndex(  //
      const bool forward)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    VerifyScanRange(forward, std::nullopt, kClosed, std::nullopt, kClosed, {});
    VerifyScanRange(forward, 0, kClosed, kExecNum - 1, kClosed, {});
  }

  void
  VerifyScanWithOnlyBeginKey(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    const auto& ids = MakeIDs(0, kExecNum);
    WriteRecords(ids);

    const size_t b_id = kExecNum / 2;
    const auto& expected = FilterIDs(ids, b_id, closed, std::nullopt, kClosed);
    VerifyScanRange(forward, b_id, closed, std::nullopt, kClosed, expected);
  }

  void
  VerifyScanWithOnlyEndKey(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    const auto& ids = MakeIDs(0, kExecNum);
    WriteRecords(ids);

    const size_t e_id = kExecNum / 2;
    const auto& expected = FilterIDs(ids, std::nullopt, kClosed, e_id, closed);
    VerifyScanRange(forward, std::nullopt, kClosed, e_id, closed, expected);
  }

  void
  VerifyScanWithSameBeginEndKeys(  //
      const bool forward)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    WriteRecords(MakeIDs(0, kExecNum));

    const size_t id = kExecNum / 2;
    VerifyScanRange(forward, id, kClosed, id, kClosed, {id});
    VerifyScanRange(forward, id, kClosed, id, kOpen, {});
    VerifyScanRange(forward, id, kOpen, id, kClosed, {});
    VerifyScanRange(forward, id, kOpen, id, kOpen, {});
  }

  void
  VerifyScanWithReversedRange(  //
      const bool forward)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    WriteRecords(MakeIDs(0, kExecNum));

    const size_t b_id = kExecNum / 2 + 1;
    const size_t e_id = kExecNum / 2 - 1;
    VerifyScanRange(forward, b_id, kClosed, e_id, kClosed, {});
  }

  void
  VerifyScanWithNotInsertedBoundaryKeys(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    const auto& ids = MakeIDs(0, kExecNum, 2);  // only even IDs
    WriteRecords(ids);

    const size_t b_id = (kExecNum / 4) | 1UL;  // odd IDs
    const size_t e_id = (kExecNum / 4 * 3) | 1UL;
    const auto& expected = FilterIDs(ids, b_id, closed, e_id, closed);
    VerifyScanRange(forward, b_id, closed, e_id, closed, expected);
  }

  void
  VerifyScanWithDeletedBoundaryKeys(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward) || !IndexWrapper_t::kHasDelete) GTEST_SKIP();

    Preprocess();
    WriteRecords(MakeIDs(0, kExecNum));

    const size_t b_id = kExecNum / 4;
    const size_t e_id = kExecNum / 4 * 3;
    DeleteRecords({b_id, e_id});

    auto ids = MakeIDs(0, kExecNum);
    std::erase_if(ids, [&](const size_t id) { return id == b_id || id == e_id; });
    const auto& expected = FilterIDs(ids, b_id, closed, e_id, closed);
    VerifyScanRange(forward, b_id, closed, e_id, closed, expected);
  }

  void
  VerifyScanWithDeletedRecordsInRange(  //
      const bool forward)
  {
    if (CannotScan(forward) || !IndexWrapper_t::kHasDelete) GTEST_SKIP();

    Preprocess();
    WriteRecords(MakeIDs(0, kExecNum));
    DeleteRecords(MakeIDs(1, kExecNum, 2));  // delete odd IDs

    const auto& ids = MakeIDs(0, kExecNum, 2);
    VerifyScanRange(forward, std::nullopt, kClosed, std::nullopt, kClosed, ids);

    const size_t b_id = kExecNum / 4;
    const size_t e_id = kExecNum / 4 * 3;
    const auto& expected = FilterIDs(ids, b_id, kClosed, e_id, kClosed);
    VerifyScanRange(forward, b_id, kClosed, e_id, kClosed, expected);
  }

  void
  VerifyScanWithOutOfRangeBoundaryKeys(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    const auto& ids = MakeIDs(1, kExecNum - 1);  // exclude the minimum/maximum keys
    WriteRecords(ids);
    VerifyScanRange(forward, 0, closed, kExecNum - 1, closed, ids);
  }

  void
  VerifyScanWithMiddleRange(  //
      const bool forward,
      const bool closed)
  {
    if (CannotScan(forward)) GTEST_SKIP();

    Preprocess();
    const auto& ids = MakeIDs(0, kRecNumWithInternalSMOs);
    WriteRecords(ids);

    const size_t b_id = kRecNumWithInternalSMOs / 3 + 7;
    const size_t e_id = kRecNumWithInternalSMOs / 3 * 2 + 3;
    const auto& expected = FilterIDs(ids, b_id, closed, e_id, closed);
    VerifyScanRange(forward, b_id, closed, e_id, closed, expected);
  }

  void
  VerifyDeleteIfWith(  //
      const bool keep,
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasDeleteIf || !IndexWrapper_t::kHasRead) GTEST_SKIP();

    Preprocess(pattern);
    WriteRecords(MakeIDs(0, kExecNum));

    std::cout << "  [dbgroup] delete if...\n";
    for (size_t i = 0; !HasFailure() && i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = keep ? index_->template DeleteIf<1>(id)  //
                             : index_->template DeleteIf<2>(id);
      if (keep) {
        ASSERT_FALSE(ret) << "[DeleteIf: RC]";
      } else {
        ASSERT_EQ(ret, 1U) << "[DeleteIf: returned value]";
      }
    }

    VerifyRead(keep, 1);
    VerifyScanForward(kExecNum, keep, 1);
    VerifyScanBackward(kExecNum, keep, 1);
  }

  void
  VerifyDeleteIfWithNotInsertedKeys()
  {
    if (!IndexWrapper_t::kHasDeleteIf) GTEST_SKIP();

    Preprocess();
    IndexWrapper_t::ResetPredicateCallNum();
    for (size_t id = 0; !HasFailure() && id < kExecNum; ++id) {
      ASSERT_FALSE(index_->template DeleteIf<1>(id)) << "[DeleteIf: RC]";
    }
    ASSERT_EQ(IndexWrapper_t::GetPredicateCallNum(), 0) << "[DeleteIf: predicate calls]";
  }

  void
  VerifyDeleteIfWithMixedRecords(  //
      const AccessPattern pattern)
  {
    if (!IndexWrapper_t::kHasDeleteIf || !IndexWrapper_t::kHasRead) GTEST_SKIP();

    Preprocess(pattern);
    const auto& kept_ids = MakeIDs(0, kExecNum, 2);
    WriteRecords(kept_ids, 2);
    WriteRecords(MakeIDs(1, kExecNum, 2), 1);

    std::cout << "  [dbgroup] delete if...\n";
    for (size_t i = 0; !HasFailure() && i < exec_num_; ++i) {
      const auto id = target_ids_->at(i);
      const auto& ret = index_->template DeleteIf<2>(id);
      if (id % 2 == 0) {
        ASSERT_FALSE(ret) << "[DeleteIf: RC]";
      } else {
        ASSERT_EQ(ret, 1U) << "[DeleteIf: returned value]";
      }
    }

    std::cout << "  [dbgroup] read...\n";
    for (size_t id = 0; !HasFailure() && id < kExecNum; ++id) {
      const auto& ret = index_->Read(id);
      if (id % 2 == 0) {
        ASSERT_EQ(ret, 2U) << "[Read: returned value]";
      } else {
        ASSERT_FALSE(ret) << "[Read: RC]";
      }
    }
    if (!CannotScan(kForwardScan)) {
      VerifyScanRange(kForwardScan, std::nullopt, kClosed, std::nullopt, kClosed, kept_ids, 2);
    }
    if (!CannotScan(!kForwardScan)) {
      VerifyScanRange(!kForwardScan, std::nullopt, kClosed, std::nullopt, kClosed, kept_ids, 2);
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
        VerifyWrite();
        expected_val += kUpdDelta;
        break;
      case kUpsert:
        expected_val += kUpdDelta;
        VerifyUpsert(expected_val);
        break;
      case kInsert:
        VerifyInsert(kExpectFailed, expected_val);
        break;
      case kUpdate:
        VerifyUpdate(kExpectSuccess, expected_val);
        expected_val += kUpdDelta;
        break;
      case kDelete:
        VerifyDelete(kExpectSuccess, expected_val);
        expect_success = false;
        break;
      case kWithoutWrite:
      default:
        break;
    }

    VerifyRead(expect_success, expected_val);
    VerifyScanForward(kExecNum, expect_success, expected_val);
    VerifyScanBackward(kExecNum, expect_success, expected_val);
  }

  /*##########################################################################*
   * Static assertions
   *##########################################################################*/

  static_assert(  //
      kExecNum >= kRecNumWithInternalSMOs,
      "DBGROUP_TEST_EXEC_NUM >= 30,000.");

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

  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief An index for testing.
  std::unique_ptr<IndexWrapper_t> index_{};

  /// @brief The number of executions.
  size_t exec_num_{};

  /// @brief Record IDs for testing.
  const std::vector<size_t>* target_ids_{};
};

/*############################################################################*
 * Declaration of type-parameterized tests
 *############################################################################*/

TYPED_TEST_SUITE_P(IndexFixture);

/*############################################################################*
 * Unit test definitions
 *############################################################################*/

/*----------------------------------------------------------------------------*
 * Structure modification operations
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, ConstructWithoutSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithoutSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

TYPED_TEST_P(IndexFixture, ConstructWithLeafSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithLeafSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

TYPED_TEST_P(IndexFixture, ConstructWithInternalSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithInternalSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

/*----------------------------------------------------------------------------*
 * Read operation tests
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, ReadWithEmptyIndexFail)
{  //
  TestFixture::VerifyReadEmptyIndex();
}

/*----------------------------------------------------------------------------*
 * Scan operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, ScanForwardWithClosedRangeIncludeLeftRightEnd)
{
  TestFixture::VerifyScanForwardWith(kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOpenedRangeExcludeLeftRightEnd)
{
  TestFixture::VerifyScanForwardWith(kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithClosedRangeIncludeLeftRightEnd)
{
  TestFixture::VerifyScanBackwardWith(kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOpenedRangeExcludeLeftRightEnd)
{
  TestFixture::VerifyScanBackwardWith(kOpen);
}

/*----------------------------------------------------------------------------*
 * Scan operation with boundary conditions
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, ScanForwardWithEmptyIndexReturnNoRecords)
{
  TestFixture::VerifyScanWithEmptyIndex(kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOnlyClosedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOnlyClosedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOnlyOpenedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOnlyOpenedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithSameBeginEndKeys)
{
  TestFixture::VerifyScanWithSameBeginEndKeys(kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithReversedRangeReturnNoRecords)
{
  TestFixture::VerifyScanWithReversedRange(kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithNotInsertedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithDeletedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithNotInsertedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithDeletedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithDeletedRecordsInRangeSkipThem)
{
  TestFixture::VerifyScanWithDeletedRecordsInRange(kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOutOfRangeClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithClosedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOutOfRangeOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanForwardWithOpenedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithEmptyIndexReturnNoRecords)
{
  TestFixture::VerifyScanWithEmptyIndex(!kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOnlyClosedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOnlyClosedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOnlyOpenedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(!kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOnlyOpenedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(!kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithSameBeginEndKeys)
{
  TestFixture::VerifyScanWithSameBeginEndKeys(!kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithReversedRangeReturnNoRecords)
{
  TestFixture::VerifyScanWithReversedRange(!kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithNotInsertedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithDeletedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithNotInsertedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithDeletedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithDeletedRecordsInRangeSkipThem)
{
  TestFixture::VerifyScanWithDeletedRecordsInRange(!kForwardScan);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOutOfRangeClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithClosedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(!kForwardScan, kClosed);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOutOfRangeOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST_P(IndexFixture, ScanBackwardWithOpenedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(!kForwardScan, kOpen);
}

/*----------------------------------------------------------------------------*
 * Write operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, RandomWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Upsert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, RandomUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Insert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, RandomInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Update operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, RandomUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Delete operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, RandomDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Conditional delete operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, SequentialDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kSequential);
}

TYPED_TEST_P(IndexFixture, SequentialDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kSequential);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kReverse);
}

TYPED_TEST_P(IndexFixture, ReverseDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kReverse);
}

TYPED_TEST_P(IndexFixture, RandomDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kRandom);
}

TYPED_TEST_P(IndexFixture, RandomDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kRandom);
}

TYPED_TEST_P(IndexFixture, DeleteIfWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteIfWithNotInsertedKeys();
}

/*----------------------------------------------------------------------------*
 * Bulkload operation
 *----------------------------------------------------------------------------*/

TYPED_TEST_P(IndexFixture, BulkloadWithoutAdditionalWriteOperations)
{
  TestFixture::VerifyBulkloadWith(kWithoutWrite, kSequential);
}

TYPED_TEST_P(IndexFixture, BulkloadWithSequentialWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kSequential);
}

TYPED_TEST_P(IndexFixture, BulkloadWithSequentialInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kSequential);
}

TYPED_TEST_P(IndexFixture, BulkloadWithSequentialUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kSequential);
}

TYPED_TEST_P(IndexFixture, BulkloadWithSequentialDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kSequential);
}

TYPED_TEST_P(IndexFixture, BulkloadWithReverseWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kReverse);
}

TYPED_TEST_P(IndexFixture, BulkloadWithReverseInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kReverse);
}

TYPED_TEST_P(IndexFixture, BulkloadWithReverseUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kReverse);
}

TYPED_TEST_P(IndexFixture, BulkloadWithReverseDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kReverse);
}

TYPED_TEST_P(IndexFixture, BulkloadWithRandomWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kRandom);
}

TYPED_TEST_P(IndexFixture, BulkloadWithRandomInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kRandom);
}

TYPED_TEST_P(IndexFixture, BulkloadWithRandomUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kRandom);
}

TYPED_TEST_P(IndexFixture, BulkloadWithRandomDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kRandom);
}

/*############################################################################*
 * Registration of type-parameterized tests
 *############################################################################*/

REGISTER_TYPED_TEST_SUITE_P(  //
    IndexFixture,
    ConstructWithoutSMOs,
    ConstructWithLeafSMOs,
    ConstructWithInternalSMOs,
    ReadWithEmptyIndexFail,
    ScanForwardWithClosedRangeIncludeLeftRightEnd,
    ScanForwardWithOpenedRangeExcludeLeftRightEnd,
    ScanBackwardWithClosedRangeIncludeLeftRightEnd,
    ScanBackwardWithOpenedRangeExcludeLeftRightEnd,
    ScanForwardWithEmptyIndexReturnNoRecords,
    ScanForwardWithOnlyClosedBeginKey,
    ScanForwardWithOnlyClosedEndKey,
    ScanForwardWithOnlyOpenedBeginKey,
    ScanForwardWithOnlyOpenedEndKey,
    ScanForwardWithSameBeginEndKeys,
    ScanForwardWithReversedRangeReturnNoRecords,
    ScanForwardWithNotInsertedClosedBoundaryKeys,
    ScanForwardWithDeletedClosedBoundaryKeys,
    ScanForwardWithNotInsertedOpenedBoundaryKeys,
    ScanForwardWithDeletedOpenedBoundaryKeys,
    ScanForwardWithDeletedRecordsInRangeSkipThem,
    ScanForwardWithOutOfRangeClosedBoundaryKeys,
    ScanForwardWithClosedMiddleRangeOverInternalSMOs,
    ScanForwardWithOutOfRangeOpenedBoundaryKeys,
    ScanForwardWithOpenedMiddleRangeOverInternalSMOs,
    ScanBackwardWithEmptyIndexReturnNoRecords,
    ScanBackwardWithOnlyClosedBeginKey,
    ScanBackwardWithOnlyClosedEndKey,
    ScanBackwardWithOnlyOpenedBeginKey,
    ScanBackwardWithOnlyOpenedEndKey,
    ScanBackwardWithSameBeginEndKeys,
    ScanBackwardWithReversedRangeReturnNoRecords,
    ScanBackwardWithNotInsertedClosedBoundaryKeys,
    ScanBackwardWithDeletedClosedBoundaryKeys,
    ScanBackwardWithNotInsertedOpenedBoundaryKeys,
    ScanBackwardWithDeletedOpenedBoundaryKeys,
    ScanBackwardWithDeletedRecordsInRangeSkipThem,
    ScanBackwardWithOutOfRangeClosedBoundaryKeys,
    ScanBackwardWithClosedMiddleRangeOverInternalSMOs,
    ScanBackwardWithOutOfRangeOpenedBoundaryKeys,
    ScanBackwardWithOpenedMiddleRangeOverInternalSMOs,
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
    SequentialDeleteIfWithKeptRecordsFail,
    SequentialDeleteIfWithNotKeptRecordsSucceed,
    SequentialDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes,
    ReverseDeleteIfWithKeptRecordsFail,
    ReverseDeleteIfWithNotKeptRecordsSucceed,
    ReverseDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes,
    RandomDeleteIfWithKeptRecordsFail,
    RandomDeleteIfWithNotKeptRecordsSucceed,
    RandomDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes,
    DeleteIfWithNotInsertedKeysFail,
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

#endif  // DBGROUP_INDEX_FIXTURES_INDEX_FIXTURE_HPP
