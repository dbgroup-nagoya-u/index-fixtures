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

#ifndef DBGROUP_INDEX_FIXTURES_INDEX_WRAPPER_HPP
#define DBGROUP_INDEX_FIXTURES_INDEX_WRAPPER_HPP

// C++ standard libraries
#include <array>
#include <bit>
#include <concepts>
#include <cstddef>
#include <memory>
#include <optional>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/constants.hpp>
#include <dbgroup/index/concepts.hpp>
#include <dbgroup/index/utility.hpp>

// local sources
#include "dbgroup/index_fixtures/utility.hpp"

namespace dbgroup::index::test
{
/*############################################################################*
 * Fixture class definition
 *############################################################################*/

template <class IndexInfo>
class IndexWrapper
{
  /*##########################################################################*
   * Type aliases
   *##########################################################################*/

  using Key = typename IndexInfo::Key::Data;
  using Payload = typename IndexInfo::Payload::Data;
  using Index = typename IndexInfo::Index;
  using ScanKey = std::optional<std::tuple<Key, size_t, bool>>;
  using Value = std::conditional_t<IsVarLenData<Payload>(), uint64_t, Payload>;

  /**
   * @tparam Buf A payload buffer class provided by an index.
   * @param buf A payload buffer.
   * @return A value in a given buffer.
   */
  template <class Buf>
  static auto
  GetValue(            //
      const Buf& buf)  //
      -> Value
  {
    if constexpr (IsVarLenData<Payload>()) {
      return DecodeVarPayload(reinterpret_cast<const std::byte*>(buf.Get()), buf.len);
    } else {
      return buf.Get();
    }
  }

  /// @brief A buffer for giving payloads to an index.
  struct InBuf {
    explicit InBuf(  //
        const uint64_t val)
    {
      if constexpr (IsVarLenData<Payload>()) {
        len = EncodeVarPayload(val, var.data());
        pay = std::bit_cast<Payload>(static_cast<void*>(var.data()));
      } else {
        pay = Payload(val);
        len = sizeof(Payload);
      }
    }

    alignas(std::max_align_t) std::array<std::byte, kVarPayLength> var{};
    Payload pay{};
    size_t len{};
  };

  /**
   * @return A merger for the standard APIs (or nullptr if merging is disabled).
   */
  static constexpr auto
  GetMerger() noexcept
  {
    if constexpr (kDisableRecordMerging) {
      return nullptr;
    } else {
      return &AddMerger<Payload>;
    }
  }

  /**
   * @return A merger accepted by the legacy APIs (or nullptr if merging is
   * disabled).
   * @note The legacy APIs of some indexes (e.g., `FixLenWrapper`) accept the
   * mergers for the standard APIs.
   */
  static constexpr auto
  GetLegacyMerger() noexcept
  {
    constexpr bool kAcceptLegacy = requires(Index& idx, const Key& key, const Payload& pay) {
      idx.Write(key, pay, sizeof(Key), &LegacyAddMerger<Payload>);
    };
    if constexpr (kDisableRecordMerging || !kAcceptLegacy) {
      return GetMerger();
    } else {
      return &LegacyAddMerger<Payload>;
    }
  }

  /**
   * @brief Construct an index for testing.
   *
   * @return A constructed index.
   * @note If an index has a builder with `SetGCInterval`, this function sets
   * the interval of garbage collection to `kGCInterval`.
   * @note If an index has a builder with `SetPageSize` and `kPageSize` is not
   * zero, this function sets the page size to `kPageSize`.
   */
  static auto
  MakeIndex()  //
      -> std::unique_ptr<Index>
  {
    constexpr bool kHasBuilder = requires(typename Index::Builder& builder) {
      { builder.Build() } -> std::convertible_to<std::unique_ptr<Index>>;
    };
    if constexpr (kHasBuilder) {
      using Builder = typename Index::Builder;
      constexpr bool kHasGCInterval =
          requires(Builder& builder) { builder.SetGCInterval(kGCInterval); };
      constexpr bool kHasPageSize = requires(Builder& builder) { builder.SetPageSize(kPageSize); };

      Builder builder{};
      if constexpr (kHasGCInterval) {
        builder.SetGCInterval(kGCInterval);
      }
      if constexpr (kHasPageSize && kPageSize > 0) {
        builder.SetPageSize(kPageSize);
      }
      return builder.Build();
    } else {
      return std::make_unique<Index>();
    }
  }

 public:
  /*##########################################################################*
   * Public constants
   *##########################################################################*/

  /// @brief A flag for indicating that an index has Read operations.
  static constexpr bool kHasRead =
      HasReadWithBuf<Index, Key, Payload>() || HasRead<Index, Key, Payload>();

  /// @brief A flag for indicating that an index has Write operations.
  static constexpr bool kHasWrite =
      HasWriteWithBuf<Index, Key, Payload>() || HasWrite<Index, Key, Payload>();

  /// @brief A flag for indicating that an index has Upsert operations.
  static constexpr bool kHasUpsert =
      HasUpsertWithBuf<Index, Key, Payload>() || HasUpsert<Index, Key, Payload>();

  /// @brief A flag for indicating that an index has Insert operations.
  static constexpr bool kHasInsert =
      HasInsertWithBuf<Index, Key, Payload>() || HasInsert<Index, Key, Payload>();

  /// @brief A flag for indicating that an index has Update operations.
  static constexpr bool kHasUpdate =
      HasUpdateWithBuf<Index, Key, Payload>() || HasUpdate<Index, Key, Payload>();

  /// @brief A flag for indicating that an index has Delete operations.
  static constexpr bool kHasDelete =
      HasDeleteWithBuf<Index, Key, Payload>() || HasDelete<Index, Key, Payload>();

  /*##########################################################################*
   * Constructors
   *##########################################################################*/

  IndexWrapper() = default;

  explicit IndexWrapper(  //
      const std::vector<Key>& keys)
      : index_{MakeIndex()}
      , keys_{keys}
  {
  }

  IndexWrapper(const IndexWrapper&) = delete;
  IndexWrapper(IndexWrapper&&) = delete;

  auto operator=(const IndexWrapper&) -> IndexWrapper& = delete;
  auto operator=(IndexWrapper&&) -> IndexWrapper& = delete;

  ~IndexWrapper() = default;

  /*##########################################################################*
   * Utility APIs
   *##########################################################################*/

  void
  SetUp()
  {
    if constexpr (HasSetUp<Index>()) {
      index_->SetUp();
    }
  }

  void
  TearDown()
  {
    if constexpr (HasTearDown<Index>()) {
      index_->TearDown();
    }
  }

  void
  Barrier()
  {
    if constexpr (HasBarrier<Index>()) {
      index_->Barrier();
    }
  }

  /*##########################################################################*
   * Wrapper functions
   *##########################################################################*/

  auto
  Read(                                      //
      [[maybe_unused]] const size_t key_id)  //
      -> std::optional<Value>
  {
    std::optional<Value> ret;
    if constexpr (HasReadWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        typename Index::PayloadBuf out;
        if (index_->Read(key, GetLength(key), &out)) {
          ret = GetValue(out);
        }
      }) << "[Read: runtime error]";
    } else if constexpr (HasRead<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        ret = index_->Read(key, GetLength(key));
      }) << "[Read: runtime error]";
    } else {
      throw std::runtime_error{"The read operation is not implemented."};
    }
    return ret;
  }

  auto
  Scan(  //
      [[maybe_unused]] const std::optional<size_t>& b_id = std::nullopt,
      [[maybe_unused]] const bool b_closed = true,
      [[maybe_unused]] const std::optional<size_t>& e_id = std::nullopt,
      [[maybe_unused]] const bool e_closed = true)
  {
    if constexpr (HasScan<Index, Key, Payload>()) {
      ScanKey b_key{};
      if (b_id) {
        const auto& key = keys_.at(*b_id);
        b_key = std::make_tuple(key, GetLength(key), b_closed);
      }
      ScanKey e_key{};
      if (e_id) {
        const auto& key = keys_.at(*e_id);
        e_key = std::make_tuple(key, GetLength(key), e_closed);
      }

      decltype(index_->Scan()) ret{};
      EXPECT_NO_THROW({
        ret = index_->Scan(b_key, e_key);  //
      }) << "[Scan: runtime error]";
      return ret;
    } else {
      throw std::runtime_error{"The scan (forward) operation is not implemented."};
      return DummyIter<Key, Payload>{};
    }
  }

  auto
  ScanBackward(  //
      [[maybe_unused]] const std::optional<size_t>& b_id = std::nullopt,
      [[maybe_unused]] const bool b_closed = true,
      [[maybe_unused]] const std::optional<size_t>& e_id = std::nullopt,
      [[maybe_unused]] const bool e_closed = true)
  {
    if constexpr (HasScanBackward<Index, Key, Payload>()) {
      ScanKey b_key{};
      if (b_id) {
        const auto& key = keys_.at(*b_id);
        b_key = std::make_tuple(key, GetLength(key), b_closed);
      }
      ScanKey e_key{};
      if (e_id) {
        const auto& key = keys_.at(*e_id);
        e_key = std::make_tuple(key, GetLength(key), e_closed);
      }

      decltype(index_->ScanBackward()) ret{};
      EXPECT_NO_THROW({
        ret = index_->ScanBackward(b_key, e_key);  //
      }) << "[ScanBackward: runtime error]";
      return ret;
    } else {
      throw std::runtime_error{"The scan (backward) operation is not implemented."};
      return DummyIter<Key, Payload>{};
    }
  }

  void
  Write(  //
      [[maybe_unused]] const size_t key_id,
      [[maybe_unused]] const uint32_t val = 1)
  {
    if constexpr (HasWriteWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        index_->Write(key, GetLength(key), in.pay, in.len, GetMerger());
      }) << "[Write: runtime error]";
    } else if constexpr (HasWrite<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        index_->Write(key, in.pay, GetLength(key), GetLegacyMerger());
      }) << "[Write: runtime error]";
    } else {
      throw std::runtime_error{"The write operation is not implemented."};
    }
  }

  auto
  Upsert(  //
      [[maybe_unused]] const size_t key_id,
      [[maybe_unused]] const uint32_t val = 1)  //
      -> std::optional<Value>
  {
    std::optional<Value> ret;
    if constexpr (HasUpsertWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        typename Index::PayloadBuf out;
        if (index_->Upsert(key, GetLength(key), in.pay, in.len, &out, GetMerger())) {
          ret = GetValue(out);
        }
      }) << "[Upsert: runtime error]";
    } else if constexpr (HasUpsert<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        ret = index_->Upsert(key, in.pay, GetLength(key), GetLegacyMerger());
      }) << "[Upsert: runtime error]";
    } else {
      throw std::runtime_error{"The upsert operation is not implemented."};
    }
    return ret;
  }

  auto
  Insert(  //
      [[maybe_unused]] const size_t key_id,
      [[maybe_unused]] const uint32_t val = 1)  //
      -> std::optional<Value>
  {
    std::optional<Value> ret;
    if constexpr (HasInsertWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        typename Index::PayloadBuf out;
        if (!index_->Insert(key, GetLength(key), in.pay, in.len, &out)) {
          ret = GetValue(out);
        }
      }) << "[Insert: runtime error]";
    } else if constexpr (HasInsert<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        ret = index_->Insert(key, in.pay, GetLength(key));
      }) << "[Insert: runtime error]";
    } else {
      throw std::runtime_error{"The insert operation is not implemented."};
    }
    return ret;
  }

  auto
  Update(  //
      [[maybe_unused]] const size_t key_id,
      [[maybe_unused]] const uint32_t val = 1)  //
      -> std::optional<Value>
  {
    std::optional<Value> ret;
    if constexpr (HasUpdateWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        typename Index::PayloadBuf out;
        if (index_->Update(key, GetLength(key), in.pay, in.len, &out, GetMerger())) {
          ret = GetValue(out);
        }
      }) << "[Update: runtime error]";
    } else if constexpr (HasUpdate<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        const InBuf in{val};
        ret = index_->Update(key, in.pay, GetLength(key), GetLegacyMerger());
      }) << "[Update: runtime error]";
    } else {
      throw std::runtime_error{"The update operation is not implemented."};
    }
    return ret;
  }

  auto
  Delete(                                    //
      [[maybe_unused]] const size_t key_id)  //
      -> std::optional<Value>
  {
    std::optional<Value> ret;
    if constexpr (HasDeleteWithBuf<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        typename Index::PayloadBuf out;
        if (index_->Delete(key, GetLength(key), &out)) {
          ret = GetValue(out);
        }
      }) << "[Delete: runtime error]";
    } else if constexpr (HasDelete<Index, Key, Payload>()) {
      EXPECT_NO_THROW({
        const auto& key = keys_.at(key_id);
        ret = index_->Delete(key, GetLength(key));
      }) << "[Delete: runtime error]";
    } else {
      throw std::runtime_error{"The delete operation is not implemented."};
    }
    return ret;
  }

  void
  Bulkload(  //
      [[maybe_unused]] const uint32_t val = 1)
  {
    if constexpr (HasBulkload<Index, Key, Payload>()) {
      std::vector<InBuf> payloads{};
      payloads.reserve(kExecNum);
      std::vector<std::tuple<Key, Payload, size_t, size_t>> entries{};
      entries.reserve(kExecNum);
      for (size_t i = 0; i < kExecNum; ++i) {
        const auto& key = keys_.at(i);
        const auto& in = payloads.emplace_back(val);
        entries.emplace_back(key, in.pay, GetLength(key), in.len);
      }

      EXPECT_NO_THROW({
        index_->Bulkload(entries, kThreadNum);  //
      }) << "[Bulkload: runtime error]";
    } else {
      throw std::runtime_error{"The bulkload operation is not implemented."};
    }
  }

 private:
  /*##########################################################################*
   * Internal member variables
   *##########################################################################*/

  /// @brief An index for testing
  std::unique_ptr<Index> index_{};

  /// @brief Actual keys.
  const std::vector<Key>& keys_{};
};

}  // namespace dbgroup::index::test

#endif  // DBGROUP_INDEX_FIXTURES_INDEX_WRAPPER_HPP
