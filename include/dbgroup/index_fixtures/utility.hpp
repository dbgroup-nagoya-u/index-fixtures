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

#ifndef DBGROUP_INDEX_FIXTURES_UTILITY_HPP
#define DBGROUP_INDEX_FIXTURES_UTILITY_HPP

// C++ standard libraries
#include <bit>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <limits>
#include <random>
#include <type_traits>
#include <vector>

// external libraries
#include <gtest/gtest.h>

// our libraries
#include <dbgroup/index/utility.hpp>

namespace dbgroup::index
{

template <>
constexpr auto
IsVarLenData<char*>() noexcept  //
    -> bool
{
  return true;
}

namespace test
{
/*############################################################################*
 * Constants for testing
 *############################################################################*/

/*----------------------------------------------------------------------------*
 * Test configurations
 *----------------------------------------------------------------------------*/

/// @brief The number of executions per a thread.
constexpr size_t kExecNum = (DBGROUP_TEST_EXEC_NUM);

/// @brief A fixed seed value to reproduce unit tests.
constexpr size_t kRandomSeed = (DBGROUP_TEST_RANDOM_SEED);

/// @brief The maximum number of threads to perform unit tests.
constexpr size_t kThreadNum = (DBGROUP_TEST_THREAD_NUM);

/// @brief The number of servers in a cluster (for distributed indexes).
constexpr size_t kNodeNum = (DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_NUM);

/// @brief The ID of this server in a cluster (for distributed indexes).
constexpr size_t kNodeID = (DBGROUP_TEST_DISTRIBUTED_INDEX_NODE_ID);

/// @brief The total number of worker threads in a cluster.
constexpr size_t kWorkerNum = kThreadNum * kNodeNum;

/// @brief The interval of garbage collection [ms] for indexes that can set it.
constexpr size_t kGCInterval = 10;

/// @brief The page size for indexes that can set it (0 for their default values).
constexpr size_t kPageSize = (DBGROUP_TEST_PAGE_SIZE);

/// @brief A flag for making Write/Upsert/Update operations overwrite records.
#ifdef DBGROUP_TEST_DISABLE_RECORD_MERGING
constexpr bool kDisableRecordMerging = true;
#else
constexpr bool kDisableRecordMerging = false;
#endif

/// @brief A flag for disabling scan verification (avoiding phantom read) tests.
#ifdef DBGROUP_TEST_DISABLE_SCAN_VERIFIER_TEST
constexpr bool kDisableScanVerifyTest = true;
#else
constexpr bool kDisableScanVerifyTest = false;
#endif

/*----------------------------------------------------------------------------*
 * Variable-length data
 *----------------------------------------------------------------------------*/

/// @brief The expected maximum length of variable-length keys.
constexpr size_t kVarKeyLength = (DBGROUP_TEST_MAX_VARLEN_KEY_SIZE);

/// @brief The expected maximum length of variable-length payloads.
constexpr size_t kVarPayLength = (DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE);

/// @brief The number of padding characters appended to deepen variable-length keys.
constexpr int32_t kPadNum = kVarKeyLength / 10;

/// @brief The length of headers (a value and a length) in variable-length payloads.
constexpr size_t kVarPayHeaderLen = 2 * sizeof(uint64_t);

static_assert(kVarPayLength >= kVarPayHeaderLen,
              "DBGROUP_TEST_MAX_VARLEN_PAYLOAD_SIZE must be at least 16 bytes.");

/// @brief A value for indicating broken variable-length payloads.
constexpr uint64_t kBrokenPayload = std::numeric_limits<uint64_t>::max();

/*----------------------------------------------------------------------------*
 * Test patterns
 *----------------------------------------------------------------------------*/

/**
 * @brief The order of target keys in each test.
 *
 */
enum AccessPattern : uint8_t {
  /// @brief Access keys in ascending order.
  kSequential,
  /// @brief Access keys in descending order.
  kReverse,
  /// @brief Access keys in random order.
  kRandom,
};

/**
 * @brief Write operations performed after bulkloading.
 *
 */
enum WriteOperation : uint8_t {
  /// @brief Perform write operations.
  kWrite,
  /// @brief Perform upsert operations.
  kUpsert,
  /// @brief Perform insert operations.
  kInsert,
  /// @brief Perform update operations.
  kUpdate,
  /// @brief Perform delete operations.
  kDelete,
  /// @brief Perform no write operations.
  kWithoutWrite,
};

/*----------------------------------------------------------------------------*
 * Readable flags for test arguments
 *----------------------------------------------------------------------------*/

/// @brief A flag for indicating that operations should succeed.
constexpr bool kExpectSuccess = true;

/// @brief A flag for indicating that operations should fail.
constexpr bool kExpectFailed = false;

/// @brief A flag for indicating that a scan has range conditions.
constexpr bool kHasRange = true;

/// @brief A flag for writing the same keys twice.
constexpr bool kWriteTwice = true;

/// @brief A flag for writing records before target operations.
constexpr bool kWithWrite = true;

/// @brief A flag for deleting written records before target operations.
constexpr bool kWithDelete = true;

/// @brief A flag for scanning records in ascending order.
constexpr bool kForwardScan = true;

/*############################################################################*
 * Global utility classes
 *############################################################################*/

template <template <class K, class V, class C, class... Others> class IndexT,
          class KeyT,
          class PayloadT>
struct IndexInfo {
  using Key = KeyT;
  using Payload = PayloadT;
  using Index = IndexT<typename Key::Data, typename Payload::Data, typename Key::Comp>;
};

struct VarData {
  char data[kVarKeyLength]{};
};

template <class Key, class Payload>
struct DummyIter {
  constexpr explicit
  operator bool() const noexcept
  {
    return false;
  }

  constexpr auto
  operator*() const noexcept  //
      -> std::pair<Key, Payload>
  {
    return {Key{}, Payload{}};
  }

  constexpr void
  operator++() const
  {
  }

  [[nodiscard]] constexpr auto
  GetPayload() const noexcept  //
      -> Payload
  {
    return Payload{};
  }

  [[nodiscard]] constexpr auto
  GetPayloadLength() const noexcept  //
      -> size_t
  {
    return 0;
  }

  constexpr void
  PrepareVerifier() const
  {
  }

  [[nodiscard]] constexpr auto
  VerifySnapshot() const  //
      -> bool
  {
    return false;
  }

  [[nodiscard]] constexpr auto
  VerifyNoPhantom() const  //
      -> bool
  {
    return false;
  }
};

/*############################################################################*
 * Type definitions for templated tests
 *############################################################################*/

struct UInt8 {
  using Data = uint64_t;
  using Comp = std::less<Data>;
};

struct Int8 {
  using Data = int64_t;
  using Comp = std::less<Data>;
};

struct UInt4 {
  using Data = uint32_t;
  using Comp = std::less<Data>;
};

struct Int4 {
  using Data = int32_t;
  using Comp = std::less<Data>;
};

struct UInt16 {
  class Data
  {
   public:
    constexpr Data() = default;

    template <std::integral T>
    constexpr Data(  // NOLINT
        const T val) noexcept
        : prefix{static_cast<uint64_t>(val)}
        , suffix{static_cast<uint64_t>(val)}
    {
    }

    ~Data() = default;

    constexpr Data(const Data&) noexcept = default;
    constexpr Data(Data&&) noexcept = default;

    constexpr auto operator=(const Data&) noexcept -> Data& = default;
    constexpr auto operator=(Data&&) noexcept -> Data& = default;

    constexpr auto
    operator=(                          //
        const uint64_t value) noexcept  //
        -> Data&
    {
      prefix = value;
      suffix = value;
      return *this;
    }

    constexpr auto
    operator<(                            //
        const Data& comp) const noexcept  //
        -> bool
    {
      return prefix < comp.prefix;
    }

    constexpr auto
    operator<=(                           //
        const Data& comp) const noexcept  //
        -> bool
    {
      return prefix <= comp.prefix;
    }

    constexpr auto
    operator>(                            //
        const Data& comp) const noexcept  //
        -> bool
    {
      return prefix > comp.prefix;
    }

    constexpr auto
    operator>=(                           //
        const Data& comp) const noexcept  //
        -> bool
    {
      return prefix >= comp.prefix;
    }

    constexpr auto
    operator==(                           //
        const Data& comp) const noexcept  //
        -> bool
    {
      return prefix == comp.prefix;
    }

    constexpr auto
    operator+(                           //
        const Data& rhs) const noexcept  //
        -> Data
    {
      Data ret{*this};
      ret.prefix += rhs.prefix;
      ret.suffix += rhs.suffix;
      return ret;
    }

    constexpr explicit
    operator uint32_t() const noexcept
    {
      return static_cast<uint32_t>(prefix);
    }

    uint64_t prefix{};
    uint64_t suffix{};
  };

  using Comp = std::less<Data>;
};

struct Ptr {
  using Data = uint64_t*;

  struct Comp {
    constexpr auto
    operator()(  //
        const uint64_t* const a,
        const uint64_t* const b) const noexcept  //
        -> bool
    {
      if (a == nullptr) return false;
      if (b == nullptr) return true;
      return *a < *b;
    }
  };
};

struct Var {
  using Data = char*;

  struct Comp {
    constexpr auto
    operator()(  //
        const char* const a,
        const char* const b) const noexcept  //
        -> bool
    {
      if (a == nullptr) return false;
      if (b == nullptr) return true;
      return std::strcmp(a, b) < 0;
    }
  };
};

struct VarPay {
  using Data = std::byte*;
  using Comp = std::less<Data>;
};

/*############################################################################*
 * Global utility functions
 *############################################################################*/

/**
 * @brief Encode a value into a variable-length payload with a random length.
 *
 * @param val A value to be encoded.
 * @param buf A destination buffer of `kVarPayLength` bytes.
 * @return The length of an encoded payload.
 */
inline auto
EncodeVarPayload(  //
    const uint64_t val,
    std::byte* buf)  //
    -> size_t
{
  thread_local std::mt19937_64 rand_engine{std::random_device{}()};
  const uint64_t len = kVarPayHeaderLen + (rand_engine() % (kVarPayLength - kVarPayHeaderLen + 1));
  std::memcpy(buf, &val, sizeof(uint64_t));
  std::memcpy(buf + sizeof(uint64_t), &len, sizeof(uint64_t));
  for (size_t i = kVarPayHeaderLen; i < len; ++i) {
    buf[i] = static_cast<std::byte>(val + i);
  }
  return len;
}

/**
 * @brief Decode a value from a variable-length payload.
 *
 * @param buf An encoded payload.
 * @param len The length of an encoded payload.
 * @return A decoded value or `kBrokenPayload` if a payload is broken.
 */
inline auto
DecodeVarPayload(  //
    const std::byte* buf,
    const size_t len)  //
    -> uint64_t
{
  if (len < kVarPayHeaderLen || len > kVarPayLength) return kBrokenPayload;

  uint64_t val{};
  uint64_t enc_len{};
  std::memcpy(&val, buf, sizeof(uint64_t));
  std::memcpy(&enc_len, buf + sizeof(uint64_t), sizeof(uint64_t));
  if (enc_len != len) return kBrokenPayload;
  for (size_t i = kVarPayHeaderLen; i < len; ++i) {
    if (buf[i] != static_cast<std::byte>(val + i)) return kBrokenPayload;
  }
  return val;
}

/**
 * @tparam Payload A payload class.
 * @tparam Iter An iterator class.
 * @param iter An iterator.
 * @return A payload value indicated by a given iterator.
 */
template <class Payload, class Iter>
auto
GetPayloadValue(  //
    const Iter& iter)
{
  if constexpr (IsVarLenData<Payload>()) {
    return DecodeVarPayload(reinterpret_cast<const std::byte*>(iter.GetPayload()),
                            iter.GetPayloadLength());
  } else {
    return iter.GetPayload();
  }
}

template <class T>
auto
GetLength(                   //
    const T& data) noexcept  //
    -> size_t
{
  if constexpr (std::is_same_v<T, char*>) {
    return std::strlen(data) + 1;
  } else {
    return sizeof(T);
  }
}

inline void
CreateDummyString(  // NOLINT
    const size_t data_num,
    const size_t base_level,
    std::vector<char*>& data_vec,
    VarData var_arr[],
    size_t& i,
    VarData& base)
{
  if (base_level > kVarKeyLength - 2) return;

  constexpr char kPad = '0';
  constexpr int32_t kDigitsNum = 10;
  for (int32_t j = 0; j < kDigitsNum && i < data_num; ++j) {
    auto level = base_level;
    base.data[level++] = static_cast<char>(kPad + j);
    base.data[level] = '\0';

    auto* const data = std::bit_cast<char*>(var_arr + i);
    std::memcpy(data, &base, kVarKeyLength);
    data_vec.emplace_back(data);
    if (++i >= data_num) return;
    if (level > kVarKeyLength - kPadNum) continue;

    for (int32_t k = 0; k < kPadNum; ++k) {
      base.data[level++] = kPad;
    }
    CreateDummyString(data_num, level, data_vec, var_arr, i, base);
  }
}

template <class T>
auto
PrepareTestData(            //
    const size_t data_num)  //
    -> std::vector<T>
{
  std::vector<T> data_vec{};
  data_vec.reserve(data_num);

  if constexpr (std::is_same_v<T, char*>) {
    auto* const var_arr = new VarData[data_num];
    VarData base{};
    std::memset(static_cast<void*>(base.data), 0, kVarKeyLength);

    size_t count = 0;
    CreateDummyString(data_num, 0, data_vec, var_arr, count, base);
  } else if constexpr (std::is_same_v<T, uint64_t*>) {
    auto* const ptr_arr = new uint64_t[data_num];
    for (size_t i = 0; i < data_num; ++i) {
      ptr_arr[i] = i;
      data_vec.emplace_back(ptr_arr + i);
    }
  } else {
    for (size_t i = 0; i < data_num; ++i) {
      data_vec.emplace_back(i);
    }
  }

  return data_vec;
}

template <class T>
void
ReleaseTestData(  //
    [[maybe_unused]] std::vector<T>& data_vec)
{
  if constexpr (std::is_same_v<T, char*>) {
    delete[] std::bit_cast<VarData*>(data_vec.front());
  } else if constexpr (std::is_same_v<T, uint64_t*>) {
    delete[] data_vec.front();
  }
}

/**
 * @brief Merge payloads by adding their values (for the legacy APIs).
 *
 * @tparam T A payload class.
 * @param lhs The current payload.
 * @param rhs A given payload.
 * @return A merged payload.
 */
template <class T>
constexpr auto
LegacyAddMerger(  //
    const T& lhs,
    const T& rhs)  //
    -> T
{
  return lhs + rhs;
}

/**
 * @brief Merge payloads by adding their values.
 *
 * @tparam T A payload class.
 * @param old_pay The current payload.
 * @param old_len The length of the current payload.
 * @param delta A given payload.
 * @param delta_len The length of a given payload.
 * @param out_pay A destination buffer.
 * @return The length of a merged payload.
 */
template <class T>
auto
AddMerger(  //
    const WOPtr<T>* old_pay,
    const size_t old_len,
    const WOPtr<T>* delta,
    const size_t delta_len,
    WOPtr<T>* out_pay)  //
    -> size_t
{
  if constexpr (IsVarLenData<T>()) {
    const auto lhs = DecodeVarPayload(std::bit_cast<const std::byte*>(old_pay), old_len);
    const auto rhs = DecodeVarPayload(std::bit_cast<const std::byte*>(delta), delta_len);
    return EncodeVarPayload(lhs + rhs, std::bit_cast<std::byte*>(out_pay));
  } else {
    *out_pay = *old_pay + *delta;
    return sizeof(T);
  }
}

}  // namespace test
}  // namespace dbgroup::index

inline auto
operator<<(  //
    std::ostream& os,
    const ::dbgroup::index::test::UInt16::Data& obj)  //
    -> std::ostream&
{
  os << static_cast<uint32_t>(obj);
  return os;
}

template <class Comp, class T, class U>
constexpr auto
Equal(  //
    const T& lhs,
    const U& rhs)  //
    -> bool
{
  constexpr Comp kLess{};
  return !kLess(lhs, rhs) && !kLess(rhs, lhs);
}

#endif  // DBGROUP_INDEX_FIXTURES_UTILITY_HPP
