/*----------------------------------------------------------------------------*
 * Structure modification operations
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, ConstructWithoutSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithoutSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

TYPED_TEST(IndexFixture, ConstructWithLeafSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithLeafSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

TYPED_TEST(IndexFixture, ConstructWithInternalSMOs)
{
  constexpr auto kRecNum = TestFixture::kRecNumWithInternalSMOs;
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential, kRecNum);
}

/*----------------------------------------------------------------------------*
 * Read operation tests
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, ReadWithEmptyIndexFail)
{  //
  TestFixture::VerifyReadEmptyIndex();
}

/*----------------------------------------------------------------------------*
 * Scan operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, ScanForwardWithClosedRangeIncludeLeftRightEnd)
{
  TestFixture::VerifyScanForwardWith(kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithOpenedRangeExcludeLeftRightEnd)
{
  TestFixture::VerifyScanForwardWith(kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithClosedRangeIncludeLeftRightEnd)
{
  TestFixture::VerifyScanBackwardWith(kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOpenedRangeExcludeLeftRightEnd)
{
  TestFixture::VerifyScanBackwardWith(kOpen);
}

/*----------------------------------------------------------------------------*
 * Scan operation with boundary conditions
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, ScanForwardWithEmptyIndexReturnNoRecords)
{
  TestFixture::VerifyScanWithEmptyIndex(kForwardScan);
}

TYPED_TEST(IndexFixture, ScanForwardWithOnlyClosedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithOnlyClosedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithOnlyOpenedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanForwardWithOnlyOpenedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanForwardWithSameBeginEndKeys)
{
  TestFixture::VerifyScanWithSameBeginEndKeys(kForwardScan);
}

TYPED_TEST(IndexFixture, ScanForwardWithReversedRangeReturnNoRecords)
{
  TestFixture::VerifyScanWithReversedRange(kForwardScan);
}

TYPED_TEST(IndexFixture, ScanForwardWithNotInsertedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithDeletedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithNotInsertedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanForwardWithDeletedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanForwardWithDeletedRecordsInRangeSkipThem)
{
  TestFixture::VerifyScanWithDeletedRecordsInRange(kForwardScan);
}

TYPED_TEST(IndexFixture, ScanForwardWithOutOfRangeClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithClosedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanForwardWithOutOfRangeOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanForwardWithOpenedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithEmptyIndexReturnNoRecords)
{
  TestFixture::VerifyScanWithEmptyIndex(!kForwardScan);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOnlyClosedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOnlyClosedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOnlyOpenedBeginKey)
{
  TestFixture::VerifyScanWithOnlyBeginKey(!kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOnlyOpenedEndKey)
{
  TestFixture::VerifyScanWithOnlyEndKey(!kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithSameBeginEndKeys)
{
  TestFixture::VerifyScanWithSameBeginEndKeys(!kForwardScan);
}

TYPED_TEST(IndexFixture, ScanBackwardWithReversedRangeReturnNoRecords)
{
  TestFixture::VerifyScanWithReversedRange(!kForwardScan);
}

TYPED_TEST(IndexFixture, ScanBackwardWithNotInsertedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithDeletedClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithNotInsertedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithNotInsertedBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithDeletedOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithDeletedBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithDeletedRecordsInRangeSkipThem)
{
  TestFixture::VerifyScanWithDeletedRecordsInRange(!kForwardScan);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOutOfRangeClosedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithClosedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(!kForwardScan, kClosed);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOutOfRangeOpenedBoundaryKeys)
{
  TestFixture::VerifyScanWithOutOfRangeBoundaryKeys(!kForwardScan, kOpen);
}

TYPED_TEST(IndexFixture, ScanBackwardWithOpenedMiddleRangeOverInternalSMOs)
{
  TestFixture::VerifyScanWithMiddleRange(!kForwardScan, kOpen);
}

/*----------------------------------------------------------------------------*
 * Write operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, ReverseWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, RandomWriteWithUniqueKeysSucceed)
{
  TestFixture::VerifyWriteWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomWriteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomWriteWithDeletedKeysSucceed)
{
  TestFixture::VerifyWriteWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Upsert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, ReverseUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, RandomUpsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyUpsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomUpsertWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomUpsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyUpsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Insert operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, ReverseInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, RandomInsertWithUniqueKeysSucceed)
{
  TestFixture::VerifyInsertWith(!kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomInsertWithDuplicateKeysFail)
{
  TestFixture::VerifyInsertWith(kWriteTwice, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomInsertWithDeletedKeysSucceed)
{
  TestFixture::VerifyInsertWith(kWriteTwice, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Update operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, ReverseUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, RandomUpdateWithDuplicateKeysSucceed)
{
  TestFixture::VerifyUpdateWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomUpdateWithNotInsertedKeysFail)
{
  TestFixture::VerifyUpdateWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomUpdateWithDeletedKeysFail)
{
  TestFixture::VerifyUpdateWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Delete operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, SequentialDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kSequential);
}

TYPED_TEST(IndexFixture, ReverseDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, ReverseDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kReverse);
}

TYPED_TEST(IndexFixture, RandomDeleteWithDuplicateKeysSucceed)
{
  TestFixture::VerifyDeleteWith(kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomDeleteWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteWith(!kWithWrite, !kWithDelete, kRandom);
}

TYPED_TEST(IndexFixture, RandomDeleteWithDeletedKeysFail)
{
  TestFixture::VerifyDeleteWith(kWithWrite, kWithDelete, kRandom);
}

/*----------------------------------------------------------------------------*
 * Conditional delete operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, SequentialDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kSequential);
}

TYPED_TEST(IndexFixture, SequentialDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kSequential);
}

TYPED_TEST(IndexFixture, SequentialDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kSequential);
}

TYPED_TEST(IndexFixture, ReverseDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kReverse);
}

TYPED_TEST(IndexFixture, ReverseDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kReverse);
}

TYPED_TEST(IndexFixture, ReverseDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kReverse);
}

TYPED_TEST(IndexFixture, RandomDeleteIfWithKeptRecordsFail)
{
  TestFixture::VerifyDeleteIfWith(kKeepRecords, kRandom);
}

TYPED_TEST(IndexFixture, RandomDeleteIfWithNotKeptRecordsSucceed)
{
  TestFixture::VerifyDeleteIfWith(!kKeepRecords, kRandom);
}

TYPED_TEST(IndexFixture, RandomDeleteIfWithMixedRecordsDeleteOnlyNotKeptOnes)
{
  TestFixture::VerifyDeleteIfWithMixedRecords(kRandom);
}

TYPED_TEST(IndexFixture, DeleteIfWithNotInsertedKeysFail)
{
  TestFixture::VerifyDeleteIfWithNotInsertedKeys();
}

/*----------------------------------------------------------------------------*
 * Bulkload operation
 *----------------------------------------------------------------------------*/

TYPED_TEST(IndexFixture, BulkloadWithoutAdditionalWriteOperations)
{
  TestFixture::VerifyBulkloadWith(kWithoutWrite, kSequential);
}

TYPED_TEST(IndexFixture, BulkloadWithSequentialWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kSequential);
}

TYPED_TEST(IndexFixture, BulkloadWithSequentialInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kSequential);
}

TYPED_TEST(IndexFixture, BulkloadWithSequentialUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kSequential);
}

TYPED_TEST(IndexFixture, BulkloadWithSequentialDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kSequential);
}

TYPED_TEST(IndexFixture, BulkloadWithReverseWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kReverse);
}

TYPED_TEST(IndexFixture, BulkloadWithReverseInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kReverse);
}

TYPED_TEST(IndexFixture, BulkloadWithReverseUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kReverse);
}

TYPED_TEST(IndexFixture, BulkloadWithReverseDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kReverse);
}

TYPED_TEST(IndexFixture, BulkloadWithRandomWrite)
{
  TestFixture::VerifyBulkloadWith(kWrite, kRandom);
}

TYPED_TEST(IndexFixture, BulkloadWithRandomInsert)
{
  TestFixture::VerifyBulkloadWith(kInsert, kRandom);
}

TYPED_TEST(IndexFixture, BulkloadWithRandomUpdate)
{
  TestFixture::VerifyBulkloadWith(kUpdate, kRandom);
}

TYPED_TEST(IndexFixture, BulkloadWithRandomDelete)
{
  TestFixture::VerifyBulkloadWith(kDelete, kRandom);
}
