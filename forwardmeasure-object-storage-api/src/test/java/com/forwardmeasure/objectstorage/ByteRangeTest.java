/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements. See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License. You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.forwardmeasure.objectstorage;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class ByteRangeTest {

  private static void assertWhole(String header) {
    ByteRange range = ByteRange.select(header, 1000);
    assertFalse(range.partial(), header);
    assertEquals(0, range.firstByte());
    assertEquals(999, range.lastByte());
  }

  private static void assertPartial(String header, long first, long last) {
    ByteRange range = ByteRange.select(header, 1000);
    assertTrue(range.partial(), header);
    assertEquals(first, range.firstByte(), header);
    assertEquals(last, range.lastByte(), header);
    assertEquals("bytes " + first + "-" + last + "/1000", range.contentRange());
  }

  @Test
  void noOrUnusableRangeServesTheWholeObject() {
    assertWhole(null);
    assertWhole("");
    assertWhole("items=0-5");
    assertWhole("bytes=0-1,5-6");
    assertWhole("bytes=abc");
    assertWhole("bytes=5-2");
    assertWhole("bytes=1-2-3");
  }

  @Test
  void aSingleRangeIsClippedToTheObject() {
    assertPartial("bytes=10-19", 10, 19);
    assertPartial("bytes=990-", 990, 999);
    assertPartial("bytes=990-5000", 990, 999);
    assertPartial("bytes=-5", 995, 999);
    assertPartial("bytes=-5000", 0, 999);
    assertPartial("Bytes=0-0", 0, 0);
    assertPartial(" bytes= 7 - 8 ", 7, 8);
    assertEquals(10, ByteRange.select("bytes=10-19", 1000).length());
  }

  @Test
  void aRangeThatSelectsNothingIsNotSatisfiable() {
    RangeNotSatisfiableException past =
        assertThrows(
            RangeNotSatisfiableException.class, () -> ByteRange.select("bytes=1000-", 1000));
    assertEquals(1000, past.completeLength());
    assertThrows(RangeNotSatisfiableException.class, () -> ByteRange.select("bytes=-0", 1000));
    assertThrows(RangeNotSatisfiableException.class, () -> ByteRange.select("bytes=0-", 0));
  }

  @Test
  void anEmptyObjectIsServedWhole() {
    ByteRange empty = ByteRange.select(null, 0);
    assertFalse(empty.partial());
    assertEquals(0, empty.length());
  }

  @Test
  void malformedEmptyOrOverflowingNumbersDoNotAccidentallySelectPartialContent() {
    for (String value :
        java.util.List.of(
            "bytes=-",
            "bytes=-x",
            "bytes=+-2",
            "bytes=9999999999999999999-",
            "bytes=1-x",
            "bytes=-9999999999999999999",
            "bytes=0-9999999999999999999")) assertWhole(value);
    assertThrows(RangeNotSatisfiableException.class, () -> ByteRange.select("bytes=-1", 0));
  }
}
