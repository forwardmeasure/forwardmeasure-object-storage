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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.Random;
import org.junit.jupiter.api.Test;

class StagingPartsTest {
  private static final long MIB = 1024 * 1024;

  @Test
  void partLengthDoublesEveryThousandPartsUpToTheBackendsLargestPart() {
    assertEquals(8 * MIB, StagingParts.partBytes(1, 5 * 1024 * MIB));
    assertEquals(8 * MIB, StagingParts.partBytes(1_000, 5 * 1024 * MIB));
    assertEquals(16 * MIB, StagingParts.partBytes(1_001, 5 * 1024 * MIB));
    assertEquals(4 * 1024 * MIB, StagingParts.partBytes(9_001, 5 * 1024 * MIB));
    assertEquals(4 * 1024 * MIB, StagingParts.partBytes(10_000, 5 * 1024 * MIB));
    assertEquals(5 * 1024 * MIB, StagingParts.partBytes(10_001, 5 * 1024 * MIB));
    assertEquals(4_000 * MIB, StagingParts.partBytes(50_000, 4_000 * MIB));
    assertEquals(8 * MIB, StagingParts.partBytes(Integer.MAX_VALUE, 8 * MIB));
    // S3's 10,000 parts reach its largest object (5 TiB) with this sizing.
    long total = 0;
    for (int part = 1; part <= 10_000; part++)
      total += StagingParts.partBytes(part, 5 * 1024 * MIB);
    assertTrue(total >= 5L * 1024 * 1024 * MIB, "10,000 parts hold " + total + " bytes");
  }

  @Test
  void aStreamIsCutIntoPartsWhoseBytesSizeAndDigestAreTheWholeContent() throws Exception {
    byte[] content = random((int) (8 * MIB) + 3);
    // A source that answers a few bytes per read, as a network stream does.
    var parts = new StagingParts("test", trickle(content), 8 * MIB, 0);
    var whole = new ByteArrayOutputStream();
    var first = parts.next();
    assertEquals(1, first.number());
    assertEquals(8 * MIB, first.length());
    assertFalse(first.last());
    first.writeTo(whole);
    var second = parts.next();
    assertEquals(2, second.number());
    assertEquals(3, second.length());
    assertTrue(second.last());
    assertArrayEquals(
        java.util.Arrays.copyOfRange(content, (int) (8 * MIB), content.length),
        second.stream().readAllBytes());
    second.writeTo(whole);
    assertNull(parts.next());
    assertArrayEquals(content, whole.toByteArray());
    assertEquals(content.length, parts.size());
    assertEquals(2, parts.parts());
    assertEquals(sha256(content), parts.sha256());
  }

  @Test
  void aStreamOfExactlyOnePartIsOnePartMarkedLast() throws Exception {
    byte[] content = random((int) (8 * MIB));
    var parts = new StagingParts("test", new ByteArrayInputStream(content), 8 * MIB, 0);
    var only = parts.next();
    assertTrue(only.last());
    assertArrayEquals(content, only.bytes());
    assertNull(parts.next());
    assertEquals(sha256(content), parts.sha256());
  }

  @Test
  void anEmptyStreamIsOneEmptyLastPart() throws Exception {
    var parts = new StagingParts("test", InputStream.nullInputStream(), 8 * MIB, 0);
    var only = parts.next();
    assertEquals(0, only.length());
    assertTrue(only.last());
    assertNull(parts.next());
    assertEquals(0, parts.size());
    assertEquals(sha256(new byte[0]), parts.sha256());
  }

  @Test
  void aStreamNeedingMorePartsThanTheBackendAllowsIsRefusedByType() throws Exception {
    var parts =
        new StagingParts("test", new ByteArrayInputStream(random((int) (8 * MIB) + 1)), 8 * MIB, 1);
    assertFalse(parts.next().last());
    var refused = assertThrows(StorageException.class, parts::next);
    assertEquals(StorageErrorCode.INVALID_REQUEST, refused.code());
    assertTrue(refused.getMessage().contains("1 parts"), refused.getMessage());
  }

  @Test
  void theIncomingStreamsFailureReachesTheCaller() {
    var failing =
        new InputStream() {
          @Override
          public int read() throws IOException {
            throw new IOException("client went away");
          }
        };
    var parts = new StagingParts("test", failing, 8 * MIB, 0);
    assertEquals("client went away", assertThrows(IOException.class, parts::next).getMessage());
  }

  @Test
  void readingBackChecksSizeAndDigestAgainstTheReference() throws Exception {
    byte[] content = random(10_000);
    var reference =
        new StagedObject(
            URI.create("s3://b/k"), "b", "k", "v1", "e", content.length, sha256(content));
    assertArrayEquals(
        content,
        new VerifyingInputStream(new ByteArrayInputStream(content), reference).readAllBytes());

    byte[] changed = content.clone();
    changed[17] ^= 1;
    var mismatch =
        assertThrows(
            StoredContentMismatchException.class,
            () ->
                new VerifyingInputStream(new ByteArrayInputStream(changed), reference)
                    .readAllBytes());
    assertEquals(content.length, mismatch.actualSize());
    assertEquals(sha256(changed), mismatch.actualSha256());

    byte[] longer = java.util.Arrays.copyOf(content, content.length + 1);
    var tooLong =
        assertThrows(
            StoredContentMismatchException.class,
            () ->
                new VerifyingInputStream(new ByteArrayInputStream(longer), reference)
                    .readAllBytes());
    assertNull(tooLong.actualSha256());

    byte[] shorter = java.util.Arrays.copyOf(content, content.length - 1);
    assertThrows(
        StoredContentMismatchException.class,
        () ->
            new VerifyingInputStream(new ByteArrayInputStream(shorter), reference).readAllBytes());
  }

  static byte[] random(int length) {
    byte[] bytes = new byte[length];
    new Random(length).nextBytes(bytes);
    return bytes;
  }

  static String sha256(byte[] bytes) throws Exception {
    return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
  }

  private static InputStream trickle(byte[] content) {
    return new FilterInputStream(new ByteArrayInputStream(content)) {
      @Override
      public int read(byte[] b, int off, int len) throws IOException {
        return super.read(b, off, Math.min(len, 7_777));
      }
    };
  }
}
