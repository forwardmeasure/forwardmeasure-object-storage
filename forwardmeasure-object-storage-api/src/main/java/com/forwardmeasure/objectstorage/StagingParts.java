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

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.SequenceInputStream;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HexFormat;
import java.util.List;
import java.util.zip.Checksum;

/**
 * Reads an incoming stream one part at a time for a streamed upload ({@link StorageClient#stage}),
 * counting and hashing (SHA-256) every byte as it passes. Only the part being uploaded is held in
 * memory, in fixed-size chunks; nothing is written to disk.
 *
 * <p>A part is {@link #INITIAL_PART_BYTES} long, and the part length doubles every {@link
 * #PARTS_PER_DOUBLING} parts up to the backend's largest part, so a backend's part count does not
 * end a stream short of its largest object. A stream that needs more parts than the backend allows
 * is refused by type ({@link StorageErrorCode#INVALID_REQUEST}), naming the backend's count.
 */
public final class StagingParts {
  /** The length of the first parts. */
  public static final long INITIAL_PART_BYTES = 8L * 1024 * 1024;

  /** Parts of one length before the length doubles. */
  public static final int PARTS_PER_DOUBLING = 1_000;

  private static final int CHUNK_BYTES = 8 * 1024 * 1024;

  private final String provider;
  private final InputStream source;
  private final long largestPartBytes;
  private final int maximumParts;
  private final MessageDigest sha256;
  private long size;
  private int parts;
  private int lookahead = -1;
  private boolean ended;

  /**
   * @param provider the backend, named in a refusal
   * @param source the incoming stream; read once, never closed here
   * @param largestPartBytes the backend's largest part
   * @param maximumParts the backend's part count; 0 when it has none
   */
  public StagingParts(
      String provider, InputStream source, long largestPartBytes, int maximumParts) {
    if (source == null) throw new IllegalArgumentException("source is required");
    if (largestPartBytes < INITIAL_PART_BYTES)
      throw new IllegalArgumentException("largestPartBytes must be at least the initial part");
    if (maximumParts < 0) throw new IllegalArgumentException("maximumParts must be >= 0");
    this.provider = provider;
    this.source = source;
    this.largestPartBytes = largestPartBytes;
    this.maximumParts = maximumParts;
    try {
      this.sha256 = MessageDigest.getInstance("SHA-256");
    } catch (NoSuchAlgorithmException impossible) {
      throw new IllegalStateException("Every Java platform provides SHA-256", impossible);
    }
  }

  /** The length part {@code number} (from 1) is read to, before the stream's end. */
  public static long partBytes(int number, long largestPartBytes) {
    // 2^23 << 39 = 2^62, the largest doubling that stays a positive long.
    int doublings = Math.min(39, (number - 1) / PARTS_PER_DOUBLING);
    return Math.min(largestPartBytes, INITIAL_PART_BYTES << doublings);
  }

  /**
   * The next part, or null once the stream has ended. The first call always answers a part (empty
   * for an empty stream).
   *
   * @throws IOException when the incoming stream fails
   * @throws StorageException ({@link StorageErrorCode#INVALID_REQUEST}) when the stream needs more
   *     parts than the backend allows
   */
  public Part next() throws IOException {
    if (ended && parts > 0) return null;
    int number = parts + 1;
    if (maximumParts > 0 && number > maximumParts)
      throw StorageException.invalidRequest(
          provider,
          "The content is longer than "
              + provider
              + " can store in one object: it allows "
              + maximumParts
              + " parts, and "
              + size
              + " bytes have been uploaded in them",
          null);
    long wanted = partBytes(number, largestPartBytes);
    List<byte[]> chunks = new ArrayList<>();
    long length = 0;
    while (length < wanted) {
      int chunkLength = (int) Math.min(CHUNK_BYTES, wanted - length);
      byte[] chunk = new byte[chunkLength];
      int filled = 0;
      if (lookahead >= 0) {
        chunk[filled++] = (byte) lookahead;
        lookahead = -1;
      }
      while (filled < chunkLength) {
        int read = source.read(chunk, filled, chunkLength - filled);
        if (read < 0) {
          ended = true;
          break;
        }
        filled += read;
      }
      if (filled > 0) {
        chunks.add(filled == chunkLength ? chunk : java.util.Arrays.copyOf(chunk, filled));
        sha256.update(chunk, 0, filled);
        length += filled;
      }
      if (ended) break;
    }
    if (!ended) {
      // A full part: one byte of look-ahead tells whether it is the last.
      lookahead = source.read();
      if (lookahead < 0) ended = true;
    }
    parts = number;
    size += length;
    return new Part(number, Collections.unmodifiableList(chunks), length, ended);
  }

  /** Bytes read so far; the content's size once {@link #next} has answered null. */
  public long size() {
    return size;
  }

  /** Parts answered so far. */
  public int parts() {
    return parts;
  }

  /** The content's SHA-256 (lower-case hex), once the last part has been read. */
  public String sha256() {
    if (!ended) throw new IllegalStateException("The stream has not ended");
    return HexFormat.of().formatHex(sha256.digest());
  }

  /** One part of the content, held in memory until it is uploaded. */
  public record Part(int number, List<byte[]> chunks, long length, boolean last) {
    /** The part's bytes, read again from memory each time (a retried upload reads them anew). */
    public InputStream stream() {
      List<InputStream> streams = new ArrayList<>(chunks.size());
      for (byte[] chunk : chunks) streams.add(new java.io.ByteArrayInputStream(chunk));
      return new SequenceInputStream(Collections.enumeration(streams));
    }

    /** The part's bytes as one array; only for a part that fits one. */
    public byte[] bytes() {
      if (length > Integer.MAX_VALUE - 8)
        throw new IllegalStateException("A part of " + length + " bytes does not fit one array");
      byte[] all = new byte[(int) length];
      int at = 0;
      for (byte[] chunk : chunks) {
        System.arraycopy(chunk, 0, all, at, chunk.length);
        at += chunk.length;
      }
      return all;
    }

    public void writeTo(OutputStream out) throws IOException {
      for (byte[] chunk : chunks) out.write(chunk);
    }

    public void feed(Checksum checksum) {
      for (byte[] chunk : chunks) checksum.update(chunk, 0, chunk.length);
    }

    public void feed(MessageDigest digest) {
      for (byte[] chunk : chunks) digest.update(chunk);
    }
  }
}
