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

import java.util.Locale;

/**
 * The part of a stored object one content request asks for, from its {@code Range} header (RFC 9110
 * §14), for a service that streams an object to its caller. A single byte range is served:
 *
 * <ul>
 *   <li>no header, an unknown range unit, or a header that is not valid byte-range syntax: the
 *       whole object (RFC 9110 lets a server ignore a Range it does not understand);
 *   <li>more than one range: the whole object (multipart/byteranges is not supported);
 *   <li>{@code first-last}, {@code first-} or {@code -suffix}: that range, clipped to the object
 *       (206);
 *   <li>a range that starts past the end, or an empty suffix: {@link RangeNotSatisfiableException}
 *       (416).
 * </ul>
 *
 * @param partial whether this is a 206 partial response
 * @param firstByte the first byte served (inclusive)
 * @param lastByte the last byte served (inclusive); {@code -1} for an empty whole object
 * @param completeLength the object's full length
 */
public record ByteRange(boolean partial, long firstByte, long lastByte, long completeLength) {

  private static final String BYTES_UNIT = "bytes=";

  /** How many bytes are served. */
  public long length() {
    return lastByte - firstByte + 1;
  }

  /** The {@code Content-Range} value of a partial response. */
  public String contentRange() {
    return "bytes " + firstByte + "-" + lastByte + "/" + completeLength;
  }

  /** The whole object. */
  public static ByteRange whole(long completeLength) {
    return new ByteRange(false, 0, completeLength - 1, completeLength);
  }

  /**
   * Selects the part of a {@code completeLength}-byte object that {@code rangeHeader} asks for.
   *
   * @throws RangeNotSatisfiableException if the single range selects no byte of the object
   */
  public static ByteRange select(String rangeHeader, long completeLength) {
    if (rangeHeader == null || rangeHeader.isBlank()) {
      return whole(completeLength);
    }
    String header = rangeHeader.trim();
    if (!header.toLowerCase(Locale.ROOT).startsWith(BYTES_UNIT)) {
      return whole(completeLength);
    }
    String spec = header.substring(BYTES_UNIT.length()).trim();
    if (spec.indexOf(',') >= 0) {
      return whole(completeLength);
    }
    int dash = spec.indexOf('-');
    if (dash < 0 || dash != spec.lastIndexOf('-')) {
      return whole(completeLength);
    }
    String firstText = spec.substring(0, dash).trim();
    String lastText = spec.substring(dash + 1).trim();
    if (firstText.isEmpty()) {
      Long suffix = digits(lastText);
      if (suffix == null) {
        return whole(completeLength);
      }
      if (suffix == 0 || completeLength == 0) {
        throw new RangeNotSatisfiableException(header, completeLength);
      }
      long first = Math.max(0, completeLength - suffix);
      return new ByteRange(true, first, completeLength - 1, completeLength);
    }
    Long first = digits(firstText);
    if (first == null) {
      return whole(completeLength);
    }
    Long last = lastText.isEmpty() ? Long.valueOf(Long.MAX_VALUE) : digits(lastText);
    if (last == null || last < first) {
      return whole(completeLength);
    }
    if (first >= completeLength) {
      throw new RangeNotSatisfiableException(header, completeLength);
    }
    return new ByteRange(true, first, Math.min(last, completeLength - 1), completeLength);
  }

  private static Long digits(String text) {
    if (text.isEmpty() || text.length() > 18) {
      return null;
    }
    for (int index = 0; index < text.length(); index++) {
      char digit = text.charAt(index);
      if (digit < '0' || digit > '9') {
        return null;
      }
    }
    return Long.parseLong(text);
  }
}
