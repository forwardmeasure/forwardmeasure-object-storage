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
import java.net.URI;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Main client interface for interacting with storage providers.
 *
 * <p>Idioms: - Uses normal return values; failures throw StorageException (runtime). - Stateless
 * w.r.t. bucket selection: every operation takes an explicit bucket. - Provider-agnostic
 * request/response records for extensibility.
 */
public interface StorageClient extends AutoCloseable {
  static Logger logger = LoggerFactory.getLogger(StorageClient.class);

  // =========================
  // Buckets
  // =========================

  List<Bucket> listBuckets() throws StorageException;

  Bucket createBucket(CreateBucketRequest request) throws StorageException;

  void deleteBucket(DeleteBucketRequest request) throws StorageException;

  boolean bucketExists(String bucketName) throws StorageException;

  Optional<Bucket> getBucket(String bucketName) throws StorageException;

  // =========================
  // Objects
  // =========================

  ListObjectsResponse listObjects(ListObjectsRequest request) throws StorageException;

  /**
   * Lists content-bearing versions, including noncurrent versions, one bounded page at a time.
   * Delete markers are omitted. The continuation token is opaque and provider-specific; delimiter
   * grouping is not supported. Implementations must not substitute a current-only listing.
   */
  ListObjectsResponse listObjectVersions(ListObjectsRequest request) throws StorageException;

  /**
   * Lists every deletable object revision in one bounded provider page, including S3 delete
   * markers. Intended for irreversibly fenced namespace cleanup. Unlike {@link
   * #listObjectVersions}, entries do not promise readable content. The continuation token is
   * opaque; an empty content-only page is not proof that no revisions remain.
   *
   * <p>Adapters must explicitly implement complete revision enumeration. This default fails closed
   * so an older adapter paired with the new API cannot silently omit markers. Providers without
   * separate markers may explicitly reuse their complete content-version listing. No current-only
   * fallback is allowed.
   */
  default ListObjectRevisionsResponse listObjectRevisions(ListObjectsRequest request)
      throws StorageException {
    throw StorageException.invalidRequest(
        "object-storage", "This adapter does not support complete cleanup revision listing", null);
  }

  ObjectInfo headObject(HeadObjectRequest request) throws StorageException;

  StorageObject getObject(GetObjectRequest request) throws StorageException;

  PutObjectResult putObject(PutObjectRequest request) throws StorageException;

  void deleteObject(DeleteObjectRequest request) throws StorageException;

  /**
   * Streams {@code content} into a new object as it arrives: the stream is read one part at a time
   * ({@link StagingParts}) and each part is uploaded as it is read (S3 multipart upload, GCS
   * resumable upload, Azure staged blocks), with the size and SHA-256 taken on the way. Memory
   * holds one part; nothing is written to disk. Content shorter than one part is one ordinary
   * write. On any failure nothing is left behind (an unfinished multipart upload is aborted; an
   * unfinalised GCS session or an uncommitted Azure block list creates no object). The stream is
   * read to its end and not closed.
   *
   * @return the reference to the exact version written
   * @throws IOException when {@code content} fails
   * @throws StorageException when storage fails, by its {@link StorageErrorCode}
   */
  StagedObject stage(StageRequest request, InputStream content) throws IOException;

  /**
   * Lists, one bounded page at a time, the uploads begun under {@code request.prefix()} that were
   * never completed or aborted: data the provider keeps for an upload that created no object (a
   * process that crashed in the middle of {@link #stage}, say). Ordered by key, then by upload.
   *
   * <ul>
   *   <li>S3 and S3-compatible: the bucket's incomplete multipart uploads ({@code
   *       ListMultipartUploads}); their parts are stored and billed until aborted.
   *   <li>Azure Blob: the blobs that hold uncommitted blocks and no committed content; Azure
   *       discards uncommitted blocks after seven days, and an abort discards them at once.
   *   <li>GCS: always empty. {@link #stage} writes through a resumable upload session, which is
   *       never listed by the provider, creates no object until it is finalised, and expires with
   *       its data one week after it began; this client never starts an XML multipart upload, the
   *       only GCS upload that keeps listable parts.
   * </ul>
   *
   * <p>The continuation token is opaque and provider-specific.
   *
   * @throws StorageException when storage fails, by its {@link StorageErrorCode}
   */
  ListIncompleteUploadsResponse listIncompleteUploads(ListIncompleteUploadsRequest request);

  /**
   * Aborts one upload {@link #listIncompleteUploads} listed, discarding the data it holds; it never
   * removes a completed object. Aborting an upload that has already ended (completed, aborted or
   * expired) does nothing.
   *
   * @throws StorageException when storage fails, by its {@link StorageErrorCode}
   */
  void abortIncompleteUpload(IncompleteUpload upload);

  /**
   * Reads the exact version {@code staged} names, checking its size and SHA-256 as it is read
   * ({@link VerifyingInputStream}, failing with {@link StoredContentMismatchException}).
   */
  default StorageObject open(StagedObject staged) throws StorageException {
    StorageObject stored =
        getObject(
            GetObjectRequest.ofVersion(staged.bucketName(), staged.key(), staged.versionId()));
    InputStream verified = new VerifyingInputStream(stored.content(), staged);
    return new StorageObject() {
      @Override
      public String bucketName() {
        return stored.bucketName();
      }

      @Override
      public String key() {
        return stored.key();
      }

      @Override
      public ObjectMetadata metadata() {
        return stored.metadata();
      }

      @Override
      public InputStream content() {
        return verified;
      }

      @Override
      public void close() {
        stored.close();
      }
    };
  }

  // =========================
  // URLs (optional capability per provider)
  // =========================

  PresignedRequest presignGet(PresignGetRequest request) throws StorageException;

  PresignedRequest presignPut(PresignPutRequest request) throws StorageException;

  /**
   * Provider-specific underlying client (e.g., AWS SDK S3Client, GCS Storage, Azure
   * BlobServiceClient).
   */
  Object unwrap();

  @Override
  void close() throws StorageException;

  // =====================================================================================
  // Requests / Responses (nested for now; we can extract later if you want)
  // =====================================================================================

  record CreateBucketRequest(
      String bucketName, Map<String, String> tags, Map<String, String> attributes) {
    public CreateBucketRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      tags = tags == null ? Map.of() : Map.copyOf(tags);
      attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }
  }

  record DeleteBucketRequest(String bucketName, boolean forceDeleteContents) {
    public DeleteBucketRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
    }
  }

  record ListObjectsRequest(
      String bucketName, String prefix, String delimiter, int maxKeys, String continuationToken) {
    public ListObjectsRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (maxKeys < 0) {
        throw new IllegalArgumentException("maxKeys must be >= 0");
      }
    }

    public static ListObjectsRequest of(String bucketName) {
      return new ListObjectsRequest(bucketName, null, null, 0, null);
    }
  }

  record ListObjectsResponse(
      List<ObjectInfo> objects, String nextContinuationToken, boolean isTruncated) {
    public ListObjectsResponse {
      objects = objects == null ? List.of() : List.copyOf(objects);
    }
  }

  /** An exact cleanup coordinate. Null versions are permitted for unversioned content only. */
  record ObjectRevision(String bucketName, String key, String versionId, boolean deleteMarker) {
    public ObjectRevision {
      if (bucketName == null || bucketName.isBlank() || key == null || key.isBlank())
        throw new IllegalArgumentException("A revision requires its bucket and key");
      if ((versionId != null && versionId.isBlank()) || (deleteMarker && versionId == null))
        throw new IllegalArgumentException("Delete markers require an exact version identifier");
    }
  }

  /** One bounded page; cursors are provider-specific and must not be interpreted by callers. */
  record ListObjectRevisionsResponse(
      List<ObjectRevision> revisions, String nextContinuationToken, boolean isTruncated) {
    public ListObjectRevisionsResponse {
      revisions = revisions == null ? List.of() : List.copyOf(revisions);
      if (isTruncated && (nextContinuationToken == null || nextContinuationToken.isBlank()))
        throw new IllegalArgumentException("A truncated revision listing requires a cursor");
    }

    /** Explicit conversion for providers whose complete version listing has no separate markers. */
    public static ListObjectRevisionsResponse contentVersions(ListObjectsResponse page) {
      return new ListObjectRevisionsResponse(
          page.objects().stream()
              .map(
                  object ->
                      new ObjectRevision(
                          object.bucketName(), object.key(), object.versionId(), false))
              .toList(),
          page.nextContinuationToken(),
          page.isTruncated());
    }
  }

  /**
   * {@code versionId} names one version of the object (a GCS generation, an S3 or Azure version
   * id); null means the live version.
   */
  record HeadObjectRequest(String bucketName, String key, String versionId) {
    public HeadObjectRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      if (versionId != null && versionId.isBlank()) {
        throw new IllegalArgumentException("versionId must not be blank");
      }
    }

    public HeadObjectRequest(String bucketName, String key) {
      this(bucketName, key, null);
    }
  }

  /**
   * {@code versionId} names one version of the object (a GCS generation, an S3 or Azure version
   * id); null means the live version. The content returned is always the version the returned
   * metadata describes.
   */
  record GetObjectRequest(
      String bucketName,
      String key,
      Long rangeStartInclusive,
      Long rangeEndInclusive,
      String versionId) {
    public GetObjectRequest {
      if (versionId != null && versionId.isBlank()) {
        throw new IllegalArgumentException("versionId must not be blank");
      }
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      if (rangeStartInclusive != null && rangeStartInclusive < 0) {
        throw new IllegalArgumentException("rangeStartInclusive must be >= 0");
      }
      if (rangeEndInclusive != null && rangeEndInclusive < 0) {
        throw new IllegalArgumentException("rangeEndInclusive must be >= 0");
      }
      if (rangeStartInclusive != null
          && rangeEndInclusive != null
          && rangeEndInclusive < rangeStartInclusive) {
        throw new IllegalArgumentException("rangeEndInclusive must be >= rangeStartInclusive");
      }
    }

    public GetObjectRequest(
        String bucketName, String key, Long rangeStartInclusive, Long rangeEndInclusive) {
      this(bucketName, key, rangeStartInclusive, rangeEndInclusive, null);
    }

    public static GetObjectRequest of(String bucketName, String key) {
      return new GetObjectRequest(bucketName, key, null, null, null);
    }

    /** The whole of one version of the object. */
    public static GetObjectRequest ofVersion(String bucketName, String key, String versionId) {
      return new GetObjectRequest(bucketName, key, null, null, versionId);
    }
  }

  /**
   * Conditional write precondition for atomic cross-replica compare-and-swap ({@link #putObject}).
   * Providers reject unsatisfied preconditions with {@link StorageErrorCode#CONFLICT} (HTTP
   * 409/412).
   */
  record PutPrecondition(Kind kind, String versionId, String etag) {
    public enum Kind {
      NONE,
      IF_ABSENT,
      IF_MATCH
    }

    public PutPrecondition {
      java.util.Objects.requireNonNull(kind, "kind");
      if (kind == Kind.IF_MATCH
          && (versionId == null || versionId.isBlank())
          && (etag == null || etag.isBlank())) {
        throw new IllegalArgumentException(
            "IF_MATCH precondition requires at least one of versionId or etag");
      }
    }

    private static final PutPrecondition NONE_INSTANCE = new PutPrecondition(Kind.NONE, null, null);
    private static final PutPrecondition IF_ABSENT_INSTANCE =
        new PutPrecondition(Kind.IF_ABSENT, null, null);

    public static PutPrecondition none() {
      return NONE_INSTANCE;
    }

    /** Create only if the object does not currently exist (atomic create-if-absent). */
    public static PutPrecondition ifAbsent() {
      return IF_ABSENT_INSTANCE;
    }

    /**
     * Overwrite only if the live object still matches the previously observed {@code versionId}
     * (GCS generation) and/or {@code etag} (S3 / Azure ETag).
     */
    public static PutPrecondition ifMatch(String versionId, String etag) {
      return new PutPrecondition(Kind.IF_MATCH, versionId, etag);
    }
  }

  record PutObjectRequest(
      String bucketName,
      String key,
      Path filePath,
      byte[] bytes,
      InputStream stream,
      Long contentLength,
      String contentType,
      Map<String, String> userMetadata,
      PutPrecondition precondition) {
    public PutObjectRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
      precondition = precondition == null ? PutPrecondition.none() : precondition;

      int sources = 0;
      if (filePath != null) sources++;
      if (bytes != null) sources++;
      if (stream != null) sources++;

      if (sources != 1) {
        throw new IllegalArgumentException(
            "Exactly one of filePath, bytes, or stream must be provided");
      }
      if (stream != null && (contentLength == null || contentLength < 0)) {
        throw new IllegalArgumentException(
            "contentLength is required and must be >= 0 when stream is used");
      }
    }

    public PutObjectRequest(
        String bucketName,
        String key,
        Path filePath,
        byte[] bytes,
        InputStream stream,
        Long contentLength,
        String contentType,
        Map<String, String> userMetadata) {
      this(
          bucketName,
          key,
          filePath,
          bytes,
          stream,
          contentLength,
          contentType,
          userMetadata,
          PutPrecondition.none());
    }

    public PutObjectRequest withPrecondition(PutPrecondition next) {
      return new PutObjectRequest(
          bucketName, key, filePath, bytes, stream, contentLength, contentType, userMetadata, next);
    }

    public static PutObjectRequest fromPath(
        String bucket,
        String key,
        Path path,
        String contentType,
        Map<String, String> userMetadata) {
      return new PutObjectRequest(
          bucket, key, path, null, null, null, contentType, userMetadata, PutPrecondition.none());
    }

    public static PutObjectRequest fromBytes(
        String bucket,
        String key,
        byte[] bytes,
        String contentType,
        Map<String, String> userMetadata) {
      return new PutObjectRequest(
          bucket, key, null, bytes, null, null, contentType, userMetadata, PutPrecondition.none());
    }

    public static PutObjectRequest fromStream(
        String bucket,
        String key,
        InputStream stream,
        long contentLength,
        String contentType,
        Map<String, String> userMetadata) {
      return new PutObjectRequest(
          bucket,
          key,
          null,
          null,
          stream,
          contentLength,
          contentType,
          userMetadata,
          PutPrecondition.none());
    }
  }

  record PutObjectResult(String bucketName, String key, String etag, String versionId) {}

  /**
   * Asks for one page of incomplete uploads under {@code prefix}.
   *
   * @param maxUploads at most this many per page; zero for the provider's default page
   * @param continuationToken where the page begins; null for the first
   */
  record ListIncompleteUploadsRequest(
      String bucketName, String prefix, int maxUploads, String continuationToken) {
    public ListIncompleteUploadsRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (maxUploads < 0) {
        throw new IllegalArgumentException("maxUploads must be >= 0");
      }
    }
  }

  /**
   * One upload begun and never completed or aborted.
   *
   * @param uploadId the provider's identity of the upload: the S3 upload ID; on Azure, which has
   *     none, the blob's name
   * @param initiated when it began; null when the provider does not say
   */
  record IncompleteUpload(
      String bucketName, String key, String uploadId, java.time.Instant initiated) {
    public IncompleteUpload {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      if (uploadId == null || uploadId.isBlank()) {
        throw new IllegalArgumentException("uploadId is required");
      }
    }
  }

  /** One page of incomplete uploads; {@code nextContinuationToken} is null after the last. */
  record ListIncompleteUploadsResponse(
      List<IncompleteUpload> uploads, String nextContinuationToken, boolean isTruncated) {
    public ListIncompleteUploadsResponse {
      uploads = uploads == null ? List.of() : List.copyOf(uploads);
    }
  }

  /** Where {@link #stage} writes, and what is written with the object. */
  record StageRequest(
      String bucketName, String key, String contentType, Map<String, String> userMetadata) {
    public StageRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      userMetadata = userMetadata == null ? Map.of() : Map.copyOf(userMetadata);
    }
  }

  /**
   * An exact version/generation is required for durable cleanup of a previously recorded object.
   */
  record DeleteObjectRequest(String bucketName, String key, String versionId) {
    public DeleteObjectRequest(String bucketName, String key) {
      this(bucketName, key, null);
    }

    public DeleteObjectRequest {
      if (versionId != null && versionId.isBlank()) {
        throw new IllegalArgumentException("versionId must not be blank");
      }
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
    }
  }

  /**
   * {@code versionId} names one version of the object (a GCS generation, an S3 or Azure version id)
   * and the link reads exactly that version; null means the live version.
   */
  record PresignGetRequest(String bucketName, String key, Duration expires, String versionId) {
    public PresignGetRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      if (expires == null || expires.isNegative() || expires.isZero()) {
        throw new IllegalArgumentException("expires must be > 0");
      }
      if (versionId != null && versionId.isBlank()) {
        throw new IllegalArgumentException("versionId must not be blank");
      }
    }

    /** A link to the live version of the object. */
    public PresignGetRequest(String bucketName, String key, Duration expires) {
      this(bucketName, key, expires, null);
    }
  }

  record PresignPutRequest(String bucketName, String key, Duration expires, String contentType) {
    public PresignPutRequest {
      if (bucketName == null || bucketName.isBlank()) {
        throw new IllegalArgumentException("bucketName is required");
      }
      if (key == null || key.isBlank()) {
        throw new IllegalArgumentException("key is required");
      }
      if (expires == null || expires.isNegative() || expires.isZero()) {
        throw new IllegalArgumentException("expires must be > 0");
      }
    }
  }

  /** A delegated storage capability and the exact headers its caller must send. */
  record PresignedRequest(URI uri, Map<String, String> requiredHeaders) {
    public PresignedRequest {
      if (uri == null || !uri.isAbsolute()) {
        throw new IllegalArgumentException("uri must be absolute");
      }
      requiredHeaders = requiredHeaders == null ? Map.of() : Map.copyOf(requiredHeaders);
    }
  }

  /**
   * Builds a platform URI for a stored object from a backend type string. gcs → gs:// s3 /
   * s3-compat → s3:// azure / azure-blob → az://
   */
  static String buildPlatformUri(String backend, String bucket, String key) {
    String scheme =
        switch (backend == null ? "" : backend.trim().toLowerCase()) {
          case "s3", "s3-compat" -> "s3";
          case "gcs" -> "gs";
          case "azure", "azure-blob" -> "az";
          default ->
              throw new IllegalArgumentException("Unsupported object-storage backend: " + backend);
        };
    return scheme + "://" + bucket + "/" + key;
  }

  /**
   * @param client
   * @param platformUri
   * @param logLabel
   */
  static void deleteBestEffort(StorageClient client, String platformUri, String logLabel) {
    if (platformUri == null || platformUri.isBlank()) {
      logger.debug("{} has no platformStorageUri — skipping storage delete", logLabel);
      return;
    }

    try {
      java.net.URI uri = java.net.URI.create(platformUri);
      String bucket = uri.getHost();
      String key =
          uri.getPath() != null && uri.getPath().startsWith("/")
              ? uri.getPath().substring(1)
              : uri.getPath();
      if (bucket == null || bucket.isBlank() || key == null || key.isBlank()) {
        logger.warn("{} has unparseable platformStorageUri={} — skipping", logLabel, platformUri);
        return;
      }
      client.deleteObject(new DeleteObjectRequest(bucket, key));
      logger.info("Deleted storage object for {} uri={}", logLabel, platformUri);
    } catch (StorageException e) {
      logger.warn(
          "Storage delete failed for {} uri={} — DB deletion will proceed: {}",
          logLabel,
          platformUri,
          e.getMessage());
    } catch (Exception e) {
      logger.error(
          "Unexpected error deleting storage object for {} uri={} — DB deletion will proceed",
          logLabel,
          platformUri,
          e);
    }
  }
}
