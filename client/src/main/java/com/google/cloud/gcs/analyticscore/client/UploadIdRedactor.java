/*
 * Copyright 2026 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.google.cloud.gcs.analyticscore.client;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.google.cloud.storage.StorageException;
import com.google.common.base.Throwables;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.util.IdentityHashMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

/**
 * Replaces resumable upload ids in error text and in exceptions with a short digest.
 *
 * <p>An open upload id works like a bearer token for that upload, and the storage library puts it
 * in the messages of upload failures.
 */
final class UploadIdRedactor {

  /**
   * Matches an upload id where the storage library writes one: the query of the upload session URL,
   * the {@code x-guploader-uploadid} response header, and the {@code upload_id} field of a gRPC
   * write request.
   */
  private static final Pattern UPLOAD_ID =
      Pattern.compile(
          "(upload_id=|upload_id: |x-guploader-uploadid: )([^\\s&]+)", Pattern.CASE_INSENSITIVE);

  private static final int DIGEST_HEX_LENGTH = 16;

  private UploadIdRedactor() {}

  /**
   * Returns {@code text} with every upload id replaced by {@code sha256:} followed by the first 16
   * hex characters of its SHA-256.
   */
  static String redact(String text) {
    return UPLOAD_ID
        .matcher(text)
        .replaceAll(match -> Matcher.quoteReplacement(match.group(1) + digest(match.group(2))));
  }

  /**
   * Returns {@code e} itself when neither its message nor any cause or suppressed exception holds
   * an upload id. Otherwise returns a copy in which every upload id is replaced as in {@link
   * #redact(String)}.
   *
   * <p>A copied {@link StorageException} keeps its code, reason and stack trace. Any other copied
   * exception becomes an {@link IOException} whose message starts with the original class name,
   * because its message cannot be changed in place.
   */
  static Exception redact(Exception e) {
    return holdsUploadId(e) ? copyWithoutUploadIds(e, new IdentityHashMap<>()) : e;
  }

  private static String digest(String uploadId) {
    return "sha256:"
        + Hashing.sha256().hashString(uploadId, UTF_8).toString().substring(0, DIGEST_HEX_LENGTH);
  }

  private static boolean holdsUploadId(Throwable t) {
    return UPLOAD_ID.matcher(Throwables.getStackTraceAsString(t)).find();
  }

  /**
   * Returns {@code t} or its copy without upload ids. Returns {@code null} for a throwable that is
   * still being copied, which cuts a cycle in the exception chain.
   */
  @Nullable
  private static Throwable redactNested(
      @Nullable Throwable t, IdentityHashMap<Throwable, Exception> copies) {
    if (t == null || !holdsUploadId(t)) {
      return t;
    }
    return copies.containsKey(t) ? copies.get(t) : copyWithoutUploadIds(t, copies);
  }

  /**
   * Copies {@code t} without upload ids. {@code copies} holds the copy of each throwable seen so
   * far, or {@code null} while it is being copied, so each throwable is copied at most once.
   */
  private static Exception copyWithoutUploadIds(
      Throwable t, IdentityHashMap<Throwable, Exception> copies) {
    copies.put(t, null);
    Throwable cause = redactNested(t.getCause(), copies);
    Exception copy;
    if (t instanceof StorageException) {
      StorageException storageException = (StorageException) t;
      copy =
          new StorageException(
              storageException.getCode(),
              t.getMessage() == null ? null : redact(t.getMessage()),
              storageException.getReason(),
              cause);
    } else {
      copy = new IOException(redact(t.toString()), cause);
    }
    copy.setStackTrace(t.getStackTrace());
    for (Throwable suppressed : t.getSuppressed()) {
      Throwable redactedSuppressed = redactNested(suppressed, copies);
      if (redactedSuppressed != null) {
        copy.addSuppressed(redactedSuppressed);
      }
    }
    copies.put(t, copy);
    return copy;
  }
}
