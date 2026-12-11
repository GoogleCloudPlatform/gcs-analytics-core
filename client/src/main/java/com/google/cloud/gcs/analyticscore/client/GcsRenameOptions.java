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

import com.google.auto.value.AutoValue;

/** Options controlling rename behavior in {@link GcsFileSystem}. */
@AutoValue
public abstract class GcsRenameOptions {

  /** Default rename options: exact target path ({@code moveIntoExistingDirectory = false}). */
  public static final GcsRenameOptions DEFAULT = builder().build();

  /**
   * Returns whether renaming a file or directory to an existing destination directory (or bucket)
   * resolves the target to {@code dst/<src-leaf-name>} (matching Hadoop {@code FileSystem#rename}
   * semantics).
   *
   * <p>Defaults to {@code false} (exact target path without nesting, as in POSIX {@code rename(2)},
   * {@link java.nio.file.Files#move}, and GCS {@code renameFolder}). Existing destinations are
   * never replaced (matching {@link java.nio.file.Files#move} without {@code REPLACE_EXISTING} and
   * GCS {@code renameFolder}): renaming onto an existing destination directory or bucket throws
   * {@link java.nio.file.FileAlreadyExistsException}.
   */
  public abstract boolean isMoveIntoExistingDirectory();

  /** Returns a builder initialized with the values of this {@link GcsRenameOptions} instance. */
  public abstract Builder toBuilder();

  /**
   * Returns a new {@link Builder} initialized with {@link #DEFAULT} values ({@code
   * moveIntoExistingDirectory = false}).
   */
  public static Builder builder() {
    return new AutoValue_GcsRenameOptions.Builder().setMoveIntoExistingDirectory(false);
  }

  /** Builder for {@link GcsRenameOptions}. */
  @AutoValue.Builder
  public abstract static class Builder {

    /**
     * Sets whether renaming onto an existing destination directory (or bucket) moves {@code src}
     * inside it at {@code dst/<src-leaf-name>} instead of throwing {@link
     * java.nio.file.FileAlreadyExistsException}.
     */
    public abstract Builder setMoveIntoExistingDirectory(boolean moveIntoExistingDirectory);

    /** Builds the {@link GcsRenameOptions} instance. */
    public abstract GcsRenameOptions build();
  }
}
