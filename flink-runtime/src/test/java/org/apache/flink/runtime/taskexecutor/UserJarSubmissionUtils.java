/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.runtime.taskexecutor;

import org.apache.flink.runtime.client.ClientUtils;

import java.io.File;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Utility class for creating user jar files in the test directory.
 *
 * <p>The {@code createUserJarFile} method is synchronized to avoid parallel execution issues when
 * multiple test cases attempt to create files in the same directory. This ensures that the user
 * jars directory is created safely and file operations do not interfere with each other during
 * concurrent test runs.
 */
public class UserJarSubmissionUtils {

    /**
     * Creates a new file in the user jars directory for testing purposes. If the file already
     * exists, it will be deleted before creation. The parent directory will be created if it does
     * not exist. This method is synchronized to prevent race conditions in parallel test execution.
     *
     * @param fileName the name of the file to create
     * @return the created {@link File} object
     * @throws Exception if file operations fail
     */
    public static synchronized File createUserJarFile(String fileName) throws Exception {
        File file = new File(ClientUtils.USER_JARS_DIR, fileName);
        if (file.exists()) {
            assertThat(file.delete()).isTrue();
        }
        assertThat(file.getParentFile().mkdirs() || file.getParentFile().exists()).isTrue();
        assertThat(file.createNewFile()).isTrue();
        return file;
    }
}
