/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to you under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.table.codesplit;

import org.apache.flink.annotation.Internal;
import org.apache.flink.annotation.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Optional;

import static org.apache.flink.util.Preconditions.checkArgument;

/**
 * Rewrite generated java code so that the length of each method becomes smaller and can be
 * compiled.
 */
@Internal
public class JavaCodeSplitter {

    private static final Logger LOG = LoggerFactory.getLogger(JavaCodeSplitter.class);

    @VisibleForTesting
    public static String split(String code, int maxMethodLength, int maxClassMemberCount) {
        return split(code, maxMethodLength, maxClassMemberCount, true, true);
    }

    public static String split(
            String code,
            int maxMethodLength,
            int maxClassMemberCount,
            boolean enableRewriteIfStatement,
            boolean enableRewriteMemberField) {
        try {
            return splitImpl(
                    code,
                    maxMethodLength,
                    maxClassMemberCount,
                    enableRewriteIfStatement,
                    enableRewriteMemberField);
        } catch (Throwable t) {
            throw new RuntimeException(
                    "JavaCodeSplitter failed. This is a bug. Please file an issue.", t);
        }
    }

    private static String splitImpl(
            String code,
            int maxMethodLength,
            int maxClassMemberCount,
            boolean enableRewriteIfStatement,
            boolean enableRewriteMemberField) {
        checkArgument(code != null && !code.isEmpty(), "code cannot be empty");
        checkArgument(maxMethodLength > 0, "maxMethodLength must be greater than 0");
        checkArgument(maxClassMemberCount > 0, "maxClassMemberCount must be greater than 0");
        LOG.debug(
                "Starting to split code, the first 500 characters are: \n {}",
                code.substring(0, Math.min(500, code.length())));

        if (code.length() <= maxMethodLength) {
            return code;
        }

        LOG.debug("Starting to rewrite return values");
        String returnValueRewrittenCode = new ReturnValueRewriter(code, maxMethodLength).rewrite();
        LOG.debug("Finished rewriting return values");
        LOG.debug("Starting to DeclarationRewriter");
        return Optional.ofNullable(
                        new DeclarationRewriter(returnValueRewrittenCode, maxMethodLength)
                                .rewrite())
                .map(text -> rewriteIfStatements(maxMethodLength, enableRewriteIfStatement, text))
                .map(
                        text -> {
                            LOG.debug("Starting to rewrite block statements");
                            String s = new BlockStatementRewriter(text, maxMethodLength).rewrite();
                            LOG.debug("Finished rewriting block statements");
                            return s;
                        })
                .map(
                        text -> {
                            LOG.debug("Starting to split functions");
                            String s = new FunctionSplitter(text, maxMethodLength).rewrite();
                            LOG.debug("Finished splitting functions");
                            return s;
                        })
                .map(
                        text -> {
                            LOG.debug("Starting to rewrite member fields");
                            String s;
                            if (enableRewriteMemberField) {
                                s = new MemberFieldRewriter(text, maxClassMemberCount).rewrite();
                            } else {
                                s = text;
                            }
                            LOG.debug("Finished rewriting member fields");
                            return s;
                        })
                .orElse(code);
    }

    private static String rewriteIfStatements(
            int maxMethodLength, boolean enableRewriteIfStatement, String code) {
        LOG.debug("Starting to rewrite if statements");
        if (enableRewriteIfStatement) {
            try {
                return new IfStatementRewriter(code, maxMethodLength).rewrite();
            } catch (Throwable t) {
                LOG.warn(
                        "Failed to rewrite if statements for generated code {}, skipping.",
                        code,
                        t);
                return code;
            }
        }
        LOG.debug("Finished rewriting if statements");
        return code;
    }
}
