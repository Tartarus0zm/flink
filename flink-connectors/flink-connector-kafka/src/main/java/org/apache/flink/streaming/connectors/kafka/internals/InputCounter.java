/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.flink.streaming.connectors.kafka.internals;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** input speed counter. */
public class InputCounter {
    private static final Logger LOG = LoggerFactory.getLogger(InputCounter.class);
    private static final long INTERVAL_SEC = 30;

    private long number;
    private long lastTimestamp;
    private long inputNumPerSec = -1;

    public InputCounter() {}

    public void count() {
        ++number;
        long curTime = System.currentTimeMillis();
        long timeDiffSec = (curTime - lastTimestamp) / 1000;
        if (lastTimestamp == 0) {
            lastTimestamp = curTime;
        } else if (timeDiffSec >= INTERVAL_SEC) {
            inputNumPerSec = number / timeDiffSec;
            number = 0;
            lastTimestamp = curTime;
            LOG.debug("inputNumPerSec is {}", inputNumPerSec);
        }
    }

    public long getNumber() {
        return number;
    }

    public void setNumber(long number) {
        this.number = number;
    }

    public long getInputNumPerSec() {
        return inputNumPerSec;
    }

    public void setInputNumPerSec(long inputNumPerSec) {
        this.inputNumPerSec = inputNumPerSec;
    }
}
