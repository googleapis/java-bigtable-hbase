/*
 * Copyright 2018 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.google.cloud.bigtable.hbase.async;

import com.google.cloud.bigtable.hbase.AbstractTestModifyTable;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.hadoop.hbase.HTableDescriptor;
import org.apache.hadoop.hbase.client.AsyncAdmin;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.JUnit4;

@RunWith(JUnit4.class)
public class TestModifyTableAsync extends AbstractTestModifyTable {

  private AsyncAdmin getAsyncAdmin() throws InterruptedException, ExecutionException {
    return AbstractAsyncTest.getAsyncConnection().getAdmin();
  }

  @Test
  public void testModifyTable_HBase2_Async() throws IOException {
    super.testModifyTable(
        new Function<HTableDescriptor, Void>() {
          @Nullable
          @Override
          public Void apply(@Nullable HTableDescriptor descriptor) {
            try {
              // Match the 5-minute ModifyColumnFamilies RPC timeout; parallel admin ops
              // regularly push this call past 1 minute.
              getAsyncAdmin().modifyTable(descriptor).get(5, TimeUnit.MINUTES);
            } catch (Exception e) {
              throw new RuntimeException(e);
            }
            return null;
          }
        });
  }
}
