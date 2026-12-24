/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.lucene.index;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.apache.lucene.store.ByteBuffersDataOutput;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.tests.util.TestUtil;
import org.apache.lucene.util.ByteBlockPool;
import org.junit.AfterClass;
import org.junit.BeforeClass;

public class TestByteSliceReader extends LuceneTestCase {
  private static byte[] RANDOM_DATA;
  private static ByteBlockPool BLOCK_POOL;
  private static int BLOCK_POOL_END;

  @BeforeClass
  public static void beforeClass() {
    int len = atLeast(100);
    RANDOM_DATA = new byte[len];
    random().nextBytes(RANDOM_DATA);

    BLOCK_POOL = new ByteBlockPool(new ByteBlockPool.DirectAllocator());
    BLOCK_POOL.nextBuffer();
    ByteSlicePool slicePool = new ByteSlicePool(BLOCK_POOL);
    byte[] buffer = BLOCK_POOL.buffer;
    int upto = slicePool.newSlice(ByteSlicePool.FIRST_LEVEL_SIZE);
    for (byte randomByte : RANDOM_DATA) {
      if ((buffer[upto] & 16) != 0) {
        upto = slicePool.allocSlice(buffer, upto);
        buffer = BLOCK_POOL.buffer;
      }
      buffer[upto++] = randomByte;
    }
    BLOCK_POOL_END = upto;
  }

  @AfterClass
  public static void afterClass() {
    RANDOM_DATA = null;
    BLOCK_POOL = null;
  }

  public void testReadByte() {
    ByteSliceReader sliceReader = new ByteSliceReader();
    sliceReader.init(BLOCK_POOL, 0, BLOCK_POOL_END);
    for (byte expected : RANDOM_DATA) {
      assertEquals(expected, sliceReader.readByte());
    }
  }

  /**
   * Write vInts and single bytes to interleaved slice chains that span several blocks, then read
   * them back with a mix of {@link ByteSliceReader#readVInt()} and {@link
   * ByteSliceReader#readByte()}, so that vInts are decoded both within a slice and across slice
   * boundaries.
   */
  public void testReadVIntInterleavedStreams() throws IOException {
    ByteBlockPool pool = new ByteBlockPool(new ByteBlockPool.DirectAllocator());
    pool.nextBuffer();
    ByteSlicePool slicePool = new ByteSlicePool(pool);

    int numStreams = TestUtil.nextInt(random(), 1, 20);
    int[] starts = new int[numStreams];
    int[] ends = new int[numStreams];
    List<List<long[]>> ops = new ArrayList<>(); // {isVInt ? 1 : 0, value}
    for (int s = 0; s < numStreams; s++) {
      starts[s] = slicePool.newSlice(ByteSlicePool.FIRST_LEVEL_SIZE) + pool.byteOffset;
      ends[s] = starts[s];
      ops.add(new ArrayList<>());
    }

    ByteBuffersDataOutput scratch = new ByteBuffersDataOutput();
    int numOps = atLeast(20_000);
    for (int op = 0; op < numOps; op++) {
      int s = random().nextInt(numStreams);
      scratch.reset();
      if (random().nextInt(4) != 0) {
        int value =
            switch (random().nextInt(4)) {
              case 0 -> random().nextInt(1 << 7);
              case 1 -> random().nextInt(1 << 14);
              case 2 -> random().nextInt(1 << 28);
              default -> random().nextInt(); // includes negatives, which take 5 bytes
            };
        scratch.writeVInt(value);
        ops.get(s).add(new long[] {1, value});
      } else {
        byte b = (byte) random().nextInt();
        scratch.writeByte(b);
        ops.get(s).add(new long[] {0, b});
      }
      for (byte b : scratch.toArrayCopy()) {
        ends[s] = writeByte(pool, slicePool, ends[s], b);
      }
    }

    ByteSliceReader reader = new ByteSliceReader();
    for (int s = 0; s < numStreams; s++) {
      reader.init(pool, starts[s], ends[s]);
      for (long[] op : ops.get(s)) {
        if (op[0] == 1) {
          assertEquals((int) op[1], reader.readVInt());
        } else {
          assertEquals((byte) op[1], reader.readByte());
        }
      }
      assertTrue(reader.eof());
    }
  }

  /** Write a byte at the given pool address, allocating a new slice if needed. */
  private static int writeByte(ByteBlockPool pool, ByteSlicePool slicePool, int address, byte b) {
    byte[] buffer = pool.getBuffer(address >> ByteBlockPool.BYTE_BLOCK_SHIFT);
    int offset = address & ByteBlockPool.BYTE_BLOCK_MASK;
    if ((buffer[offset] & 16) != 0) {
      offset = slicePool.allocSlice(buffer, offset);
      buffer = pool.buffer;
      address = offset + pool.byteOffset;
    }
    buffer[offset] = b;
    return address + 1;
  }

  public void testSkipBytes() {
    Random random = random();
    ByteSliceReader sliceReader = new ByteSliceReader();

    int maxSkipTo = RANDOM_DATA.length - 1;
    int iterations = atLeast(random, 10);
    for (int i = 0; i < iterations; i++) {
      sliceReader.init(BLOCK_POOL, 0, BLOCK_POOL_END);
      // skip random chunks of bytes until exhausted
      for (int curr = 0; curr < maxSkipTo; ) {
        int skipTo = TestUtil.nextInt(random, curr, maxSkipTo);
        int step = skipTo - curr;
        sliceReader.skipBytes(step);
        assertEquals(RANDOM_DATA[skipTo], sliceReader.readByte());
        curr = skipTo + 1; // +1 for read byte
      }
    }
  }
}
