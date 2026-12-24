/*
 * Copyright 2014-2025 Real Logic Limited.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.agrona.concurrent.ringbuffer;

import io.github.chonghan.mino.ringbuffer.CleanedBy;
import io.github.chonghan.mino.ringbuffer.MultiProducerRingBuffer;
import org.agrona.collections.MutableInteger;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.lang.foreign.Arena;
import java.lang.foreign.MemorySegment;
import java.util.Arrays;

import static java.lang.foreign.ValueLayout.JAVA_LONG;
import static org.junit.jupiter.api.Assertions.*;

/**
 * Checks that these tests test Mino: that {@link ManyToOneRingBuffer} is the adapter over Mino's ring buffer rather
 * than Agrona's own, and that Mino keeps Agrona's memory layout, which the tests check memory against and which lets
 * Mino and Agrona ring buffers share memory.
 */
class MinoAdapterTest
{
    private static final int MSG_TYPE_ID = 7;
    private static final int CAPACITY = 1024;
    private static final int TOTAL_LENGTH = CAPACITY + RingBufferDescriptor.TRAILER_LENGTH;

    private final Arena arena = Arena.ofConfined();
    private final MemorySegment memory = arena.allocate(TOTAL_LENGTH, Long.BYTES);

    @AfterEach
    void after()
    {
        arena.close();
    }

    @Test
    void shouldAdaptMinoRingBuffer()
    {
        assertTrue(
            Arrays.stream(ManyToOneRingBuffer.class.getDeclaredFields())
                .anyMatch((field) -> field.getType() == MultiProducerRingBuffer.class),
            "ManyToOneRingBuffer does not delegate to Mino's MultiProducerRingBuffer");
        assertEquals(MultiProducerRingBuffer.MIN_CAPACITY, ManyToOneRingBuffer.MIN_CAPACITY);
    }

    @Test
    void shouldHaveAgronaLayout()
    {
        assertEquals(RingBufferDescriptor.TAIL_POSITION_OFFSET,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.TAIL_POSITION_OFFSET);
        assertEquals(RingBufferDescriptor.HEAD_CACHE_POSITION_OFFSET,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.HEAD_CACHE_POSITION_OFFSET);
        assertEquals(RingBufferDescriptor.HEAD_POSITION_OFFSET,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.HEAD_POSITION_OFFSET);
        assertEquals(RingBufferDescriptor.CORRELATION_COUNTER_OFFSET,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.CORRELATION_COUNTER_OFFSET);
        assertEquals(RingBufferDescriptor.CONSUMER_HEARTBEAT_OFFSET,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.CONSUMER_HEARTBEAT_OFFSET);
        assertEquals(RingBufferDescriptor.TRAILER_LENGTH,
            io.github.chonghan.mino.ringbuffer.RingBufferDescriptor.TRAILER_LENGTH);
        assertEquals(RecordDescriptor.HEADER_LENGTH,
            io.github.chonghan.mino.ringbuffer.RecordDescriptor.HEADER_LENGTH);
        assertEquals(RecordDescriptor.ALIGNMENT,
            io.github.chonghan.mino.ringbuffer.RecordDescriptor.ALIGNMENT);
        assertEquals(RingBuffer.PADDING_MSG_TYPE_ID, MultiProducerRingBuffer.PADDING_MSG_TYPE_ID);
        assertEquals(RingBuffer.INSUFFICIENT_CAPACITY, MultiProducerRingBuffer.INSUFFICIENT_CAPACITY);
    }

    @Test
    void shouldReadMessagesOfAgronaProducer()
    {
        final OneToOneRingBuffer producer = new OneToOneRingBuffer(new UnsafeBuffer(memory.address(), TOTAL_LENGTH));
        final MultiProducerRingBuffer consumer = new MultiProducerRingBuffer(memory, 1);
        final UnsafeBuffer src = new UnsafeBuffer(new byte[8]);
        src.putLong(0, 42);

        assertTrue(producer.write(MSG_TYPE_ID, src, 0, 8));
        assertTrue(producer.write(MSG_TYPE_ID + 1, src, 0, 8));

        final MutableInteger sum = new MutableInteger();
        assertEquals(2, consumer.newReader(
            0, CleanedBy.READER, (msgTypeId, reader, offset, length) ->
                sum.addAndGet(msgTypeId + (int)reader.segment().get(JAVA_LONG, offset)))
            .read());
        assertEquals(MSG_TYPE_ID + MSG_TYPE_ID + 1 + 84, sum.get());
        assertEquals(producer.producerPosition(), consumer.consumerPosition());
    }

    @Test
    void shouldWriteMessagesForAgronaConsumer()
    {
        final MultiProducerRingBuffer producer = new MultiProducerRingBuffer(memory, 1);
        final OneToOneRingBuffer consumer = new OneToOneRingBuffer(new UnsafeBuffer(memory.address(), TOTAL_LENGTH));
        final MemorySegment src = MemorySegment.ofArray(new long[]{ 42 });

        assertTrue(producer.writer().write(MSG_TYPE_ID, src, 0, 8));
        assertTrue(producer.writer().write(MSG_TYPE_ID + 1, src, 0, 8));

        final MutableInteger sum = new MutableInteger();
        assertEquals(2, consumer.read(
            (msgTypeId, buffer, index, length) -> sum.addAndGet(msgTypeId + (int)buffer.getLong(index))));
        assertEquals(MSG_TYPE_ID + MSG_TYPE_ID + 1 + 84, sum.get());
        assertEquals(producer.producerPosition(), consumer.consumerPosition());
    }

    @Test
    void shouldGiveBackTheSpaceAtEachCommit()
    {
        final ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(memory.address(), TOTAL_LENGTH));
        final UnsafeBuffer src = new UnsafeBuffer(new byte[120]);
        int written = 0;
        while (ringBuffer.write(MSG_TYPE_ID, src, 0, 120))
        {
            ++written;
        }
        assertEquals(CAPACITY / 128 - 1, written); // 8 bytes are left free

        final MutableInteger seen = new MutableInteger();
        assertEquals(3, ringBuffer.controlledRead(
            (msgTypeId, buffer, index, length) ->
            {
                assertEquals(seen.get() * 128L, ringBuffer.consumerPosition());
                assertEquals(seen.get() > 0, ringBuffer.write(MSG_TYPE_ID, src, 0, 120));
                return seen.incrementAndGet() == 4 ?
                    ControlledMessageHandler.Action.ABORT : ControlledMessageHandler.Action.COMMIT;
            }));
        assertEquals(3 * 128L, ringBuffer.consumerPosition());
    }

    @Test
    void shouldNotReleaseAnAbortedClaimWithALimitOfZeroOrLess()
    {
        final ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(memory.address(), TOTAL_LENGTH));
        ringBuffer.abort(ringBuffer.tryClaim(MSG_TYPE_ID, 8));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, new UnsafeBuffer(new byte[8]), 0, 8));
        for (final int limit : new int[]{ 0, -1 })
        {
            assertEquals(0, ringBuffer.controlledRead(
                (msgTypeId, buffer, index, length) -> ControlledMessageHandler.Action.CONTINUE, limit));
            assertEquals(0, ringBuffer.consumerPosition());
        }
    }
}
