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

import org.agrona.BufferUtil;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.collections.MutableInteger;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.MessageHandler;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.lang.foreign.MemorySegment;
import java.lang.ref.Reference;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.List;
import java.util.function.IntConsumer;

import static java.nio.ByteBuffer.allocateDirect;
import static org.agrona.BitUtil.SIZE_OF_LONG;
import static org.agrona.BitUtil.align;
import static org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer.MIN_CAPACITY;
import static org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer.PADDING_MSG_TYPE_ID;
import static org.agrona.concurrent.ringbuffer.RecordDescriptor.*;
import static org.agrona.concurrent.ringbuffer.RingBuffer.INSUFFICIENT_CAPACITY;
import static org.agrona.concurrent.ringbuffer.RingBufferDescriptor.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.junit.jupiter.api.Assertions.*;

/**
 * The ring buffer accesses its memory through a {@link MemorySegment}, so these tests run it over real off-heap
 * memory: each sets the positions and records a scenario needs, runs the operation and checks the memory it leaves.
 * Agrona's original tests did the same through a mocked buffer and also checked the order of the accesses; the order
 * of the stores is not checked here.
 */
class ManyToOneRingBufferTest
{
    private static final int MSG_TYPE_ID = 7;
    private static final int CAPACITY = 4096;
    private static final int TOTAL_BUFFER_LENGTH = CAPACITY + TRAILER_LENGTH;
    private static final int TAIL_COUNTER_INDEX = CAPACITY + TAIL_POSITION_OFFSET;
    private static final int HEAD_COUNTER_INDEX = CAPACITY + HEAD_POSITION_OFFSET;
    private static final int HEAD_COUNTER_CACHE_INDEX = CAPACITY + HEAD_CACHE_POSITION_OFFSET;

    private final UnsafeBuffer buffer = new UnsafeBuffer(allocateDirect(TOTAL_BUFFER_LENGTH));
    private final ManyToOneRingBuffer ringBuffer = new ManyToOneRingBuffer(buffer);

    @ParameterizedTest
    @ValueSource(ints = { 2, 4, 8 })
    void shouldThrowExceptionIfCapacityIsBelowMinCapacity(final int capacity)
    {
        final UnsafeBuffer buffer = new UnsafeBuffer(allocateDirect(TRAILER_LENGTH + capacity));

        final IllegalArgumentException exception =
            assertThrows(IllegalArgumentException.class, () -> new ManyToOneRingBuffer(buffer));

        assertEquals("insufficient capacity: minCapacity=" + (TRAILER_LENGTH + MIN_CAPACITY) +
            ", capacity=" + (TRAILER_LENGTH + capacity),
            exception.getMessage());
    }

    @ParameterizedTest
    @MethodSource("maxMessageLengths")
    void shouldComputeMaxMessageLength(final int capacity, final int maxMessageLength)
    {
        final ManyToOneRingBuffer ringBuffer =
            new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(TRAILER_LENGTH + capacity)));
        assertEquals(maxMessageLength, ringBuffer.maxMsgLength());
    }

    @Test
    void shouldRejectBufferOverByteArray()
    {
        assertThrows(IllegalArgumentException.class,
            () -> new ManyToOneRingBuffer(new UnsafeBuffer(new byte[TOTAL_BUFFER_LENGTH])));
        assertThrows(IllegalArgumentException.class,
            () -> new ManyToOneRingBuffer(new UnsafeBuffer(ByteBuffer.allocate(TOTAL_BUFFER_LENGTH))));
    }

    @Test
    void shouldWriteToEmptyBuffer()
    {
        final int length = 8;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long tail = 0L;
        final long head = 0L;
        positions(head, 0L, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(allocateDirect(1024)));
        final int srcIndex = 0;

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, srcIndex, length));

        assertRecord((int)tail, recordLength, MSG_TYPE_ID);
        assertPayload((int)tail, srcBuffer, srcIndex, length);
        assertEquals(tail + alignedRecordLength, buffer.getLong(TAIL_COUNTER_INDEX));
    }

    @Test
    void shouldWriteFromHeapAndAddressOnlySources()
    {
        final int length = 20;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);

        final UnsafeBuffer heapSource = source(new UnsafeBuffer(new byte[64], 3, 40));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, heapSource, 5, length));
        assertRecord(0, recordLength, MSG_TYPE_ID);
        assertPayload(0, heapSource, 5, length);

        final ByteBuffer direct = allocateDirect(64);
        final UnsafeBuffer addressSource = source(new UnsafeBuffer(BufferUtil.address(direct) + 8, 40));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, addressSource, 7, length));
        assertRecord(alignedRecordLength, recordLength, MSG_TYPE_ID);
        assertPayload(alignedRecordLength, addressSource, 7, length);
        Reference.reachabilityFence(direct);
    }

    @Test
    void shouldRejectWriteWhenInsufficientSpace()
    {
        final int length = 200;
        final long head = 0L;
        final long tail = head + (CAPACITY - align(length - ALIGNMENT, ALIGNMENT));
        positions(head, 0L, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(allocateDirect(1024)));

        final int srcIndex = 0;
        assertFalse(ringBuffer.write(MSG_TYPE_ID, srcBuffer, srcIndex, length));

        assertEquals(tail, buffer.getLong(TAIL_COUNTER_INDEX));
        assertEquals(0L, buffer.getLong(HEAD_COUNTER_CACHE_INDEX));
        assertZeroed(0, CAPACITY);
    }

    @Test
    void shouldRejectWriteWhenBufferFull()
    {
        final int length = 8;
        final long head = 0L;
        final long tail = head + CAPACITY;
        positions(head, 0L, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(allocateDirect(1024)));

        final int srcIndex = 0;
        assertFalse(ringBuffer.write(MSG_TYPE_ID, srcBuffer, srcIndex, length));

        assertEquals(tail, buffer.getLong(TAIL_COUNTER_INDEX));
        assertZeroed(0, CAPACITY);
    }

    @Test
    void shouldInsertPaddingRecordPlusMessageOnBufferWrap()
    {
        final int length = 200;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long tail = CAPACITY - HEADER_LENGTH;
        final long head = tail - (ALIGNMENT * 4);
        positions(head, 0L, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(allocateDirect(1024)));

        final int srcIndex = 0;
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, srcIndex, length));

        assertRecord((int)tail, HEADER_LENGTH, PADDING_MSG_TYPE_ID);
        assertRecord(0, recordLength, MSG_TYPE_ID);
        assertPayload(0, srcBuffer, srcIndex, length);
        assertEquals(tail + alignedRecordLength + ALIGNMENT, buffer.getLong(TAIL_COUNTER_INDEX));
        assertEquals(head, buffer.getLong(HEAD_COUNTER_CACHE_INDEX));
    }

    @Test
    void shouldInsertPaddingRecordPlusMessageOnBufferWrapWithHeadEqualToTail()
    {
        final int length = 200;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long tail = CAPACITY - HEADER_LENGTH;
        final long head = tail;
        positions(head, 0L, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(allocateDirect(1024)));

        final int srcIndex = 0;
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, srcIndex, length));

        assertRecord((int)tail, HEADER_LENGTH, PADDING_MSG_TYPE_ID);
        assertRecord(0, recordLength, MSG_TYPE_ID);
        assertPayload(0, srcBuffer, srcIndex, length);
        assertEquals(tail + alignedRecordLength + ALIGNMENT, buffer.getLong(TAIL_COUNTER_INDEX));
    }

    @Test
    void shouldReadNothingFromEmptyBuffer()
    {
        final long head = 0L;
        positions(head, 0L, head);

        final MessageHandler handler = (msgTypeId, buffer, index, length) -> fail("should not be called");
        final int messagesRead = ringBuffer.read(handler);

        assertThat(messagesRead, is(0));
    }

    @Test
    void shouldNotReadSingleMessagePartWayThroughWriting()
    {
        final int recordLength = HEADER_LENGTH + 16;
        final long head = 0L;
        final int headIndex = (int)head;
        positions(head, 0L, head + align(recordLength, ALIGNMENT));

        final MutableInteger times = new MutableInteger();
        final MessageHandler handler = (msgTypeId, buffer, index, length) -> times.increment();

        // claimed, its header not yet written
        assertThat(ringBuffer.read(handler), is(0));

        // header written, not yet committed
        buffer.putInt(lengthOffset(headIndex), -recordLength);
        buffer.putInt(typeOffset(headIndex), MSG_TYPE_ID);
        assertThat(ringBuffer.read(handler), is(0));

        assertThat(times.get(), is(0));
        assertEquals(head, buffer.getLong(HEAD_COUNTER_INDEX));
        assertRecord(headIndex, -recordLength, MSG_TYPE_ID);
    }

    @Test
    void shouldReadTwoMessages()
    {
        final int msgLength = 16;
        final int recordLength = HEADER_LENGTH + msgLength;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long tail = alignedRecordLength * 2L;
        final long head = 0L;
        final int headIndex = (int)head;
        positions(head, 0L, tail);
        putRecord(headIndex, recordLength, MSG_TYPE_ID);
        putRecord(headIndex + alignedRecordLength, recordLength, MSG_TYPE_ID);

        final MutableInteger times = new MutableInteger();
        final MessageHandler handler = (msgTypeId, buffer, index, length) -> times.increment();
        final int messagesRead = ringBuffer.read(handler);

        assertThat(messagesRead, is(2));
        assertThat(times.get(), is(2));

        assertZeroed(headIndex, alignedRecordLength * 2);
        assertEquals(tail, buffer.getLong(HEAD_COUNTER_INDEX));
    }

    @Test
    void shouldLimitReadOfMessages()
    {
        final int msgLength = 16;
        final int recordLength = HEADER_LENGTH + msgLength;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long head = 0L;
        final int headIndex = (int)head;
        positions(head, 0L, head + alignedRecordLength * 2L);
        putRecord(headIndex, recordLength, MSG_TYPE_ID);
        putRecord(headIndex + alignedRecordLength, recordLength, MSG_TYPE_ID);

        final MutableInteger times = new MutableInteger();
        final MessageHandler handler = (msgTypeId, buffer, index, length) -> times.increment();
        final int limit = 1;
        final int messagesRead = ringBuffer.read(handler, limit);

        assertThat(messagesRead, is(1));
        assertThat(times.get(), is(1));

        assertZeroed(headIndex, alignedRecordLength);
        assertRecord(headIndex + alignedRecordLength, recordLength, MSG_TYPE_ID);
        assertEquals(head + alignedRecordLength, buffer.getLong(HEAD_COUNTER_INDEX));
    }

    @Test
    void shouldCopeWithExceptionFromHandler()
    {
        final int msgLength = 16;
        final int recordLength = HEADER_LENGTH + msgLength;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long tail = alignedRecordLength * 2L;
        final long head = 0L;
        final int headIndex = (int)head;
        positions(head, 0L, tail);
        putRecord(headIndex, recordLength, MSG_TYPE_ID);
        putRecord(headIndex + alignedRecordLength, recordLength, MSG_TYPE_ID);

        final MutableInteger times = new MutableInteger();
        final MessageHandler handler =
            (msgTypeId, buffer, index, length) ->
            {
                if (times.incrementAndGet() == 2)
                {
                    throw new RuntimeException();
                }
            };

        try
        {
            ringBuffer.read(handler);
        }
        catch (final RuntimeException ignore)
        {
            assertThat(times.get(), is(2));

            assertZeroed(headIndex, alignedRecordLength * 2);
            assertEquals(tail, buffer.getLong(HEAD_COUNTER_INDEX));

            return;
        }

        fail("Should have thrown exception");
    }

    @Test
    void shouldNotUnblockWhenEmpty()
    {
        final long position = ALIGNMENT * 4;
        positions(position, position, position);

        assertFalse(ringBuffer.unblock());
    }

    @Test
    void shouldUnblockMessageWithHeader()
    {
        final int messageLength = ALIGNMENT * 4;
        positions(messageLength, messageLength, messageLength * 2L);
        buffer.putInt(lengthOffset(messageLength), -messageLength);

        assertTrue(ringBuffer.unblock());

        assertRecord(messageLength, messageLength, PADDING_MSG_TYPE_ID);
    }

    @Test
    void shouldUnblockWhenFullWithHeader()
    {
        final int messageLength = ALIGNMENT * 4;
        positions(messageLength, messageLength, (long)messageLength + CAPACITY);
        buffer.putInt(lengthOffset(messageLength), -messageLength);

        assertTrue(ringBuffer.unblock());

        assertRecord(messageLength, messageLength, PADDING_MSG_TYPE_ID);
    }

    @Test
    void shouldUnblockWhenFullWithoutHeader()
    {
        final int messageLength = ALIGNMENT * 4;
        positions(messageLength, messageLength, (long)messageLength + CAPACITY);
        buffer.putInt(lengthOffset(messageLength * 2), messageLength);

        assertTrue(ringBuffer.unblock());

        assertRecord(messageLength, messageLength, PADDING_MSG_TYPE_ID);
    }

    @Test
    void shouldUnblockGapWithZeros()
    {
        final int messageLength = ALIGNMENT * 4;
        positions(messageLength, messageLength, messageLength * 3L);
        buffer.putInt(lengthOffset(messageLength * 2), messageLength);

        assertTrue(ringBuffer.unblock());

        assertRecord(messageLength, messageLength, PADDING_MSG_TYPE_ID);
    }

    @Test
    void shouldNotUnblockGapWithMessageRaceOnSecondMessageIncreasingTailThenInterrupting()
    {
        // both messages claimed, neither header written yet: the forward scan finds nothing
        final int messageLength = ALIGNMENT * 4;
        positions(messageLength, messageLength, messageLength * 3L);

        assertFalse(ringBuffer.unblock());
        assertRecord(messageLength, 0, 0);
    }

    @Test
    void shouldCalculateCapacityForBuffer()
    {
        assertThat(ringBuffer.capacity(), is(CAPACITY));
    }

    @Test
    void shouldThrowExceptionForCapacityThatIsNotPowerOfTwo()
    {
        final int capacity = 777;
        final int totalBufferLength = capacity + TRAILER_LENGTH;
        assertThrows(IllegalArgumentException.class,
            () -> new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(totalBufferLength))));
    }

    @Test
    void shouldThrowExceptionWhenMaxMessageSizeExceeded()
    {
        final UnsafeBuffer srcBuffer = new UnsafeBuffer(allocateDirect(1024));

        assertThrows(IllegalArgumentException.class,
            () -> ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, ringBuffer.maxMsgLength() + 1));
    }

    @Test
    void shouldInsertPaddingAndWriteToBuffer()
    {
        final int padding = 200;
        final int messageLength = 400;
        final int recordLength = messageLength + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);

        final long tail = 2 * CAPACITY - padding;
        final long head = tail;

        // free space is (200 + 300) more than message length (400)
        // but contiguous space (300) is less than message length (400)
        final long headCache = CAPACITY + 300;
        positions(head, headCache, tail);

        final UnsafeBuffer srcBuffer = source(new UnsafeBuffer(new byte[messageLength]));

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, messageLength));

        assertRecord((int)tail & (CAPACITY - 1), padding, PADDING_MSG_TYPE_ID);
        assertRecord(0, recordLength, MSG_TYPE_ID);
        assertPayload(0, srcBuffer, 0, messageLength);
        assertEquals(tail + alignedRecordLength + padding, buffer.getLong(TAIL_COUNTER_INDEX));
        assertEquals(head, buffer.getLong(HEAD_COUNTER_CACHE_INDEX));
    }

    @Test
    void tryClaimShouldThrowIllegalArgumentExceptionIfMessageTypeIsInvalid()
    {
        assertThrows(IllegalArgumentException.class, () -> ringBuffer.tryClaim(-1, 10));
    }

    @Test
    void tryClaimShouldThrowIllegalArgumentExceptionIfLengthExceedsMaxMessageSize()
    {
        assertThrows(IllegalArgumentException.class, () -> ringBuffer.tryClaim(3, CAPACITY));
    }

    @Test
    void tryClaimShouldThrowIllegalArgumentExceptionIfLengthIsNegative()
    {
        assertThrows(IllegalArgumentException.class, () -> ringBuffer.tryClaim(MSG_TYPE_ID, -6));
    }

    @Test
    void tryClaimReturnsIndexAtWhichEncodedMessageStarts()
    {
        final int length = 10;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long headPosition = 248L;
        final long tailPosition = 320L;
        final int recordIndex = (int)tailPosition;
        positions(headPosition, headPosition, tailPosition);

        final int index = ringBuffer.tryClaim(MSG_TYPE_ID, length);

        assertEquals(recordIndex + HEADER_LENGTH, index);
        assertRecord(recordIndex, -recordLength, MSG_TYPE_ID);
        assertEquals(tailPosition + alignedRecordLength, buffer.getLong(TAIL_COUNTER_INDEX));
    }

    @Test
    void tryClaimReturnsIndexAtWhichEncodedMessageStartsAfterPadding()
    {
        final int length = 10;
        final int recordLength = length + HEADER_LENGTH;
        final int alignedRecordLength = align(recordLength, ALIGNMENT);
        final long headPosition = 248L;
        // Agrona's test padded 22 bytes, a tail no claim can leave; segment access rejects the misaligned header
        final int padding = 16;
        final long tailPosition = CAPACITY - padding;
        final int paddingIndex = (int)tailPosition;
        final int recordIndex = 0;
        positions(headPosition, headPosition, tailPosition);

        final int index = ringBuffer.tryClaim(MSG_TYPE_ID, length);

        assertEquals(recordIndex + HEADER_LENGTH, index);
        assertRecord(paddingIndex, padding, PADDING_MSG_TYPE_ID);
        assertRecord(recordIndex, -recordLength, MSG_TYPE_ID);
        assertEquals(tailPosition + alignedRecordLength + padding, buffer.getLong(TAIL_COUNTER_INDEX));
    }

    @Test
    void tryClaimReturnsInsufficientCapacityHead()
    {
        final int length = 10;
        final long headPosition = 0;
        final long tailPosition = CAPACITY - 10;
        positions(headPosition, headPosition, tailPosition);

        final int index = ringBuffer.tryClaim(MSG_TYPE_ID, length);

        assertEquals(INSUFFICIENT_CAPACITY, index);
        assertEquals(tailPosition, buffer.getLong(TAIL_COUNTER_INDEX));
        assertEquals(headPosition, buffer.getLong(HEAD_COUNTER_CACHE_INDEX));
        assertZeroed(0, CAPACITY);
    }

    @Test
    void tryClaimReturnsInsufficientCapacityTail()
    {
        final int length = 10;
        final long cachedHeadPosition = 0;
        // 8 bytes more than in Agrona's test, as a claim in Mino leaves 8 free
        final long headPosition = CAPACITY + 16;
        final int padding = 16;
        final long tailPosition = 2 * CAPACITY - padding;
        final int paddingIndex = (int)(tailPosition & (CAPACITY - 1));
        positions(headPosition, cachedHeadPosition, tailPosition);

        final int index = ringBuffer.tryClaim(MSG_TYPE_ID, length);

        assertEquals(INSUFFICIENT_CAPACITY, index);
        assertRecord(paddingIndex, padding, PADDING_MSG_TYPE_ID);
        assertEquals(tailPosition + padding, buffer.getLong(TAIL_COUNTER_INDEX));
        assertEquals(headPosition, buffer.getLong(HEAD_COUNTER_CACHE_INDEX));
        assertZeroed(0, paddingIndex);
    }

    @ParameterizedTest
    @ValueSource(ints = { -2, 0, 7, CAPACITY + 1 })
    void commitThrowsIllegalArgumentExceptionIfIndexIsOutOfBounds(final int index)
    {
        assertThrows(IllegalArgumentException.class, () -> ringBuffer.commit(index));
    }

    @Test
    void commitThrowsIllegalStateExceptionIfSpaceWasAlreadyCommitted()
    {
        testAlreadyCommitted(ringBuffer::commit);
    }

    @Test
    void commitThrowsIllegalStateExceptionIfSpaceWasAlreadyAborted()
    {
        testAlreadyAborted(ringBuffer::commit);
    }

    @Test
    void commitPublishesMessageByInvertingTheLengthValue()
    {
        final int index = 128;
        final int recordIndex = index - HEADER_LENGTH;
        final int recordLength = -19;
        putRecord(recordIndex, recordLength, MSG_TYPE_ID);

        ringBuffer.commit(index);

        assertRecord(recordIndex, -recordLength, MSG_TYPE_ID);
    }

    @ParameterizedTest
    @ValueSource(ints = { -1, 0, 7, CAPACITY + 1 })
    void abortThrowsIllegalArgumentExceptionIfIndexIsInvalid(final int index)
    {
        assertThrows(IllegalArgumentException.class, () -> ringBuffer.abort(index));
    }

    @Test
    void abortThrowsIllegalStateExceptionIfSpaceWasAlreadyCommitted()
    {
        testAlreadyCommitted(ringBuffer::abort);
    }

    @Test
    void abortThrowsIllegalStateExceptionIfSpaceWasAlreadyAborted()
    {
        testAlreadyAborted(ringBuffer::abort);
    }

    @Test
    void abortMarksUnusedSpaceAsPadding()
    {
        final int index = 112;
        final int recordIndex = index - HEADER_LENGTH;
        final int recordLength = -11111;
        putRecord(recordIndex, recordLength, MSG_TYPE_ID);

        ringBuffer.abort(index);

        assertRecord(recordIndex, -recordLength, PADDING_MSG_TYPE_ID);
    }

    @Test
    void shouldContinueOnControlledRead()
    {
        final String msg = "Hello World";
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, msg);
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final ControlledMessageHandler controlledMessageHandler =
            (msgTypeId, buffer, index, length) ->
            {
                assertEquals(MSG_TYPE_ID, msgTypeId);
                assertEquals(HEADER_LENGTH, index);
                assertEquals(srcLength, length);
                assertEquals(msg, buffer.getStringAscii(index));

                return ControlledMessageHandler.Action.CONTINUE;
            };

        final int messagesRead = ringBuffer.controlledRead(controlledMessageHandler, 1);
        assertEquals(1, messagesRead);
        assertEquals(ringBuffer.producerPosition(), ringBuffer.consumerPosition());
    }

    @Test
    void shouldAbortOnControlledRead()
    {
        final String msg = "Hello World";
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, msg);
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final ControlledMessageHandler controlledMessageHandler =
            (msgTypeId, buffer, index, length) ->
            {
                assertEquals(MSG_TYPE_ID, msgTypeId);
                assertEquals(HEADER_LENGTH, index);
                assertEquals(srcLength, length);
                assertEquals(msg, buffer.getStringAscii(index));

                return ControlledMessageHandler.Action.ABORT;
            };

        final int messagesRead = ringBuffer.controlledRead(controlledMessageHandler, 1);
        assertEquals(0, messagesRead);
        assertEquals(0, ringBuffer.consumerPosition());
    }

    @Test
    void shouldBreakOnControlledRead()
    {
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, "Hello World");
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));
        final MutableInteger counter = new MutableInteger();

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final int messagesRead = ringBuffer.controlledRead(
            (msgTypeId, buffer, index, length) ->
            {
                counter.increment();
                return ControlledMessageHandler.Action.BREAK;
            });

        assertEquals(1, messagesRead);
        assertEquals(1, counter.get());
        assertEquals(align(srcLength + HEADER_LENGTH, ALIGNMENT), ringBuffer.consumerPosition());
    }

    @Test
    void shouldContinueOnNullActionOfControlledRead()
    {
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, "Hello World");
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        assertEquals(2, ringBuffer.controlledRead((msgTypeId, buffer, index, length) -> null));
        assertEquals(ringBuffer.producerPosition(), ringBuffer.consumerPosition());
    }

    @Test
    void shouldPassTheBufferToHandlersOfNestedReads()
    {
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, "Hello World");
        final ManyToOneRingBuffer outer = ringBuffer;
        final UnsafeBuffer innerBuffer = new UnsafeBuffer(allocateDirect(1024));
        final ManyToOneRingBuffer inner = new ManyToOneRingBuffer(innerBuffer);
        final MutableInteger innerCount = new MutableInteger();

        assertTrue(outer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(outer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(inner.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final int messagesRead = outer.read(
            (msgTypeId, buffer, index, length) ->
            {
                assertSame(this.buffer, buffer);
                inner.read(
                    (t, b, i, l) ->
                    {
                        assertSame(innerBuffer, b);
                        assertEquals(HEADER_LENGTH, i);
                        assertEquals(srcLength, l);
                        innerCount.increment();
                    });
                assertSame(this.buffer, buffer);
            });

        assertEquals(2, messagesRead);
        assertEquals(1, innerCount.get());
    }

    @Test
    void shouldAbortOnControlledReadOfSecondMessage()
    {
        final String msg = "Hello World";
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, msg);
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));
        final MutableInteger counter = new MutableInteger();

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final ControlledMessageHandler controlledMessageHandler =
            (msgTypeId, buffer, index, length) ->
            {
                return counter.getAndIncrement() == 0 ?
                    ControlledMessageHandler.Action.CONTINUE : ControlledMessageHandler.Action.ABORT;
            };

        final int messagesRead = ringBuffer.controlledRead(controlledMessageHandler);
        assertEquals(2, counter.get());
        assertEquals(1, messagesRead);
        assertNotEquals(ringBuffer.producerPosition(), ringBuffer.consumerPosition());
    }

    @Test
    void shouldCommitOnEachMessage()
    {
        final String msg = "Hello World";
        final ExpandableArrayBuffer srcBuffer = new ExpandableArrayBuffer();
        final int srcLength = srcBuffer.putStringAscii(0, msg);
        final RingBuffer ringBuffer = new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(1024)));
        final MutableInteger counter = new MutableInteger();

        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));
        assertTrue(ringBuffer.write(MSG_TYPE_ID, srcBuffer, 0, srcLength));

        final ControlledMessageHandler controlledMessageHandler =
            (msgTypeId, buffer, index, length) ->
            {
                if (0 == counter.getAndIncrement())
                {
                    assertEquals(0L, ringBuffer.consumerPosition());
                }
                else
                {
                    assertEquals(ringBuffer.producerPosition() / 2, ringBuffer.consumerPosition());
                }

                return ControlledMessageHandler.Action.COMMIT;
            };

        final int messagesRead = ringBuffer.controlledRead(controlledMessageHandler);
        assertEquals(2, counter.get());
        assertEquals(2, messagesRead);
        assertEquals(ringBuffer.producerPosition(), ringBuffer.consumerPosition());
    }

    @Test
    void shouldAllowWritingEmptyMessagesWhenCapacityIsMinimal()
    {
        final int msgType = 13;
        final UnsafeBuffer srcBuffer = new UnsafeBuffer(new byte[MIN_CAPACITY]);
        srcBuffer.putLong(0, Long.MAX_VALUE);
        final ManyToOneRingBuffer ringBuffer =
            new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(MIN_CAPACITY + TRAILER_LENGTH)));

        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, 0));

        // ring buffer is full so the second write should fail
        assertFalse(ringBuffer.write(msgType, srcBuffer, 0, 0));

        // write will succeed after the read
        assertEquals(1, ringBuffer.read((msgTypeId, buffer, index, length) -> assertEquals(0, length)));
        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, 0));

        assertEquals(1, ringBuffer.read((msgTypeId, buffer, index, length) -> assertEquals(0, length)));
        assertEquals(0, ringBuffer.read((msgTypeId, buffer, index, length) -> fail()));
    }

    // Agrona's test in twice Mino's least capacity: the empty messages first are to bring the tail to the last 8 bytes
    @Test
    void shouldWriteMessageAfterInsertedPaddingIsConsumedThusMakeEnoughContiguousSpace()
    {
        final int msgType = 42;
        final UnsafeBuffer srcBuffer = new UnsafeBuffer(new byte[SIZE_OF_LONG]);
        final ManyToOneRingBuffer ringBuffer =
            new ManyToOneRingBuffer(new UnsafeBuffer(allocateDirect(MIN_CAPACITY * 2 + TRAILER_LENGTH)));

        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, 0));
        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, 0));
        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, 0));

        srcBuffer.putLong(0, Long.MAX_VALUE);
        assertFalse(ringBuffer.write(msgType, srcBuffer, 0, SIZE_OF_LONG)); // not enough space in the buffer

        // consume two messages and move head
        assertEquals(2, ringBuffer.read((msgTypeId, buffer, index, length) -> assertEquals(0, length), 2));

        // not enough contiguous space --> insert padding
        assertFalse(ringBuffer.write(msgType, srcBuffer, 0, SIZE_OF_LONG));
        assertEquals(MIN_CAPACITY * 2, ringBuffer.producerPosition());

        // consume the last message and the padding and move head
        assertEquals(1, ringBuffer.read((msgTypeId, buffer, index, length) -> assertEquals(0, length)));
        assertEquals(MIN_CAPACITY * 2, ringBuffer.consumerPosition());

        assertTrue(ringBuffer.write(msgType, srcBuffer, 0, SIZE_OF_LONG)); // message fits

        assertEquals(1, ringBuffer.read(
            (msgTypeId, buffer, index, length) -> assertEquals(Long.MAX_VALUE, buffer.getLong(index))));
        assertEquals(0, ringBuffer.read((msgTypeId, buffer, index, length) -> fail()));
    }

    private void testAlreadyCommitted(final IntConsumer action)
    {
        final int index = HEADER_LENGTH;
        final int recordIndex = index - HEADER_LENGTH;
        buffer.putInt(lengthOffset(recordIndex), 0);

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class, () -> action.accept(index));
        assertEquals("claimed space previously committed", exception.getMessage());
    }

    private void testAlreadyAborted(final IntConsumer action)
    {
        final int index = 128;
        final int recordIndex = index - HEADER_LENGTH;
        putRecord(recordIndex, 10, PADDING_MSG_TYPE_ID);

        final IllegalStateException exception = assertThrows(
            IllegalStateException.class, () -> action.accept(index));
        assertEquals("claimed space previously aborted", exception.getMessage());
    }

    private void positions(final long head, final long headCache, final long tail)
    {
        buffer.putLong(HEAD_COUNTER_INDEX, head);
        buffer.putLong(HEAD_COUNTER_CACHE_INDEX, headCache);
        buffer.putLong(TAIL_COUNTER_INDEX, tail);
    }

    private void putRecord(final int recordIndex, final int recordLength, final int msgTypeId)
    {
        buffer.putInt(lengthOffset(recordIndex), recordLength);
        buffer.putInt(typeOffset(recordIndex), msgTypeId);
    }

    private void assertRecord(final int recordIndex, final int recordLength, final int msgTypeId)
    {
        assertEquals(recordLength, buffer.getInt(lengthOffset(recordIndex)), "length at " + recordIndex);
        assertEquals(msgTypeId, buffer.getInt(typeOffset(recordIndex)), "type at " + recordIndex);
    }

    private void assertPayload(
        final int recordIndex, final UnsafeBuffer srcBuffer, final int srcIndex, final int length)
    {
        for (int i = 0; i < length; i++)
        {
            assertEquals(
                srcBuffer.getByte(srcIndex + i), buffer.getByte(encodedMsgOffset(recordIndex) + i), "payload at " + i);
        }
    }

    private void assertZeroed(final int index, final int length)
    {
        for (int i = index; i < index + length; i++)
        {
            assertEquals(0, buffer.getByte(i), "byte at " + i);
        }
    }

    private static UnsafeBuffer source(final UnsafeBuffer srcBuffer)
    {
        for (int i = 0; i < srcBuffer.capacity(); i++)
        {
            srcBuffer.putByte(i, (byte)(i * 31 + 1));
        }

        return srcBuffer;
    }

    private static List<Arguments> maxMessageLengths()
    {
        return Arrays.asList(
            Arguments.arguments(MIN_CAPACITY, 0),
            Arguments.arguments(MIN_CAPACITY * 2, HEADER_LENGTH),
            Arguments.arguments(MIN_CAPACITY * 4, 24),
            Arguments.arguments(1024, 504)
        );
    }
}
