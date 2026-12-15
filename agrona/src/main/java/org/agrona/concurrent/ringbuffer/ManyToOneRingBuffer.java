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

import io.github.chonghan.mino.ringbuffer.ControlledSegmentMessageHandler;
import io.github.chonghan.mino.ringbuffer.ManyToOneSegmentRingBuffer;
import io.github.chonghan.mino.ringbuffer.RingBufferReader;
import io.github.chonghan.mino.ringbuffer.RingBufferWriter;
import io.github.chonghan.mino.ringbuffer.SegmentMessageHandler;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.AtomicBuffer;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.MessageHandler;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;

import static org.agrona.concurrent.ringbuffer.RingBufferDescriptor.checkCapacity;

/**
 * A ring-buffer that supports the exchange of messages from many producers to a single consumer.
 * <p>
 * This is the {@link RingBuffer} API over a {@link ManyToOneSegmentRingBuffer}, which accesses the memory through a
 * {@link MemorySegment} over the {@link AtomicBuffer} it is given; the buffer is only what {@link #buffer()} returns
 * and what handlers are passed, at the same indexes. Writes go through the Mino ring buffer's writer, and reads through
 * one reader of each kind, bound to a bridge that passes the messages to the handler of the read in progress. The memory must be off-heap: a segment over a {@code byte[]}
 * cannot be accessed atomically, as its elements are not guaranteed 8-byte alignment.
 */
public final class ManyToOneRingBuffer implements RingBuffer
{
    /**
     * Minimal required capacity of the ring buffer excluding {@link RingBufferDescriptor#TRAILER_LENGTH}.
     */
    public static final int MIN_CAPACITY = ManyToOneSegmentRingBuffer.MIN_CAPACITY;

    private final AtomicBuffer buffer;
    private final ManyToOneSegmentRingBuffer ringBuffer;
    private final RingBufferWriter writer;
    private final ReadBridge readBridge;
    private final RingBufferReader reader;
    private final ControlledReadBridge controlledReadBridge;
    private final RingBufferReader controlledReader;

    /**
     * Construct a new {@link RingBuffer} based on an underlying {@link AtomicBuffer}.
     * The underlying buffer must a power of 2 in size plus sufficient space
     * for the {@link RingBufferDescriptor#TRAILER_LENGTH}.
     *
     * @param buffer via which events will be exchanged.
     * @throws IllegalArgumentException if the buffer capacity is not a power of 2 plus
     *                                  {@link RingBufferDescriptor#TRAILER_LENGTH}, if capacity is less than
     *                                  {@link #MIN_CAPACITY} or if the buffer wraps a {@code byte[]}.
     */
    public ManyToOneRingBuffer(final AtomicBuffer buffer)
    {
        checkCapacity(buffer.capacity(), MIN_CAPACITY);

        if (null != buffer.byteArray())
        {
            throw new IllegalArgumentException(
                "a byte[] cannot back a ring buffer: its memory is not guaranteed the alignment atomic access needs");
        }

        buffer.verifyAlignment();

        this.buffer = buffer;
        ringBuffer = new ManyToOneSegmentRingBuffer(segmentOf(buffer));
        writer = ringBuffer.writer();
        readBridge = new ReadBridge(buffer);
        reader = ringBuffer.newReader(readBridge);
        controlledReadBridge = new ControlledReadBridge(buffer);
        controlledReader = ringBuffer.newControlledReader(controlledReadBridge);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int capacity()
    {
        return (int)ringBuffer.capacity();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean write(final int msgTypeId, final DirectBuffer srcBuffer, final int offset, final int length)
    {
        return writer.write(msgTypeId, segmentOf(srcBuffer), offset, length);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int tryClaim(final int msgTypeId, final int length)
    {
        return (int)writer.tryClaim(msgTypeId, length);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void commit(final int index)
    {
        writer.commit(index);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void abort(final int index)
    {
        writer.abort(index);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int read(final MessageHandler handler)
    {
        return read(handler, Integer.MAX_VALUE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int read(final MessageHandler handler, final int messageCountLimit)
    {
        final ReadBridge bridge = readBridge;
        final MessageHandler previous = bridge.handler;
        bridge.handler = handler;
        try
        {
            return reader.read(messageCountLimit);
        }
        finally
        {
            bridge.handler = previous;
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int controlledRead(final ControlledMessageHandler handler)
    {
        return controlledRead(handler, Integer.MAX_VALUE);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int controlledRead(final ControlledMessageHandler handler, final int messageCountLimit)
    {
        final ControlledReadBridge bridge = controlledReadBridge;
        final ControlledMessageHandler previous = bridge.handler;
        bridge.handler = handler;
        try
        {
            return controlledReader.read(messageCountLimit);
        }
        finally
        {
            bridge.handler = previous;
        }
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int maxMsgLength()
    {
        return ringBuffer.maxMsgLength();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long nextCorrelationId()
    {
        return ringBuffer.nextCorrelationId();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public AtomicBuffer buffer()
    {
        return buffer;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public void consumerHeartbeatTime(final long time)
    {
        ringBuffer.consumerHeartbeatTime(time);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long consumerHeartbeatTime()
    {
        return ringBuffer.consumerHeartbeatTime();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long producerPosition()
    {
        return ringBuffer.producerPosition();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public long consumerPosition()
    {
        return ringBuffer.consumerPosition();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int size()
    {
        return (int)ringBuffer.size();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public boolean unblock()
    {
        return ringBuffer.unblock();
    }

    /**
     * A segment over the memory of a buffer: an array's, a direct {@link ByteBuffer}'s or, for a buffer that wraps only
     * an address, the address's, which then must stay valid as long as the segment is used.
     *
     * @param buffer to view.
     * @return a segment of the buffer's capacity at its first byte.
     */
    @SuppressWarnings("restricted")
    static MemorySegment segmentOf(final DirectBuffer buffer)
    {
        final byte[] array = buffer.byteArray();
        if (null != array)
        {
            return MemorySegment.ofArray(array).asSlice(buffer.wrapAdjustment(), buffer.capacity());
        }

        final ByteBuffer byteBuffer = buffer.byteBuffer();
        if (null != byteBuffer && byteBuffer.isDirect())
        {
            final MemorySegment whole = MemorySegment.ofBuffer(byteBuffer.duplicate().clear());
            return whole.asSlice(buffer.addressOffset() - whole.address(), buffer.capacity());
        }

        return MemorySegment.ofAddress(buffer.addressOffset()).reinterpret(buffer.capacity());
    }

    /**
     * Passes the messages of a read to a {@link MessageHandler} with the {@link AtomicBuffer}, at the same indexes: the
     * reader's segment unused.
     * One a ring buffer, as reads do not overlap.
     */
    private static final class ReadBridge implements SegmentMessageHandler
    {
        private final AtomicBuffer buffer;
        MessageHandler handler;

        ReadBridge(final AtomicBuffer buffer)
        {
            this.buffer = buffer;
        }

        public void onMessage(final int msgTypeId, final RingBufferReader reader, final long offset, final int length)
        {
            handler.onMessage(msgTypeId, buffer, (int)offset, length);
        }
    }

    /**
     * Passes the messages of a controlled read to a {@link ControlledMessageHandler} with the {@link AtomicBuffer}, at
     * the same indexes, and returns its action, a {@code null} one as {@code CONTINUE}. One a ring buffer, as reads do
     * not overlap.
     */
    private static final class ControlledReadBridge implements ControlledSegmentMessageHandler
    {
        private final AtomicBuffer buffer;
        ControlledMessageHandler handler;

        ControlledReadBridge(final AtomicBuffer buffer)
        {
            this.buffer = buffer;
        }

        public Action onMessage(final int msgTypeId, final RingBufferReader reader, final long offset, final int length)
        {
            final ControlledMessageHandler.Action action = handler.onMessage(msgTypeId, buffer, (int)offset, length);
            if (ControlledMessageHandler.Action.ABORT == action)
            {
                return Action.ABORT;
            }
            if (ControlledMessageHandler.Action.BREAK == action)
            {
                return Action.BREAK;
            }
            if (ControlledMessageHandler.Action.COMMIT == action)
            {
                return Action.COMMIT;
            }

            return Action.CONTINUE;
        }
    }
}
