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
import io.github.chonghan.mino.ringbuffer.RingBufferReader;
import io.github.chonghan.mino.ringbuffer.RingBufferWriter;
import io.github.chonghan.mino.ringbuffer.SegmentMessageHandler;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.AtomicBuffer;
import org.agrona.concurrent.ControlledMessageHandler;
import org.agrona.concurrent.MessageHandler;

import java.lang.foreign.MemorySegment;
import java.nio.ByteBuffer;

import static org.agrona.concurrent.ringbuffer.RecordDescriptor.HEADER_LENGTH;
import static org.agrona.concurrent.ringbuffer.RecordDescriptor.checkTypeId;
import static org.agrona.concurrent.ringbuffer.RecordDescriptor.typeOffset;
import static org.agrona.concurrent.ringbuffer.RingBufferDescriptor.checkCapacity;

/**
 * A ring-buffer that supports the exchange of messages from many producers to a single consumer.
 * <p>
 * This is the {@link RingBuffer} API over a {@link MultiProducerRingBuffer}, which accesses the memory through a
 * {@link MemorySegment} over the {@link AtomicBuffer} it is given; the buffer is only what {@link #buffer()} returns
 * and what handlers are passed, at the same indexes. Writes go through the Mino ring buffer's writer, and reads through
 * one reader, bound to a bridge that passes the messages to the handler of the read in progress; a controlled read is a
 * loop over that reader's offsets, in which the handler's action says what is released. Mino has no message types: they
 * are stored into the headers here, over what Mino has there for a message, and read from there. The memory must be
 * off-heap: a segment over a {@code byte[]} cannot be accessed atomically, as its elements are not guaranteed 8-byte
 * alignment.
 */
public final class ManyToOneRingBuffer implements RingBuffer
{
    /**
     * Minimal required capacity of the ring buffer excluding {@link RingBufferDescriptor#TRAILER_LENGTH}.
     */
    public static final int MIN_CAPACITY = MultiProducerRingBuffer.MIN_CAPACITY;

    private final AtomicBuffer buffer;
    private final MultiProducerRingBuffer ringBuffer;
    private final RingBufferWriter writer;
    private final ReadBridge readBridge;
    private final RingBufferReader reader;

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
        ringBuffer = new MultiProducerRingBuffer(segmentOf(buffer));
        writer = ringBuffer.writer();
        readBridge = new ReadBridge(buffer);
        reader = ringBuffer.newReader(0, CleanedBy.READER, readBridge);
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
        final int index = tryClaim(msgTypeId, length);
        if (index < 0)
        {
            return false;
        }

        try
        {
            buffer.putBytes(index, srcBuffer, offset, length);
        }
        catch (final RuntimeException | Error ex)
        {
            abort(index);
            throw ex;
        }
        commit(index);

        return true;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public int tryClaim(final int msgTypeId, final int length)
    {
        checkTypeId(msgTypeId);

        final int index = (int)writer.tryClaim(length);
        if (index > 0)
        {
            buffer.putInt(typeOffset(index - HEADER_LENGTH), msgTypeId); // no consumer looks at it before the commit
        }

        return index;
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
        int messagesRead = 0;
        long consumed = RingBufferReader.NONE;
        long message = messageCountLimit > 0 ? reader.first() : RingBufferReader.NONE;
        try
        {
            while (RingBufferReader.NONE != message && messagesRead < messageCountLimit)
            {
                final long previous = consumed;
                consumed = message; // also if the handler throws
                final ControlledMessageHandler.Action action =
                    handler.onMessage(typeOf(buffer, message), buffer, (int)message, reader.length(message));

                if (ControlledMessageHandler.Action.ABORT == action)
                {
                    consumed = previous;
                    break;
                }

                ++messagesRead;

                if (ControlledMessageHandler.Action.BREAK == action)
                {
                    break;
                }

                final long next = reader.next(message);
                if (ControlledMessageHandler.Action.COMMIT == action)
                {
                    consumed = RingBufferReader.NONE;
                    reader.releaseThrough(message);
                }
                message = next;
            }
        }
        finally
        {
            if (RingBufferReader.NONE != consumed)
            {
                reader.releaseThrough(consumed);
            }
        }

        return messagesRead;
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
        return ringBuffer.unblock(0);
    }

    /**
     * A segment over the off-heap memory of a buffer: a direct {@link ByteBuffer}'s or, for a buffer that wraps only an
     * address, the address's, which then must stay valid as long as the segment is used.
     *
     * @param buffer to view.
     * @return a segment of the buffer's capacity at its first byte.
     */
    @SuppressWarnings("restricted")
    private static MemorySegment segmentOf(final DirectBuffer buffer)
    {
        final ByteBuffer byteBuffer = buffer.byteBuffer();
        if (null != byteBuffer && byteBuffer.isDirect())
        {
            final MemorySegment whole = MemorySegment.ofBuffer(byteBuffer.duplicate().clear());
            return whole.asSlice(buffer.addressOffset() - whole.address(), buffer.capacity());
        }

        return MemorySegment.ofAddress(buffer.addressOffset()).reinterpret(buffer.capacity());
    }

    private static int typeOf(final AtomicBuffer buffer, final long message)
    {
        return buffer.getInt(typeOffset((int)message - HEADER_LENGTH));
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

        public void onMessage(final RingBufferReader reader, final long offset, final int length)
        {
            handler.onMessage(typeOf(buffer, offset), buffer, (int)offset, length);
        }
    }
}
