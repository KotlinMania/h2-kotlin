package io.github.kotlinmania.h2.proto

// Constants
public val MAX_WINDOW_SIZE: WindowSize = (1u shl 31) - 1u

// i32.Max as u32
public val DEFAULT_REMOTE_RESET_STREAM_MAX: Int = 20

public val DEFAULT_LOCAL_RESET_COUNT_MAX: Int = 1024

// Approximately the memory occupied by one buffered DATA event. Payloads
// smaller than this consume more internal bookkeeping than useful data.
public val DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD: Int = 256

public val DEFAULT_DATA_FRAME_BUDGET: Int = DEFAULT_DATA_FRAME_OVERHEAD_THRESHOLD * 100

public val MAX_RECV_EMPTY_DATA_FRAMES: Int = 100

public val RESET_STREAM_LIMIT_MULTIPLIER: Int = 2

public val MIN_DEFAULT_RESET_STREAM_MAX: Int = 50

public val DEFAULT_RESET_STREAM_MAX: Int = 8192

// RFC 9113#5.4.2 suggests ~1 RTT. We don't track that closely, but use a
// reasonable guess of the average here.
public val DEFAULT_RESET_STREAM_SECS: ULong = 5uL

public val DEFAULT_MAX_SEND_BUFFER_SIZE: Int = 1024 * 400
