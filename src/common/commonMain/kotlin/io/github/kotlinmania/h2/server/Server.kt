// port-lint: source server.rs
@file:OptIn(ExperimentalUnsignedTypes::class)

package io.github.kotlinmania.h2.server

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.client.PushPromise
import io.github.kotlinmania.h2.codec.Codec
import io.github.kotlinmania.h2.codec.buffer
import io.github.kotlinmania.h2.codec.error.UserError
import io.github.kotlinmania.h2.codec.flush
import io.github.kotlinmania.h2.codec.framedwrite.pollRead
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.headers.Pseudo
import io.github.kotlinmania.h2.frame.headers.PushPromiseHeaderError
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.frame.settings.Settings
import io.github.kotlinmania.h2.frame.streamid.StreamId
import io.github.kotlinmania.h2.pollFn
import io.github.kotlinmania.h2.proto.DEFAULT_LOCAL_RESET_COUNT_MAX
import io.github.kotlinmania.h2.proto.DEFAULT_MAX_SEND_BUFFER_SIZE
import io.github.kotlinmania.h2.proto.DEFAULT_REMOTE_RESET_STREAM_MAX
import io.github.kotlinmania.h2.proto.DEFAULT_RESET_STREAM_SECS
import io.github.kotlinmania.h2.proto.MAX_WINDOW_SIZE
import io.github.kotlinmania.h2.proto.connection.Config
import io.github.kotlinmania.h2.proto.connection.DataFrameBudget
import io.github.kotlinmania.h2.proto.connection.goAwayGracefully
import io.github.kotlinmania.h2.proto.connection.nextIncoming
import io.github.kotlinmania.h2.proto.error.Error
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.streams.prioritize.Prioritized
import io.github.kotlinmania.h2.proto.streams.send.PollReset
import io.github.kotlinmania.h2.proto.streams.streams.StreamRef
import io.github.kotlinmania.h2.share.FlowControl
import io.github.kotlinmania.h2.share.PingPong
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.request.builder
import io.github.kotlinmania.http.response.Parts
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.rustlang.alloc.io.error.new
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.io.error.ErrorKind
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.mem.drop
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.slice.getMut
import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.ReadBuf
import io.github.kotlinmania.tracing.Instrument
import io.github.kotlinmania.tracing.Instrumented
import io.github.kotlinmania.tracing.Span
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan

// Server implementation of the HTTP/2 protocol.
//
// # Getting started
//
// Running an HTTP/2 server requires the caller to manage accepting the
// connections as well as getting the connections to a state that is ready to
// begin the HTTP/2 handshake. See [here](../index.html#handshake) for more
// details.
//
// This could be as basic as using Tokio's [TcpListener] to accept
// connections, but usually it means using either ALPN or HTTP/1.1 protocol
// upgrades.
//
// Once a connection is obtained, it is passed to [handshake],
// which will begin the [HTTP/2 handshake]. This returns a future that
// completes once the handshake process is performed and HTTP/2 streams may
// be received.
//
// [handshake] uses default configuration values. There are a number of
// settings that can be changed by using [Builder] instead.
//
// # Inbound streams
//
// The [Connection] instance is used to accept inbound HTTP/2 streams. It
// does this by implementing [futures.Stream]. When a new stream is
// received, a call to [Connection.accept] will return `(request, response)`.
// The `request` handle (of type [http.Request.RecvStream]) contains the
// HTTP request head as well as provides a way to receive the inbound data
// stream and the trailers. The `response` handle (of type [SendResponse])
// allows responding to the request, stream the response payload, send
// trailers, and send push promises.
//
// The send ([SendStream]) and receive ([RecvStream]) halves of the stream
// can be operated independently.
//
// # Managing the connection
//
// The [Connection] instance is used to manage connection state. The caller
// is required to call either [Connection.accept] or
// [Connection.pollClose] in order to advance the connection state. Simply
// operating on [SendStream] or [RecvStream] will have no effect unless the
// connection state is advanced.
//
// It is not required to call **both** [Connection.accept] and
// [Connection.pollClose]. If the caller is ready to accept a new stream,
// then only [Connection.accept] should be called. When the caller **does
// not** want to accept a new stream, [Connection.pollClose] should be
// called.
//
// The [Connection] instance should only be dropped once
// [Connection.pollClose] returns `Ready`. Once [Connection.accept]
// returns `Ready(None)`, there will no longer be any more inbound streams. At
// this point, only [Connection.pollClose] should be called.
//
// # Shutting down the server
//
// Graceful shutdown of the server is [not yet
// implemented](https://github.com/hyperium/h2/issues/69).
//
// # Example
//
// A basic HTTP/2 server example that runs over TCP and assumes [prior
// knowledge], i.e. both the client and the server assume that the TCP socket
// will use the HTTP/2 protocol without prior negotiation.
//
// ```kotlin
// import h2.server
// import h2.server.handshake
// import http.Response
// import http.StatusCode
// import io.github.kotlinmania.rustlang.core.result.Result
// import tokio.net.TcpListener
// import tokio.spawn
//
// @main
// fun main() {
//     var listener = TcpListener.bind("127.0.0.1:5928").unwrap()
//     // Accept all incoming TCP connections.
//     while (true) {
//         when (val matchVal = listener.accept()) {
//             is Result.Ok -> {
//                 val okValueVal = matchVal.okValue()
//                 val socket = okValueVal.first
//                 // Spawn a new task to process each connection.
//                 spawn(run {
//                     // Start the HTTP/2 connection handshake
//                     var h2 = handshake(socket).unwrap()
//                     // Accept all inbound HTTP/2 streams sent over the
//                     // connection.
//                     while (true) {
//                         val matchVal1 = h2.accept()
//                         if (matchVal1 == null) break
//                         val request = matchVal1
//                         var (request1, respond) = request.unwrap()
//                         println("Received request: $request1")
//                         // Build a response with no body
//                         val response = Response.builder().status(StatusCode.OK).body(Unit).unwrap()
//                         // Send the response back to the client
//                         respond.sendResponse(response, true).unwrap()
//                     }
//                 })
//             }
//             else -> {}
//         }
//     }
// }
// ```
//
// [prior knowledge]: http://httpwg.org/specs/rfc7540.html#known-http
// [handshake]: fn.handshake.html
// [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
// [Builder]: struct.Builder.html
// [Connection]: struct.Connection.html
// [Connection.poll]: struct.Connection.html#method.poll
// [Connection.pollClose]: struct.Connection.html#method.pollClose
// [futures.Stream]: https://docs.rs/futures/0.1/futures/stream/trait.Stream.html
// [http.Request.RecvStream]: ../struct.RecvStream.html
// [RecvStream]: ../struct.RecvStream.html
// [SendStream]: ../struct.SendStream.html
// [TcpListener]: https://docs.rs/tokio-core/0.1/tokioCore/net/struct.TcpListener.html

public typealias Item<B> = Result<Pair<Request<RecvStream>, SendResponse<B>>, io.github.kotlinmania.h2.error.Error>

public typealias Poll = Request<Unit>

/**
 * In progress HTTP/2 connection handshake future.
 *
 * This type implements `Future`, yielding a `Connection` instance once the
 * handshake has completed.
 *
 * The handshake is completed once the connection preface is fully received
 * from the client **and** the initial settings frame is sent to the client.
 *
 * The handshake future does not wait for the initial settings frame from the
 * client.
 *
 * See [module] level docs for more details.
 *
 * [module]: index.html
 */
public open class Handshake<T, B : Buf> internal constructor(
    /**
     * The config to pass to Connection.new after handshake succeeds.
     */
    public var builder: Builder,
    stateCtorArg: Handshaking<T, B>,
    /**
     * Span tracking the handshake
     */
    public var span: Span,
) {
    /**
     * The current state of the handshake.
     */
    public var state: Handshaking<T, B> = stateCtorArg
        internal set

    public companion object {
        public operator fun <T, B : Buf> invoke(
            builder: Builder,
            state: Handshaking<T, B>,
            span: Span,
        ): Handshake<T, B> = Handshake<T, B>(
            builder = builder,
            stateCtorArg = state,
            span = span,
        )
    }
}

/**
 * Accepts inbound HTTP/2 streams on a connection.
 *
 * A `Connection` is backed by an I/O resource (usually a TCP socket) and
 * implements the HTTP/2 server logic for that connection. It is responsible
 * for receiving inbound streams initiated by the client as well as driving the
 * internal state forward.
 *
 * `Connection` values are created by calling [handshake]. Once a
 * `Connection` value is obtained, the caller must call [poll] or
 * [pollClose] in order to drive the internal connection state forward.
 *
 * See [module level] documentation for more details
 *
 * [module level]: index.html
 * [handshake]: struct.Connection.html#method.handshake
 * [poll]: struct.Connection.html#method.poll
 * [pollClose]: struct.Connection.html#method.pollClose
 *
 * # Examples
 *
 * ```kotlin
 * import server.handshake
 * import tokio.spawn
 *
 * var server = handshake(myIo).unwrap()
 * while (true) {
 *     val matchVal = server.accept()
 *     if (matchVal == null) break
 *     val request = matchVal
 *     spawn(run {
 *         val (request1, respond) = request.unwrap()
 *         // Process the request and send the response back to the client
 *         // using `respond`.
 *     })
 * }
 * ```
 */
public open class Connection<T, B : Buf> internal constructor(
    connectionCtorArg: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B>,
) {
    public var connection: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B> = connectionCtorArg
        internal set

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(fmt, "Connection").field("connection", this.connection).finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public companion object {
        public operator fun <T, B : Buf> invoke(
            connection: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B>,
        ): Connection<T, B> = Connection<T, B>(
            connectionCtorArg = connection,
        )

        // ===== impl Connection =====
        public fun <T, B> handshake2(io: T, builder: Builder): Handshake<T, B> where B : Buf, T : AsyncRead, T : AsyncWrite {
            val span = traceSpan("server_handshake")
            val entered = span.enter()
            // Create the codec.
            val codec = Codec.new<T, B>(io)
            when (val matchVal = builder.settings.maxFrameSize()) {
                null -> {}
                else -> {
                    val max = matchVal
                    codec.setMaxRecvFrameSize(max.toInt())
                }
            }
            when (val matchVal1 = builder.settings.maxHeaderListSize()) {
                null -> {}
                else -> {
                    val max1 = matchVal1
                    codec.setMaxRecvHeaderListSize(max1.toInt())
                }
            }
            // Send initial settings frame.
            codec.buffer(Frame.from(builder.settings.clone())).expect("invalid SETTINGS frame")
            // Create the handshake future.
            val state = Handshaking.Flushing(Flush.new(codec).instrument(traceSpan("flush")))
            drop(entered)
            return Handshake(builder = builder, state = state, span = span)
        }
    }
}

/**
 * Builds server connections with custom configuration values.
 *
 * Methods can be chained in order to set the configuration values.
 *
 * The server is constructed by calling [handshake] and passing the I/O
 * handle that will back the HTTP/2 server.
 *
 * New instances of `Builder` are obtained via [Builder.new].
 *
 * See function level documentation for details on the various server
 * configuration settings.
 *
 * [Builder.new]: struct.Builder.html#method.new
 * [handshake]: struct.Builder.html#method.handshake
 *
 * # Examples
 *
 * ```kotlin
 * // `serverFut` is a future representing the completion of the HTTP/2
 * // handshake.
 * val serverFut = Builder.new().initialWindowSize(1000000).maxConcurrentStreams(1000).handshake(myIo)
 * ```
 */
public open class Builder(
    /**
     * Time to keep locally reset streams around before reaping.
     */
    internal var resetStreamDuration: Duration,
    /**
     * Maximum number of locally reset streams to keep at a time.
     */
    public var resetStreamMax: Int?,
    /**
     * Maximum number of remotely reset streams to allow in the pending
     * accept queue.
     */
    public var pendingAcceptResetStreamMax: Int,
    /**
     * Initial `Settings` frame to send as part of the handshake.
     */
    public var settings: Settings,
    /**
     * Initial target window size for new connections.
     */
    public var initialTargetConnectionWindowSize: UInt?,
    /**
     * Maximum amount of bytes to "buffer" for writing per stream.
     */
    internal var maxSendBufferSize: Int,
    /**
     * Maximum number of locally reset streams due to protocol error across
     * the scope of the connection.
     *
     * When this gets exceeded, we issue GOAWAYs.
     */
    public var localMaxErrorResetStreams: Int?,
    /**
     * connection-level budget for DATA framing overhead.
     *
     * When this gets exhausted, we issue a GOAWAY with `ENHANCE_YOUR_CALM`.
     */
    internal var dataFrameBudget: DataFrameBudget,
) {
    public open fun clone(): Builder = Builder(resetStreamDuration, resetStreamMax, pendingAcceptResetStreamMax, settings, initialTargetConnectionWindowSize, maxSendBufferSize, localMaxErrorResetStreams, dataFrameBudget)

    override fun toString(): String = "Builder(resetStreamDuration=$resetStreamDuration, resetStreamMax=$resetStreamMax, pendingAcceptResetStreamMax=$pendingAcceptResetStreamMax, settings=$settings, initialTargetConnectionWindowSize=$initialTargetConnectionWindowSize, maxSendBufferSize=$maxSendBufferSize, localMaxErrorResetStreams=$localMaxErrorResetStreams, dataFrameBudget=$dataFrameBudget)"

    // ===== impl Builder =====

    /**
     * Indicates the initial window size (in octets) for stream-level
     * flow control for received data.
     *
     * The initial window of a stream is used as part of flow control. For more
     * details, see [FlowControl].
     *
     * The default value is 65,535.
     *
     * [FlowControl]: ../struct.FlowControl.html
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().initialWindowSize(1000000).handshake(myIo)
     * ```
     */
    public open fun initialWindowSize(size: UInt): Builder {
        this.settings.setInitialWindowSize(size)
        return this
    }

    /**
     * Indicates the initial window size (in octets) for connection-level flow control
     * for received data.
     *
     * The initial window of a connection is used as part of flow control. For more details,
     * see [FlowControl].
     *
     * The default value is 65,535.
     *
     * [FlowControl]: ../struct.FlowControl.html
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().initialConnectionWindowSize(1000000).handshake(myIo)
     * ```
     */
    public open fun initialConnectionWindowSize(size: UInt): Builder {
        this.initialTargetConnectionWindowSize = size
        return this
    }

    /**
     * Indicates the size (in octets) of the largest HTTP/2 frame payload that the
     * configured server is able to accept.
     *
     * The sender may send data frames that are **smaller** than this value,
     * but any data larger than `max` will be broken up into multiple `DATA`
     * frames.
     *
     * The value **must** be between 16,384 and 16,777,215. The default value is 16,384.
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().maxFrameSize(1000000).handshake(myIo)
     * ```
     *
     * # Panics
     *
     * This function panics if `max` is not within the legal range specified
     * above.
     */
    public open fun maxFrameSize(max: UInt): Builder {
        this.settings.setMaxFrameSize(max)
        return this
    }

    /**
     * Sets the max size of received header frames.
     *
     * This advisory setting informs a peer of the maximum size of header list
     * that the sender is prepared to accept, in octets. The value is based on
     * the uncompressed size of header fields, including the length of the name
     * and value in octets plus an overhead of 32 octets for each header field.
     *
     * This setting is also used to limit the maximum amount of data that is
     * buffered to decode HEADERS frames.
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().maxHeaderListSize(16 * 1024).handshake(myIo)
     * ```
     */
    public open fun maxHeaderListSize(max: UInt): Builder {
        this.settings.setMaxHeaderListSize(max)
        return this
    }

    /**
     * Sets the header table size.
     *
     * This setting informs the peer of the maximum size of the header compression
     * table used to encode header blocks, in octets. The encoder may select any value
     * equal to or less than the header table size specified by the sender.
     *
     * The default value is 4,096.
     */
    public open fun headerTableSize(size: UInt): Builder {
        this.settings.setHeaderTableSize(size)
        return this
    }

    /**
     * Sets the maximum number of concurrent streams.
     *
     * The maximum concurrent streams setting only controls the maximum number
     * of streams that can be initiated by the remote peer. In other words,
     * when this setting is set to 100, this does not limit the number of
     * concurrent streams that can be created by the caller.
     *
     * It is recommended that this value be no smaller than 100, so as to not
     * unnecessarily limit parallelism. However, any value is legal, including
     * 0. If `max` is set to 0, then the remote will not be permitted to
     * initiate streams.
     *
     * Note that streams in the reserved state, i.e., push promises that have
     * been reserved but the stream has not started, do not count against this
     * setting.
     *
     * Also note that if the remote *does* exceed the value set here, it is not
     * a protocol level error. Instead, the `h2` library will immediately reset
     * the stream.
     *
     * See [Section 5.1.2] in the HTTP/2 spec for more details.
     *
     * [Section 5.1.2]: https://http2.github.io/http2-spec/#rfc.section.5.1.2
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().maxConcurrentStreams(1000).handshake(myIo)
     * ```
     */
    public open fun maxConcurrentStreams(max: UInt): Builder {
        this.settings.setMaxConcurrentStreams(max)
        return this
    }

    /**
     * Sets the maximum number of concurrent locally reset streams.
     *
     * When a stream is explicitly reset by either calling
     * [SendResponse.sendReset] or by dropping a [SendResponse] instance
     * before completing the stream, the HTTP/2 specification requires that
     * any further frames received for that stream must be ignored for "some
     * time".
     *
     * In order to satisfy the specification, internal state must be maintained
     * to implement the behavior. This state grows linearly with the number of
     * streams that are locally reset.
     *
     * The `maxConcurrentResetStreams` setting configures sets an upper
     * bound on the amount of state that is maintained. When this max value is
     * reached, the oldest reset stream is purged from memory.
     *
     * Once the stream has been fully purged from memory, any additional frames
     * received for that stream will result in a connection level protocol
     * error, forcing the connection to terminate.
     *
     * If unset, this limit currently defaults to a value based on the
     * configured [maximum concurrent streams], or a larger fixed value
     * if that setting is also unset.
     *
     * [maximum concurrent streams]: Self.maxConcurrentStreams
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().maxConcurrentResetStreams(1000).handshake(myIo)
     * ```
     */
    public open fun maxConcurrentResetStreams(max: Int): Builder {
        this.resetStreamMax = max
        return this
    }

    /**
     * Sets the maximum number of local resets due to protocol errors made by the remote end.
     *
     * Invalid frames and many other protocol errors will lead to resets being generated for those streams.
     * Too many of these often indicate a malicious client, and there are attacks which can abuse this to DOS servers.
     * This limit protects against these DOS attacks by limiting the amount of resets we can be forced to generate.
     *
     * When the number of local resets exceeds this threshold, the server will issue GOAWAYs with an error code of
     * `ENHANCE_YOUR_CALM` to the client.
     *
     * If you really want to disable this, supply [Option.None] here.
     * Disabling this is not recommended and may expose you to DOS attacks.
     *
     * The default value is currently 1024, but could change.
     */
    public open fun maxLocalErrorResetStreams(max: Int?): Builder {
        this.localMaxErrorResetStreams = max
        return this
    }

    /**
     * Sets the maximum number of pending-accept remotely-reset streams.
     *
     * Streams that have been received by the peer, but not accepted by the
     * user, can also receive a RST_STREAM. This is a legitimate pattern: one
     * could send a request and then shortly after, realize it is not needed,
     * sending a CANCEL.
     *
     * However, since those streams are now "closed", they don't count towards
     * the max concurrent streams. So, they will sit in the accept queue,
     * using memory.
     *
     * When the number of remotely-reset streams sitting in the pending-accept
     * queue reaches this maximum value, a connection error with the code of
     * `ENHANCE_YOUR_CALM` will be sent to the peer, and returned by the
     * `Future`.
     *
     * The default value is currently 20, but could change.
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().maxPendingAcceptResetStreams(100).handshake(myIo)
     * ```
     */
    public open fun maxPendingAcceptResetStreams(max: Int): Builder {
        this.pendingAcceptResetStreamMax = max
        return this
    }

    /**
     * Sets the maximum send buffer size per stream.
     *
     * Once a stream has buffered up to (or over) the maximum, the stream's
     * flow control will not "poll" additional capacity. Once bytes for the
     * stream have been written to the connection, the send buffer capacity
     * will be freed up again.
     *
     * The default is currently ~400KB, but may change.
     *
     * # Panics
     *
     * This function panics if `max` is larger than `UInt.MAX`.
     */
    public open fun maxSendBufferSize(max: Int): Builder {
        check(max <= UInt.MAX_VALUE.toInt())
        this.maxSendBufferSize = max
        return this
    }

    /**
     * Sets the maximum number of concurrent locally reset streams.
     *
     * When a stream is explicitly reset by either calling
     * [SendResponse.sendReset] or by dropping a [SendResponse] instance
     * before completing the stream, the HTTP/2 specification requires that
     * any further frames received for that stream must be ignored for "some
     * time".
     *
     * In order to satisfy the specification, internal state must be maintained
     * to implement the behavior. This state grows linearly with the number of
     * streams that are locally reset.
     *
     * The `resetStreamDuration` setting configures the max amount of time
     * this state will be maintained in memory. Once the duration elapses, the
     * stream state is purged from memory.
     *
     * Once the stream has been fully purged from memory, any additional frames
     * received for that stream will result in a connection level protocol
     * error, forcing the connection to terminate.
     *
     * The default value is currently 5 seconds.
     *
     * # Examples
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().resetStreamDuration(Duration.fromSecs(10)).handshake(myIo)
     * ```
     */
    public open fun resetStreamDuration(dur: Duration): Builder {
        this.resetStreamDuration = dur
        return this
    }

    /**
     * Enables the [extended CONNECT protocol].
     *
     * [extended CONNECT protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
     */
    public open fun enableConnectProtocol(): Builder {
        this.settings.setEnableConnectProtocol(1)
        return this
    }

    /**
     * Sets a connection-level budget for limiting memory overhead from
     * received small DATA frames.
     *
     * HTTP/2 flow control accounts for DATA payload bytes, but not the
     * additional memory required to buffer each DATA frame. An excessive
     * number of small frames may therefore consume disproportionate memory.
     *
     * Small DATA frames consume this budget. The budget is restored when
     * buffered frames are consumed by the application, while sufficiently
     * large frames may also restore budget. Each stream starts with an
     * allowance for one empty DATA frame without END_STREAM. Receiving
     * nonempty DATA for delivery restores that allowance. Additional empty
     * frames count toward a separate connection-wide limit.
     *
     * When this budget is exhausted, the connection is closed with
     * `ENHANCE_YOUR_CALM`.
     *
     * By default, the budget is half the target connection window, with a
     * minimum of 25,600 bytes. Changing the target window at runtime also
     * updates the permitted framing overhead.
     */
    public open fun dataFrameBudget(budget: Int): Builder {
        this.dataFrameBudget = DataFrameBudget.Configured(budget)
        return this
    }

    /**
     * Creates a new configured HTTP/2 server backed by `io`.
     *
     * It is expected that `io` already be in an appropriate state to commence
     * the [HTTP/2 handshake]. See [Handshake] for more details.
     *
     * Returns a future which resolves to the [Connection] instance once the
     * HTTP/2 handshake has been completed.
     *
     * This function also allows the caller to configure the send payload data
     * type. See [Outbound data type] for more details.
     *
     * [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
     * [Handshake]: ../index.html#handshake
     * [Connection]: struct.Connection.html
     * [Outbound data type]: ../index.html#outbound-data-type.
     *
     * # Examples
     *
     * Basic usage:
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().handshake(myIo)
     * ```
     *
     * Configures the send-payload data type. In this case, the outbound data
     * type will be `[UByte]`.
     *
     * ```kotlin
     * // `serverFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val serverFut = Builder.new().handshake(myIo)
     * ```
     */
    public open fun <T, B> handshake(io: T): Handshake<T, B> where T : AsyncRead, T : AsyncWrite, B : Buf = Connection.handshake2(io, this.clone())

    public companion object {
        /**
         * Returns a new server builder instance initialized with default
         * configuration values.
         *
         * Configuration methods can be chained on the return value.
         *
         * # Examples
         *
         * ```kotlin
         * // `serverFut` is a future representing the completion of the HTTP/2
         * // handshake.
         * val serverFut = Builder.new().initialWindowSize(1000000).maxConcurrentStreams(1000).handshake(myIo)
         * ```
         */
        public fun new(): Builder = Builder(resetStreamDuration = Duration.fromSecs(DEFAULT_RESET_STREAM_SECS), resetStreamMax = null, pendingAcceptResetStreamMax = DEFAULT_REMOTE_RESET_STREAM_MAX, settings = Settings.default(), initialTargetConnectionWindowSize = null, maxSendBufferSize = DEFAULT_MAX_SEND_BUFFER_SIZE, localMaxErrorResetStreams = DEFAULT_LOCAL_RESET_COUNT_MAX, dataFrameBudget = DataFrameBudget.Auto)

        public fun default(): Builder = Builder.new()
    }
}

/**
 * Send a response back to the client
 *
 * A `SendResponse` instance is provided when receiving a request and is used
 * to send the associated response back to the client. It is also used to
 * explicitly reset the stream with a custom reason.
 *
 * It will also be used to initiate push promises linked with the associated
 * stream.
 *
 * If the `SendResponse` instance is dropped without sending a response, then
 * the HTTP/2 stream will be reset.
 *
 * See [module] level docs for more details.
 *
 * [module]: index.html
 */
public open class SendResponse<B : Buf> internal constructor(
    innerCtorArg: StreamRef<B>,
) {
    public var inner: StreamRef<B> = innerCtorArg
        internal set

    override fun toString(): String = "SendResponse(inner=$inner)"

    // ===== impl SendResponse =====

    /**
     * Send an interim informational response (1xx status codes)
     *
     * This method can be called multiple times before calling `sendResponse()`
     * to send the final response. Only 1xx status codes are allowed.
     *
     * Interim informational responses are used to provide early feedback to the client
     * before the final response is ready. Common examples include:
     * - 100 Continue: Indicates the client should continue with the request
     * - 103 Early Hints: Provides early hints about resources to preload
     *
     * # Arguments
     * * `response` - HTTP response with 1xx status code and headers
     *
     * # Returns
     * * `Ok(())` - Interim Informational response sent successfully
     * * `Err(Error)` - Failed to send (invalid status code, connection error, etc.)
     *
     * # Examples
     * ```kotlin
     * import h2.server
     * import http.Response
     * import http.StatusCode
     * import io.github.kotlinmania.rustlang.core.result.Result
     *
     * // Send 100 Continue before processing request body
     * val continueResponse = Response.builder().status(StatusCode.CONTINUE).body(Unit).unwrap()
     * when (val tryResult = sendResponse.sendInformational(continueResponse)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
     * // Later send the final response
     * val finalResponse = Response.builder().status(StatusCode.OK).body(Unit).unwrap()
     * val stream = when (val tryResult = sendResponse.sendResponse(finalResponse, false)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
     * return Result.Ok(Unit)
     * ```
     *
     * # Errors
     * This method will return an error if:
     * - The response status code is not in the 1xx range
     * - The final response has already been sent
     * - There is a connection-level error
     */
    public open fun sendInformational(response: Response<Unit>): Result<Unit, io.github.kotlinmania.h2.error.Error> {
        val streamId = this.inner.streamId()
        val status = response.status()
        trace("send_informational called with status: {} on stream: {:?}", status, streamId)
        // Validate that this is an informational response (1xx status code)
        if (!response.status().isInformational()) {
            trace("invalid informational status code: {} on stream: {:?}", status, streamId)
            return Result.Err<Unit, io.github.kotlinmania.h2.error.Error>(io.github.kotlinmania.h2.error.Error.from(UserError.InvalidInformationalStatusCode))
        }
        trace("converting informational response to HEADERS frame without END_STREAM flag for stream: {:?}", streamId)
        val frame = Peer.convertSendMessage(streamId, response, false)
        trace("sending interim informational headers frame for stream: {:?}", streamId)
        // Use the proper H2 streams API for sending interim informational headers
        // This bypasses the normal response flow and allows multiple informational responses
        val result = this.inner.sendInformationalHeaders(frame).mapErr(Into::into)
        when (result) { is Result.Ok<*, *> -> {
            trace("Successfully sent informational headers for stream: {:?}", streamId)
        }; is Result.Err<*, *> -> {
            val e = result.errValue()
            trace("Failed to send informational headers for stream: {:?}: {:?}", streamId, e)
        } }
        return result
    }

    /**
     * Send a response to a client request.
     *
     * On success, a [SendStream] instance is returned. This instance can be
     * used to stream the response body and send trailers.
     *
     * If a body or trailers will be sent on the returned [SendStream]
     * instance, then `endOfStream` must be set to `false` when calling this
     * function.
     *
     * The [SendResponse] instance is already associated with a received
     * request.  This function may only be called once per instance and only if
     * [sendReset] has not been previously called.
     *
     * [SendResponse]: #
     * [SendStream]: ../struct.SendStream.html
     * [sendReset]: #method.sendReset
     */
    public open fun sendResponse(response: Response<Unit>, endOfStream: Boolean): Result<SendStream<B>, io.github.kotlinmania.h2.error.Error> = this.inner.sendResponse(response, endOfStream).map({ SendStream.new(this.inner.clone()) }).mapErr(Into::into)

    /**
     * Push a request and response to the client
     *
     * On success, a [SendResponse] instance is returned.
     *
     * [SendResponse]: #
     */
    public open fun pushRequest(request: Request<Unit>): Result<SendPushedResponse<B>, io.github.kotlinmania.h2.error.Error> = this.inner.sendPushPromise(request).map({ inner -> SendPushedResponse(inner = SendResponse(inner = inner)) }).mapErr(Into::into)

    /**
     * Send a stream reset to the peer.
     *
     * This essentially cancels the stream, including any inbound or outbound
     * data streams.
     *
     * If this function is called before [sendResponse], a call to
     * [sendResponse] will result in an error.
     *
     * If this function is called while a [SendStream] instance is active,
     * any further use of the instance will result in an error.
     *
     * This function should only be called once.
     *
     * [sendResponse]: #method.sendResponse
     * [SendStream]: ../struct.SendStream.html
     */
    public open fun sendReset(reason: Reason) {
        this.inner.sendReset(reason)
    }

    /**
     * Polls to be notified when the client resets this stream.
     *
     * If stream is still open, this returns `Poll.Pending`, and
     * registers the task to be notified if a `RST_STREAM` is received.
     *
     * If a `RST_STREAM` frame is received for this stream, calling this
     * method will yield the `Reason` for the reset.
     *
     * # Error
     *
     * Calling this method after having called `sendResponse` will return
     * a user error.
     */
    public open fun pollReset(cx: Context): Poll<Result<Reason, io.github.kotlinmania.h2.error.Error>> = this.inner.pollReset(cx, PollReset.AwaitingHeaders)

    /**
     * Returns the stream ID of the response stream.
     *
     * # Panics
     *
     * If the lock on the stream store has been poisoned.
     */
    public open fun streamId(): io.github.kotlinmania.h2.share.StreamId = io.github.kotlinmania.h2.share.StreamId.fromInternal(this.inner.streamId())

    public companion object {
        public operator fun <B : Buf> invoke(
            inner: StreamRef<B>,
        ): SendResponse<B> = SendResponse<B>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Send a response to a promised request
 *
 * A `SendPushedResponse` instance is provided when promising a request and is used
 * to send the associated response to the client. It is also used to
 * explicitly reset the stream with a custom reason.
 *
 * It can not be used to initiate push promises.
 *
 * If the `SendPushedResponse` instance is dropped without sending a response, then
 * the HTTP/2 stream will be reset.
 *
 * See [module] level docs for more details.
 *
 * [module]: index.html
 */
public open class SendPushedResponse<B : Buf> internal constructor(
    innerCtorArg: SendResponse<B>,
) {
    public var inner: SendResponse<B> = innerCtorArg
        internal set

    // Manual implementation necessary because of rust-lang/rust#26925
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            f.append("SendPushedResponse { ${this.inner} }")
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    // ===== impl SendPushedResponse =====

    /**
     * Send a response to a promised request.
     *
     * On success, a [SendStream] instance is returned. This instance can be
     * used to stream the response body and send trailers.
     *
     * If a body or trailers will be sent on the returned [SendStream]
     * instance, then `endOfStream` must be set to `false` when calling this
     * function.
     *
     * The [SendPushedResponse] instance is associated with a promised
     * request.  This function may only be called once per instance and only if
     * [sendReset] has not been previously called.
     *
     * [SendPushedResponse]: #
     * [SendStream]: ../struct.SendStream.html
     * [sendReset]: #method.sendReset
     */
    public open fun sendResponse(response: Response<Unit>, endOfStream: Boolean): Result<SendStream<B>, io.github.kotlinmania.h2.error.Error> = this.inner.sendResponse(response, endOfStream)

    /**
     * Send a stream reset to the peer.
     *
     * This essentially cancels the stream, including any inbound or outbound
     * data streams.
     *
     * If this function is called before [sendResponse], a call to
     * [sendResponse] will result in an error.
     *
     * If this function is called while a [SendStream] instance is active,
     * any further use of the instance will result in an error.
     *
     * This function should only be called once.
     *
     * [sendResponse]: #method.sendResponse
     * [SendStream]: ../struct.SendStream.html
     */
    public open fun sendReset(reason: Reason) {
        this.inner.sendReset(reason)
    }

    /**
     * Polls to be notified when the client resets this stream.
     *
     * If stream is still open, this returns `Poll.Pending`, and
     * registers the task to be notified if a `RST_STREAM` is received.
     *
     * If a `RST_STREAM` frame is received for this stream, calling this
     * method will yield the `Reason` for the reset.
     *
     * # Error
     *
     * Calling this method after having called `sendResponse` will return
     * a user error.
     */
    public open fun pollReset(cx: Context): Poll<Result<Reason, io.github.kotlinmania.h2.error.Error>> = this.inner.pollReset(cx)

    /**
     * Returns the stream ID of the response stream.
     *
     * # Panics
     *
     * If the lock on the stream store has been poisoned.
     */
    public open fun streamId(): io.github.kotlinmania.h2.share.StreamId = this.inner.streamId()

    public companion object {
        public operator fun <B : Buf> invoke(
            inner: SendResponse<B>,
        ): SendPushedResponse<B> = SendPushedResponse<B>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Stages of an in-progress handshake.
 */
public sealed class Handshaking<T, B : Buf> {
    /**
     * State 1. Connection is flushing pending SETTINGS frame.
     */
    public class Flushing<T, B : Buf> internal constructor(valueCtorArg: Instrumented<Flush<T, Prioritized<B>>>) : Handshaking<T, B>() {
        public var value: Instrumented<Flush<T, Prioritized<B>>> = valueCtorArg
            internal set

        public operator fun component1(): Instrumented<Flush<T, Prioritized<B>>> = this.value

        public fun copy(value: Instrumented<Flush<T, Prioritized<B>>> = this.value): Flushing<T, B> = Flushing<T, B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is Flushing<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <T, B : Buf> invoke(
                value: Instrumented<Flush<T, Prioritized<B>>>,
            ): Flushing<T, B> = Flushing<T, B>(
                valueCtorArg = value,
            )
        }
    }

    /**
     * State 2. Connection is waiting for the client preface.
     */
    public class ReadingPreface<T, B : Buf> internal constructor(valueCtorArg: Instrumented<ReadPreface<T, Prioritized<B>>>) : Handshaking<T, B>() {
        public var value: Instrumented<ReadPreface<T, Prioritized<B>>> = valueCtorArg
            internal set

        public operator fun component1(): Instrumented<ReadPreface<T, Prioritized<B>>> = this.value

        public fun copy(value: Instrumented<ReadPreface<T, Prioritized<B>>> = this.value): ReadingPreface<T, B> = ReadingPreface<T, B>(valueCtorArg = value)

        override fun equals(other: Any?): Boolean {
            if (this === other) return true
            if (other !is ReadingPreface<*, *>) return false
            if (this.value != other.value) return false
            return true
        }

        override fun hashCode(): Int = this.value.hashCode()

        public companion object {
            public operator fun <T, B : Buf> invoke(
                value: Instrumented<ReadPreface<T, Prioritized<B>>>,
            ): ReadingPreface<T, B> = ReadingPreface<T, B>(
                valueCtorArg = value,
            )
        }
    }

    /**
     * State 3. Handshake is done, polling again would panic.
     */
    public class Done<T, B : Buf>() : Handshaking<T, B>()

    // ===== impl Handshaking =====
    public open fun fmt(f: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        when (this) {
            is Handshaking.Flushing<*, *> -> run {
                f.append("Flushing(_)")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            is Handshaking.ReadingPreface<*, *> -> run {
                f.append("ReadingPreface(_)")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
            is Handshaking.Done<*, *> -> run {
                f.append("Done")
                Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
            }
        }
}

/**
 * Flush a Sink
 */
public open class Flush<T, B>(
    public var codec: Codec<T, B>?,
) {
    public companion object {
        // ===== impl Flush =====
        public fun <T, B : Buf> new(codec: Codec<T, B>): Flush<T, B> = Flush(codec = codec)
    }
}

/**
 * Read the client connection preface
 */
public open class ReadPreface<T, B>(
    public var codec: Codec<T, B>?,
    public var pos: Int,
) {
    public companion object {
        public fun <T, B : Buf> new(codec: Codec<T, B>): ReadPreface<T, B> = ReadPreface(codec = codec, pos = 0)
    }
}

public open class Peer : io.github.kotlinmania.h2.proto.peer.Peer<Request<Unit>> {
    override fun toString(): String = "Peer()"

    public override val NAME: String
        get() = Companion.NAME

    public override fun dyn(): Dyn = Companion.dyn()

    public override fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, streamId: StreamId): Result<Request<Unit>, Error> = Companion.convertPollMessage(pseudo, fields, streamId)

    public companion object {
        public val TYPE_LAYOUT: StructTypeLayout<Peer> =
            StructTypeLayout(
                StructLayout.compute(
                    name = "Peer",
                    fields = emptyList(),
                    repr = ReprKind.RUST,
                ),
                { addr ->
                    Peer()
                },
                { addr, value ->
                },
            )

        public fun typeLayout(): StructTypeLayout<Peer> = TYPE_LAYOUT

        public fun convertSendMessage(id: StreamId, response: Response<Unit>, endOfStream: Boolean): io.github.kotlinmania.h2.frame.headers.Headers {
            // Extract the components of the HTTP request
            val (status, headers, _) = response.intoParts()
            // Build the set pseudo header set. All requests will include `method`
            // and `path`.
            val pseudo = Pseudo.response(status)
            // Create the HEADERS frame
            val frame = io.github.kotlinmania.h2.frame.headers.Headers.new(id, pseudo, headers)
            if (endOfStream) {
                frame.setEndStream()
            }
            return frame
        }

        public fun convertPushMessage(streamId: StreamId, promisedId: StreamId, request: Request<Unit>): Result<io.github.kotlinmania.h2.frame.headers.PushPromise, UserError> {
            when (val matchVal = io.github.kotlinmania.h2.frame.headers.PushPromise.validateRequest(request)) {
                is Result.Err -> {
                    val e = matchVal.errValue()
                    when (e) {
                        PushPromiseHeaderError.NotSafeAndCacheable -> debug(promisedId, "convert_push_message: method {} is not safe and cacheable", request.method())
                        is PushPromiseHeaderError.InvalidContentLength -> {
                            val (e1) = e
                            debug(promisedId, "convert_push_message; promised request has invalid content-length {:?}", e1)
                        }
                    }
                    return Result.Err<io.github.kotlinmania.h2.frame.headers.PushPromise, UserError>(UserError.MalformedHeaders)
                }
                else -> {}
            }
            // Extract the components of the HTTP request
            val (method, uri, headers, _) = request.intoParts()
            val pseudo = Pseudo.request(method, uri, null)
            return Result.Ok<io.github.kotlinmania.h2.frame.headers.PushPromise, UserError>(io.github.kotlinmania.h2.frame.headers.PushPromise.new(streamId, promisedId, pseudo, headers))
        }

        public val NAME: String = "Server"

        //
        // fn isServer() -> bool (
        // true
        // )
        //
        public fun dyn(): Dyn = Dyn.Server

        public fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, streamId: StreamId): Result<Request<Unit>, Error> {
            var b = Request.builder()
            b = b.version(Version.HTTP_2)
            val isConnect: Any?
            when (val matchVal = pseudo.method) {
                null -> {
                    run {
                        debug("malformed headers: missing method")
                        return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                    }
                }
                else -> {
                    val method = matchVal
                    isConnect = method == Method.CONNECT
                    b = b.method(method)
                }
            }
            val hasProtocol = pseudo.protocol != null
            if (hasProtocol) {
                if (isConnect) {
                    // Assert that we have the right type.
                    b = b.extension<io.github.kotlinmania.h2.ext.Protocol>(pseudo.protocol!!)
                } else {
                    run {
                        debug("malformed headers: :protocol on non-CONNECT request")
                        return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                    }
                }
            }
            if (pseudo.status != null) {
                run {
                    debug("malformed headers: :status field on request")
                    return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                }
            }
            // Convert the URI
            val parts = Uri.Parts.default()
            // A request translated from HTTP/1 must not include the :authority
            // header
            when (val matchVal1 = pseudo.authority) {
                null -> {}
                else -> {
                    val authority = matchVal1
                    val maybeAuthority = Uri.Authority.fromMaybeShared(authority.clone().intoInner())
                    parts.authority = when (val tryResult = maybeAuthority.orElse(
                        closure@{ why ->
                            run {
                                debug("malformed headers: malformed authority ({:?}): {}", authority, why)
                                return@closure Result.Err(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                            }
                        },
                    )) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Request<Unit>, Error>(tryResult.errValue()) }
                }
            }
            // A :scheme is required, except CONNECT.
            when (val matchVal2 = pseudo.scheme) {
                null -> {
                    if (!isConnect || hasProtocol) {
                        run {
                            debug("malformed headers: missing scheme")
                            return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                        }
                    }
                }
                else -> {
                    val scheme = matchVal2
                    if (isConnect && !hasProtocol) {
                        run {
                            debug("malformed headers: :scheme in CONNECT")
                            return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                        }
                    }
                    val maybeScheme = scheme.parse()
                    val scheme1 =
                        when (val tryResult = maybeScheme.orElse(
                            closure1@{ why ->
                                run {
                                    debug("malformed headers: malformed scheme ({:?}): {}", scheme, why)
                                    return@closure1 Result.Err(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                                }
                            },
                        )) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Request<Unit>, Error>(tryResult.errValue()) }
                    // It's not possible to build an `Uri` from a scheme and path. So,
                    // after validating is was a valid scheme, we just have to drop it
                    // if there isn't an :authority.
                    if (parts.authority != null) {
                        parts.scheme = scheme1
                    }
                }
            }
            when (val matchVal3 = pseudo.path) {
                null -> {
                    if (isConnect && hasProtocol) {
                        run {
                            debug("malformed headers: missing path in extended CONNECT")
                            return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                        }
                    }
                }
                else -> {
                    val path = matchVal3
                    if (isConnect && !hasProtocol) {
                        run {
                            debug("malformed headers: :path in CONNECT")
                            return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                        }
                    }
                    // This cannot be empty
                    if (path.deref().isEmpty()) {
                        run {
                            debug("malformed headers: missing path")
                            return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                        }
                    }
                    val maybePath = Uri.PathAndQuery.fromMaybeShared(path.clone().intoInner())
                    parts.pathAndQuery = when (val tryResult = maybePath.orElse(
                        closure2@{ why ->
                            run {
                                debug("malformed headers: malformed path ({:?}): {}", path, why)
                                return@closure2 Result.Err(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                            }
                        },
                    )) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Request<Unit>, Error>(tryResult.errValue()) }
                }
            }
            b = b.uri(parts)
            var request1 =
                run {
                    val matchVal4 = b.body(Unit)
                    when (matchVal4) { is Result.Ok<*, *> -> {
                        val request = matchVal4.okValue()
                        request
                    }; is Result.Err<*, *> -> {
                        val e = matchVal4.errValue()
                        debug("stream error PROTOCOL_ERROR -- {};", "error building request: $e; stream=$streamId")
                        return Result.Err<Request<Unit>, Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                    } }
                }
            request1.headersMut() = fields
            return Result.Ok<Request<Unit>, Error>(request1)
        }
    }
}

public val PREFACE: UByteArray = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().toUByteArray()

/**
 * Creates a new configured HTTP/2 server with default configuration
 * values backed by `io`.
 *
 * It is expected that `io` already be in an appropriate state to commence
 * the [HTTP/2 handshake]. See [Handshake] for more details.
 *
 * Returns a future which resolves to the [Connection] instance once the
 * HTTP/2 handshake has been completed. The returned [Connection]
 * instance will be using default configuration values. Use [Builder] to
 * customize the configuration values used by a [Connection] instance.
 *
 * [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
 * [Handshake]: ../index.html#handshake
 * [Connection]: struct.Connection.html
 *
 * # Examples
 *
 * ```kotlin
 * import server.handshake
 *
 * val connection = handshake(myIo).unwrap()
 * // The HTTP/2 handshake has completed, now use `connection` to
 * // accept inbound HTTP/2 streams.
 * ```
 */
public fun <T> handshake(io: T): Handshake<T, Bytes> where T : AsyncRead, T : AsyncWrite = Builder.new().handshake(io)

/**
 * Accept the next incoming request on this connection.
 */
public fun <T, B> Connection<T, B>.accept(): Result<Pair<Request<RecvStream>, SendResponse<B>>, io.github.kotlinmania.h2.error.Error>? where T : AsyncRead, T : AsyncWrite, B : Buf = pollFn({ cx: Context -> this.pollAccept(cx) })

public fun <T, B> Connection<T, B>.pollAccept(cx: Context): Poll<Result<Pair<Request<RecvStream>, SendResponse<B>>, io.github.kotlinmania.h2.error.Error>?> where T : AsyncRead, T : AsyncWrite, B : Buf {
    // Always try to advance the internal state. Getting Pending also is
    // needed to allow this function to return Pending.
    if (when (val tryResult = this.pollClosed(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()); else -> error("Unexpected Result variant: $tryResult") }.isReady()) {
        // If the socket is closed, don't return anything
        // Note: drop any pending streams
        return Poll.Ready(null)
    }
    when (val matchVal = this.connection.nextIncoming()) {
        null -> {}
        else -> {
            val inner = matchVal
            trace("received incoming")
            val (head, _) = inner.takeRequest().intoParts()
            val body = RecvStream.new(FlowControl.new(inner.cloneToOpaque()))
            val request = Request.fromParts(head, body)
            val respond = SendResponse(inner = inner)
            return Poll.Ready(Result.Ok(Pair(request, respond)))
        }
    }
    return Poll.Pending
}

/**
 * Sets the target window size for the whole connection.
 *
 * If `size` is greater than the current value, then a `WINDOW_UPDATE`
 * frame will be immediately sent to the remote, increasing the connection
 * level window by `size - currentValue`.
 *
 * If `size` is less than the current value, nothing will happen
 * immediately. However, as window capacity is released by
 * [FlowControl] instances, no `WINDOW_UPDATE` frames will be sent
 * out until the number of "in flight" bytes drops below `size`.
 *
 * The default value is 65,535. The automatic small-DATA-frame budget is
 * updated to match this target.
 *
 * See [FlowControl] documentation for more details.
 *
 * [FlowControl]: ../struct.FlowControl.html
 * [library level]: ../index.html#flow-control
 */
public fun <T, B> Connection<T, B>.setTargetWindowSize(size: UInt) where T : AsyncRead, T : AsyncWrite, B : Buf {
    check(size <= MAX_WINDOW_SIZE)
    this.connection.setTargetWindowSize(size)
}

/**
 * Set a new `INITIAL_WINDOW_SIZE` setting (in octets) for stream-level
 * flow control for received data.
 *
 * The `SETTINGS` will be sent to the remote, and only applied once the
 * remote acknowledges the change.
 *
 * This can be used to increase or decrease the window size for existing
 * streams.
 *
 * # Errors
 *
 * Returns an error if a previous call is still pending acknowledgement
 * from the remote endpoint.
 */
public fun <T, B> Connection<T, B>.setInitialWindowSize(size: UInt): Result<Unit, io.github.kotlinmania.h2.error.Error> where T : AsyncRead, T : AsyncWrite, B : Buf {
    check(size <= MAX_WINDOW_SIZE)
    when (val tryResult = this.connection.setInitialWindowSize(size)) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.h2.error.Error>(io.github.kotlinmania.h2.error.Error.from(tryResult.errValue()))
    }
    return Result.Ok<Unit, io.github.kotlinmania.h2.error.Error>(Unit)
}

/**
 * Enables the [extended CONNECT protocol].
 *
 * [extended CONNECT protocol]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
 *
 * # Errors
 *
 * Returns an error if a previous call is still pending acknowledgement
 * from the remote endpoint.
 */
public fun <T, B> Connection<T, B>.enableConnectProtocol(): Result<Unit, io.github.kotlinmania.h2.error.Error> where T : AsyncRead, T : AsyncWrite, B : Buf {
    when (val tryResult = this.connection.setEnableConnectProtocol()) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.h2.error.Error>(io.github.kotlinmania.h2.error.Error.from(tryResult.errValue()))
    }
    return Result.Ok<Unit, io.github.kotlinmania.h2.error.Error>(Unit)
}

/**
 * Returns `Ready` when the underlying connection has closed.
 *
 * If any new inbound streams are received during a call to `pollClosed`,
 * they will be queued and returned on the next call to [pollAccept].
 *
 * This function will advance the internal connection state, driving
 * progress on all the other handles (e.g. [RecvStream] and [SendStream]).
 *
 * See [here](index.html#managing-the-connection) for more details.
 *
 * [pollAccept]: struct.Connection.html#method.pollAccept
 * [RecvStream]: ../struct.RecvStream.html
 * [SendStream]: ../struct.SendStream.html
 */
public fun <T, B> Connection<T, B>.pollClosed(cx: Context): Poll<Result<Unit, io.github.kotlinmania.h2.error.Error>> where T : AsyncRead, T : AsyncWrite, B : Buf = this.connection.poll(cx).mapErr(Into::into)

/**
 * Sets the connection to a GOAWAY state.
 *
 * Does not terminate the connection. Must continue being polled to close
 * connection.
 *
 * After flushing the GOAWAY frame, the connection is closed. Any
 * outstanding streams do not prevent the connection from closing. This
 * should usually be reserved for shutting down when something bad
 * external to `h2` has happened, and open streams cannot be properly
 * handled.
 *
 * For graceful shutdowns, see [`gracefulShutdown`](Connection.gracefulShutdown).
 */
public fun <T, B> Connection<T, B>.abruptShutdown(reason: Reason) where T : AsyncRead, T : AsyncWrite, B : Buf {
    this.connection.goAwayFromUser(reason)
}

/**
 * Starts a [graceful shutdown][1] process.
 *
 * Must continue being polled to close connection.
 *
 * It's possible to receive more requests after calling this method, since
 * they might have been in-flight from the client already. After about
 * 1 RTT, no new requests should be accepted. Once all active streams
 * have completed, the connection is closed.
 *
 * [1]: http://httpwg.org/specs/rfc7540.html#GOAWAY
 */
public fun <T, B> Connection<T, B>.gracefulShutdown() where T : AsyncRead, T : AsyncWrite, B : Buf {
    this.connection.goAwayGracefully()
}

/**
 * Takes a `PingPong` instance from the connection.
 *
 * # Note
 *
 * This may only be called once. Calling multiple times will return `None`.
 */
public fun <T, B> Connection<T, B>.pingPong(): PingPong? where T : AsyncRead, T : AsyncWrite, B : Buf = this.connection.takeUserPings()?.let({ PingPong.new(it) })

/**
 * Checks if there are any streams
 */
public fun <T, B> Connection<T, B>.hasStreams(): Boolean where T : AsyncRead, T : AsyncWrite, B : Buf = this.connection.hasStreams()

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by the server on this connection.
 *
 * This limit is configured by the client peer by sending the
 * [`SETTINGS_MAX_CONCURRENT_STREAMS` parameter][1] in a `SETTINGS` frame.
 * This method returns the currently acknowledged value received from the
 * remote.
 *
 * [1]: https://tools.ietf.org/html/rfc7540#section-5.1.2
 */
public fun <T, B> Connection<T, B>.maxConcurrentSendStreams(): Int where T : AsyncRead, T : AsyncWrite, B : Buf = this.connection.maxSendStreams()

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by the client on this connection.
 *
 * This returns the value of the [`SETTINGS_MAX_CONCURRENT_STREAMS`
 * parameter][1] sent in a `SETTINGS` frame that has been
 * acknowledged by the remote peer. The value to be sent is configured by
 * the [`Builder.maxConcurrentStreams`][2] method before handshaking
 * with the remote peer.
 *
 * [1]: https://tools.ietf.org/html/rfc7540#section-5.1.2
 * [2]: ../struct.Builder.html#method.maxConcurrentStreams
 */
public fun <T, B> Connection<T, B>.maxConcurrentRecvStreams(): Int where T : AsyncRead, T : AsyncWrite, B : Buf = this.connection.maxRecvStreams()

public fun <T, B> Connection<T, B>.pollNext(cx: Context): Poll<Result<Pair<Request<RecvStream>, SendResponse<B>>, io.github.kotlinmania.h2.error.Error>?> where T : AsyncRead, T : AsyncWrite, B : Buf = this.pollAccept(cx)

public fun <T, B> Flush<T, B>.poll(cx: Context): Poll<Result<Codec<T, B>, io.github.kotlinmania.h2.error.Error>> where T : AsyncWrite, B : Buf {
    when (val tryResult = when (val matchVal = this.codec!!.flush(cx)) {
        is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
            val (r) = matchVal
            r
        }
        io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
            return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
        }
    }.mapErr({ io.github.kotlinmania.h2.error.Error.fromIo(it) })) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
    }
    // Return the codec
    return Poll.Ready(Result.Ok((this.codec.also { this.codec = null })!!))
}

public fun <T, B : Buf> ReadPreface<T, B>.innerMut(): T = this.codec!!.getMut()

public fun <T, B> ReadPreface<T, B>.poll(cx: Context): Poll<Result<Codec<T, B>, io.github.kotlinmania.h2.error.Error>> where T : AsyncRead, B : Buf {
    val buf = MutableList(24) { 0 }
    var rem = PREFACE.size - this.pos
    while (rem > 0) {
        val buf1 = ReadBuf.new(buf.subList(0, rem))
        when (val tryResult = when (val matchVal = Pin.new(this.innerMut()).pollRead(cx, buf1)) {
            is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
                val (r) = matchVal
                r
            }
            io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
                return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
            }
        }.mapErr({ io.github.kotlinmania.h2.error.Error.fromIo(it) })) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        val n = buf1.filled().len()
        if (n == 0) {
            return Poll.Ready(Result.Err(io.github.kotlinmania.h2.error.Error.fromIo(io.github.kotlinmania.rustlang.core.io.error.Error.new(ErrorKind.UnexpectedEof, "connection closed before reading preface"))))
        }
        if (!((PREFACE).sliceArray(this.pos until this.pos + n)).contentEquals(buf1.filled())) {
            debug("connection error PROTOCOL_ERROR -- {};", "read_preface: invalid preface")
            // Note: Should this just write the GO_AWAY frame directly?
            return Poll.Ready(Result.Err(Error.libraryGoAway(Reason.PROTOCOL_ERROR).into()))
        }
        this.pos += n
        rem -= n
        // Note test
    }
    return Poll.Ready(Result.Ok((this.codec.also { this.codec = null })!!))
}

// ===== impl Handshake =====
public fun <T, B> Handshake<T, B>.poll(cx: Context): Poll<Result<Connection<T, B>, io.github.kotlinmania.h2.error.Error>> where B : Buf, T : AsyncRead, T : AsyncWrite {
    val span = this.span.clone()
    // Note(eliza): T_T
    span.enter()
    trace(state, this, state)
    while (true) {
        when (val matchVal = this.state) {
            is Handshaking.Flushing<*, *> -> {
                val (flush) = matchVal as Handshaking.Flushing<T, B>
                // We're currently flushing a pending SETTINGS frame. Poll the
                // flush future, and, if it's completed, advance our state to wait
                // for the client preface.
                val codec =
                    when (val matchVal1 = when (val tryResult = Pin.new(flush).poll(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                        Poll.Pending -> {
                            trace(flush, poll, "Pending")
                            return Poll.Pending
                        }
                        is Poll.Ready -> {
                            val (flushed) = matchVal1
                            trace(flush, poll, "Ready")
                            flushed
                        }
                    }
                this.state = Handshaking.ReadingPreface(ReadPreface.new(codec).instrument(traceSpan("read_preface")))
            }
            is Handshaking.ReadingPreface<*, *> -> {
                val (read) = matchVal as Handshaking.ReadingPreface<T, B>
                val codec1 =
                    when (val matchVal2 = when (val tryResult = Pin.new(read).poll(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }) {
                        is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
                            val (r) = matchVal2
                            r
                        }
                        io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
                            return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
                        }
                    }
                this.state = Handshaking.Done()
                val connection = io.github.kotlinmania.h2.proto.connection.Connection.new(codec1, Config(nextStreamId = 2.into(), initialMaxSendStreams = 0, maxSendBufferSize = this.builder.maxSendBufferSize, resetStreamDuration = this.builder.resetStreamDuration, resetStreamMax = this.builder.resetStreamMax, remoteResetStreamMax = this.builder.pendingAcceptResetStreamMax, localErrorResetStreamsMax = this.builder.localMaxErrorResetStreams, settings = this.builder.settings.clone(), dataFrameBudget = this.builder.dataFrameBudget))
                trace("connection established!")
                var c = Connection(connection = connection)
                when (val matchVal3 = this.builder.initialTargetConnectionWindowSize) {
                    null -> {}
                    else -> {
                        val sz = matchVal3
                        c.setTargetWindowSize(sz)
                    }
                }
                return Poll.Ready(Result.Ok(c))
            }
            is Handshaking.Done<*, *> -> {
                error("Handshaking::poll() called again after handshaking was complete")
            }
        }
    }
}

public fun <T, B> Handshake<T, B>.fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> where T : AsyncRead, T : AsyncWrite, B : Buf =
    run {
        fmt.append("server::Handshake")
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }
