// port-lint: source client.rs
package io.github.kotlinmania.h2.client

import io.github.kotlinmania.bytes.buf.bufimpl.Buf
import io.github.kotlinmania.bytes.bytes.Bytes
import io.github.kotlinmania.h2.codec.Codec
import io.github.kotlinmania.h2.codec.buffer
import io.github.kotlinmania.h2.codec.error.SendError
import io.github.kotlinmania.h2.codec.error.UserError
import io.github.kotlinmania.h2.ext.Protocol
import io.github.kotlinmania.h2.frame.Error
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.headers.Headers
import io.github.kotlinmania.h2.frame.headers.Pseudo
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
import io.github.kotlinmania.h2.proto.connection.streams
import io.github.kotlinmania.h2.proto.peer.Dyn
import io.github.kotlinmania.h2.proto.streams.stream.Stream
import io.github.kotlinmania.h2.proto.streams.streams.OpaqueStreamRef
import io.github.kotlinmania.h2.proto.streams.streams.Streams
import io.github.kotlinmania.h2.proto.streams.streams.pollPendingOpen
import io.github.kotlinmania.h2.share.FlowControl
import io.github.kotlinmania.h2.share.PingPong
import io.github.kotlinmania.h2.share.RecvStream
import io.github.kotlinmania.h2.share.SendStream
import io.github.kotlinmania.http.header.map.HeaderMap
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.request.Parts
import io.github.kotlinmania.http.request.Request
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.http.uri.Uri
import io.github.kotlinmania.http.version.Version
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.cmp.max
import io.github.kotlinmania.rustlang.core.fmt.builders.debugStructNew
import io.github.kotlinmania.rustlang.core.fmt.fmt
import io.github.kotlinmania.rustlang.core.future.future.Future
import io.github.kotlinmania.rustlang.core.mem.ReprKind
import io.github.kotlinmania.rustlang.core.mem.StructLayout
import io.github.kotlinmania.rustlang.core.mem.StructTypeLayout
import io.github.kotlinmania.rustlang.core.pin.Pin
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.rustlang.core.time.Duration
import io.github.kotlinmania.tokio.io.AsyncRead
import io.github.kotlinmania.tokio.io.AsyncWrite
import io.github.kotlinmania.tokio.io.AsyncWriteExt
import io.github.kotlinmania.tracing.Instrument
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace
import io.github.kotlinmania.tracing.traceSpan

// Client implementation of the HTTP/2 protocol.
//
// # Getting started
//
// Running an HTTP/2 client requires the caller to establish the underlying
// connection as well as get the connection to a state that is ready to begin
// the HTTP/2 handshake. See [here](../index.html#handshake) for more
// details.
//
// This could be as basic as using Tokio's [TcpStream] to connect to a remote
// host, but usually it means using either ALPN or HTTP/1.1 protocol upgrades.
//
// Once a connection is obtained, it is passed to [handshake], which will
// begin the [HTTP/2 handshake]. This returns a future that completes once
// the handshake process is performed and HTTP/2 streams may be initialized.
//
// [handshake] uses default configuration values. There are a number of
// settings that can be changed by using [Builder] instead.
//
// Once the handshake future completes, the caller is provided with a
// [Connection] instance and a [SendRequest] instance. The [Connection]
// instance is used to drive the connection (see [Managing the connection]).
// The [SendRequest] instance is used to initialize new streams (see [Making
// requests]).
//
// # Making requests
//
// Requests are made using the [SendRequest] handle provided by the handshake
// future. Once a request is submitted, an HTTP/2 stream is initialized and
// the request is sent to the server.
//
// A request body and request trailers are sent using [SendRequest] and the
// server's response is returned once the [ResponseFuture] future completes.
// Both the [SendStream] and [ResponseFuture] instances are returned by
// [SendRequest.sendRequest] and are tied to the HTTP/2 stream
// initialized by the sent request.
//
// The [SendRequest.pollReady] function returns `Ready` when a new HTTP/2
// stream can be created, i.e. as long as the current number of active streams
// is below [MaxConcurrentStreams]. If a new stream cannot be created, the
// caller will be notified once an existing stream closes, freeing capacity for
// the caller.  The caller should use [SendRequest.pollReady] to check for
// capacity before sending a request to the server.
//
// [SendRequest] enforces the [MaxConcurrentStreams] setting. The user
// must not send a request if `pollReady` does not return `Ready`. Attempting
// to do so will result in an [Error] being returned.
//
// # Managing the connection
//
// The [Connection] instance is used to manage connection state. The caller
// is required to call [Connection.poll] in order to advance state.
// [SendRequest.sendRequest] and other functions have no effect unless
// [Connection.poll] is called.
//
// The [Connection] instance should only be dropped once [Connection.poll]
// returns `Ready`. At this point, the underlying socket has been closed and no
// further work needs to be done.
//
// The easiest way to ensure that the [Connection] instance gets polled is to
// submit the [Connection] instance to an [executor]. The executor will then
// manage polling the connection until the connection is complete.
// Alternatively, the caller can call `poll` manually.
//
// # Example
//
// ```kotlin
// import h2.client
// import h2.client.handshake
// import http.Method
// import http.Request
// import io.github.kotlinmania.rustlang.core.error.Error
// import io.github.kotlinmania.rustlang.core.result.Result
// import tokio.net.TcpStream
// import tokio.spawn
//
// @main
// fun main(): Result<Unit, Error> {
//     // Establish TCP connection to the server.
//     val tcp = when (val tryResult = TcpStream.connect("127.0.0.1:5928")) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
//     val (h2, connection) = when (val tryResult = handshake(tcp)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
//     spawn(run {
//         connection.unwrap()
//     })
//     var h21 = when (val tryResult = h2.ready()) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
//     // Prepare the HTTP request to send to the server.
//     val request = Request.builder().method(Method.GET).uri("https://www.example.com/").body(Unit).unwrap()
//     // Send the request. The second tuple item allows the caller
//     // to stream a request body.
//     val (response, _) = h21.sendRequest(request, true).unwrap()
//     var (head, body) = when (val tryResult = response) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }.intoParts()
//     println("Received response: $head")
//     // The `flowControl` handle allows the caller to manage
//     // flow control.
//     //
//     // Whenever data is received, the caller is responsible for
//     // releasing capacity back to the server once it has freed
//     // the data from memory.
//     var flowControl = body.flowControl().clone()
//     while (true) {
//         val matchVal = body.data()
//         if (matchVal == null) break
//         val chunk = matchVal
//         val chunk1 = when (val tryResult = chunk) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue()) }
//         println("RX: $chunk1")
//         // Let the server send more data.
//         flowControl.releaseCapacity(chunk1.len())
//     }
//     return Result.Ok<Unit, Error>(Unit)
// }
// return Result.Ok(Unit)
// ```
//
// [TcpStream]: https://docs.rs/tokio-core/0.1/tokioCore/net/struct.TcpStream.html
// [handshake]: fn.handshake.html
// [executor]: https://docs.rs/futures/0.1/futures/future/trait.Executor.html
// [SendRequest]: struct.SendRequest.html
// [SendStream]: ../struct.SendStream.html
// [Making requests]: #making-requests
// [Managing the connection]: #managing-the-connection
// [Connection]: struct.Connection.html
// [Connection.poll]: struct.Connection.html#method.poll
// [SendRequest.sendRequest]: struct.SendRequest.html#method.sendRequest
// [MaxConcurrentStreams]: http://httpwg.org/specs/rfc7540.html#SettingValues
// [SendRequest]: struct.SendRequest.html
// [ResponseFuture]: struct.ResponseFuture.html
// [SendRequest.pollReady]: struct.SendRequest.html#method.pollReady
// [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
// [Builder]: struct.Builder.html
// [Error]: ../struct.Error.html

public typealias Item = Result<PushPromise, io.github.kotlinmania.h2.error.Error>

public typealias Poll = Response<Unit>

/**
 * Initializes new HTTP/2 streams on a connection by sending a request.
 *
 * This type does no work itself. Instead, it is a handle to the inner
 * connection state held by [Connection]. If the associated connection
 * instance is dropped, all `SendRequest` functions will return [Error].
 *
 * [SendRequest] instances are able to move to and operate on separate tasks
 * / threads than their associated [Connection] instance. Internally, there
 * is a buffer used to stage requests before they get written to the
 * connection. There is no guarantee that requests get written to the
 * connection in FIFO order as HTTP/2 prioritization logic can play a role.
 *
 * [SendRequest] implements [Clone], enabling the creation of many
 * instances that are backed by a single connection.
 *
 * See [module] level documentation for more details.
 *
 * [module]: index.html
 * [Connection]: struct.Connection.html
 * [Clone]: https://doc.rust-lang.org/std/clone/trait.Clone.html
 * [Error]: ../struct.Error.html
 */
public open class SendRequest<B : Buf> internal constructor(
    innerCtorArg: Streams<B, Peer, Poll>,
    public var pending: OpaqueStreamRef?,
) {
    public var inner: Streams<B, Peer, Poll> = innerCtorArg
        internal set

    // ===== impl SendRequest =====

    /**
     * Returns `Ready` when the connection can initialize a new HTTP/2
     * stream.
     *
     * This function must return `Ready` before `sendRequest` is called. When
     * `Poll.Pending` is returned, the task will be notified once the readiness
     * state changes.
     *
     * See [module] level docs for more details.
     *
     * [module]: index.html
     */
    public open fun pollReady(cx: Context): Poll<Result<Unit, io.github.kotlinmania.h2.error.Error>> {
        when (val tryResult = when (val matchVal = this.inner.pollPendingOpen(cx, this.pending)) {
            is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
                val (r) = matchVal
                r
            }
            io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
                return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
            }
        }) {
            is Result.Ok<*, *> -> tryResult.okValue()
            is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
        }
        this.pending = null
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    /**
     * Consumes `self`, returning a future that returns `self` back once it is
     * ready to send a request.
     *
     * This function should be called before calling `sendRequest`.
     *
     * This is a functional combinator for [pollReady]. The returned future
     * will call `SendStream.pollReady` until `Ready`, then returns `self` to
     * the caller.
     *
     * # Examples
     *
     * ```kotlin
     * // First, wait until the `sendRequest` handle is ready to send a new
     * // request
     * var sendRequest = sendRequest.ready().unwrap()
     * // Use `sendRequest` here.
     * ```
     *
     * See [module] level docs for more details.
     *
     * [pollReady]: #method.pollReady
     * [module]: index.html
     */
    public open fun ready(): ReadySendRequest<B> = ReadySendRequest(inner = this)

    /**
     * Sends a HTTP/2 request to the server.
     *
     * `sendRequest` initializes a new HTTP/2 stream on the associated
     * connection, then sends the given request using this new stream. Only the
     * request head is sent.
     *
     * On success, a [ResponseFuture] instance and [SendStream] instance
     * are returned. The [ResponseFuture] instance is used to get the
     * server's response and the [SendStream] instance is used to send a
     * request body or trailers to the server over the same HTTP/2 stream.
     *
     * To send a request body or trailers, set `endOfStream` to `false`.
     * Then, use the returned [SendStream] instance to stream request body
     * chunks or send trailers. If `endOfStream` is **not** set to `false`
     * then attempting to call [SendStream.sendData] or
     * [SendStream.sendTrailers] will result in an error.
     *
     * If no request body or trailers are to be sent, set `endOfStream` to
     * `true` and drop the returned [SendStream] instance.
     *
     * # A note on HTTP versions
     *
     * The provided `Request` will be encoded differently depending on the
     * value of its version field. If the version is set to 2.0, then the
     * request is encoded as per the specification recommends.
     *
     * If the version is set to a lower value, then the request is encoded to
     * preserve the characteristics of HTTP 1.1 and lower. Specifically, host
     * headers are permitted and the `: authority` pseudo header is not
     * included.
     *
     * The caller should always set the request's version field to 2.0 unless
     * specifically transmitting an HTTP 1.1 request over 2.0.
     *
     * # Examples
     *
     * Sending a request with no body
     *
     * ```kotlin
     * // First, wait until the `sendRequest` handle is ready to send a new
     * // request
     * var sendRequest = sendRequest.ready().unwrap()
     * // Prepare the HTTP request to send to the server.
     * val request = Request.get("https://www.example.com/").body(Unit).unwrap()
     * // Send the request to the server. Since we are not sending a
     * // body or trailers, we can drop the `SendStream` instance.
     * val (response, _) = sendRequest.sendRequest(request, true).unwrap()
     * val response1 = response.unwrap()
     * // Process the response
     * ```
     *
     * Sending a request with a body and trailers
     *
     * ```kotlin
     * import header.HeaderName
     * import header.HeaderValue
     *
     * // First, wait until the `sendRequest` handle is ready to send a new
     * // request
     * var sendRequest = sendRequest.ready().unwrap()
     * // Prepare the HTTP request to send to the server.
     * val request = Request.get("https://www.example.com/").body(Unit).unwrap()
     * // Send the request to the server. If we are not sending a
     * // body or trailers, we can drop the `SendStream` instance.
     * var (response, sendStream) = sendRequest.sendRequest(request, false).unwrap()
     * // At this point, one option would be to wait for send capacity.
     * // Doing so would allow us to not hold data in memory that
     * // cannot be sent. However, this is not a requirement, so this
     * // example will skip that step. See `SendStream` documentation
     * // for more details.
     * sendStream.sendData("hello".encodeToByteArray(), false).unwrap()
     * sendStream.sendData("world".encodeToByteArray(), false).unwrap()
     * // Send the trailers.
     * var trailers = HeaderMap.new()
     * trailers.insert(HeaderName.fromBytes("my-trailer".encodeToByteArray()).unwrap(), HeaderValue.fromBytes("hello".encodeToByteArray()).unwrap())
     * sendStream.sendTrailers(trailers).unwrap()
     * val response1 = response.unwrap()
     * // Process the response
     * ```
     *
     * [ResponseFuture]: struct.ResponseFuture.html
     * [SendStream]: ../struct.SendStream.html
     * [SendStream.sendData]: ../struct.SendStream.html#method.sendData
     * [SendStream.sendTrailers]: ../struct.SendStream.html#method.sendTrailers
     */
    public open fun sendRequest(request: Request<Unit>, endOfStream: Boolean): Result<Pair<ResponseFuture, SendStream<B>>, io.github.kotlinmania.h2.error.Error> =
        this.inner.sendRequest(request, endOfStream, this.pending).mapErr(Into::into).map({ (stream, isFull) ->
            if (stream.isPendingOpen() && isFull) {
                // Only prevent sending another request when the request queue
                // is not full.
                this.pending = stream.cloneToOpaque()
            }
            val response = ResponseFuture(inner = stream.cloneToOpaque(), pushPromiseConsumed = false)
            val stream1 = SendStream.new(stream)
            Pair(response, stream1)
        })

    /**
     * Returns whether the [extended CONNECT protocol][1] is enabled or not.
     *
     * This setting is configured by the server peer by sending the
     * [`SETTINGS_ENABLE_CONNECT_PROTOCOL` parameter][2] in a `SETTINGS` frame.
     * This method returns the currently acknowledged value received from the
     * remote.
     *
     * [1]: https://datatracker.ietf.org/doc/html/rfc8441#section-4
     * [2]: https://datatracker.ietf.org/doc/html/rfc8441#section-3
     */
    public open fun isExtendedConnectProtocolEnabled(): Boolean = this.inner.isExtendedConnectProtocolEnabled()

    /**
     * Returns the current max send streams
     */
    public open fun currentMaxSendStreams(): Int = this.inner.currentMaxSendStreams()

    /**
     * Returns the current max recv streams
     */
    public open fun currentMaxRecvStreams(): Int = this.inner.currentMaxRecvStreams()

    public open fun fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> =
        run {
            debugStructNew(fmt, "SendRequest").finish()
            Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
        }

    public open fun clone(): SendRequest<B> = SendRequest(inner = this.inner.clone(), pending = null)

    public companion object {
        public operator fun <B : Buf> invoke(
            inner: Streams<B, Peer, Poll>,
            pending: OpaqueStreamRef?,
        ): SendRequest<B> = SendRequest<B>(
            innerCtorArg = inner,
            pending = pending,
        )
    }
}

/**
 * Returns a `SendRequest` instance once it is ready to send at least one
 * request.
 */
public open class ReadySendRequest<B : Buf> internal constructor(
    innerCtorArg: SendRequest<B>?,
) : Future<Result<SendRequest<B>, io.github.kotlinmania.h2.error.Error>> {
    public var inner: SendRequest<B>? = innerCtorArg
        internal set

    override fun toString(): String = "ReadySendRequest(inner=$inner)"

    // ===== impl ReadySendRequest =====
    public open fun poll(cx: Context): Poll<Result<SendRequest<B>, io.github.kotlinmania.h2.error.Error>> {
        when (val matchVal = this.inner) {
            null -> error("called `poll` after future completed")
            else -> {
                val sendRequest = matchVal
                when (val tryResult = when (val matchVal1 = sendRequest.pollReady(cx)) {
                    is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
                        val (r) = matchVal1
                        r
                    }
                    io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
                        return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
                    }
                }) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
            }
        }
        return Poll.Ready(Result.Ok((this.inner.also { this.inner = null })!!))
    }

    public companion object {
        public operator fun <B : Buf> invoke(
            inner: SendRequest<B>?,
        ): ReadySendRequest<B> = ReadySendRequest<B>(
            innerCtorArg = inner,
        )
    }
}

/**
 * Manages all state associated with an HTTP/2 client connection.
 *
 * A `Connection` is backed by an I/O resource (usually a TCP socket) and
 * implements the HTTP/2 client logic for that connection. It is responsible
 * for driving the internal state forward, performing the work requested of the
 * associated handles ([SendRequest], [ResponseFuture], [SendStream],
 * [RecvStream]).
 *
 * `Connection` values are created by calling [handshake]. Once a
 * `Connection` value is obtained, the caller must repeatedly call [poll]
 * until `Ready` is returned. The easiest way to do this is to submit the
 * `Connection` instance to an [executor].
 *
 * [module]: index.html
 * [handshake]: fn.handshake.html
 * [SendRequest]: struct.SendRequest.html
 * [ResponseFuture]: struct.ResponseFuture.html
 * [SendStream]: ../struct.SendStream.html
 * [RecvStream]: ../struct.RecvStream.html
 * [poll]: #method.poll
 * [executor]: https://docs.rs/futures/0.1/futures/future/trait.Executor.html
 *
 * # Examples
 *
 * ```kotlin
 * import client.handshake
 * import io.github.kotlinmania.rustlang.core.result.Result
 * import tokio.spawn
 *
 * val (sendRequest, connection) = when (val tryResult = handshake(myIo)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
 * // Submit the connection handle to an executor.
 * spawn(run {
 *     connection.expect("connection failed")
 * })
 * // Now, use `sendRequest` to initialize HTTP/2 streams.
 * // ...
 * return Result.Ok(Unit)
 * ```
 */
public open class Connection<T, B : Buf> internal constructor(
    innerCtorArg: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B>,
) {
    public var inner: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B> = innerCtorArg
        internal set

    public companion object {
        public operator fun <T, B : Buf> invoke(
            inner: io.github.kotlinmania.h2.proto.connection.Connection<T, Peer, B>,
        ): Connection<T, B> = Connection<T, B>(
            innerCtorArg = inner,
        )

        public fun <T, B> handshake2(io: T, builder: Builder): Result<Pair<SendRequest<B>, Connection<T, B>>, io.github.kotlinmania.h2.error.Error> where B : Buf, T : AsyncRead, T : AsyncWrite {
            when (val tryResult = bindConnection(io)) {
                is Result.Ok<*, *> -> tryResult.okValue()
                is Result.Err<*, *> -> return Result.Err<Pair<SendRequest<B>, Connection<T, B>>, io.github.kotlinmania.h2.error.Error>(tryResult.errValue())
            }
            // Create the codec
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
            // Send initial settings frame
            codec.buffer(Frame.from(builder.settings.clone())).expect("invalid SETTINGS frame")
            val inner = io.github.kotlinmania.h2.proto.connection.Connection.new(codec, Config(nextStreamId = builder.streamId, initialMaxSendStreams = builder.initialMaxSendStreams, maxSendBufferSize = builder.maxSendBufferSize, resetStreamDuration = builder.resetStreamDuration, resetStreamMax = builder.resetStreamMax, remoteResetStreamMax = builder.pendingAcceptResetStreamMax, localErrorResetStreamsMax = builder.localMaxErrorResetStreams, settings = builder.settings, dataFrameBudget = builder.dataFrameBudget))
            val sendRequest = SendRequest(inner = inner.streams().clone(), pending = null)
            val connection = Connection(inner = inner)
            when (val matchVal2 = builder.initialTargetConnectionWindowSize) {
                null -> {}
                else -> {
                    val sz = matchVal2
                    connection.setTargetWindowSize(sz)
                }
            }
            return Result.Ok<Pair<SendRequest<B>, Connection<T, B>>, io.github.kotlinmania.h2.error.Error>(Pair(sendRequest, connection))
        }
    }
}

/**
 * A future of an HTTP response.
 */
public open class ResponseFuture(
    public var inner: OpaqueStreamRef,
    public var pushPromiseConsumed: Boolean,
) : Future<Result<Response<RecvStream>, io.github.kotlinmania.h2.error.Error>> {
    override fun toString(): String = "ResponseFuture(inner=$inner, pushPromiseConsumed=$pushPromiseConsumed)"

    // ===== impl ResponseFuture =====
    public open fun poll(cx: Context): Poll<Result<Response<RecvStream>, io.github.kotlinmania.h2.error.Error>> {
        val (parts, _) =
            when (val tryResult = when (val matchVal = this.inner.pollResponse(cx)) {
                is io.github.kotlinmania.rustlang.core.task.poll.Poll.Ready -> {
                    val (r) = matchVal
                    r
                }
                io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending -> {
                    return io.github.kotlinmania.rustlang.core.task.poll.Poll.Pending
                }
            }) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
                .intoParts()
        val body = RecvStream.new(FlowControl.new(this.inner.clone()))
        return Poll.Ready(Result.Ok(Response.fromParts(parts, body)))
    }

    /**
     * Returns the stream ID of the response stream.
     *
     * # Panics
     *
     * If the lock on the stream store has been poisoned.
     */
    public open fun streamId(): io.github.kotlinmania.h2.share.StreamId = io.github.kotlinmania.h2.share.StreamId.fromInternal(this.inner.streamId())

    /**
     * Polls for informational responses (1xx status codes).
     *
     * This method should be called before polling the main response future
     * to check for any informational responses that have been received.
     *
     * Returns `Poll.Ready(Some(response))` if an informational response is available,
     * `Poll.Ready(None)` if no more informational responses are expected,
     * or `Poll.Pending` if no informational response is currently available.
     */
    public open fun pollInformational(cx: Context): Poll<Result<Response<Unit>, io.github.kotlinmania.h2.error.Error>?> = this.inner.pollInformational(cx).mapErr(Into::into)

    /**
     * Returns a stream of PushPromises
     *
     * # Panics
     *
     * If this method has been called before
     * or the stream was itself was pushed
     */
    public open fun pushPromises(): PushPromises {
        if (this.pushPromiseConsumed) {
            error("Reference to push promises stream taken!")
        }
        this.pushPromiseConsumed = true
        return PushPromises(inner = this.inner.clone())
    }

    public companion object
}

/**
 * A future of a pushed HTTP response.
 *
 * We have to differentiate between pushed and non pushed because of the spec
 * <https://httpwg.org/specs/rfc7540.html#PUSH_PROMISE>
 * > PUSH_PROMISE frames MUST only be sent on a peer-initiated stream
 * > that is in either the "open" or "half-closed (remote)" state.
 */
public open class PushedResponseFuture(
    public var inner: ResponseFuture,
) : Future<Result<Response<RecvStream>, io.github.kotlinmania.h2.error.Error>> {
    override fun toString(): String = "PushedResponseFuture(inner=$inner)"

    // ===== impl PushedResponseFuture =====
    public open fun poll(cx: Context): Poll<Result<Response<RecvStream>, io.github.kotlinmania.h2.error.Error>> = Pin.new(this.inner).poll(cx)

    /**
     * Returns the stream ID of the response stream.
     *
     * # Panics
     *
     * If the lock on the stream store has been poisoned.
     */
    public open fun streamId(): io.github.kotlinmania.h2.share.StreamId = this.inner.streamId()

    public companion object
}

/**
 * A pushed response and corresponding request headers
 */
public open class PushPromise(
    /**
     * The request headers
     */
    internal var request: Request<Unit>,
    /**
     * The pushed response
     */
    public var response: PushedResponseFuture,
) {
    override fun toString(): String = "PushPromise(request=$request, response=$response)"

    // ===== impl PushPromise =====

    /**
     * Returns a reference to the push promise's request headers.
     */
    public open fun request(): Request<Unit> = this.request

    /**
     * Returns a mutable reference to the push promise's request headers.
     */
    public open fun requestMut(): kotlin.reflect.KMutableProperty0<Request<Unit>> {
        return this::request
    }

    /**
     * Consumes `self`, returning the push promise's request headers and
     * response future.
     */
    public open fun intoParts(): Pair<Request<Unit>, PushedResponseFuture> = Pair(this.request, this.response)

    public companion object
}

/**
 * A stream of pushed responses and corresponding promised requests
 */
public open class PushPromises(
    public var inner: OpaqueStreamRef,
) : io.github.kotlinmania.futurescore.Stream {
    override fun toString(): String = "PushPromises(inner=$inner)"

    // ===== impl PushPromises =====

    /**
     * Get the next `PushPromise`.
     */
    public open fun pushPromise(): Result<PushPromise, io.github.kotlinmania.h2.error.Error>? = pollFn({ cx: Context -> this.pollPushPromise(cx) })

    public open fun pollPushPromise(cx: Context): Poll<Result<PushPromise, io.github.kotlinmania.h2.error.Error>?> =
        run {
            val matchVal = this.inner.pollPushed(cx)
            when {
                matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Ok -> {
                    val okValueVal = (matchVal.value!!).okValue()
                    val request = okValueVal.first
                    val response = okValueVal.second
                    val response1 = PushedResponseFuture(inner = ResponseFuture(inner = response, pushPromiseConsumed = false))
                    Poll.Ready(Result.Ok(PushPromise(request = request, response = response1)))
                }
                matchVal is Poll.Ready && matchVal.value != null && matchVal.value is Result.Err -> {
                    val e = (matchVal.value!!).errValue()
                    Poll.Ready(Result.Err(e.into()))
                }
                matchVal is Poll.Ready && matchVal.value == null -> Poll.Ready(null)
                else -> Poll.Pending
            }
        }

    public open fun pollNext(cx: Context): Poll<Result<PushPromise, io.github.kotlinmania.h2.error.Error>?> = this.pollPushPromise(cx)

    public companion object
}

/**
 * Builds client connections with custom configuration values.
 *
 * Methods can be chained in order to set the configuration values.
 *
 * The client is constructed by calling [handshake] and passing the I/O
 * handle that will back the HTTP/2 server.
 *
 * New instances of `Builder` are obtained via [Builder.new].
 *
 * See function level documentation for details on the various client
 * configuration settings.
 *
 * [Builder.new]: struct.Builder.html#method.new
 * [handshake]: struct.Builder.html#method.handshake
 *
 * # Examples
 *
 * ```kotlin
 * import bytes.Bytes
 * import h2.Error
 * import h2.client.*
 * import io.github.kotlinmania.rustlang.core.result.Result
 * import tokio.io.AsyncRead
 * import tokio.io.AsyncWrite
 *
 * fun <T> doc(myIo: T): Result<Pair<SendRequest<Bytes>, Connection<T, Bytes>>, Error> where T : AsyncRead, T : AsyncWrite {
 *     // `clientFut` is a future representing the completion of the HTTP/2
 *     // handshake.
 *     val clientFut = Builder.new().initialWindowSize(1000000).maxConcurrentStreams(1000).handshake(myIo)
 *     return clientFut
 * }
 * fun main() {}
 * ```
 */
public open class Builder(
    /**
     * Time to keep locally reset streams around before reaping.
     */
    internal var resetStreamDuration: Duration,
    /**
     * Initial maximum number of locally initiated (send) streams.
     * After receiving a SETTINGS frame from the remote peer,
     * the connection will overwrite this value with the
     * MAX_CONCURRENT_STREAMS specified in the frame.
     * If no value is advertised by the remote peer in the initial SETTINGS
     * frame, it will be set to usize.Max.
     */
    internal var initialMaxSendStreams: Int,
    /**
     * Initial target window size for new connections.
     */
    public var initialTargetConnectionWindowSize: UInt?,
    /**
     * Maximum amount of bytes to "buffer" for writing per stream.
     */
    internal var maxSendBufferSize: Int,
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
     * The stream ID of the first (lowest) stream. Subsequent streams will use
     * monotonically increasing stream IDs.
     */
    public var streamId: StreamId,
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
    public open fun clone(): Builder = Builder(resetStreamDuration, initialMaxSendStreams, initialTargetConnectionWindowSize, maxSendBufferSize, resetStreamMax, pendingAcceptResetStreamMax, settings, streamId, localMaxErrorResetStreams, dataFrameBudget)

    override fun toString(): String = "Builder(resetStreamDuration=$resetStreamDuration, initialMaxSendStreams=$initialMaxSendStreams, initialTargetConnectionWindowSize=$initialTargetConnectionWindowSize, maxSendBufferSize=$maxSendBufferSize, resetStreamMax=$resetStreamMax, pendingAcceptResetStreamMax=$pendingAcceptResetStreamMax, settings=$settings, streamId=$streamId, localMaxErrorResetStreams=$localMaxErrorResetStreams, dataFrameBudget=$dataFrameBudget)"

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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().initialWindowSize(1000000).handshake(myIo)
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().initialConnectionWindowSize(1000000).handshake(myIo)
     * ```
     */
    public open fun initialConnectionWindowSize(size: UInt): Builder {
        this.initialTargetConnectionWindowSize = size
        return this
    }

    /**
     * Indicates the size (in octets) of the largest HTTP/2 frame payload that the
     * configured client is able to accept.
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().maxFrameSize(1000000).handshake(myIo)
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().maxHeaderListSize(16 * 1024).handshake(myIo)
     * ```
     */
    public open fun maxHeaderListSize(max: UInt): Builder {
        this.settings.setMaxHeaderListSize(max)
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
     * Although the HTTP/2 specification excludes streams in the reserved state
     * from this limit, `h2` counts reserved push streams against this setting
     * to protect resources. This includes push promises whose response streams
     * have not yet started.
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().maxConcurrentStreams(1000).handshake(myIo)
     * ```
     */
    public open fun maxConcurrentStreams(max: UInt): Builder {
        this.settings.setMaxConcurrentStreams(max)
        return this
    }

    /**
     * Sets the initial maximum of locally initiated (send) streams.
     *
     * The initial settings will be overwritten by the remote peer when
     * the SETTINGS frame is received. The new value will be set to the
     * `maxConcurrentStreams()` from the frame. If no value is advertised in
     * the initial SETTINGS frame from the remote peer as part of
     * [HTTP/2 Connection Preface], `Int.MAX` will be set.
     *
     * This setting prevents the caller from exceeding this number of
     * streams that are counted towards the concurrency limit.
     *
     * Sending streams past the limit returned by the peer will be treated
     * as a stream error of type PROTOCOL_ERROR or REFUSED_STREAM.
     *
     * See [Section 5.1.2] in the HTTP/2 spec for more details.
     *
     * The default value is `Int.MAX`.
     *
     * [HTTP/2 Connection Preface]: https://httpwg.org/specs/rfc9113.html#preface
     * [Section 5.1.2]: https://httpwg.org/specs/rfc9113.html#rfc.section.5.1.2
     *
     * # Examples
     *
     * ```kotlin
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().initialMaxSendStreams(1000).handshake(myIo)
     * ```
     */
    public open fun initialMaxSendStreams(initial: Int): Builder {
        this.initialMaxSendStreams = initial
        return this
    }

    /**
     * Sets the maximum number of concurrent locally reset streams.
     *
     * When a stream is explicitly reset, the HTTP/2 specification requires
     * that any further frames received for that stream must be ignored for
     * "some time".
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().maxConcurrentResetStreams(1000).handshake(myIo)
     * ```
     */
    public open fun maxConcurrentResetStreams(max: Int): Builder {
        this.resetStreamMax = max
        return this
    }

    /**
     * Sets the duration to remember locally reset streams.
     *
     * When a stream is explicitly reset, the HTTP/2 specification requires
     * that any further frames received for that stream must be ignored for
     * "some time".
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().resetStreamDuration(Duration.fromSecs(10)).handshake(myIo)
     * ```
     */
    public open fun resetStreamDuration(dur: Duration): Builder {
        this.resetStreamDuration = dur
        return this
    }

    /**
     * Sets the maximum number of local resets due to protocol errors made by the remote end.
     *
     * Invalid frames and many other protocol errors will lead to resets being generated for those streams.
     * Too many of these often indicate a malicious client, and there are attacks which can abuse this to DOS servers.
     * This limit protects against these DOS attacks by limiting the amount of resets we can be forced to generate.
     *
     * When the number of local resets exceeds this threshold, the client will close the connection.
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
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().maxPendingAcceptResetStreams(100).handshake(myIo)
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
     * Enables or disables server push promises.
     *
     * This value is included in the initial SETTINGS handshake.
     * Setting this value to value to
     * false in the initial SETTINGS handshake guarantees that the remote server
     * will never send a push promise.
     *
     * This setting can be changed during the life of a single HTTP/2
     * connection by sending another settings frame updating the value.
     *
     * Default value: `true`.
     *
     * # Examples
     *
     * ```kotlin
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().enablePush(false).handshake(myIo)
     * ```
     */
    public open fun enablePush(enabled: Boolean): Builder {
        this.settings.setEnablePush(enabled)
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
     *
     * # Examples
     *
     * ```kotlin
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().headerTableSize(1000000).handshake(myIo)
     * ```
     */
    public open fun headerTableSize(size: UInt): Builder {
        this.settings.setHeaderTableSize(size)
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
     * Creates a new configured HTTP/2 client backed by `io`.
     *
     * It is expected that `io` already be in an appropriate state to commence
     * the [HTTP/2 handshake]. The handshake is completed once both the connection
     * preface and the initial settings frame is sent by the client.
     *
     * The handshake future does not wait for the initial settings frame from the
     * server.
     *
     * Returns a future which resolves to the [Connection] / [SendRequest]
     * tuple once the HTTP/2 handshake has been completed.
     *
     * This function also allows the caller to configure the send payload data
     * type. See [Outbound data type] for more details.
     *
     * [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
     * [Connection]: struct.Connection.html
     * [SendRequest]: struct.SendRequest.html
     * [Outbound data type]: ../index.html#outbound-data-type.
     *
     * # Examples
     *
     * Basic usage:
     *
     * ```kotlin
     * import bytes.Bytes
     * import h2.Error
     * import h2.client.*
     * import io.github.kotlinmania.rustlang.core.result.Result
     * import tokio.io.AsyncRead
     * import tokio.io.AsyncWrite
     *
     * fun <T> doc(myIo: T): Result<Pair<SendRequest<Bytes>, Connection<T, Bytes>>, Error> where T : AsyncRead, T : AsyncWrite {
     *     // `clientFut` is a future representing the completion of the HTTP/2
     *     // handshake.
     *     val clientFut = Builder.new().handshake(myIo)
     *     return clientFut
     * }
     * fun main() {}
     * ```
     *
     * Configures the send-payload data type. In this case, the outbound data
     * type will be `[UByte]`.
     *
     * ```kotlin
     * // `clientFut` is a future representing the completion of the HTTP/2
     * // handshake.
     * val clientFut = Builder.new().handshake<List<UByte>>(myIo)
     * ```
     */
    public open fun <T, B> handshake(io: T): Future<Result<Pair<SendRequest<B>, Connection<T, B>>, io.github.kotlinmania.h2.error.Error>> where T : AsyncRead, T : AsyncWrite, B : Buf = Connection.handshake2<T, B>(io, this.clone())

    public companion object {
        /**
         * Returns a new client builder instance initialized with default
         * configuration values.
         *
         * Configuration methods can be chained on the return value.
         *
         * # Examples
         *
         * ```kotlin
         * // `clientFut` is a future representing the completion of the HTTP/2
         * // handshake.
         * val clientFut = Builder.new().initialWindowSize(1000000).maxConcurrentStreams(1000).handshake(myIo)
         * ```
         */
        public fun new(): Builder = Builder(maxSendBufferSize = DEFAULT_MAX_SEND_BUFFER_SIZE, resetStreamDuration = Duration.fromSecs(DEFAULT_RESET_STREAM_SECS), resetStreamMax = null, pendingAcceptResetStreamMax = DEFAULT_REMOTE_RESET_STREAM_MAX, initialTargetConnectionWindowSize = null, initialMaxSendStreams = Int.MAX_VALUE, settings = Settings.default(), streamId = 1.into(), localMaxErrorResetStreams = DEFAULT_LOCAL_RESET_COUNT_MAX, dataFrameBudget = DataFrameBudget.Auto)

        public fun default(): Builder = Builder.new()
    }
}

public open class Peer : io.github.kotlinmania.h2.proto.peer.Peer<Response<Unit>> {
    override fun toString(): String = "Peer()"

    public override val NAME: String
        get() = Companion.NAME

    public override fun dyn(): Dyn = Companion.dyn()

    public override fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, streamId: StreamId): Result<Response<Unit>, io.github.kotlinmania.h2.proto.error.Error> = Companion.convertPollMessage(pseudo, fields, streamId)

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

        // ===== impl Peer =====
        public fun convertSendMessage(id: StreamId, request: Request<Unit>, protocol: Protocol?, endOfStream: Boolean): Result<Headers, SendError> {
            val (method, uri, headers, version, _) = request.intoParts()
            val isConnect = method == Method.CONNECT
            // Build the set pseudo header set. All requests will include `method`
            // and `path`.
            val pseudo = Pseudo.request(method, uri, protocol)
            if (pseudo.scheme == null) {
                // If the scheme is not set, then there are a two options.
                //
                // 1) Authority is not set. In this case, a request was issued with
                // a relative URI. This is permitted **only** when forwarding
                // HTTP 1.x requests. If the HTTP version is set to 2.0, then
                // this is an error.
                //
                // 2) Authority is set, then the HTTP method *must* be CONNECT.
                //
                // It is not possible to have a scheme but not an authority set (the
                // `http` crate does not allow it).
                //
                if (pseudo.authority == null) {
                    if (version == Version.HTTP_2) {
                        return Result.Err<Headers, SendError>(SendError.from(UserError.MissingUriSchemeAndAuthority))
                    } else {
                        // This is acceptable as per the above comment. However,
                        // HTTP/2 requires that a scheme is set. Since we are
                        // forwarding an HTTP 1.1 request, the scheme is set to
                        // "http".
                        pseudo.setScheme(Uri.Scheme.HTTP)
                    }
                } else if (!isConnect) {
                    // Note: Error
                }
            }
            // Create the HEADERS frame
            val frame = Headers.new(id, pseudo, headers)
            if (endOfStream) {
                frame.setEndStream()
            }
            return Result.Ok<Headers, SendError>(frame)
        }

        public val NAME: String = "Client"

        public fun dyn(): Dyn = Dyn.Client

        //
        // fn isServer() -> bool (
        // false
        // )
        //
        public fun convertPollMessage(pseudo: Pseudo, fields: HeaderMap, streamId: StreamId): Result<Response<Unit>, io.github.kotlinmania.h2.proto.error.Error> {
            var b = Response.builder()
            b = b.version(Version.HTTP_2)
            when (val matchVal = pseudo.status) {
                null -> {
                    debug("stream error PROTOCOL_ERROR -- {};", "missing :status; stream=$streamId")
                    return Result.Err<Response<Unit>, io.github.kotlinmania.h2.proto.error.Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                }
                else -> {
                    val status = matchVal
                    b = b.status(status)
                }
            }
            var response1 =
                run {
                    val matchVal1 = b.body(Unit)
                    when (matchVal1) { is Result.Ok<*, *> -> {
                        val response = matchVal1.okValue()
                        response
                    }; is Result.Err<*, *> -> {
                        // Note: Should there be more specialized handling for different
                        // kinds of errors
                        return Result.Err<Response<Unit>, io.github.kotlinmania.h2.proto.error.Error>(Error.libraryReset(streamId, Reason.PROTOCOL_ERROR))
                    } }
                }
            response1.headersMut() = fields
            return Result.Ok<Response<Unit>, io.github.kotlinmania.h2.proto.error.Error>(response1)
        }
    }
}

/**
 * Creates a new configured HTTP/2 client with default configuration
 * values backed by `io`.
 *
 * It is expected that `io` already be in an appropriate state to commence
 * the [HTTP/2 handshake]. See [Handshake] for more details.
 *
 * Returns a future which resolves to the [Connection] / [SendRequest]
 * tuple once the HTTP/2 handshake has been completed. The returned
 * [Connection] instance will be using default configuration values. Use
 * [Builder] to customize the configuration values used by a [Connection]
 * instance.
 *
 * [HTTP/2 handshake]: http://httpwg.org/specs/rfc7540.html#ConnectionHeader
 * [Handshake]: ../index.html#handshake
 * [Connection]: struct.Connection.html
 * [SendRequest]: struct.SendRequest.html
 *
 * # Examples
 *
 * ```kotlin
 * import client.handshake
 * import io.github.kotlinmania.rustlang.core.result.Result
 *
 * val (sendRequest, connection) = when (val tryResult = handshake(myIo)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }
 * // The HTTP/2 handshake has completed, now start polling
 * // `connection` and use `sendRequest` to send requests to the
 * // server.
 * return Result.Ok(Unit)
 * ```
 */
public fun <T> handshake(io: T): Result<Pair<SendRequest<Bytes>, Connection<T, Bytes>>, io.github.kotlinmania.h2.error.Error> where T : AsyncRead, T : AsyncWrite {
    val builder = Builder.new()
    return builder.handshake(io).instrument(traceSpan("client_handshake"))
}

// ===== impl Connection =====
internal fun <T> bindConnection(io: T): Result<Unit, io.github.kotlinmania.h2.error.Error> where T : AsyncRead, T : AsyncWrite {
    debug("binding client connection")
    val msg: List<UByte> = "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".encodeToByteArray().map { it.toUByte() }
    when (val tryResult = io.writeAll(msg).mapErr({ io.github.kotlinmania.h2.error.Error.fromIo(it) })) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.h2.error.Error>(tryResult.errValue())
    }
    debug("client connection bound")
    return Result.Ok<Unit, io.github.kotlinmania.h2.error.Error>(Unit)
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
    this.inner.setTargetWindowSize(size)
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
    when (val tryResult = this.inner.setInitialWindowSize(size)) {
        is Result.Ok<*, *> -> tryResult.okValue()
        is Result.Err<*, *> -> return Result.Err<Unit, io.github.kotlinmania.h2.error.Error>(io.github.kotlinmania.h2.error.Error.from(tryResult.errValue()))
    }
    return Result.Ok<Unit, io.github.kotlinmania.h2.error.Error>(Unit)
}

/**
 * Takes a `PingPong` instance from the connection.
 *
 * # Note
 *
 * This may only be called once. Calling multiple times will return `None`.
 */
public fun <T, B> Connection<T, B>.pingPong(): PingPong? where T : AsyncRead, T : AsyncWrite, B : Buf = this.inner.takeUserPings()?.let({ PingPong.new(it) })

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by this client.
 *
 * This limit is configured by the server peer by sending the
 * [`SETTINGS_MAX_CONCURRENT_STREAMS` parameter][1] in a `SETTINGS` frame.
 * This method returns the currently acknowledged value received from the
 * remote.
 *
 * [1]: https://tools.ietf.org/html/rfc7540#section-5.1.2
 */
public fun <T, B> Connection<T, B>.maxConcurrentSendStreams(): Int where T : AsyncRead, T : AsyncWrite, B : Buf = this.inner.maxSendStreams()

/**
 * Returns the maximum number of concurrent streams that may be initiated
 * by the server on this connection.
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
public fun <T, B> Connection<T, B>.maxConcurrentRecvStreams(): Int where T : AsyncRead, T : AsyncWrite, B : Buf = this.inner.maxRecvStreams()

public fun <T, B> Connection<T, B>.poll(cx: Context): Poll<Result<Unit, io.github.kotlinmania.h2.error.Error>> where T : AsyncRead, T : AsyncWrite, B : Buf {
    // Snapshot before checking for shutdown: the last reference may be
    // dropped after the shutdown check, before inner.poll registers a
    // waker. A snapshot taken after that drop would be false and skip the
    // self-wake below, leaving the connection pending without closing.
    val hadStreamsOrRefs = this.inner.hasStreamsOrOtherReferences()
    this.inner.maybeCloseConnectionIfNoStreams()
    val result = this.inner.poll(cx).mapErr(Into::into)
    // if we had streams/refs, and don't anymore, wake up one more time to
    // ensure proper shutdown
    if (result.isPending() && hadStreamsOrRefs && !this.inner.hasStreamsOrOtherReferences()) {
        trace("last stream closed during poll, wake again")
        cx.waker().wakeByRef()
    }
    return result
}

public fun <T, B> Connection<T, B>.fmt(fmt: StringBuilder): Result<Unit, io.github.kotlinmania.rustlang.core.fmt.Error> where T : AsyncRead, T : AsyncWrite, B : Buf =
    run {
        fmt.append((this.inner).toString())
        Result.Ok<Unit, io.github.kotlinmania.rustlang.core.fmt.Error>(Unit)
    }
