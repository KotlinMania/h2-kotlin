// port-lint: tests tests/informational_responses.rs
package io.github.kotlinmania.h2.h2tests.tests.informationalresponses

import io.github.kotlinmania.futures.StreamExt
import io.github.kotlinmania.futures.future.Join
import io.github.kotlinmania.futures.future.pollFn
import io.github.kotlinmania.h2.frames.Data
import io.github.kotlinmania.h2.h2support.src.assert.assertDefaultSettings
import io.github.kotlinmania.h2.h2support.src.frames.Mock
import io.github.kotlinmania.h2.h2support.src.frames.data
import io.github.kotlinmania.h2.h2support.src.frames.eos
import io.github.kotlinmania.h2.h2support.src.frames.field
import io.github.kotlinmania.h2.h2support.src.frames.headers
import io.github.kotlinmania.h2.h2support.src.frames.intoParts
import io.github.kotlinmania.h2.h2support.src.frames.method
import io.github.kotlinmania.h2.h2support.src.frames.request
import io.github.kotlinmania.h2.h2support.src.frames.response
import io.github.kotlinmania.h2.h2support.src.frames.status
import io.github.kotlinmania.h2.h2support.src.futureext.join
import io.github.kotlinmania.h2.h2support.src.traceInit
import io.github.kotlinmania.h2.h2tests.tests.clientrequest.handshake
import io.github.kotlinmania.h2support.prelude.*
import io.github.kotlinmania.http.method.Method
import io.github.kotlinmania.http.response.Response
import io.github.kotlinmania.http.response.builder
import io.github.kotlinmania.http.status.StatusCode
import io.github.kotlinmania.rustlang.alloc.string.RustAllocString
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.tokio.spawn
import io.github.kotlinmania.tokio.sync.oneshot.channel
import io.github.kotlinmania.tokio.time.timeout

public class InformationalResponsesTests {
    @kotlin.test.Test
    public fun send100Continue() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                // Send a POST request
                client.sendFrame(headers(1).request("POST", "https://example.com/"))
                // Expect 100 Continue response first
                client.recvFrame(headers(1).response(StatusCode.CONTINUE))
                // Send request body after receiving 100 Continue
                client.sendFrame(Data(1, "request body".encodeToByteArray().map { it.toUByte() }).eos())
                // Expect final response
                client.recvFrame(headers(1).response(StatusCode.OK).eos())
            }
        val srv1 =
            run {
                val srv = handshake(io)
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.POST)
                // Send 100 Continue informational response
                val continueResponse =
                    Response
                        .builder()
                        .status(StatusCode.CONTINUE)
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(continueResponse).unwrap()
                // Send final response
                val rsp =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                stream.sendResponse(rsp, true).unwrap()
                check(srv.next() == null)
            }
        join(client1, srv1)
    }

    @kotlin.test.Test
    public fun send103EarlyHints() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                // Send a GET request
                client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
                // Expect 103 Early Hints response first
                client.recvFrame(headers(1).response(StatusCode.EARLY_HINTS).field("link", "</style.css>; rel=preload; as=style, </script.js>; rel=preload; as=script"))
                // Expect final response
                client.recvFrame(headers(1).response(StatusCode.OK).eos())
            }
        val srv1 =
            run {
                val srv = handshake(io)
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.GET)
                // Send 103 Early Hints informational response
                val earlyHintsResponse =
                    Response
                        .builder()
                        .status(StatusCode.EARLY_HINTS)
                        .header("link", "</style.css>; rel=preload; as=style, </script.js>; rel=preload; as=script")
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(earlyHintsResponse).unwrap()
                // Send final response
                val rsp =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                stream.sendResponse(rsp, true).unwrap()
                check(srv.next() == null)
            }
        Join(client1, srv1)
    }

    @kotlin.test.Test
    public fun sendMultipleInformationalResponses() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(headers(1).request("POST", "https://example.com/"))
                // Expect 100 Continue
                client.recvFrame(headers(1).response(StatusCode.CONTINUE))
                client.sendFrame(Data(1, "request body".encodeToByteArray().map { it.toUByte() }).eos())
                // Expect 103 Early Hints
                client.recvFrame(headers(1).response(StatusCode.EARLY_HINTS).field("link", "</style.css>; rel=preload; as=style"))
                // Expect final response
                client.recvFrame(headers(1).response(StatusCode.OK).eos())
            }
        val srv1 =
            run {
                val srv = handshake(io)
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.POST)
                // Send 100 Continue
                val continueResponse =
                    Response
                        .builder()
                        .status(StatusCode.CONTINUE)
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(continueResponse).unwrap()
                // Send 103 Early Hints
                val earlyHintsResponse =
                    Response
                        .builder()
                        .status(StatusCode.EARLY_HINTS)
                        .header("link", "</style.css>; rel=preload; as=style")
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(earlyHintsResponse).unwrap()
                // Send final response
                val rsp =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                stream.sendResponse(rsp, true).unwrap()
                check(srv.next() == null)
            }
        Join(client1, srv1)
    }

    @kotlin.test.Test
    public fun invalidInformationalStatusReturnsError() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(headers(1).request("GET", "https://example.com/").eos())
                // Should only receive the final response since invalid informational response errors out
                client.recvFrame(headers(1).response(StatusCode.OK).eos())
            }
        val srv1 =
            run {
                val srv = handshake(io)
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.GET)
                // Try to send invalid informational response (200 is not 1xx)
                // This should return an error
                val invalidResponse =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                val result = stream.sendInformational(invalidResponse)
                // Expect error for invalid status code
                check(result.isErr())
                val errMsg = RustAllocString.from("${result.unwrapErr()}")
                check(errMsg.contains("invalid informational status code"))
                // Send actual final response after error
                val rsp =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                stream.sendResponse(rsp, true).unwrap()
                check(srv.next() == null)
            }
        Join(client1, srv1)
    }

    @kotlin.test.Test
    public fun clientPollInformationalResponsesNone() {
        traceInit()
        var (io, srv) = Mock.new()
        val (syncSender, syncReceiver) = channel<Unit>()
        val srv1 =
            run {
                val recvSettings = srv.assertClientHandshake()
                assertDefaultSettings(recvSettings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                // Send final response directly
                srv.sendFrame(headers(1).response(StatusCode.OK))
                // The server may not close the stream immediately.
                // Let's simulate this by waiting from client.
                // Continue after the client received the response headers
                timeout(Duration.fromSecs(4uL), syncReceiver).expect("Client blocked on informational headers").unwrap()
                srv.sendFrame(Data(1, "request body".encodeToByteArray().map { it.toUByte() }).eos())
            }
        val client1 =
            run {
                val (client, connection) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .method("GET")
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (responseFuture, _) = client.ready().unwrap().sendRequest(request, true).unwrap()
                spawn(run {
                    connection.expect("connection error")
                })
                // Poll for informational responses
                while (true) {
                    when (val matchVal = pollFn({ cx -> responseFuture.pollInformational(cx) })) {
                        is Result.Ok -> {
                            val rsp = matchVal.okValue()
                            error("Unexpected informational response $rsp")
                        }
                        is Result.Err -> {
                            val e = matchVal.errValue()
                            error("Error polling informational: $e")
                        }
                        null -> {
                            break
                        }
                    }
                }
                // Let the server continue sending responses
                syncSender.send(Unit).unwrap()
                // Get the final response
                val response = responseFuture.expect("response error")
                check(response.status() == StatusCode.OK)
                var (hdr, recvStream) = response.intoParts()
                val data = recvStream.data().unwrap().unwrap()
                check("request body" == data)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun clientPollInformationalResponses() {
        traceInit()
        var (io, srv) = Mock.new()
        val srv1 =
            run {
                val recvSettings = srv.assertClientHandshake()
                assertDefaultSettings(recvSettings)
                srv.recvFrame(headers(1).request("GET", "https://example.com/").eos())
                // Send 103 Early Hints
                srv.sendFrame(headers(1).response(StatusCode.EARLY_HINTS).field("link", "</style.css>; rel=preload"))
                // Send final response
                srv.sendFrame(headers(1).response(StatusCode.OK).eos())
            }
        val client1 =
            run {
                val (client, connection) = io.github.kotlinmania.client.handshake(io)
                val request =
                    Request
                        .builder()
                        .method("GET")
                        .uri("https://example.com/")
                        .body(Unit)
                        .unwrap()
                var (responseFuture, _) = client.ready().unwrap().sendRequest(request, true).unwrap()
                val connFut =
                    run {
                        connection.expect("connection error")
                    }
                val responseFut =
                    run {
                        // Poll for informational responses
                        while (true) {
                            when (val matchVal = pollFn({ cx -> responseFuture.pollInformational(cx) })) {
                                is Result.Ok -> {
                                    val infoResponse = matchVal.okValue()
                                    check(infoResponse.status() == StatusCode.EARLY_HINTS)
                                    check(infoResponse.headers().get("link")!! == "</style.css>; rel=preload")
                                    break
                                }
                                is Result.Err -> {
                                    val e = matchVal.errValue()
                                    error("Error polling informational: $e")
                                }
                                null -> {
                                    break
                                }
                            }
                        }
                        // Get the final response
                        val response = responseFuture.expect("response error")
                        check(response.status() == StatusCode.OK)
                    }
                Join(connFut, responseFut)
            }
        Join(srv1, client1)
    }

    @kotlin.test.Test
    public fun informationalResponsesWithBodyStreaming() {
        traceInit()
        var (io, client) = Mock.new()
        val client1 =
            run {
                val settings = client.assertServerHandshake()
                assertDefaultSettings(settings)
                client.sendFrame(headers(1).request("POST", "https://example.com/"))
                // Expect 100 Continue
                client.recvFrame(headers(1).response(StatusCode.CONTINUE))
                client.sendFrame(Data(1, "chunk1".encodeToByteArray().map { it.toUByte() }))
                // Expect 103 Early Hints while still receiving body
                client.recvFrame(headers(1).response(StatusCode.EARLY_HINTS).field("link", "</resource.js>; rel=preload"))
                client.sendFrame(Data(1, "chunk2".encodeToByteArray().map { it.toUByte() }).eos())
                // Expect final response with streaming body
                client.recvFrame(headers(1).response(StatusCode.OK))
                client.recvFrame(Data(1, "response data".encodeToByteArray().map { it.toUByte() }).eos())
            }
        val srv1 =
            run {
                val srv = handshake(io)
                var (req, stream) = srv.next()!!.unwrap()
                check(req.method() == Method.POST)
                // Send 100 Continue
                val continueResponse =
                    Response
                        .builder()
                        .status(StatusCode.CONTINUE)
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(continueResponse).unwrap()
                // Send 103 Early Hints while processing
                val earlyHintsResponse =
                    Response
                        .builder()
                        .status(StatusCode.EARLY_HINTS)
                        .header("link", "</resource.js>; rel=preload")
                        .body(Unit)
                        .unwrap()
                stream.sendInformational(earlyHintsResponse).unwrap()
                // Send final response with body
                val rsp =
                    Response
                        .builder()
                        .status(StatusCode.OK)
                        .body(Unit)
                        .unwrap()
                val sendStream = stream.sendResponse(rsp, false).unwrap()
                sendStream.sendData("response data", true).unwrap()
                check(srv.next() == null)
            }
        Join(client1, srv1)
    }
}
