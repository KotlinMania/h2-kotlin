// port-lint: source proto/settings.rs
package io.github.kotlinmania.h2.proto.settings

import io.github.kotlinmania.h2.codec.Codec
import io.github.kotlinmania.h2.codec.buffer
import io.github.kotlinmania.h2.codec.error.UserError
import io.github.kotlinmania.h2.codec.pollReady
import io.github.kotlinmania.h2.frame.Frame
import io.github.kotlinmania.h2.frame.reason.Reason
import io.github.kotlinmania.h2.proto.error.Error
import io.github.kotlinmania.h2.proto.peer.Peer
import io.github.kotlinmania.h2.proto.streams.streams.Streams
import io.github.kotlinmania.rustlang.core.clone.clone
import io.github.kotlinmania.rustlang.core.result.Result
import io.github.kotlinmania.rustlang.core.task.poll.Poll
import io.github.kotlinmania.rustlang.core.task.wake.Context
import io.github.kotlinmania.tracing.debug
import io.github.kotlinmania.tracing.trace

public open class Settings(
    /**
     * Our local SETTINGS sync state with the remote.
     */
    public var local: Local,
    /**
     * Received SETTINGS frame pending processing. The ACK must be written to
     * the socket first then the settings applied **before** receiving any
     * further frames.
     */
    public var remote: Settings?,
    /**
     * Whether the connection has received the initial SETTINGS frame from the
     * remote peer.
     */
    public var hasReceivedRemoteInitialSettings: Boolean,
) {
    override fun toString(): String = "Settings(local=$local, remote=$remote, hasReceivedRemoteInitialSettings=$hasReceivedRemoteInitialSettings)"

    public open fun <Poll, T, B, C, P> recvSettings(frame: Settings, codec: Codec<T, B>, streams: Streams<C, P, Poll>): Result<Unit, Error> where T : AsyncWrite, B : Buf, C : Buf, P : Peer<Poll> {
        return if (frame.isAck()) {
            when (val matchVal = this.local) {
                is Local.WaitingAck -> {
                    val (local) = matchVal
                    debug("received settings ACK; applying {:?}", local)
                    when (val matchVal1 = local.maxFrameSize()) {
                        null -> {}
                        else -> {
                            val max = matchVal1
                            codec.setMaxRecvFrameSize(max.toInt())
                        }
                    }
                    when (val matchVal2 = local.maxHeaderListSize()) {
                        null -> {}
                        else -> {
                            val max1 = matchVal2
                            codec.setMaxRecvHeaderListSize(max1.toInt())
                        }
                    }
                    when (val matchVal3 = local.headerTableSize()) {
                        null -> {}
                        else -> {
                            val value = matchVal3
                            codec.setRecvHeaderTableSize(value.toInt())
                        }
                    }
                    when (val tryResult = streams.applyLocalSettings(local)) {
                        is Result.Ok<*, *> -> tryResult.okValue()
                        is Result.Err<*, *> -> return Result.Err<Unit, Error>(tryResult.errValue())
                    }
                    this.local = Local.Synced
                    Result.Ok<Unit, Error>(Unit)
                }
                is Local.ToSend -> {
                    debug("connection error PROTOCOL_ERROR -- {};", "received unexpected settings ack")
                    Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
                Local.Synced -> {
                    debug("connection error PROTOCOL_ERROR -- {};", "received unexpected settings ack")
                    Result.Err<Unit, Error>(Error.libraryGoAway(Reason.PROTOCOL_ERROR))
                }
            }
        } else {
            // We always ACK before reading more frames, so `remote` should
            // always be none!
            check(this.remote == null)
            this.remote = frame
            Result.Ok<Unit, Error>(Unit)
        }
    }

    public open fun sendSettings(frame: Settings): Result<Unit, UserError> {
        check(!frame.isAck())
        return when (this.local) {
            is Local.ToSend -> Result.Err<Unit, UserError>(UserError.SendSettingsWhilePending)
            is Local.WaitingAck -> Result.Err<Unit, UserError>(UserError.SendSettingsWhilePending)
            Local.Synced -> {
                trace("queue to send local settings: {:?}", frame)
                this.local = Local.ToSend(frame)
                Result.Ok<Unit, UserError>(Unit)
            }
        }
    }

    /**
     * Sets `true` to `self.hasReceivedRemoteInitialSettings`.
     * Returns `true` if this method is called for the first time.
     * (i.e. it is the initial SETTINGS frame from the remote peer)
     */
    public open fun markRemoteInitialSettingsAsReceived(): Boolean {
        val hasReceived = this.hasReceivedRemoteInitialSettings
        this.hasReceivedRemoteInitialSettings = true
        return !hasReceived
    }

    public open fun <Poll, T, B, C, P> pollSend(cx: Context, dst: Codec<T, B>, streams: Streams<C, P, Poll>): Poll<Result<Unit, Error>> where T : AsyncWrite, B : Buf, C : Buf, P : Peer<Poll> {
        when (val matchVal = this.remote) {
            null -> {}
            else -> {
                val settings = matchVal
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    return Poll.Pending
                }
                // Create an ACK settings frame
                val frame = Frame.Settings.ack()
                // Buffer the settings frame
                dst.buffer(Frame.from(frame)).expect("invalid settings frame")
                trace("ACK sent; applying settings")
                val isInitial = this.markRemoteInitialSettingsAsReceived()
                when (val tryResult = streams.applyRemoteSettings(settings, isInitial)) {
                    is Result.Ok<*, *> -> tryResult.okValue()
                    is Result.Err<*, *> -> return Result.Err(tryResult.errValue())
                }
                when (val matchVal1 = settings.headerTableSize()) {
                    null -> {}
                    else -> {
                        val value = matchVal1
                        dst.setSendHeaderTableSize(value.toInt())
                    }
                }
                when (val matchVal2 = settings.maxFrameSize()) {
                    null -> {}
                    else -> {
                        val value1 = matchVal2
                        dst.setMaxSendFrameSize(value1.toInt())
                    }
                }
            }
        }
        this.remote = null
        when (val matchVal3 = this.local) {
            is Local.ToSend -> {
                val (settings1) = matchVal3
                if (!when (val tryResult = dst.pollReady(cx)) { is Result.Ok<*, *> -> tryResult.okValue(); is Result.Err<*, *> -> return Result.Err(tryResult.errValue()) }.isReady()) {
                    return Poll.Pending
                }
                // Buffer the settings frame
                dst.buffer(Frame.from(settings1.clone())).expect("invalid settings frame")
                trace("local settings sent; waiting for ack: {:?}", settings1)
                this.local = Local.WaitingAck(settings1.clone())
            }
            is Local.WaitingAck -> {}
            Local.Synced -> {}
        }
        return Poll.Ready(Result.Ok<Unit, Any?>(Unit))
    }

    public companion object {
        public fun new(local: Settings): Settings = Settings(local = Local.WaitingAck(local), remote = null, hasReceivedRemoteInitialSettings = false)
    }
}

public sealed class Local {
    /**
     * We want to send these SETTINGS to the remote when the socket is ready.
     */
    public data class ToSend(
        public var value: Settings,
    ) : Local()

    /**
     * We have sent these SETTINGS and are waiting for the remote to ACK
     * before we apply them.
     */
    public data class WaitingAck(
        public var value: Settings,
    ) : Local()

    /**
     * Our local settings are in sync with the remote.
     */
    public data object Synced : Local()
}
