// port-lint: tests error.rs
package io.github.kotlinmania.h2.error

import io.github.kotlinmania.h2.frame.reason.Reason

public class ErrorInlineTests {
    @kotlin.test.Test
    public fun errorFromReason() {
        val err = Error.from(Reason.HTTP_1_1_REQUIRED)
        check(err.reason() == Reason.HTTP_1_1_REQUIRED)
    }
}
