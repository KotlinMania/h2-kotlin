// port-lint: tests hpack/table.rs
package io.github.kotlinmania.h2.hpack.table

import io.github.kotlinmania.rustlang.core.slice.len
import io.github.kotlinmania.rustlang.core.str.len

/**
 * Returns the number of headers in the table
 */
public fun Table.len(): Int = this.slots.len()

/**
 * Returns the table size
 */
public fun Table.size(): Int = this.size
