package io.github.kotlinmania.h2support

import io.github.kotlinmania.bytes.bytes.Bytes

public typealias WindowSize = Int

// This is our test Codec type
public typealias Codec<T> = Codec<T, Bytes>

// This is the frame type that is sent
public typealias SendFrame = Frame.Frame<Bytes>
