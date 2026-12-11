# h2-kotlin in Kotlin

[![GitHub link](https://img.shields.io/badge/GitHub-KotlinMania%2Fh2--kotlin-blue.svg)](https://github.com/KotlinMania/h2-kotlin)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kotlinmania/h2-kotlin)](https://central.sonatype.com/artifact/io.github.kotlinmania/h2-kotlin)
[![Build status](https://img.shields.io/github/actions/workflow/status/KotlinMania/h2-kotlin/ci.yml?branch=main)](https://github.com/KotlinMania/h2-kotlin/actions)

This is a Kotlin Multiplatform line-by-line transliteration port of [`hyperium/h2`](https://github.com/hyperium/h2).

**Original Project:** This port is based on [`hyperium/h2`](https://github.com/hyperium/h2). All design credit and project intent belong to the upstream authors; this repository is a faithful port to Kotlin Multiplatform with no behavioural changes intended.

### Porting status

This is an **in-progress port** at its first step. The Kotlin here is the unedited first pass of `rust-kotlin.kexe` over `h2` `0.4.21`, whose source is in `tmp/h2-0.4.21/`. It has not been built or tested. The goal is feature parity with the upstream Rust crate while providing a native Kotlin Multiplatform API. Where a Kotlin file carries a `// port-lint: source <path>` header, it names the upstream Rust file it was translated from, so the AST-distance tool can track provenance.

- Upstream dependencies with no Kotlin port in the workspace yet: `atomic-waker`, `fnv`, `futures-core`, `futures-sink`, `slab`.

---

## Upstream README — `hyperium/h2`

> The text below is reproduced and lightly edited from [`https://github.com/hyperium/h2`](https://github.com/hyperium/h2). It is the upstream project's own description and remains under the upstream authors' authorship; links have been rewritten to absolute upstream URLs so they continue to resolve from this repository.

## H2

A Tokio aware, HTTP/2 client & server implementation for Rust.

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](https://opensource.org/licenses/MIT)
[![Crates.io](https://img.shields.io/crates/v/h2.svg)](https://crates.io/crates/h2)
[![Documentation](https://docs.rs/h2/badge.svg)][dox]

More information about this crate can be found in the [crate documentation][dox].

[dox]: https://docs.rs/h2

## Features

* Client and server HTTP/2 implementation.
* Implements the full HTTP/2 specification.
* Passes [h2spec](https://github.com/summerwind/h2spec).
* Focus on performance and correctness.
* Built on [Tokio](https://tokio.rs).

## Non goals

This crate is intended to only be an implementation of the HTTP/2
specification. It does not handle:

* Managing TCP connections
* HTTP 1.0 upgrade
* TLS
* Any feature not described by the HTTP/2 specification.

This crate is now used by [hyper](https://github.com/hyperium/hyper), which will provide all of these features.

## Usage

To use `h2`, first add this to your `Cargo.toml`:

```toml
[dependencies]
h2 = "0.4"
```

Next, add this to your crate:

```rust
extern crate h2;

use h2::server::Connection;

fn main() {
    // ...
}
```

## FAQ

**Is this an embedded Java SQL database engine?**

[No](https://www.h2database.com).

---

## About this Kotlin port

### Installation

Not yet published to Maven Central. Once it is, the coordinates are:

```kotlin
dependencies {
    implementation("io.github.kotlinmania:h2-kotlin:0.1.1")
}
```

The Kotlin package is `io.github.kotlinmania.h2`.

### Building

```bash
./gradlew build
./gradlew test
```

The build uses Kotlin `2.4.21` (`versions.kotlin` in `gradle.properties`). This port has not been built yet.

### Targets

The build configures the workspace's 17 targets:

- `jvm`
- `android`
- `js`
- `wasmJs`
- `wasmWasi`
- `macosArm64`
- `linuxX64`
- `linuxArm64`
- `mingwX64`
- `androidNativeArm64`
- `androidNativeX64`
- `iosArm64`
- `iosSimulatorArm64`
- `tvosArm64`
- `tvosSimulatorArm64`
- `watchosDeviceArm64`
- `watchosSimulatorArm64`

### Porting guidelines

See [AGENTS.md](AGENTS.md) for translator discipline, port-lint header convention, and Rust → Kotlin idiom mapping.

### License

This Kotlin port is distributed under the same `MIT` terms as the upstream [`hyperium/h2`](https://github.com/hyperium/h2). See [LICENSE](LICENSE) (and [NOTICE](NOTICE)) for the full text.

Original work copyrighted by the h2 authors.  
Kotlin port: Copyright (c) 2026 Sydney Renee and The Solace Project.

### Acknowledgments

Thanks to the [`hyperium/h2`](https://github.com/hyperium/h2) maintainers and contributors for the original Rust implementation. This port reproduces their work in Kotlin Multiplatform; bug reports about upstream design or behavior should go to the upstream repository.
