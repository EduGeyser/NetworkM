# NetworkM

NetworkM is a networking library providing RakNet and NetherNet transports for
Netty. It was created by merging EduGeyser's Network and NetworkCompatible forks,
bringing their transport features and fixes into one codebase.

Since the merge, NetworkM has been modernized with Java 25, Netty 4.2, and updated
build tooling and dependencies. Further work has improved transport performance,
connection handling, and protocol compatibility, with fixes covered by automated
tests.

## Usage

NetworkM **2.0.0** is available from Maven Central. Both transports require
**Java 25 or newer**. Add Maven Central to your `build.gradle.kts`:

```kotlin
repositories {
    mavenCentral()
}
```

Add the transport you use, or both if your application needs both.

For RakNet:

```kotlin
dependencies {
    implementation("io.github.sendablemetatype.netty:netty-transport-raknet:2.0.0")
}
```

For NetherNet, also include the WebRTC native library for your runtime platform.
This example targets Linux x86-64:

```kotlin
dependencies {
    implementation("io.github.sendablemetatype.netty:netty-transport-nethernet:2.0.0")
    runtimeOnly("io.github.sendablemetatype.webrtc:webrtc-java:1.0.1-sm.1:linux-x86_64")
}
```

The WebRTC Java API is included transitively. Keep the native version matched
to it; NetworkM 2.0.0 uses webrtc-java **1.0.1-sm.1**. Replace the classifier
in the example with the one for your platform, or include each platform your
application supports:

| Platform | Native classifier |
| --- | --- |
| Linux x86-64 | `linux-x86_64` |
| Linux ARM64 | `linux-aarch64` |
| Linux ARM32 | `linux-aarch32` |
| Windows x86-64 | `windows-x86_64` |
| Windows ARM64 | `windows-aarch64` |
| macOS x86-64 | `macos-x86_64` |
| macOS ARM64 | `macos-aarch64` |

Each classifier holds one library under its own platform name, so several can
sit on one class path; the loader picks the one for the running platform. Linux
classifiers of webrtc-java require glibc.

### Choosing an engine on the development branch

Server and client channels created without a caller-supplied engine use `NativeEngines.create(EngineSelection.AUTO)`. Auto prefers libwebrtc on its supported hosts, and uses libdatachannel when the preferred native cannot load. Linux JVMs running musl select libdatachannel directly. A bind or negotiation error propagates from the selected engine.

Pass `EngineSelection.LIBWEBRTC` or `EngineSelection.LIBDATACHANNEL` to `NativeEngines.create`, and give the result to the channel's engine constructor for explicit selection. The caller owns an injected engine and must await its close. Keep using an engine supplier for channels that own their engine.

The development binding has the Maven coordinate `io.github.xandev641.libdatachannel:libdatachannel-java:0.24.6.0-networkm.3`. Stage the pinned source for local builds:

```sh
git submodule update --init --recursive
native/stage-binding.sh macos-arm64
```

With no argument the script stages the Java API. A classifier argument also builds its native and a matching `libdatachannel-java-arch-detect` bundle. Use the binding's classifier dependency or the bundle at runtime. The bundle contains the classifiers staged together in that publication. Fork classifier JARs store the library under `<classifier>/native/`, so multiple classifiers can be shaded together. Build each from the same pinned source revision.

| Host | libdatachannel classifier |
| --- | --- |
| Linux on glibc | `linux-glibc-x86_64`, `linux-glibc-aarch64` |
| Linux on musl | `linux-musl-x86_64`, `linux-musl-aarch64` |
| Windows | `windows-x86_64`, `windows-aarch64` |
| macOS | `macos-x86_64`, `macos-arm64` |
| FreeBSD with a Java 25 runtime | `freebsd-x86_64`, `freebsd-aarch64`; Ports-based host builds for `freebsd-ppc64` and `freebsd-ppc64le` |
| Additional Linux Java 25 ports | Native host builds, e.g. `linux-glibc-armv7`, `linux-glibc-riscv64`, `linux-glibc-ppc64le`, `linux-glibc-s390x` |

FreeBSD and additional Linux classifiers need a matching host C/C++ toolchain, CMake, OpenSSL development headers and a JDK for the binding build. Android has a separate AAR and runs ART. iOS requires a native application runtime and packaging. NetworkM itself requires a Java 25 runtime. Neither mobile target has been qualified for NetworkM.

For a working Linux or FreeBSD Java 25 port without a predefined Gradle classifier, stage the Java API with `native/stage-binding.sh`. In `native/libdatachannel-java`, run `sh jni/build-posix.sh "$classifier" 0.24.6.0-networkm.3 Release 2` with the host's OS, libc where applicable, and CPU classifier. Start the JVM with `-Djava.library.path=/absolute/path/to/build/dockcross/<classifier>/native`. The binding also accepts an absolute library filename in `-Dlibdatachannel.native.datachannel-java.path`. Both paths allow a consumer to provide a matching native independently of the bundled classifier list.

Use `-PdataChannelNativePlatform=macos-arm64` to run the common engine conformance suite. Also set `-PwebrtcNativePlatform=macos-aarch64` for cross-engine negotiation and shutdown tests. See [native co-loading](docs/native-co-loading.md) for the binary audit and its runtime coverage.

Java 25 to 27 print a warning when the native library loads, and a future Java
release will block the load, unless native access is enabled. Pass
`--enable-native-access=ALL-UNNAMED` when webrtc-java is on the class path, or
`--enable-native-access=io.github.sendablemetatype.webrtc` when it is on the
module path.

See [RakNet configuration](transport-raknet/README.md) and
[NetherNet setup](transport-nethernet/README.md) for transport configuration.
Each module README ends with diagrams of its packet flow:
[RakNet](transport-raknet/README.md#packet-flow) and
[NetherNet](transport-nethernet/README.md#packet-flow).

The optional `nethernet-nxs` module adds NetherNet External Signaling (NXS) to
a NetherNet server: the provider client, the host side that admits NXS players
on the server's shared ICE port, and connectivity diagnostics; see
[its README](nethernet-nxs/README.md). It is on Maven Central since 2.0.0:

```kotlin
dependencies {
    implementation("io.github.sendablemetatype.netty:netty-nethernet-nxs:2.0.0")
}
```

## Compatibility

| Module | Java target | Packages |
| --- | --- | --- |
| `transport-common` | 25 | `io.github.sendablemetatype.netty` |
| `transport-raknet` | 25 | `io.github.sendablemetatype.netty` |
| `transport-nethernet` | 25 | `io.github.sendablemetatype.netty` |
| `nethernet-nxs` | 25 | `io.github.sendablemetatype.netty` |

All modules use Netty 4.2.20.Final, aligned through its BOM. Applications
that provide Netty must use compatible 4.2 modules together. RakNet depends on
`netty-codec-base` rather than the aggregate `netty-codec` artifact, so it does
not pull in unrelated codecs.

NetworkM uses its own Java packages. Consumers migrating from Network or
NetworkCompatible must update their imports and rebuild. Libraries that directly
reference transport classes, such as Cloudburst Protocol's connection module,
also need a build targeting NetworkM.

NetherNet runs its WebRTC work through an engine interface. Its libwebrtc provider
uses the data channels variant of
[EduGeyser's webrtc-java fork](https://github.com/EduGeyser/webrtc-java), whose
Java packages use the `io.github.sendablemetatype.webrtc` namespace.

## Building from source

Stage the development binding as described above, then run `./gradlew build` (or `gradlew.bat build` on Windows) with Java 17 or newer.
Gradle provisions the newest JDK, which `newestJavaVersion` in
[gradle.properties](gradle.properties) names, for compilation and tests.
Compilation uses `--release 25`. CI runs the same tests on Java 25 and on the
newest JDK; use `-PtestJavaVersion=25` to test on the minimum supported version
locally.
The `nethernet-nxs` tests run the NXS specification's Node.js verifiers and fail
without Node.js; `-PnxsNode=<path>` selects the binary, `node` on the path
otherwise.

Local builds use the development version declared in [gradle.properties](gradle.properties).
`NETWORK_PUBLISH_VERSION` overrides it when preparing a release. Forks can change
the Maven group with `-PnetworkGroup=your.group`; Java packages do not change.

## Publishing

Releases go to Maven Central only. The manual `Publish release` workflow runs
the full CI build matrix on the selected commit and publishes only if every lane
passes. It needs the Central Portal credentials and the signing key; ordinary
builds do not publish. JitPack builds snapshots of any commit.
POM project, source, issue, and CI links use GitHub Actions' `GITHUB_REPOSITORY`.
For local publication, set `-PnetworkRepository=owner/repository`. Local builds
without this setting omit repository links.
