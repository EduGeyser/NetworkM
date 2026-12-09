# Loading both NetherNet native engines

## What keeps the engines independent

The libwebrtc and libdatachannel JNI bindings have distinct library names and
Java packages. The JVM resolves `JNI_OnLoad` and `JNI_OnUnload` through
each loaded library's handle. The adapters pass SDP, ICE candidates and
payload bytes across the Java engine interface. Native pointers, DTLS
credentials and buffers stay with the library that created them. Use that
library to free its objects. Consumers using the Foreign Function & Memory API
need the owning library's handle and its exact ABI for native calls.

Libwebrtc bundles BoringSSL and dcSCTP. Libdatachannel uses OpenSSL, libjuice
and usrsctp. The libdatachannel binding build limits exports on ELF and Mach-O
to the JNI bridge to reduce the chance of those native dependencies colliding.
Check whether a build includes a dependency or resolves it from the host, since
updating the host library or changing the linker can affect co-loading.

## What engines share

Each engine closes its own peers, listeners and monitors. Keep the binding's
process-wide SCTP settings and native log threshold as configured by the host.
The native library's `JNI_OnUnload` handles runtime cleanup. Verify plugin
classloader unload separately if the host supports hot reload.

The engines also share file descriptors, CPU, address space and UDP port
ownership. Binding independent listeners to the same UDP address and port
can fail. On musl, the libdatachannel binding can raise the default pthread
stack size at initialization, affecting threads created later in the process.

## Rechecking a build

Repeat these checks for each target after changing a native dependency, linker
setting or TLS runtime:

1. Inspect dependencies and exported symbols in both binaries. Use `readelf`
   for ELF, `otool` and `nm` for Mach-O, or `dumpbin` or `llvm-readobj`
   for PE. Check shared exports, host library dependencies and weak allocator
   hooks that the host might override.
2. Load both engines in fresh JVMs, once in each order. Exercise negotiation,
   bidirectional data exchange and shutdown with the actual runtime artifacts.
3. Run the NetworkM suite with both native classifiers as described in
   [Choosing an engine](../README.md#choosing-an-engine). It exchanges reliable
   and unreliable messages with each engine acting as offerer, then checks
   that the surviving engine still works after the other closes.

See the [OpenJDK native library loader](https://github.com/openjdk/jdk/blob/master/src/java.base/share/classes/jdk/internal/loader/NativeLibraries.java)
for the JVM library lifecycle.
