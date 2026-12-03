#!/bin/sh
# Publish the pinned binding to Maven Local for NetworkM development builds.
# Run git submodule update --init --recursive first. With no argument, stage just the Java API.
set -eu
cd "$(dirname "$0")/libdatachannel-java"
classifier=${1-}
version=$(sed -n 's/^libdatachannel = "\([^"]*\)"$/\1/p' ../../gradle/libs.versions.toml)
test -n "$version"
set -- ":publishMavenPublicationToMavenLocal" "-Plibdatachannel.development-version=$version" \
    "-Plibdatachannel.targets=$classifier" -Plibdatachannel.include-example=false -Plibdatachannel.unsigned-local-build
if [ -n "$classifier" ]; then
    set -- "$@" ":libdatachannel-java-arch-detect:publishMavenPublicationToMavenLocal"
    case "$classifier" in
        macos-*)
            case "$(uname -s)-$(uname -m)" in
                Darwin-arm64) host=macos-arm64 ;;
                Darwin-x86_64) host=macos-x86_64 ;;
                *) echo "Build $classifier on a matching macOS host" >&2; exit 1 ;;
            esac
            test "$host" = "$classifier" || exit 1
            ./gradlew :compileJava -Plibdatachannel.include-example=false "-Plibdatachannel.targets=$classifier"
            output="build/dockcross/$classifier/native"
            cmake -S jni -B "$output" -DCMAKE_BUILD_TYPE=Release -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
                "-DPROJECT_VERSION=$version" -DOPENSSL_USE_STATIC_LIBS=TRUE
            cmake --build "$output" --target datachannel-java --parallel
            set -- "$@" "-Plibdatachannel.$classifier.prebuilt-path=$output/libdatachannel-java.dylib"
            ;;
    esac
fi
exec ./gradlew "$@"
