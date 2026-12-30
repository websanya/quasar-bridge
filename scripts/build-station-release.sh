#!/bin/sh
set -eu
LC_ALL=C
export LC_ALL
unset CDPATH

VERSION="${VERSION:-0.9.0-station}"

case "${VERSION}" in
    *[!A-Za-z0-9._-]*)
        printf 'ERROR: VERSION contains unsafe characters\n' >&2
        exit 1
        ;;
esac

case "${VERSION}" in
    *-station) ;;
    *)
        printf 'ERROR: VERSION must end with -station\n' >&2
        exit 1
        ;;
esac

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "${ROOT}"

OUT_DIR="dist"
OUT_BIN="${OUT_DIR}/quasar-bridge-${VERSION}-linux-arm64"
mkdir -p "${OUT_DIR}"

printf 'Building %s...\n' "${OUT_BIN}"

CGO_ENABLED=0 GOOS=linux GOARCH=arm64 go build \
    -trimpath \
    -buildvcs=false \
    -ldflags="-s -w -X github.com/skrashevich/quasar-bridge/internal/update.Version=${VERSION}" \
    -o "${OUT_BIN}" \
    ./cmd/quasar-bridge

if [ "${BUILD_SPOTTERS:-0}" = "1" ]; then
    rm -f "${OUT_DIR}/midi-stop-0.6.0" "${OUT_DIR}/plum-stop-0.7.0"
    if [ ! -f "contrib/midi-stop-spotter/main.c" ]; then
        printf 'ERROR: contrib/midi-stop-spotter/main.c not found\n' >&2
        exit 1
    fi
    if ! command -v aarch64-linux-gnu-gcc >/dev/null 2>&1; then
        printf 'ERROR: aarch64-linux-gnu-gcc not found\n' >&2
        exit 1
    fi
    if ! command -v arm-linux-gnueabihf-gcc >/dev/null 2>&1; then
        printf 'ERROR: arm-linux-gnueabihf-gcc not found\n' >&2
        exit 1
    fi
    printf 'Building spotters...\n'
    aarch64-linux-gnu-gcc -O2 -Wl,--wrap=__libc_start_main -Wl,--no-as-needed -o "${OUT_DIR}/midi-stop-0.6.0" contrib/midi-stop-spotter/main.c -l:libdl.so.2
    arm-linux-gnueabihf-gcc -DSTATION_PLUM -O2 -Wl,--wrap=__libc_start_main -Wl,--no-as-needed -o "${OUT_DIR}/plum-stop-0.7.0" contrib/midi-stop-spotter/main.c -l:libdl.so.2
fi

printf 'Generating SHA256SUMS...\n'
OUT_FILE="quasar-bridge-${VERSION}-linux-arm64"
SUM_TARGETS="${OUT_FILE}"
if [ "${BUILD_SPOTTERS:-0}" = "1" ]; then
    [ -f "${OUT_DIR}/midi-stop-0.6.0" ] && SUM_TARGETS="${SUM_TARGETS} midi-stop-0.6.0"
    [ -f "${OUT_DIR}/plum-stop-0.7.0" ] && SUM_TARGETS="${SUM_TARGETS} plum-stop-0.7.0"
fi
rm -f "${OUT_DIR}/SHA256SUMS"
# shellcheck disable=SC2086
if command -v sha256sum >/dev/null 2>&1; then
    (cd "${OUT_DIR}" && sha256sum -- ${SUM_TARGETS}) > "${OUT_DIR}/SHA256SUMS"
elif command -v shasum >/dev/null 2>&1; then
    (cd "${OUT_DIR}" && shasum -a 256 -- ${SUM_TARGETS}) > "${OUT_DIR}/SHA256SUMS"
else
    printf 'ERROR: neither sha256sum nor shasum found\n' >&2
    exit 1
fi

printf 'Done.\n'
