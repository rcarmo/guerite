#!/bin/sh
set -eu

native=/usr/local/bin/guerite-native
baked=@GUERITE_IMAGE_READY@

if [ "$baked" != "1" ]; then
    if [ "$#" -ne 0 ] && [ "$1" != "--check" ]; then
        echo "guerite Rust image candidate is not baked ready; only --check is allowed" >&2
        exit 64
    fi
    exec "$native" --check
fi

exec "$native" "$@"
