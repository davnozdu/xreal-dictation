#!/bin/sh
# make.sh VERSION XREALDICT MODELDIR OUT.tar.gz - пакет dictation для xreal-installer.
set -eu
S=$(mktemp -d); P=$S/root; HERE=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$P/pkg" "$P/opt/bin" "$P/opt/var/asr"
echo dictation > "$P/pkg/ID"; echo "$1" > "$P/pkg/VERSION"
echo opt/var/dictation.conf > "$P/pkg/conffiles"
install -m 755 "$2" "$P/opt/bin/xrealdict"
install -m 644 "$3/en-ru-uk.tzf" "$P/opt/var/asr/en-ru-uk.tzf"
install -m 644 "$3/silero_vad.onnx" "$P/opt/var/asr/vad.onnx"
install -m 644 "$3/tinypar.tpar" "$P/opt/var/asr/tinypar.tpar"
install -m 644 "$HERE/dictation.conf" "$P/opt/var/dictation.conf"
( cd "$P" && tar czf "$4" --owner=0 --group=0 pkg opt ); rm -rf "$S"
