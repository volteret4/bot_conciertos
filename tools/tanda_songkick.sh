#!/usr/bin/env bash
# Deja en el móvil (por adb) solo una tanda de audios mudos para Songkick.
# Uso: tanda_songkick.sh <carpeta de tandas> N   |   tanda_songkick.sh <carpeta de tandas> fin
set -eu
cd "${1:?falta la carpeta de tandas}"; shift
DEST=/sdcard/Music/songkick_tanda
indexados() { adb shell "content query --uri content://media/external/audio/media --projection _id --where \"album='Songkick'\"" | grep -c '^Row' || true; }
reindexar() { adb shell "content call --uri content://media --method scan_volume --arg external_primary" >/dev/null; }

adb shell "rm -rf $DEST"
if [ "${1:?falta el número de tanda}" = fin ]; then reindexar; echo "Tanda quitada del móvil"; exit; fi
dir=$(printf '%02d' "$((10#$1))")
[ -d "$dir" ] || { echo "No existe la tanda $dir"; exit 1; }
adb push "$dir" "$DEST" >/dev/null
reindexar
total=$(ls "$dir" | wc -l)
for _ in $(seq 20); do n=$(indexados); [ "$n" -eq "$total" ] && break; sleep 1; done
echo "Tanda $dir: $total audios copiados, $n visibles para Songkick. Importa ahora en la app."
