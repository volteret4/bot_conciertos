#!/usr/bin/env bash
# ¿Responden desde esta conexión las webs de conciertos descartadas?
# Una petición normal por web, identificándose como el bot. Uso: probar_fuentes.sh [dominio...]
UA='bot_conciertos/1.0 (+https://github.com/volteret4/bot_conciertos)'
[ $# -gt 0 ] || set -- www.bandsintown.com www.songkick.com www.last.fm www.laganzua.net dice.fm www.nvivo.es www.seetickets.com shotgun.live

probar() {
    local code
    code=$(curl -sL -m 15 -A "$UA" -o /dev/null -w '%{http_code}' "https://$1/")
    case $code in
        200) msg='responde' ;;
        401|403|429) msg='bloquea o limita' ;;
        000) msg='sin conexión' ;;
        *) msg='otro resultado' ;;
    esac
    printf '%-24s %s  %s\n' "$1" "$code" "$msg"
}
for d in "$@"; do probar "$d" & done
wait
