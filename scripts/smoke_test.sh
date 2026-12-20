#!/usr/bin/env bash
# smoke_test.sh — curl каждого бэкенда канала: ответ должен содержать #EXTM3U и #EXTINF
# (или живой непрерывный MPEG-TS). Печатает таблицу «канал / бэкенд / статус / латентность».
#
#   ./scripts/smoke_test.sh                         # «Матч! Премьер»
#   ./scripts/smoke_test.sh 'Матч|Первый'           # регэксп по имени канала
#   ./scripts/smoke_test.sh . http://127.0.0.1:9191/merged.m3u
set -uo pipefail
export LC_ALL=C.UTF-8
SEP=$'\x1f'

DEFAULT_PATTERN='Матч.{0,3}Премьер|Match.{0,3}Premier'
PATTERN="${1:-$DEFAULT_PATTERN}"
DEFAULT_SRC="http://127.0.0.1:9191/merged.m3u"
[[ -f /data/out/merged.m3u ]] && DEFAULT_SRC="/data/out/merged.m3u"
SRC="${2:-$DEFAULT_SRC}"
PARALLEL="${PARALLEL:-16}"
TIMEOUT="${TIMEOUT:-8}"
DEFAULT_UA="${DEFAULT_UA:-VLC/3.0.21 LibVLC/3.0.21}"

if [[ "$SRC" =~ ^https?:// ]]; then
  PL="$(curl -fsS -m 30 "$SRC")" || { echo "не скачать $SRC" >&2; exit 2; }
else
  PL="$(cat "$SRC")" || exit 2
fi

rows="$(printf '%s\n' "$PL" | awk -v S="$SEP" '
  /^#EXTINF/ { name=$0; sub(/^[^,]*,/, "", name); src=""; ua=""; ref="";
               if (match($0, /x-src="[^"]*"/)) src=substr($0, RSTART+7, RLENGTH-8); next }
  /^#EXTVLCOPT:http-user-agent=/ { ua=substr($0, 28); next }
  /^#EXTVLCOPT:http-referrer=/   { ref=substr($0, 26); next }
  /^#/ || /^[[:space:]]*$/ { next }
  { gsub(/\r/, ""); print name S src S ua S ref S $0 }' | grep -E -- "^[^$SEP]*($PATTERN)" )"

if [[ -z "$rows" ]]; then
  echo "каналов по шаблону «$PATTERN» не найдено" >&2
  exit 1
fi

check() {
  IFS="$SEP" read -r name src ua ref url <<<"$1"
  ua="${ua:-$DEFAULT_UA}"
  args=(-sS -L -m "$TIMEOUT" -A "$ua" -o /tmp/smoke.$$.$RANDOM -w '%{http_code} %{time_starttransfer}')
  [[ -n "$ref" ]] && args+=(-e "$ref")
  out="$(curl "${args[@]}" "$url" 2>/dev/null)"; rc=$?
  body_file="${args[7]}"
  code="${out%% *}"; t="${out##* }"
  status="FAIL"
  if [[ $rc -eq 0 && "$code" =~ ^2 ]]; then
    if grep -q '#EXT-X-STREAM-INF' "$body_file" 2>/dev/null; then
      v="$(grep -v '^#' "$body_file" | grep -m1 -v '^[[:space:]]*$' | tr -d '\r')"
      case "$v" in http*) ;; /*) v="$(sed -E 's#^(https?://[^/]+).*#\1#' <<<"$url")$v" ;; *) v="${url%/*}/$v" ;; esac
      curl -sS -L -m "$TIMEOUT" -A "$ua" ${ref:+-e "$ref"} -o "$body_file" "$v" 2>/dev/null
    fi
    if grep -q '^#EXTM3U' "$body_file" 2>/dev/null && grep -q '^#EXTINF' "$body_file" 2>/dev/null; then
      status="OK"
    else
      status="NO-EXTINF"
    fi
  elif [[ $rc -eq 28 && "$code" =~ ^2 && $(wc -c <"$body_file" 2>/dev/null || echo 0) -ge 188 ]]; then
    status="OK-TS"
  elif [[ $rc -eq 28 ]]; then
    status="TIMEOUT"
  else
    status="HTTP ${code:-000}"
  fi
  rm -f "$body_file"
  ms="$(awk -v t="$t" 'BEGIN{printf "%d", t*1000}')"
  short="$url"; (( ${#short} > 70 )) && short="${short:0:67}..."
  printf '%s\t%s\t%s\t%s\n' "$name" "[$src] $short" "$status" "$ms"
}
export -f check
export TIMEOUT DEFAULT_UA SEP

result="$(printf '%s\n' "$rows" | tr '\n' '\0' | xargs -0 -P "$PARALLEL" -I{} bash -c 'check "$@"' _ {})"

pad() { local s="${1:0:$2}"; printf '%s%*s' "$s" $(( $2 - ${#s} )) ''; }
echo "$(pad "КАНАЛ" 28) | $(pad "БЭКЕНД" 80) | $(pad "СТАТУС" 10) | ЛАТЕНТНОСТЬ"
printf '%.0s-' {1..135}; echo
printf '%s\n' "$result" | sort -t$'\t' -k1,1 -k3,3r -k4,4n | while IFS=$'\t' read -r n b s ms; do
  echo "$(pad "$n" 28) | $(pad "$b" 80) | $(pad "$s" 10) | $ms ms"
done
ok="$(printf '%s\n' "$result" | awk -F'\t' '$3 ~ /^OK/' | wc -l | tr -d ' ')"
total="$(printf '%s\n' "$result" | wc -l | tr -d ' ')"
echo
echo "Итого: живых $ok из $total"
[[ "$ok" -gt 0 ]]
