# This control is dedicated to Bluetooth input. Never touch the shared output.
set -eu
PATH=/usr/bin:/bin
export PATH
active(){
    for pid in $(pidof bluealsa-aplay || :); do
        tr '\000' ' ' <"/proc/$pid/cmdline" | grep -q -- ' -D bluetooth ' || continue
        for fd in /proc/"$pid"/fd/*; do
            [ "$(readlink "$fd" 2>/dev/null)" = /dev/snd/pcmC0D0p ] && return 0
        done
    done
    return 1
}
volume(){
    amixer -c 0 cget "$ctl" | awk '/^ *: values=[0-9]+,[0-9]+$/ {sub(/^.*=/,""); print}'
}
lower(){
    if [ "$1" -gt 60 ]; then echo "$(($1-60))"; elif [ "$1" -gt 0 ]; then echo 1; else echo 0; fi
}
restore(){
    for attempt in 1 2 3; do
        now=$(volume)
        if [ -n "$now" ]; then
            l=${now%,*} r=${now#*,}
            [ "$l" != "${low%,*}" ] || l=${original%,*}
            [ "$r" != "${low#*,}" ] || r=${original#*,}
            [ "$l,$r" != "$now" ] || return 0
            amixer -q -c 0 cset "$ctl" "$l,$r" && return 0
        fi
        sleep 1
    done
    return 1
}
active || exit 0
exec 9>/run/quasar-bt-duck.lock
flock -x 9
ctl="name=Bluetooth Master Playback Volume"
original=$(volume)
left=${original%,*} right=${original#*,}
[ "$left" -ge 0 ] && [ "$left" -le 255 ] && [ "$right" -ge 0 ] && [ "$right" -le 255 ] || exit 1
low="$(lower "$left"),$(lower "$right")"
[ "$low" != "$original" ] && [ "$(volume)" = "$original" ] && active || exit 0
trap restore EXIT
trap 'exit 1' INT TERM HUP
amixer -q -c 0 cset "$ctl" "$low"
# EOF on bridge exit also releases the lease. Independent hard deadline.
read -r -t 90 unused || :
