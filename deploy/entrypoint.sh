#!/bin/sh
# Entry point of the image: what to run, then that program's own options.
#
#   node --node node-1           a node, listening on every interface
#   device --device alice        a device; the others reach it by this
#                                container's host name
#   <any other command>          run as it is, e.g.
#                                python -m source.composition.cli --device alice
#
# The options given after the role win over the ones put here: the last
# --bind or --advertise is the one used.
set -eu

case "${1:-}" in
    node)
        shift
        exec python -m source.composition.node_main --bind 0.0.0.0 "$@"
        ;;
    device)
        shift
        exec python -m source.composition.device_main \
            --bind 0.0.0.0 --advertise "$(uname -n)" "$@"
        ;;
    "" | -h | --help)
        sed -n '2,11s/^# \{0,1\}//p' "$0"
        ;;
    *)
        exec "$@"
        ;;
esac
