#!/bin/bash

set -euo pipefail

for proc_dir in /proc/[0-9]*; do
    [ -r "${proc_dir}/comm" ] || continue
    if [ "$(< "${proc_dir}/comm")" = "bot" ]; then
        exit 0
    fi
done

exit 1
