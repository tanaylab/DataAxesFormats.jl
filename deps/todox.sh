#!/bin/bash
set -e -o pipefail
if git grep -i -n todo""x -- . ':(exclude)docs/v*' ':(exclude)deps/tools_version'
then
    exit 1
else
    true
fi
