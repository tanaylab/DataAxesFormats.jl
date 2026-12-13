#!/bin/bash
set -e -o pipefail
python3 deps/ascii.py `git ls-files 'src/*.jl' 'src/*.md' 'test/*.jl' 'test/*.md' 'docs/src/*.jl' 'docs/src/*.md'`
