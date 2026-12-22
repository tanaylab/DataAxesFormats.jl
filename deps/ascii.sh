#!/bin/bash
set -e -o pipefail
deps/text_files.sh | python3 deps/ascii.py
