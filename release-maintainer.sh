#!/bin/bash
set -exuo pipefail

cargo release patch --no-publish --execute
