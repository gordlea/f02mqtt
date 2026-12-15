#!/usr/bin/env bash
export RUST_LOG=$(echo $RUST_LOG | xargs)
exec f02mqtt
