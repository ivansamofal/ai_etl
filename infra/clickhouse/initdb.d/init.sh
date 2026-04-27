#!/bin/bash
clickhouse-client --multiquery < /docker-entrypoint-initdb.d/init.sql
