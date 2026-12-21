.PHONY: contracts contracts-check flamegraph flamegraph-search flamegraph-db flamegraph-host

contracts:
	cargo run --locked --bin ocg-rs-ts

contracts-check:
	cargo run --locked --bin ocg-rs-ts -- --check

flamegraph: flamegraph-search flamegraph-db flamegraph-host

flamegraph-search:
	python3 benchmark/flamegraph.py search --files 1000 --clients 1 --trials 3 --warmup 1 --iterations 60

flamegraph-db:
	python3 benchmark/flamegraph.py concurrent

flamegraph-host:
	python3 benchmark/flamegraph.py throughput --mode reference --jobs 32 --clients 4 --trials 1 --warmup 1
