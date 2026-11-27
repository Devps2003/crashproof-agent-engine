.PHONY: test demo chaos-worker chaos-payment chaos-zombie
COUNT ?= 10000

test:
	python3 -m unittest discover -s tests -v

demo:
	python3 experiments/run.py worker --count 20 --output results/demo.json

chaos-worker:
	python3 experiments/run.py worker --count $(COUNT) --output results/worker.json

chaos-payment:
	python3 experiments/run.py payment --output results/payment.json

chaos-zombie:
	python3 experiments/run.py zombie --output results/zombie.json

up:
	docker compose up -d --build --scale worker=4

down:
	docker compose down

observe:
	docker compose --profile observability up -d --build --scale worker=4

bench-http:
	python3 experiments/http_load.py --count $(COUNT) --concurrency 20 --timeout 600

up-distributed:
	docker compose -f compose.distributed.yml up -d --build --scale worker=4

down-distributed:
	docker compose -f compose.distributed.yml down

observe-distributed:
	docker compose -f compose.distributed.yml --profile observability up -d --build --scale worker=4

bench-sustained:
	python3 benchmarks/sustained.py --rate 12 --duration 900

bench-soak:
	python3 benchmarks/sustained.py --rate 12 --duration 86400 --drain-timeout 3600
