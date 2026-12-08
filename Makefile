VENV := .venv
PY   := $(VENV)/bin/python
PIP  := $(VENV)/bin/pip
CLUSTER := n1=127.0.0.1:50051,n2=127.0.0.1:50052,n3=127.0.0.1:50053

.PHONY: install proto test bench failover cluster stop clean status

install:
	python3 -m venv $(VENV)
	$(PIP) install -q -r requirements.txt

proto:
	$(PY) -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. raftkv/raft.proto

test:
	$(VENV)/bin/pytest -q tests

bench:
	$(PY) -m raftkv.bench throughput --duration 5 --concurrency 32

failover:
	$(PY) -m raftkv.bench failover

cluster: stop
	@mkdir -p data logs
	@for n in n1 n2 n3; do \
		$(PY) -m raftkv.node --id $$n --cluster $(CLUSTER) --data data > logs/$$n.log 2>&1 & \
		echo "started $$n"; \
	done

status:
	$(PY) -m raftkv.client --cluster $(CLUSTER) status

stop:
	@pkill -f "raftkv.node --id" 2>/dev/null || true

clean: stop
	rm -rf data logs .pytest_cache **/__pycache__
