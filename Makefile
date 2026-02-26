# The variable defines the path to the docker-compose file to keep the code concise.
DOCKER_FILE=infrastructure/docker/docker-compose.yml

.PHONY: setup up down run-gen check-ram clean

# 1. Set up the virtual environment and libraries (Run it the first time or when modifying pyproject.toml)
setup:
	poetry install

# 2. Start up your Docker infrastructure (Redpanda, ClickHouse)
up:
	docker compose -f $(DOCKER_FILE) up -d
	@echo "🚀 Hạ tầng đang khởi động..."

# 3. Turn off Docker infrastructure
down:
	docker compose -f $(DOCKER_FILE) down

# 4. Run the Clickstream data generation script.
run-gen:
	poetry run python data_generator/main.py

# 5. Check the RAM that containers are occupying (Resource Monitoring Principle)
check-ram:
	docker stats --no-stream

# 6. Clean up completely (Delete all data stored in the volume)
clean:
	docker compose -f $(DOCKER_FILE) down -v

# 7. Chạy Dataflow xử lý luồng bằng Bytewax
run-flow:
	poetry run python -m bytewax.run stream_processing.flow