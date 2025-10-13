-include .env
export

compile: src/prj3.c src/config/config.c src/logger/logger.c src/peers/peers.c src/utils/utils.c src/heartbeat/heartbeat.c src/view/view.c src/membership/membership.c src/leadership/leadership.c src/health/health.c
	gcc -o bin/prj3 src/prj3.c src/config/config.c src/logger/logger.c src/peers/peers.c src/utils/utils.c src/heartbeat/heartbeat.c src/view/view.c src/membership/membership.c src/leadership/leadership.c src/health/health.c -I.

dev: compile
	bin/prj3

execute: bin/prj3
	bin/prj3
