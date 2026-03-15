.PHONY: proto-gen build test docker-build k8s-deploy clean

PROTO_DIRS = api-proto/events/v1 api-proto/flight/v1 api-proto/inventory/v1 api-proto/booking/v1 api-proto/payment/v1 api-proto/auth/v1

proto-gen:
	@which protoc >/dev/null || (echo "Install protoc: https://grpc.io/docs/protoc-installation/" && exit 1)
	go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
	@for dir in $(PROTO_DIRS); do \
		for f in $$dir/*.proto; do \
			if [ -f "$$f" ]; then \
				echo "Generating $$f"; \
				protoc -I. --go_out=. --go_opt=paths=source_relative --go-grpc_out=. --go-grpc_opt=paths=source_relative $$f || exit 1; \
			fi; \
		done; \
	done

build: proto-gen
	go build -o bin/api-gateway ./services/api-gateway
	go build -o bin/auth-service ./services/auth-service
	go build -o bin/flight-service ./services/flight-service
	go build -o bin/inventory-service ./services/inventory-service
	go build -o bin/booking-service ./services/booking-service
	go build -o bin/payment-service ./services/payment-service
	go build -o bin/notification-service ./services/notification-service

test:
	go test ./...

docker-build:
	docker build -t airline-booking/api-gateway:latest -f services/api-gateway/Dockerfile .
	docker build -t airline-booking/auth-service:latest -f services/auth-service/Dockerfile .
	docker build -t airline-booking/flight-service:latest -f services/flight-service/Dockerfile .
	docker build -t airline-booking/inventory-service:latest -f services/inventory-service/Dockerfile .
	docker build -t airline-booking/booking-service:latest -f services/booking-service/Dockerfile .
	docker build -t airline-booking/payment-service:latest -f services/payment-service/Dockerfile .
	docker build -t airline-booking/notification-service:latest -f services/notification-service/Dockerfile .

k8s-deploy:
	kubectl apply -f deploy/k8s/

clean:
	rm -rf bin/
	find api-proto -name "*.pb.go" -delete
