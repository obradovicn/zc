transport "shm"    { kind = "zec_direct" }
transport "logger" { kind = "grpc", to = "logger.vehicle:50051" }  -- the data logger: a placeholder
