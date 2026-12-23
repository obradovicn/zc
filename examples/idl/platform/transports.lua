-- platform/transports.lua · owner: platform team
-- How channels are carried. A channel names one of these; the kind decides which representations it carries.
-- zidl generates code for zec_direct; grpc, someip and udp are placeholders: checked, not generated yet.
transport "shm"        { kind = "zec_direct" }                -- zero copy: plain C or a representation of the model
transport "shm_sealed" { kind = "zec_direct", seal = true }   -- and a published buffer is read-only for its publisher
transport "logger"     { kind = "grpc", to = "logger.vehicle:50051" }  -- the data logger: protobuf
transport "someip"     { kind = "someip" }                    -- other ECUs: SOME/IP
