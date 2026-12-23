-- apps/chassis_gateway/io.lua · owner: chassis team
app "chassis_gateway"

publisher "wheel_writer" {                                    -- this ECU in shared memory, others over SOME/IP
  channel = { "chassis_gateway/wheels/speeds", "someip:chassis_gateway/wheels/speeds" },
  rate    = "100Hz",
}
