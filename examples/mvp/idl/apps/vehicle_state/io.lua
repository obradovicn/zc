app "vehicle_state"
publisher "speed_out" { channel = "chassis/wheel_speed" }
publisher "mode_out"  { channel = { "vehicle/drive_mode", "log:vehicle/drive_mode" } }  -- one write, two channels
