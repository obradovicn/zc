app "speed_reader"
subscriber "speed_in" { channel = "chassis/wheel_speed", validation = { range = true } }  -- an unknown health is rejected
