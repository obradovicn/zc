-- deploy/vehicle.lua · owner: system integration
-- The channels and processes of every variant, built by one function; a variant file states only what differs.
return function(v)
  return deploy(v.name) {
    channel "lidar_driver/front/points" { model = "PointCloud", repr = "columns", transport = "shm",
                                          slots = 4 },        -- 3 subscribers, and room for one more
    channel "lidar_driver/front/status" { model = "LidarStatus", transport = "shm", history = 1 },
    channel "chassis_gateway/wheels/speeds"        { model = "WheelSpeeds", transport = "shm", crc = true },
    channel "someip:chassis_gateway/wheels/speeds" { model = "WheelSpeeds", repr = "someip", transport = "someip" },
    process "chassis_gateway" { integrity = "B",  uid = 1101 },
    process "lidar_driver"    { integrity = "QM", uid = 1201 },
    process "ground_filter"   { integrity = "B",  uid = 1202 },
    process "object_tracker"  { integrity = v.tracker, uid = 1203 },
    process "recorder"        { integrity = "QM", uid = 1204 },
  }
end
