-- Checks the height of every point of a cloud: it reads two fields, and nothing else.
app "cloud_checker"
subscriber "heights" { channel = "perception/lidar/points", read = { "stamp", "points[].z" },
                       validation = { range = true } }
