app "mode_reader"
subscriber "mode_changes" { channel = "vehicle/drive_mode", delivery = "queue", backlog = 3 }  -- every change, in order
