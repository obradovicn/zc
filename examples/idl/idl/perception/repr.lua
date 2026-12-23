-- idl/perception/repr.lua · owner: platform performance team
-- PointCloud in shared memory, laid out for the code that reads it. Every choice is checked against
-- the model. Without this file a PointCloud would still have its plain C layout, as LidarStatus has.
namespace "perception"

repr "PointCloud.columns" {                                   -- structure of arrays
  fields = {
    stamp   = u64,                                            -- ns since the vehicle clock's epoch
    frame   = inline_text(32),
    points  = columns {                                       -- a column per field of a point
      capacity = 128 * 1024,
      order    = { "position.x", "position.y", "position.z", "intensity", "ring", "valid" },
      fields   = {
        position  = { x = f32, y = f32, z = f32 },
        intensity = unorm16,                                  -- step 1.5e-5 meets the precision 1e-4
        ring      = u8,
        valid     = bit,                                      -- one bit per point
      },
    },
    blocked = sorted_columns { capacity = 128, key = u8, value = unorm16 },
    quality = f32 { absent = "nan" },                         -- NaN stands for "no value"
  },
  hot    = { "stamp", "points", "quality" },                  -- the first cache line
  cold   = { "blocked", "frame" },                            -- from the second line on
}
