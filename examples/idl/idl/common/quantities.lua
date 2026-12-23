-- idl/common/quantities.lua · owner: platform team
-- Kinds that many models share: a unit or a limit is decided once, here.
namespace "common"

return {
  Timestamp   = time    { resolution = "1ns", clock = "vehicle" },
  Length      = real    { unit = "m",    range = {-300, 300}, precision = 1e-3 },
  Speed       = real    { unit = "m/s",  range = {-100, 100}, precision = 0.01 },
  Temperature = real    { unit = "degC", range = {-40, 125},  precision = 0.1 },
  Ratio       = real    {                range = {0, 1},      precision = 1e-3 },
  Counter     = integer { range = {0, 0xFFFFFFFF} },
}
