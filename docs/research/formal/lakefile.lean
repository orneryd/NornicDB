import Lake
open Lake DSL

package nornicProofs

require mathlib from git
  "https://github.com/leanprover-community/mathlib4.git" @ "v4.23.0"

@[default_target]
lean_lib NornicProofs
