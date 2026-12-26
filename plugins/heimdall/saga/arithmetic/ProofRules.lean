import Lean

open Lean Elab Command

set_option warningAsError true

-- Each emitted target is the next tactic from the very theorem Lean just checked.
elab "proof_rule " split:str name:ident " : " goal:term " => " step:tacticSeq : command => do
  elabCommand (← `(theorem $name : $goal := by $step))
  let some goalText := goal.raw.reprint
    | throwErrorAt goal "cannot print training goal"
  let some tacticText := step.raw.reprint
    | throwErrorAt step "cannot print checked proof step"
  let row := Json.mkObj [
    ("split", toJson split.getString),
    ("rule", toJson name.getId.toString),
    ("goal", toJson goalText.trim),
    ("tactic", toJson tacticText.trim)
  ]
  liftIO (IO.println row.compress)

proof_rule "train" add_zero_right : ∀ a : Int, a + 0 = a => exact Int.add_zero
proof_rule "train" mul_one_right : ∀ a : Int, a * 1 = a => exact Int.mul_one
proof_rule "train" add_reassociate : ∀ a b c : Int, (a + b) + c = a + (b + c) => exact Int.add_assoc
proof_rule "train" mul_distribute : ∀ a b c : Int, a * (b + c) = a * b + a * c => exact Int.mul_add
proof_rule "train" subtract_self : ∀ a : Int, a - a = 0 => exact Int.sub_self
proof_rule "holdout" add_cancel_right : ∀ a b : Int, (a + b) - b = a => exact Int.add_sub_cancel
proof_rule "holdout" double_negation : ∀ a : Int, -(-a) = a => exact Int.neg_neg
