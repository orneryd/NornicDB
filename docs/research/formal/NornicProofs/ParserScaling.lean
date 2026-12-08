import Lean.Elab.Tactic.Omega

namespace NornicProofs.ParserScaling

inductive ScanByte where
  | other
  | plus

def inspect : List ScanByte → Nat
  | [] => 0
  | .plus :: bytes => 4 + inspect bytes
  | .other :: bytes => 1 + inspect bytes

theorem inspect_append (xs ys : List ScanByte) :
    inspect (xs ++ ys) = inspect xs + inspect ys := by
  induction xs with
  | nil => simp [inspect]
  | cons byte xs ih =>
      cases byte <;> simp [inspect, ih, Nat.add_assoc]

theorem inspect_plain (n : Nat) :
    inspect (List.replicate n .other) = n := by
  induction n with
  | zero => rfl
  | succ n ih => simp [List.replicate_succ, inspect, ih, Nat.add_comm]

def suffixInput : List Nat → List ScanByte
  | [] => []
  | width :: widths =>
      [.other, .plus, .other] ++ List.replicate width .other ++ suffixInput widths

/-- An arithmetic-chain suffix contains ` + ` and a decimal term. The input
    records the actual byte width of each term, including multi-digit terms. -/
def suffixBytes : List Nat → Nat
  | [] => 0
  | width :: widths => 3 + width + suffixBytes widths

/-- Count visits by the outer delimiter loop and charge up to three extra
    byte inspections per plus for the space lookahead and star check. -/
def suffixInspections : List Nat → Nat
  | [] => 0
  | width :: widths => 3 + width + 3 + suffixInspections widths

theorem suffix_input_length (widths : List Nat) :
    (suffixInput widths).length = suffixBytes widths := by
  induction widths with
  | nil => rfl
  | cons width widths ih => simp [suffixInput, suffixBytes, ih] <;> omega

theorem suffix_model_executes (widths : List Nat) :
    inspect (suffixInput widths) = suffixInspections widths := by
  induction widths with
  | nil => rfl
  | cons width widths ih =>
      simp [suffixInput, suffixInspections, inspect_append, inspect_plain, inspect, ih]
      omega

theorem suffix_cost_exact (widths : List Nat) :
    suffixInspections widths = suffixBytes widths + 3 * widths.length := by
  induction widths with
  | nil => rfl
  | cons width widths ih =>
      simp only [suffixInspections, suffixBytes, List.length_cons, ih]
      omega

theorem separator_bytes_le (widths : List Nat) :
    3 * widths.length ≤ suffixBytes widths := by
  induction widths with
  | nil => simp [suffixBytes]
  | cons width widths ih =>
      simp only [suffixBytes, List.length_cons]
      omega

/-- One inspection per prefix/first-term byte, plus the bounded suffix cost.
    This covers the modeled scan on the generated family, including decimal
    terms of varying width. -/
theorem arith_chain_delimiter_linear_bound (firstWidth : Nat) (widths : List Nat) :
    7 + firstWidth + suffixInspections widths ≤
      2 * (7 + firstWidth + suffixBytes widths) := by
  rw [suffix_cost_exact]
  have separators := separator_bytes_le widths
  omega

def arithChainInput (firstWidth : Nat) (widths : List Nat) : List ScanByte :=
  List.replicate (7 + firstWidth) .other ++ suffixInput widths

theorem arith_chain_input_scan_bound (firstWidth : Nat) (widths : List Nat) :
    inspect (arithChainInput firstWidth widths) ≤
      2 * (arithChainInput firstWidth widths).length := by
  simpa [arithChainInput, inspect_append, inspect_plain, suffix_model_executes,
    suffix_input_length] using arith_chain_delimiter_linear_bound firstWidth widths

end NornicProofs.ParserScaling
