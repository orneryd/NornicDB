import Lean.Elab.Tactic.Omega

namespace NornicProofs.ParserComparison

/-- Source-level model of a left-to-right additive AST fold. -/
inductive Tree where
  | literal (value : Nat)
  | add (left right : Tree)

def appendTerms : Tree → List Nat → Tree
  | acc, [] => acc
  | acc, term :: rest => appendTerms (.add acc (.literal term)) rest

def addNodes : Tree → Nat
  | .literal _ => 0
  | .add left right => addNodes left + addNodes right + 1

def operands : Tree → List Nat
  | .literal n => [n]
  | .add left right => operands left ++ operands right

theorem fold_add_nodes (acc : Tree) (terms : List Nat) :
    addNodes (appendTerms acc terms) = addNodes acc + terms.length := by
  induction terms generalizing acc with
  | nil => simp [appendTerms]
  | cons term rest ih =>
      simp only [appendTerms, ih, addNodes, List.length_cons]
      omega

theorem fold_preserves_operand_order (acc : Tree) (terms : List Nat) :
    operands (appendTerms acc terms) = operands acc ++ terms := by
  induction terms generalizing acc with
  | nil => simp [appendTerms]
  | cons term rest ih =>
      simp [appendTerms, ih, operands, List.append_assoc]

/-- Counts the complete child scans performed by the LadybugDB v0.23.1
    additive transform's loop condition. The condition runs once per operand
    and once more at loop exit. Each getter rebuilds the rule-context vector. -/
def conditionInspections (children : Nat) : Nat → Nat
  | 0 => children
  | n + 1 => children + conditionInspections children n

theorem condition_inspections_exact (children operands : Nat) :
    conditionInspections children operands = (operands + 1) * children := by
  induction operands with
  | zero => simp [conditionInspections]
  | succ n ih =>
      simp only [conditionInspections, ih, Nat.add_mul, Nat.one_mul]
      omega

/-- Every operand occupies a child slot. This lower bound counts the loop
    condition alone, before indexed getters and accumulated raw names. -/
theorem ladybug_additive_condition_quadratic {children operands : Nat}
    (h : operands ≤ children) :
    operands * operands ≤ conditionInspections children operands := by
  rw [condition_inspections_exact]
  exact Nat.mul_le_mul (Nat.le_succ operands) h

/-- Materializing the operand vector once and then accessing its entries by
    index costs one context scan and one indexed access per operand. -/
theorem cached_operand_vector_linear {children operandCount : Nat}
    (h : operandCount ≤ children) : children + operandCount ≤ 2 * children := by
  omega

end NornicProofs.ParserComparison
