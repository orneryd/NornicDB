-- An analyzer supplies ordered runs (term, occurrence count) for ONE
-- verified field. The reference writer stores one saturated count per run.
namespace FieldFrequencyReuse

abbrev Entry := String × Nat

def stored (limit : Nat) (p : Entry) : Entry := (p.1, min limit p.2)

-- Walk the old entries and the new runs in lockstep. No candidate field
-- array needs to be constructed to decide whether its storage can be reused.
def sameRuns (limit : Nat) : List Entry → List Entry → Bool
  | [], [] => true
  | a :: as, b :: bs => decide (a = stored limit b) && sameRuns limit as bs
  | _, _ => false

theorem matches_iff (limit : Nat) (old runs : List Entry) :
    sameRuns limit old runs = true ↔ old = runs.map (stored limit) := by
  induction old generalizing runs with
  | nil => cases runs <;> simp [sameRuns]
  | cons a as ih =>
    cases runs with
    | nil => simp [sameRuns]
    | cons b bs => simp [sameRuns, ih]

-- Each field also has an identity and an unsaturated length, independently
-- used by restricted scoring. Matching stored counts does not certify length.
example : sameRuns 65535 [("term",65535)] [("term",65536)] = true := by decide
example : (65535 : Nat) ≠ 65536 := by decide

structure FieldCost where
  entries : Nat
  reusable : Bool

def fresh (fs : List FieldCost) : Nat := (fs.map FieldCost.entries).sum

def newEntries (fs : List FieldCost) : Nat :=
  ((fs.filter (fun f => !f.reusable)).map FieldCost.entries).sum

def retained (fs : List FieldCost) : Nat :=
  ((fs.filter FieldCost.reusable).map FieldCost.entries).sum

-- Exact entry count under this model, independent of field order. This does
-- not count allocator rounding, headers, tokens, Go's GC, or process RSS.
theorem partition (fs : List FieldCost) : newEntries fs + retained fs = fresh fs := by
  induction fs with
  | nil => rfl
  | cons f fs ih =>
    cases h : f.reusable <;>
      simp [newEntries, retained, fresh, List.filter, h] at * <;> omega

-- If each surviving field borrows from a different old revision, its term
-- strings can keep that entire text backing live. Bound the backing instead
-- by independent field-owned storage before sharing long-lived entries.
theorem backingSavings (fields fieldBytes unrelatedBytes : Nat) :
    fields * (fieldBytes + unrelatedBytes) =
      fields * fieldBytes + fields * unrelatedBytes := Nat.mul_add ..

end FieldFrequencyReuse
