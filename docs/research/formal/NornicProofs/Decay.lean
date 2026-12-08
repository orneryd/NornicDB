import Mathlib.Analysis.SpecialFunctions.Log.Basic
import Mathlib.Tactic.FieldSimp
import Mathlib.Tactic.Linarith
import Mathlib.Tactic.NormNum
import Mathlib.Tactic.Positivity
import Mathlib.Tactic.Ring

namespace NornicProofs.Decay

noncomputable def forward (age halfLife : ℝ) : ℝ :=
  Real.exp (-(age * Real.log 2) / halfLife)

noncomputable def inverse (age halfLife : ℝ) : ℝ :=
  1 - forward age halfLife

noncomputable def thresholdAge (halfLife threshold : ℝ) : ℝ :=
  -(halfLife * Real.log threshold) / Real.log 2

theorem forward_strictAnti {h : ℝ} (hh : 0 < h) :
    StrictAnti (fun t => forward t h) := by
  intro a b hab
  exact Real.exp_lt_exp.mpr
    (div_lt_div_of_pos_right
      (neg_lt_neg (mul_lt_mul_of_pos_right hab (Real.log_pos (by norm_num)))) hh)

theorem inverse_strictMono {h : ℝ} (hh : 0 < h) :
    StrictMono (fun t => inverse t h) := by
  intro a b hab
  exact sub_lt_sub_left (forward_strictAnti hh hab) 1

theorem forward_at_halfLife {h : ℝ} (hh : 0 < h) :
    forward h h = 1 / 2 := by
  unfold forward
  rw [show -(h * Real.log 2) / h = -Real.log 2 by field_simp]
  rw [Real.exp_neg, Real.exp_log (by norm_num : (0 : ℝ) < 2)]
  norm_num

theorem inverse_at_halfLife {h : ℝ} (hh : 0 < h) :
    inverse h h = 1 / 2 := by
  unfold inverse
  rw [forward_at_halfLife hh]
  norm_num

/-- Strict cutoff in exact arithmetic for a forward exponential profile. -/
theorem below_threshold_iff {age h threshold : ℝ} (hh : 0 < h)
    (ht : 0 < threshold) :
    forward age h < threshold ↔ thresholdAge h threshold < age := by
  unfold forward thresholdAge
  have hlog : 0 < Real.log (2 : ℝ) := Real.log_pos (by norm_num)
  have hexp := @Real.exp_lt_exp (-(age * Real.log 2) / h) (Real.log threshold)
  rw [Real.exp_log ht] at hexp
  rw [hexp, div_lt_iff₀ hh, div_lt_iff₀ hlog]
  constructor <;> intro bound <;> nlinarith only [bound]

/-- Applies when promotion is neutral and no separate visibility exemption applies. -/
theorem floor_cutoff_iff {age h floor threshold : ℝ} (hh : 0 < h)
    (ht : 0 < threshold) :
    max (forward age h) floor < threshold ↔
      thresholdAge h threshold < age ∧ floor < threshold := by
  rw [max_lt_iff, below_threshold_iff hh ht]

theorem equality_at_cutoff_is_visible {h floor threshold : ℝ} (hh : 0 < h)
    (ht : 0 < threshold) :
    threshold ≤ max (forward (thresholdAge h threshold) h) floor := by
  apply le_of_not_gt
  intro hidden
  exact (lt_irrefl _) ((floor_cutoff_iff hh ht).mp hidden).1

/-- Contract for an integer cutoff. Prove its real value lies in the correct
    unit interval before substituting an implementation's rounded value. -/
theorem integer_age_cutoff_iff {age cutoff : ℤ} {exactAge : ℝ}
    (lower : (cutoff : ℝ) ≤ exactAge) (upper : exactAge < (cutoff : ℝ) + 1) :
    exactAge < (age : ℝ) ↔ cutoff < age := by
  constructor
  · intro h
    exact_mod_cast (lt_of_le_of_lt lower h)
  · intro h
    have next : cutoff + 1 ≤ age := by omega
    have nextReal : (cutoff : ℝ) + 1 ≤ (age : ℝ) := by exact_mod_cast next
    exact lt_of_lt_of_le upper nextReal

end NornicProofs.Decay
