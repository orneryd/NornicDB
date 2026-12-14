import Std

namespace NornicProofs.HNSWSeeding

/-- Partition a stream of vector entries by its selected entry IDs. -/
def seedFirst (selected : α → Bool) (entries : List α) : List α :=
  entries.filter selected ++ entries.filter (fun entry => !selected entry)

theorem seedFirst_perm (selected : α → Bool) (entries : List α) :
    (seedFirst selected entries).Perm entries := by
  induction entries with
  | nil => exact List.Perm.nil
  | cons entry rest ih =>
    cases h : selected entry with
    | false =>
      simpa only [seedFirst, List.filter_cons, h, Bool.not_false, if_true, if_false]
        using (List.perm_middle.trans (ih.cons entry))
    | true =>
      simpa [seedFirst, h] using (ih.cons entry)

/-- A covered target has a selected entry from its region in the prefix. -/
theorem anchor_in_prefix (selected : α → Bool) (region : α → β) (entries : List α)
    {target anchor : α} (member : anchor ∈ entries) (chosen : selected anchor = true)
    (covers : region anchor = region target) :
    ∃ entry ∈ entries.filter selected, region entry = region target := by
  exact ⟨anchor, List.mem_filter.mpr ⟨member, chosen⟩, covers⟩

/-- Count evaluations in a two-route model. Each uncovered insertion walks
    an extra detour, while covered insertions take the direct route. -/
def traversalCost (direct detour : Nat) : List Bool → Nat
  | [] => 0
  | covered :: rest => direct + (if covered then 0 else detour) +
      traversalCost direct detour rest

def misses (coverage : List Bool) : Nat :=
  (coverage.filter (fun covered => !covered)).length

/-- The prefix is sufficient for the suffix in the model when every suffix
    region has an anchor. This does not assume coverage improves over baseline. -/
theorem covered_suffix_has_no_misses (selected : α → Bool) (region : α → β)
    [DecidableEq β] (entries : List α)
    (covers : ∀ target ∈ entries.filter (fun entry => !selected entry),
      ∃ anchor ∈ entries, selected anchor = true ∧ region anchor = region target) :
    misses ((entries.filter (fun entry => !selected entry)).map
      (fun target => (entries.filter selected).any
        (fun anchor => decide (region anchor = region target)))) = 0 := by
  have allCovered : ∀ target ∈ entries.filter (fun entry => !selected entry),
      (entries.filter selected).any (fun anchor => decide (region anchor = region target)) =
        true := by
    intro target member
    obtain ⟨anchor, inEntries, chosen, sameRegion⟩ := covers target member
    obtain ⟨entry, inPrefix, sameRegion'⟩ :=
      anchor_in_prefix selected region entries inEntries chosen sameRegion
    exact List.any_eq_true.mpr ⟨entry, inPrefix, decide_eq_true sameRegion'⟩
  unfold misses
  rw [List.filter_eq_nil_iff.mpr]
  · rfl
  · intro covered member
    obtain ⟨target, inSuffix, rfl⟩ := List.mem_map.mp member
    simp [allCovered target inSuffix]

theorem traversalCost_eq (direct detour : Nat) (coverage : List Bool) :
    traversalCost direct detour coverage =
      coverage.length * direct + misses coverage * detour := by
  induction coverage with
  | nil => simp [traversalCost, misses]
  | cons covered rest ih =>
    cases covered <;>
      simp [traversalCost, ih, misses, Nat.add_mul, Nat.add_assoc, Nat.add_left_comm,
        Nat.add_comm]

/-- The difference in coverage, rather than the number of seeds, pays for
    seed extraction, extra scans and ordering. Both builds insert N entries. -/
theorem seeded_faster_iff (random seeded : List Bool) (direct detour overhead : Nat)
    (sameSize : random.length = seeded.length) (saved : Nat)
    (fewerMisses : misses random = misses seeded + saved) :
    overhead + traversalCost direct detour seeded < traversalCost direct detour random ↔
      overhead < saved * detour := by
  rw [traversalCost_eq, traversalCost_eq, sameSize, fewerMisses, Nat.add_mul]
  omega

/-- At fixed integer work rates, a linear scan overhead is affordable once
    the per-block margin covers the fixed work. The strict inequality keeps
    the result valid at zero margin only when there really is a saving. -/
theorem seeded_faster_at_scale (blocks savedPerBlock scanPerBlock detour fixed : Nat)
    (margin : Nat) (rates : savedPerBlock * detour = scanPerBlock + margin)
    (largeEnough : fixed < blocks * margin) :
    blocks * scanPerBlock + fixed < (blocks * savedPerBlock) * detour := by
  rw [Nat.mul_assoc, rates, Nat.mul_add]
  omega

/-- A positive per-block margin gives a sufficient corpus size, even with
    one-time preparation work. The bound uses integer work units. -/
theorem seeded_faster_above_fixed_overhead (blocks savedPerBlock scanPerBlock detour fixed margin : Nat)
    (rates : savedPerBlock * detour = scanPerBlock + margin)
    (positiveMargin : 0 < margin) (enoughBlocks : fixed < blocks) :
    blocks * scanPerBlock + fixed < (blocks * savedPerBlock) * detour := by
  have h : blocks ≤ blocks * margin := by
    simpa using Nat.mul_le_mul_left blocks (show 1 ≤ margin by omega)
  exact seeded_faster_at_scale blocks savedPerBlock scanPerBlock detour fixed margin rates
    (Nat.lt_of_lt_of_le enoughBlocks h)

/-- Equal coverage leaves the seeded build paying its extra preparation. -/
theorem equal_coverage_no_gain (random seeded : List Bool) (direct detour overhead : Nat)
    (sameSize : random.length = seeded.length) (sameMisses : misses random = misses seeded) :
    traversalCost direct detour random ≤ overhead + traversalCost direct detour seeded := by
  rw [traversalCost_eq, traversalCost_eq, sameSize, sameMisses]
  omega

/-- For a positive seeded cost, a 2.7x work ratio requires this budget for
    avoided detours. This is a condition on work, independent of timings. -/
theorem work_ratio_27_over_10_iff (shared avoided overhead : Nat) :
    27 * (shared + overhead) ≤ 10 * (shared + avoided) ↔
      17 * shared + 27 * overhead ≤ 10 * avoided := by
  omega

end NornicProofs.HNSWSeeding
