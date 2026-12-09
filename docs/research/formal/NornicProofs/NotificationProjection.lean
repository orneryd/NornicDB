-- Contract model for consumer-specific notification payloads. Each field has
-- a byte cost and a value. Allocation profiles measure the Go implementation.
namespace NotificationProjection

structure Field where
  key : String
  bytes : Nat

def selected (includeKeys excludeKeys : List String) (f : Field) : Bool :=
  (includeKeys.isEmpty || includeKeys.contains f.key) && !(excludeKeys.contains f.key)

def bytes : List Field → Nat
  | [] => 0
  | f :: fs => f.bytes + bytes fs

theorem projectedBytesLe (keep : Field → Bool) (fields : List Field) :
    bytes (fields.filter keep) ≤ bytes fields := by
  induction fields with
  | nil => simp [bytes]
  | cons f fs ih =>
    cases h : keep f <;> simp [List.filter, h, bytes] <;> omega

theorem noFilters (fields : List Field) :
    fields.filter (selected [] []) = fields := by simp [selected]

theorem excludedNeverSelected (inc exc : List String) (f : Field)
    (hit : exc.contains f.key = true) : selected inc exc f = false := by
  unfold selected
  rw [hit]
  simp

-- Applying a delta is valid only against exactly the predecessor it describes.
-- A superseded or skipped generation requires reconciliation.
def applyDelta {α : Type} (installed predecessor : Nat) (patch : α → α)
    (state : α) : Option α :=
  if installed = predecessor then some (patch state) else none

theorem staleDeltaRequiresReconciliation {α : Type} (i p : Nat)
    (patch : α → α) (s : α) (different : i ≠ p) :
    applyDelta i p patch s = none := by simp [applyDelta, different]

-- A read-only notification consumer that needs only the entity identity has
-- zero property payload. Sharing one immutable projection across k such
-- readers avoids k independently materialized copies. Mutable public results
-- require their own ownership and are outside this accounting model.
theorem identityPayload (fields : List Field) :
    bytes (fields.filter (fun _ => false)) = 0 := by
  induction fields with
  | nil => rfl
  | cons f fs ih => exact ih

theorem sharedProjectionSavings (payload additionalReaders : Nat) :
    (additionalReaders + 1) * payload = payload + additionalReaders * payload := by
  simp [Nat.add_mul, Nat.add_comm]

-- Node and edge factories request identity, a filtered property body, or the
-- complete entity. Vectors are separately accounted for in the complete image.
inductive Demand where
  | identity
  | body (includeKeys excludeKeys : List String)
  | full

def payloadBytes (fields : List Field) (vectorBytes : Nat) : Demand → Nat
  | .identity => 0
  | .body inc exc => bytes (fields.filter (selected inc exc))
  | .full => bytes fields + vectorBytes

theorem demandBound (fields : List Field) (v : Nat) (d : Demand) :
    payloadBytes fields v d ≤ bytes fields + v := by
  cases d with
  | identity => simp [payloadBytes]
  | full => simp [payloadBytes]
  | body inc exc =>
    exact Nat.le_trans (projectedBytesLe _ _) (Nat.le_add_right _ _)

-- An extra identity-only subscriber cannot increase the modeled property or
-- vector bytes, even when mutable full-image consumers also subscribe.
def fanoutBytes (fields : List Field) (v : Nat) (ds : List Demand) : Nat :=
  (ds.map (payloadBytes fields v)).sum

theorem identityAddsNoEntityBytes (fs : List Field) (v : Nat) (ds : List Demand) :
    fanoutBytes fs v (.identity :: ds) = fanoutBytes fs v ds := by
  simp [fanoutBytes, payloadBytes]

-- Coordinates use their raw bit patterns, so equal length and dimensions
-- alone cannot certify an unchanged vector. Observations are immutable values.
abbrev ChunkBits := List (List UInt32)

def installedAfterRefresh (stored installed : ChunkBits) : ChunkBits :=
  if stored = installed then installed else stored

theorem refreshMatchesStored (stored installed : ChunkBits) :
    installedAfterRefresh stored installed = stored := by
  unfold installedAfterRefresh
  split <;> simp_all

example : installedAfterRefresh [[1, 2]] [[2, 1]] = [[1, 2]] := by decide

end NotificationProjection
