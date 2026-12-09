-- Byte ranges in an exclusively owned serialized WAL recovery envelope.
-- A synchronous writer has consumed [0, done); future parts still read
-- [done, total). The separately owned semantic payload is outside this array.
namespace WALPrefixReuse

def reuse (done frameBytes : Nat) : Bool := decide (frameBytes ≤ done)

def fillPrefix {α : Type} (frameBytes : Nat) (frame original : Nat → α) (i : Nat) : α :=
  if i < frameBytes then frame i else original i

theorem preservesUnread {α : Type} (frame original : Nat → α)
    (frameBytes done i : Nat) (fits : reuse done frameBytes = true) (unread : done ≤ i) :
    fillPrefix frameBytes frame original i = original i := by
  simp [reuse] at fits
  simp [fillPrefix, Nat.not_lt.mpr (Nat.le_trans fits unread)]

-- Every later source window also survives a prefix write, even after a
-- different-sized frame. The offset counts only confirmed envelope bytes.
theorem preservesLaterPart {α : Type} (frame original : Nat → α)
    (frameBytes done offset index : Nat) (fits : reuse done frameBytes = true) :
    fillPrefix frameBytes frame original (done + offset + index) =
      original (done + offset + index) := by
  apply preservesUnread _ _ _ done _ fits
  omega

-- The payload of a previous part may be smaller than the complete aligned
-- frame. Checking only payload length permits overwriting unread bytes.
example : reuse 16 20 = false := by decide
example : fillPrefix 20 (fun _ => true) (fun _ => false) 16 = true := by decide

end WALPrefixReuse
