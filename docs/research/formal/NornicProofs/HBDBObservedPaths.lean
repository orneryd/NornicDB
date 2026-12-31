import Std

namespace HBDBObservedPaths

/-- A tombstone participates in version selection just as a live value does.
Only the winning visible version is interpreted as an absent or present row. -/
structure Version where
  timestamp : Nat
  deleted : Bool
  payload : Nat
deriving DecidableEq, Repr

def newer (best candidate : Version) : Version :=
  if best.timestamp < candidate.timestamp then candidate else best

def select (readTs : Nat) (best : Version) (versions : List Version) : Version :=
  match versions with
  | [] => best
  | next :: rest =>
    let chosen := if next.timestamp ≤ readTs then newer best next else best
    select readTs chosen rest

def visible (v : Version) : Option Nat :=
  if v.deleted then none else some v.payload

theorem exactVersionEndsSearch (best : Version) (readTs : Nat)
    (remaining : List Version) (exact : best.timestamp = readTs) :
    select readTs best remaining = best := by
  induction remaining with
  | nil => rfl
  | cons next rest ih =>
    unfold select
    by_cases eligible : next.timestamp ≤ readTs
    · simp [eligible, newer, Nat.not_lt.mpr (exact ▸ eligible), ih]
    · simp [eligible, ih]

theorem sameVersionKeepsFirst (a b : Version) (same : a.timestamp = b.timestamp) :
    newer a b = a := by simp [newer, same]

theorem exactTombstoneShadowsOlder (readTs : Nat) (older : List Version) :
    visible (select readTs ⟨readTs, true, 0⟩ older) = none := by
  rw [exactVersionEndsSearch (⟨readTs, true, 0⟩ : Version) readTs older rfl]
  rfl

/-- DB.getMemTables captures the mutable table, then immutables newest first.
Scratch changes the list's storage. All reference acquisitions and releases
still visit the same table IDs in the same order. IDs model held references. -/
def freshCapture (active : Option Nat) (immutable : List Nat) : List Nat :=
  active.toList ++ immutable.reverse

def appendCaptured (scratch : List Nat) (active : Option Nat)
    (immutable : List Nat) : List Nat :=
  (scratch ++ active.toList) ++ immutable.reverse

theorem emptyScratchCapturesSameTables (active : Option Nat) (immutable : List Nat) :
    appendCaptured [] active immutable = freshCapture active immutable := by
  simp [appendCaptured, freshCapture]

theorem scratchPreservesReadOrder (active : Option Nat) (immutable : List Nat)
    (versionsAt : Nat → List Version) (readTs : Nat) (best : Version) :
    select readTs best ((appendCaptured [] active immutable).flatMap versionsAt) =
      select readTs best ((freshCapture active immutable).flatMap versionsAt) := by
  rw [emptyScratchCapturesSameTables]

-- A compaction may partition its input into runs. Visiting the same ordered
-- candidates in each run preserves the winner, including first-wins ties.
theorem selectSplit (readTs : Nat) (best : Version) (left right : List Version) :
    select readTs best (left ++ right) = select readTs (select readTs best left) right := by
  induction left generalizing best with
  | nil => rfl
  | cons next rest ih => simp [select, ih]

-- A pending mutation takes precedence over the persisted snapshot, including
-- a tombstone. A scratch reader cannot treat a tombstone as a cache miss.
def readOwn (pending : Option Version) (persisted : Version) : Option Nat :=
  match pending with
  | some entry => visible entry
  | none => visible persisted

theorem pendingDeleteShadowsPersisted (readTs : Nat) (persisted : Version) :
    readOwn (some ⟨readTs, true, 0⟩) persisted = none := rfl

/-- A live handle pins immutable table bytes. The shortcut's scope includes one
specific table and block. Cache eviction changes storage ownership, not bytes
read through the pinned handle. No lifetime or byte-validity assumption is
made about a released handle. -/
structure BlockHandle where
  table : Nat
  block : Nat
  live : Bool

def reusable (h : BlockHandle) (table block : Nat) : Bool :=
  h.live && decide (h.table = table) && decide (h.block = block)

def blockRead (image : Nat → Nat → List Nat) (h : BlockHandle)
    (table block : Nat) : List Nat :=
  if reusable h table block then image h.table h.block else image table block

theorem reuseReadsSameBlock (image : Nat → Nat → List Nat) (h : BlockHandle)
    (table block : Nat) : blockRead image h table block = image table block := by
  unfold blockRead
  split
  · rename_i canReuse
    simp [reusable] at canReuse
    rcases canReuse with ⟨⟨_, sameTable⟩, sameBlock⟩
    rw [sameTable, sameBlock]
  · rfl

theorem releasedHandleCannotBeReused (h : BlockHandle) (table block : Nat) :
    reusable { h with live := false } table block = false := by simp [reusable]

/-- Only the transaction-complete marker publishes the accumulated prefix.
This models group replay of same-timestamp entries, after validation of the
physical WAL records and their marker. Output records are in WAL order. -/
inductive Event where
  | entry (payload : Nat)
  | complete
deriving DecidableEq, Repr

def replay (committed pending : List Nat) : List Event → List Nat
  | [] => committed
  | .entry payload :: rest => replay committed (payload :: pending) rest
  | .complete :: rest => replay (committed ++ pending.reverse) [] rest

theorem replayEntriesOnly (committed pending entries : List Nat) :
    replay committed pending (entries.map Event.entry) = committed := by
  induction entries generalizing pending with
  | nil => rfl
  | cons x xs ih => simp [replay, ih]

theorem replayEntriesWithMarker (committed pending entries : List Nat) :
    replay committed pending (entries.map Event.entry ++ [Event.complete]) =
      committed ++ pending.reverse ++ entries := by
  induction entries generalizing pending with
  | nil => simp [replay]
  | cons x xs ih => simp [replay, ih, List.append_assoc]

-- A reader may retain allocator-owned bytes across table-owner releases.
-- A mapped block is usable only while the table is live, even with a block ref.
def readable (blockHeld ownedBytes tableHeld : Bool) : Bool :=
  blockHeld && (ownedBytes || tableHeld)

theorem mappedBlockNeedsTable (blockHeld : Bool) :
    readable blockHeld false false = false := by simp [readable]

theorem ownedBlockNeedsNoTable :
    readable true true false = true := by decide

-- Publishing a complete compaction output before retiring the old input
-- keeps the previously visible answer at both sides of the manifest update.
def manifestRead (published : Bool) (old new : Option Nat) : Option Nat :=
  if published then new else old

theorem compactionPublicationPreservesRead (published : Bool) (old new : Option Nat)
    (equivalent : new = old) : manifestRead published old new = old := by
  simp [manifestRead, equivalent]

-- The reservation is a size hint for an empty pending map. Take a bounded
-- prefix of the requested capacity even when recovery is replaying a large
-- generation or the write will span multiple native batches.
def reservation (requested batchLimit : Nat) : Nat :=
  min requested (min 32768 (batchLimit - 1))

theorem reservationBounded (requested batchLimit : Nat) :
    reservation requested batchLimit ≤ requested ∧
      reservation requested batchLimit ≤ 32768 ∧
      reservation requested batchLimit ≤ batchLimit - 1 := by
  unfold reservation
  omega

def stage (before : Nat → Option Version) (key : Nat) (value : Version) :
    Nat → Option Version :=
  fun query => if query = key then some value else before query

-- Reordering distinct staged keys is independent of their allocation history.
-- Equal keys and distinct versions of a single key still use the writer's
-- existing replacement and duplicate-version rules.
theorem stageDistinctCommute (before : Nat → Option Version)
    (a b : Nat) (va vb : Version) (distinct : a ≠ b) :
    stage (stage before a va) b vb = stage (stage before b vb) a va := by
  funext x
  by_cases xa : x = a
  · subst x
    simp [stage, distinct]
  · by_cases xb : x = b
    · subst x
      simp [stage, Ne.symm distinct]
    · simp [stage, xa, xb]

-- ValueCopyInto has already detached an SST record from its block. Under
-- that ownership premise a second copy cannot change the returned bytes.
-- A memtable image still has the original copy route.
def copyBytes (data : List UInt8) : List UInt8 :=
  data.map id

def handoff (owned : Bool) (data : List UInt8) : List UInt8 :=
  if owned then data else copyBytes data

theorem reuseOwnedSnapshotBytes (owned : Bool) (data : List UInt8) :
    handoff owned data = copyBytes data := by
  cases owned <;> simp [handoff, copyBytes]

/-- If the reference to one scratch result expires on the next lookup, the
write-side validation still sees each stable decoded result when it finishes
consuming the current result before starting the next lookup. -/
def decodeInOrder (lookup : Nat → Version) (keys : List Nat) : List (Option Nat) :=
  keys.map (fun key => visible (lookup key))

def decodeWithScratch (lookup : Nat → Version) : List Nat → List (Option Nat)
  | [] => []
  | key :: rest =>
    let current := lookup key
    let finalized := visible current
    finalized :: decodeWithScratch lookup rest

theorem scratchKeepsDecodedResults (lookup : Nat → Version) (keys : List Nat) :
    decodeWithScratch lookup keys = decodeInOrder lookup keys := by
  induction keys with
  | nil => rfl
  | cons key rest ih => simp [decodeWithScratch, decodeInOrder] at ih ⊢; exact ih

-- Attempts to notify the policy on a stripe that accepts this many touches.
-- GC and queue saturation can drop pending or complete batches.
def fullBatches (touches capacity : Nat) : Nat := touches / capacity

theorem fourfoldBatchBound (touches : Nat) :
    4 * fullBatches touches 256 ≤ fullBatches touches 64 := by
  unfold fullBatches
  omega

def readCached {α : Type} (resident : Option α) (load : α) : α :=
  resident.getD load

-- Cache frequency policy may change whether a block is resident. The lookup
-- still returns the same block if a cached image matches the live table and
-- index and is pinned for the caller, or if it falls through to storage.
theorem residencyPreservesRead {α : Type} (resident : Option α) (load : α)
    (valid : ∀ cached, resident = some cached → cached = load) :
    readCached resident load = load := by
  cases resident with
  | none => rfl
  | some value => exact valid value rfl


end HBDBObservedPaths
