-- A model of an extension callback which can read any prior output byte.
-- The map from private state to reader output may represent or reconstruct
-- earlier bytes in any manner. Exact prefix observation implies injectivity.
namespace ObservablePrefix

theorem distinctStatesForDistinctPrefixes
    {State : Type} {n : Nat}
    (save : (Fin n → UInt8) → State) (observe : State → Fin n → UInt8)
    (correct : ∀ bytes i, observe (save bytes) i = bytes i) :
    ∀ first second, save first = save second → first = second := by
  intro first second sameState
  funext i
  calc
    first i = observe (save first) i := (correct first i).symm
    _ = observe (save second) i := congrArg (fun state => observe state i) sameState
    _ = second i := correct second i

-- This imposes no requirement that the bytes be repeatedly copied as a
-- buffer grows, and does not model a concrete writer's type or mutability.
end ObservablePrefix
