import Std.Internal.Parsec.String

namespace Saga.Arithmetic

open Std.Internal.Parsec
open Std.Internal.Parsec.String

inductive Formula where
  | literal : Int → Formula
  | negate : Formula → Formula
  | add : Formula → Formula → Formula
  | subtract : Formula → Formula → Formula
  | multiply : Formula → Formula → Formula

def Formula.eval : Formula → Int
  | .literal value => value
  | .negate value => -value.eval
  | .add a b => a.eval + b.eval
  | .subtract a b => a.eval - b.eval
  | .multiply a b => a.eval * b.eval

private def symbol (c : Char) : Parser Unit := skipChar c <* ws

private def expression : Nat → Parser Formula
  | 0 => fail "parentheses exceed the nesting limit"
  | fuel + 1 => do
    let atom := ((Formula.literal ∘ Int.ofNat) <$> (digits <* ws)) <|>
      (symbol '(' *> expression fuel <* symbol ')')
    let factor := do
      let signs ← many (symbol '-')
      let value ← atom
      return signs.foldl (fun a _ => Formula.negate a) value
    let term := do
      let first ← factor
      let remaining ← many (symbol '*' *> factor)
      return remaining.foldl Formula.multiply first
    let first ← term
    let remaining ← many do
      let op ← (symbol '+' *> pure Formula.add) <|> (symbol '-' *> pure Formula.subtract)
      let rhs ← term
      return (op, rhs)
    return remaining.foldl (fun lhs (op, rhs) => op lhs rhs) first

def evaluate (input : String) : Except String Int :=
  if input.utf8ByteSize > 256 then
    .error "formula exceeds the 256-byte limit"
  else
    Formula.eval <$> (ws *> expression 33 <* eof).run input

-- Regular mathematics, not Lean commands, is accepted at this boundary.
-- A successful result is a decimal integer; a rejected formula starts with "error:".
@[export saga_lean_arithmetic]
def evaluateText (input : String) : String :=
  match evaluate input with
  | .ok value => toString value
  | .error message => "error: " ++ message

#guard evaluateText "2 + 2" == "4"
#guard evaluateText "2 + 3 * (4 - 7)" == "-7"
#guard evaluateText "10 - 3 - 2" == "5"
#guard evaluateText " --3 * -2 " == "-6"
#guard evaluateText "999999999999999999999999 + 1" == "1000000000000000000000000"
#guard !(evaluate "#eval 2 + 2").isOk
#guard !(evaluate "2 / 0").isOk
#guard !(evaluate "(2 + 2").isOk
#guard !(evaluate (String.join (List.replicate 257 "9"))).isOk

end Saga.Arithmetic
