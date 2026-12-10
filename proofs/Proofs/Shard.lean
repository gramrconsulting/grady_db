import GradyProved
open Aeneas Aeneas.Std Result ControlFlow

namespace grady_proved

/-- The hash loop never fails: indexes stay in bounds and the counter never overflows. -/
theorem shard_loop_spec (bytes : Slice Std.U8) (hash : Std.U64) (i : Std.Usize)
    (hi : i.val ≤ bytes.length) :
    shard_loop bytes hash i ⦃ _ => True ⦄ := by
  unfold shard_loop
  apply loop.spec_decr_nat (fun (p : Std.U64 × Std.Usize) => bytes.length - p.2.val)
    (fun p => p.2.val ≤ bytes.length) (fun _ => True)
  · rintro ⟨h, j⟩ hj
    simp only at hj
    unfold shard_loop.body
    split
    · step*
  · exact hi

/-- Given at least one shard, `shard` returns one of them: below the count. -/
theorem shard_spec (bytes : Slice Std.U8) (shards : Std.U16) (h : 0 < shards.val) :
    shard bytes shards ⦃ r => r.val < shards.val ⦄ := by
  unfold shard
  step with shard_loop_spec as ⟨ hash ⟩
  step*

end grady_proved
