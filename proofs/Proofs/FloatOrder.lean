import GradyProved
open Aeneas Aeneas.Std Result

namespace grady_proved

/-- What `float_order` computes, on the bits' value. -/
def floatOrderN (a : Nat) : Nat := if 2 ^ 63 ≤ a then 2 ^ 64 - 1 - a else a + 2 ^ 63

/-- A float's bits read as sign and magnitude. For floats that are not NaN this order is IEEE
754's numeric order (`-0.0` and `0.0` both read as 0), as the format is designed to give. -/
def signMag (a : Nat) : Int := if 2 ^ 63 ≤ a then -((a - 2 ^ 63 : Nat) : Int) else a

theorem xor_top (a : Nat) (h : a < 2 ^ 63) : a ^^^ 2 ^ 63 = a + 2 ^ 63 := by
  rw [← Nat.or_two_pow_eq_add_of_lt h]
  apply Nat.eq_of_testBit_eq
  intro i
  simp only [Nat.testBit_xor, Nat.testBit_or, Nat.testBit_two_pow]
  by_cases hi : i = 63
  · subst hi; simp [Nat.testBit_eq_false_of_lt h]
  · simp [Ne.symm hi]

theorem float_order_spec (bits : Std.U64) :
    float_order bits ⦃ r => r.val = floatOrderN bits.val ⦄ := by
  unfold float_order floatOrderN
  have hb : bits.val < 2 ^ 64 := by scalar_tac
  step as ⟨ i, hi ⟩
  have hiv : i.val = bits.val / 2 ^ 63 := by rw [hi, Nat.shiftRight_eq_div_pow]
  split
  · rename_i h
    have : i.val = 1 := by simp [h]
    have hn : (~~~bits).val = 2 ^ 64 - 1 - bits.val := by
      rw [UScalar.val, UScalar.bv_not, BitVec.toNat_not, UScalar.bv_toNat]; rfl
    simp only [WP.spec_ok, hn]
    rw [ite_eq_left (by omega)]
  · rename_i h
    have : i.val ≠ 1 := fun e => h ((UScalar.eq_equiv _ _).mpr (by simp [e]))
    simp only [WP.spec_ok, UScalar.val_xor]
    rw [ite_eq_right (by omega)]
    exact xor_top _ (by omega)

theorem floatOrderN_lt (a b : Nat) (ha : a < 2 ^ 64) (hb : b < 2 ^ 64)
    (h : signMag a < signMag b) : floatOrderN a < floatOrderN b := by
  unfold signMag at h; unfold floatOrderN
  split_ifs at h ⊢ <;> omega

theorem floatOrderN_injective (a b : Nat) (ha : a < 2 ^ 64) (hb : b < 2 ^ 64)
    (h : floatOrderN a = floatOrderN b) : a = b := by
  unfold floatOrderN at h
  split_ifs at h <;> omega

/-- Range keys sort as the numbers: a smaller float gets a smaller key... -/
theorem float_order_lt_of_lt (a b : Std.U64) (h : signMag a.val < signMag b.val) :
    float_order a ⦃ x => float_order b ⦃ y => x.val < y.val ⦄ ⦄ := by
  apply WP.spec_mono (float_order_spec a)
  intro x hx
  apply WP.spec_mono (float_order_spec b)
  intro y hy
  rw [hx, hy]
  exact floatOrderN_lt _ _ (by scalar_tac) (by scalar_tac) h

/-- ...a smaller key never comes from a larger float... -/
theorem float_order_le_of_lt (a b : Std.U64) :
    float_order a ⦃ x => float_order b ⦃ y => x.val < y.val → signMag a.val ≤ signMag b.val ⦄ ⦄ := by
  apply WP.spec_mono (float_order_spec a)
  intro x hx
  apply WP.spec_mono (float_order_spec b)
  intro y hy hxy
  by_contra hn
  have := floatOrderN_lt b.val a.val (by scalar_tac) (by scalar_tac) (lt_of_not_ge hn)
  omega

/-- ...and two floats with different bits never share a key. -/
theorem float_order_injective (a b : Std.U64) :
    float_order a ⦃ x => float_order b ⦃ y => x = y → a = b ⦄ ⦄ := by
  apply WP.spec_mono (float_order_spec a)
  intro x hx
  apply WP.spec_mono (float_order_spec b)
  intro y hy hxy
  subst hxy
  exact (UScalar.eq_equiv _ _).mpr
    (floatOrderN_injective _ _ (by scalar_tac) (by scalar_tac) (hx.symm.trans hy))

end grady_proved
