import GradyProved
open Aeneas Aeneas.Std Result ControlFlow

namespace grady_proved

/-! ## Models -/

/-- The byte of a base-36 digit: `0`-`9` then `a`-`z`. -/
def digitByte (d : Nat) : Nat := if d < 10 then 48 + d else 97 + (d - 10)

/-- Base-36 digits, least significant first; one digit for 0. -/
def digs (n : Nat) : List Nat := if n < 36 then [n] else n % 36 :: digs (n / 36)
termination_by n
decreasing_by omega

/-- A path component: the digit count, then the digits, most significant first. -/
def compModel (n : Nat) : List Nat :=
  digitByte (digs n).length :: (digs n).reverse.map digitByte

theorem digs_lt (n : Nat) : ∀ d ∈ digs n, d < 36 := by
  induction n using Nat.strong_induction_on with
  | _ n ih =>
    rw [digs]
    split
    · simp; omega
    · intro d hd
      simp only [List.mem_cons] at hd
      rcases hd with rfl | hd
      · omega
      · exact ih (n / 36) (by omega) d hd

theorem digs_length_le (k n : Nat) (h : n < 36 ^ (k + 1)) : (digs n).length ≤ k + 1 := by
  induction k generalizing n with
  | zero => rw [digs]; split <;> simp_all
  | succ k ih =>
    rw [digs]
    split
    · simp
    · simp only [List.length_cons]
      have := ih (n / 36) (by rw [Nat.div_lt_iff_lt_mul (by norm_num)]; rw [pow_succ] at h; exact h)
      omega

theorem digs_length_u64 (n : Nat) (h : n < 2 ^ 64) : (digs n).length ≤ 13 :=
  digs_length_le 12 n (by omega)

/-! ## The Rust code computes the model -/

theorem digit_spec (d : Std.U8) (h : d.val < 36) :
    digit d ⦃ r => r.val = digitByte d.val ⦄ := by
  unfold digit digitByte
  step*

theorem component_loop0_spec (digits : alloc.vec.Vec Std.U8) (n : Std.U64)
    (hd : digits.length + (digs n.val).length ≤ 13) :
    component_loop0 digits n ⦃ r =>
      r.val.map (·.val) = digits.val.map (·.val) ++ (digs n.val).map digitByte ⦄ := by
  unfold component_loop0
  apply loop.spec_decr_nat (fun (p : alloc.vec.Vec Std.U8 × Std.U64) => p.2.val)
    (fun p => p.1.length + (digs p.2.val).length ≤ 13 ∧
      p.1.val.map (·.val) ++ (digs p.2.val).map digitByte =
        digits.val.map (·.val) ++ (digs n.val).map digitByte)
  · rintro ⟨dv, m⟩ ⟨hl, heq⟩
    simp only at hl heq
    unfold component_loop0.body
    step as ⟨ i, hi ⟩
    step as ⟨ i1, hi1 ⟩
    have hi1v : i1.val = m.val % 36 := by
      rw [hi1, UScalar.cast_val_eq]; simp only [hi]
      have : m.val % 36 < 2 ^ UScalarTy.U8.numBits := by simp; omega
      exact Nat.mod_eq_of_lt this
    step with digit_spec as ⟨ d, hdv ⟩
    step as ⟨ dv1, hdv1 ⟩
    step as ⟨ n1, hn1 ⟩
    split
    · rename_i h0
      have hm : m.val < 36 := by
        have : n1.val = 0 := by simp [h0]
        omega
      simp only [WP.spec_ok]
      rw [← heq, hdv1, digs, ite_eq_left hm]
      simp [hdv, hi1v, Nat.mod_eq_of_lt hm]
    · rename_i h0
      have hn1v : n1.val ≠ 0 := fun h => h0 ((UScalar.eq_equiv _ _).mpr (by simp [h]))
      have hm : ¬ m.val < 36 := by omega
      have hds : digs m.val = m.val % 36 :: digs (m.val / 36) := by rw [digs, ite_eq_right hm]
      simp only [WP.spec_ok]
      refine ⟨?_, ?_, by omega⟩
      · rw [hds] at hl; simp only [List.length_cons, alloc.vec.Vec.length] at hl
        simp [alloc.vec.Vec.length, hdv1, hn1]; omega
      · rw [← heq, hdv1, hds, hn1]
        simp [hdv, hi1v]
  · exact ⟨hd, rfl⟩

theorem component_loop1_spec (digits out : alloc.vec.Vec Std.U8) (i : Std.Usize)
    (hi : i.val ≤ digits.length) (ho : out.length + i.val < Usize.max) :
    component_loop1 digits out i ⦃ r => r.val = out.val ++ (digits.val.take i.val).reverse ⦄ := by
  unfold component_loop1
  apply loop.spec_decr_nat (fun (p : alloc.vec.Vec Std.U8 × Std.Usize) => p.2.val)
    (fun p => p.2.val ≤ digits.length ∧ p.1.length + p.2.val < Usize.max ∧
      p.1.val ++ (digits.val.take p.2.val).reverse = out.val ++ (digits.val.take i.val).reverse)
  · rintro ⟨o, j⟩ ⟨hj, hoj, heq⟩
    simp only at hj hoj heq
    unfold component_loop1.body
    dsimp only
    split
    · step as ⟨ j1, hj1 ⟩
      step as ⟨ x, hx ⟩
      step as ⟨ o1, ho1 ⟩
      refine ⟨by scalar_tac, by
        have := congrArg List.length ho1
        simp only [List.length_append, List.length_singleton] at this
        simp only [alloc.vec.Vec.length] at hoj ⊢; omega, ?_, by scalar_tac⟩
      rw [← heq, ho1, hx]
      have hjj : j.val = j1.val + 1 := by scalar_tac
      have hb : j1.val < digits.val.length := by simp only [alloc.vec.Vec.length] at hj; omega
      rw [hjj, List.take_add_one, List.getElem?_eq_getElem hb]
      simp only [Option.toList_some, List.reverse_append, List.reverse_cons, List.reverse_nil,
        List.nil_append, List.append_assoc, List.cons_append]
    · rename_i h0
      have : j.val = 0 := by scalar_tac
      simp only [WP.spec_ok]
      rw [← heq, this]
      simp
  · exact ⟨hi, ho, rfl⟩

/-- `component` never panics or overflows, and writes the model's bytes. -/
theorem component_spec (n : Std.U64) :
    component n ⦃ r => r.val.map (·.val) = compModel n.val ⦄ := by
  unfold component
  have h13 := digs_length_u64 n.val (by scalar_tac)
  step with component_loop0_spec as ⟨ dg, hdg ⟩
  have hlen : dg.val.length = (digs n.val).length := by
    have := congrArg List.length hdg; simp at this; exact this
  step as ⟨ l8, hl8 ⟩
  have hl8v : l8.val = (digs n.val).length := by
    rw [hl8, UScalar.cast_val_eq]
    have : dg.len.val = (digs n.val).length := by simp [hlen]
    rw [this]
    exact Nat.mod_eq_of_lt (by simp; omega)
  step with digit_spec as ⟨ c, hc ⟩
  step as ⟨ out, hout ⟩
  step with component_loop1_spec as ⟨ r, hr ⟩
  have hdl : dg.len.val = dg.val.length := rfl
  rw [hr, hout, hdl, List.take_length]
  simp at hdg
  simp [compModel, hc, hl8v, hdg, List.map_reverse]

/-! ## Components sort as their ordinals and none is a prefix of another -/

/-- Two lists differ at a position both have, with the first smaller there. -/
inductive Diverge : List Nat → List Nat → Prop
  | here {a b : Nat} {xs ys : List Nat} : a < b → Diverge (a :: xs) (b :: ys)
  | there {a : Nat} {xs ys : List Nat} : Diverge xs ys → Diverge (a :: xs) (a :: ys)

theorem Diverge.append {xs ys : List Nat} (h : Diverge xs ys) (s t : List Nat) :
    Diverge (xs ++ s) (ys ++ t) := by
  induction h with
  | here h => exact .here h
  | there _ ih => exact .there ih

theorem Diverge.lex {xs ys : List Nat} (h : Diverge xs ys) : List.Lex (· < ·) xs ys := by
  induction h with
  | here h => exact .rel h
  | there _ ih => exact .cons ih

theorem Diverge.ne {xs ys : List Nat} (h : Diverge xs ys) : xs ≠ ys := by
  induction h with
  | here h => intro e; simp at e; omega
  | there _ ih => intro e; simp at e; exact ih e

theorem Diverge.map {xs ys : List Nat} (h : Diverge xs ys) (f : Nat → Nat)
    (hf : ∀ a b, a < b → f a < f b) : Diverge (xs.map f) (ys.map f) := by
  induction h with
  | here h => exact .here (hf _ _ h)
  | there _ ih => exact .there ih

theorem digitByte_strictMono (a b : Nat) (h : a < b) : digitByte a < digitByte b := by
  unfold digitByte; split_ifs <;> omega

/-- A big-endian base-36 value. -/
def valBE : List Nat → Nat
  | [] => 0
  | x :: xs => x * 36 ^ xs.length + valBE xs

theorem valBE_append_single (xs : List Nat) (d : Nat) :
    valBE (xs ++ [d]) = 36 * valBE xs + d := by
  induction xs with
  | nil => simp [valBE]
  | cons x xs ih => simp only [List.cons_append, valBE, ih, List.length_append,
      List.length_singleton, pow_succ]; ring

theorem valBE_digs (n : Nat) : valBE (digs n).reverse = n := by
  induction n using Nat.strong_induction_on with
  | _ n ih =>
    rw [digs]
    split
    · simp [valBE]
    · rw [List.reverse_cons, valBE_append_single, ih (n / 36) (by omega)]
      omega

theorem valBE_lt (xs : List Nat) (h : ∀ d ∈ xs, d < 36) : valBE xs < 36 ^ xs.length := by
  induction xs with
  | nil => simp [valBE]
  | cons x xs ih =>
    simp only [List.mem_cons, forall_eq_or_imp] at h
    have := ih h.2
    simp only [valBE, List.length_cons, pow_succ]
    nlinarith [h.1]

theorem digs_length_mono (a b : Nat) (h : a ≤ b) : (digs a).length ≤ (digs b).length := by
  induction b using Nat.strong_induction_on generalizing a with
  | _ b ih =>
    rw [digs.eq_1 b]
    split
    · rw [digs.eq_1 a, ite_eq_left (by omega)]; simp
    · rw [digs.eq_1 a]
      split
      · simp
      · simp only [List.length_cons]
        have := ih (b / 36) (by omega) (a / 36) (Nat.div_le_div_right h)
        omega

theorem diverge_of_valBE_lt (xs ys : List Nat) (hl : xs.length = ys.length)
    (hx : ∀ d ∈ xs, d < 36) (hy : ∀ d ∈ ys, d < 36) (h : valBE xs < valBE ys) :
    Diverge xs ys := by
  induction xs generalizing ys with
  | nil => simp at hl; subst hl; simp [valBE] at h
  | cons x xs ih =>
    cases ys with
    | nil => simp at hl
    | cons y ys =>
      simp only [List.length_cons, Nat.add_right_cancel_iff] at hl
      simp only [List.mem_cons, forall_eq_or_imp] at hx hy
      simp only [valBE] at h
      rw [hl] at h
      rcases Nat.lt_trichotomy x y with hxy | rfl | hxy
      · exact .here hxy
      · exact .there (ih ys hl hx.2 hy.2 (by omega))
      · exfalso
        have h1 := valBE_lt ys hy.2
        have h2 : (y + 1) * 36 ^ ys.length ≤ x * 36 ^ ys.length :=
          Nat.mul_le_mul_right _ hxy
        rw [Nat.add_mul, one_mul] at h2
        omega

theorem compModel_diverge (a b : Nat) (h : a < b) : Diverge (compModel a) (compModel b) := by
  unfold compModel
  have hm := digs_length_mono a b (by omega)
  rcases Nat.lt_or_eq_of_le hm with hlt | heq
  · exact .here (digitByte_strictMono _ _ hlt)
  · rw [heq]
    refine .there (Diverge.map ?_ _ digitByte_strictMono)
    apply diverge_of_valBE_lt
    · simp [heq]
    · intro d hd; exact digs_lt a d (by simpa using hd)
    · intro d hd; exact digs_lt b d (by simpa using hd)
    · rw [valBE_digs, valBE_digs]; exact h

/-- Components sort as their ordinals, and so does anything appended to them: a subtree sorts
whole before its later siblings' subtrees. -/
theorem compModel_lex (a b : Nat) (h : a < b) (s t : List Nat) :
    List.Lex (· < ·) (compModel a ++ s) (compModel b ++ t) :=
  ((compModel_diverge a b h).append s t).lex

/-- A path splits into components one way only: no component is a prefix of another. -/
theorem compModel_unique (a b : Nat) (s t : List Nat)
    (h : compModel a ++ s = compModel b ++ t) : a = b ∧ s = t := by
  rcases Nat.lt_trichotomy a b with hab | rfl | hab
  · exact absurd h (((compModel_diverge a b hab).append s t).ne)
  · exact ⟨rfl, List.append_cancel_left h⟩
  · exact absurd h.symm (((compModel_diverge b a hab).append t s).ne)

/-! ## The same, for the Rust code -/

theorem component_lex (a b : Std.U64) (h : a.val < b.val) :
    component a ⦃ x => component b ⦃ y => ∀ s t : List Nat,
      List.Lex (· < ·) (x.val.map (·.val) ++ s) (y.val.map (·.val) ++ t) ⦄ ⦄ := by
  apply WP.spec_mono (component_spec a)
  intro x hx
  apply WP.spec_mono (component_spec b)
  intro y hy s t
  rw [hx, hy]
  exact compModel_lex _ _ h s t

theorem component_unique (a b : Std.U64) :
    component a ⦃ x => component b ⦃ y => ∀ s t : List Nat,
      x.val.map (·.val) ++ s = y.val.map (·.val) ++ t → a = b ∧ s = t ⦄ ⦄ := by
  apply WP.spec_mono (component_spec a)
  intro x hx
  apply WP.spec_mono (component_spec b)
  intro y hy s t e
  rw [hx, hy] at e
  obtain ⟨hab, hst⟩ := compModel_unique _ _ _ _ e
  exact ⟨(UScalar.eq_equiv _ _).mpr hab, hst⟩

end grady_proved
