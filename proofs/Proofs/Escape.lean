import GradyProved
open Aeneas Aeneas.Std Result ControlFlow

namespace grady_proved

/-! ## Models -/

/-- One byte of an id as `escape` writes it: `%` (37) as `%25`, `#` (35) as `%23`. -/
def escByte (b : Std.U8) : List Std.U8 :=
  if b.val = 37 then [37#u8, 50#u8, 53#u8]
  else if b.val = 35 then [37#u8, 50#u8, 51#u8] else [b]

def escModel (l : List Std.U8) : List Std.U8 := l.flatMap escByte

def unescModel : List Std.U8 → Option (List Std.U8)
  | [] => some []
  | b :: rest =>
    if b.val = 35 then none
    else if b.val = 37 then
      match rest with
      | c :: d :: r =>
        if c.val = 50 ∧ d.val = 53 then (unescModel r).map (37#u8 :: ·)
        else if c.val = 50 ∧ d.val = 51 then (unescModel r).map (35#u8 :: ·)
        else none
      | _ => none
    else (unescModel rest).map (b :: ·)

theorem escModel_length_le (l : List Std.U8) : (escModel l).length ≤ 3 * l.length := by
  induction l with
  | nil => simp [escModel]
  | cons b l ih =>
    simp only [escModel, List.flatMap_cons, List.length_append, List.length_cons] at *
    have : (escByte b).length ≤ 3 := by unfold escByte; split_ifs <;> simp
    omega

theorem escModel_take_succ (l : List Std.U8) (i : Nat) (h : i < l.length) :
    escModel (l.take (i + 1)) = escModel (l.take i) ++ escByte l[i] := by
  rw [List.take_add_one, List.getElem?_eq_getElem h]
  simp only [escModel, List.flatMap_append, Option.toList_some, List.flatMap_cons,
    List.flatMap_nil, List.append_nil]

theorem esc_consts : ESCAPE = 37#u8 ∧ SEP = 35#u8 := by
  simp [global_simps]

theorem escape_loop_spec (id : Slice Std.U8) (out : alloc.vec.Vec Std.U8) (i : Std.Usize)
    (hi : i.val ≤ id.length) (ho : out.val = escModel (id.val.take i.val))
    (hmax : 3 * id.length < Usize.max) :
    escape_loop id out i ⦃ r => r.val = escModel id.val ⦄ := by
  unfold escape_loop
  apply loop.spec_decr_nat (fun (p : alloc.vec.Vec Std.U8 × Std.Usize) => id.length - p.2.val)
    (fun p => p.2.val ≤ id.length ∧ p.1.val = escModel (id.val.take p.2.val))
  · rintro ⟨o, j⟩ ⟨hj, hoj⟩
    simp only at hj hoj
    unfold escape_loop.body
    dsimp only
    split
    · rename_i hlt
      step as ⟨ b, hb ⟩
      have hlen := escModel_length_le (id.val.take j.val)
      simp only [List.length_take] at hlen
      have hstep := escModel_take_succ id.val j.val (by scalar_tac)
      obtain ⟨hE, hS⟩ := esc_consts
      have hol : o.val.length ≤ 3 * j.val := by
        rw [hoj]; have : min j.val id.val.length = j.val := by scalar_tac
        omega
      simp only [hE, hS]
      rw [← hb] at hstep
      clear hb hlen ho hE hS
      by_cases h1 : b = 37#u8
      · subst h1
        simp only [↓reduceIte]
        simp [escByte] at hstep
        step*
        all_goals simp_all; scalar_tac
      · by_cases h2 : b = 35#u8
        · subst h2
          simp only [h1, ↓reduceIte]
          simp [escByte] at hstep
          step*
          all_goals simp_all; scalar_tac
        · have hv1 : b.val ≠ 37 := fun h => h1 ((UScalar.eq_equiv _ _).mpr (by simp [h]))
          have hv2 : b.val ≠ 35 := fun h => h2 ((UScalar.eq_equiv _ _).mpr (by simp [h]))
          simp only [h1, h2, ↓reduceIte]
          simp [escByte, hv1, hv2] at hstep
          step*
    · rename_i hge
      have : j.val = id.length := by scalar_tac
      simp_all
  · exact ⟨hi, ho⟩

/-! ## `unescape` follows the model one step at a time -/

section steps
variable (l : List Std.U8) (j : Nat) (h : j < l.length)
include h

theorem um_sep (hb : l[j].val = 35) : unescModel (l.drop j) = none := by
  rw [List.drop_eq_getElem_cons h, unescModel.eq_def]; dsimp only; simp [hb]

theorem um_plain (h1 : l[j].val ≠ 35) (h2 : l[j].val ≠ 37) :
    unescModel (l.drop j) = (unescModel (l.drop (j + 1))).map (l[j] :: ·) := by
  rw [List.drop_eq_getElem_cons h, unescModel.eq_def]; dsimp only; simp [h1, h2]

theorem um_short (hb : l[j].val = 37) (hs : l.length - j < 3) :
    unescModel (l.drop j) = none := by
  rw [List.drop_eq_getElem_cons h]
  by_cases h1 : j + 1 < l.length
  · rw [List.drop_eq_getElem_cons h1]
    have : l.drop (j + 1 + 1) = [] := by simp; omega
    simp [unescModel, hb, this]
  · have : l.drop (j + 1) = [] := by simp; omega
    simp [unescModel, hb, this]

variable (h3 : j + 2 < l.length) (hb : l[j].val = 37)
include h3 hb

theorem um_escaped (c : Std.U8) (hc : l[j + 1].val = 50)
    (hd : l[j + 2].val = 53 ∧ c = 37#u8 ∨ l[j + 2].val = 51 ∧ c = 35#u8) :
    unescModel (l.drop j) = (unescModel (l.drop (j + 3))).map (c :: ·) := by
  rw [List.drop_eq_getElem_cons h, List.drop_eq_getElem_cons (by omega : j + 1 < l.length),
    List.drop_eq_getElem_cons (by omega : j + 1 + 1 < l.length)]
  rcases hd with ⟨hd, rfl⟩ | ⟨hd, rfl⟩ <;> simp [unescModel, hb, hc, hd]

theorem um_bad (hcd : l[j + 1].val ≠ 50 ∨ (l[j + 2].val ≠ 53 ∧ l[j + 2].val ≠ 51)) :
    unescModel (l.drop j) = none := by
  rw [List.drop_eq_getElem_cons h, List.drop_eq_getElem_cons (by omega : j + 1 < l.length),
    List.drop_eq_getElem_cons (by omega : j + 1 + 1 < l.length)]
  rcases hcd with hc | ⟨hd1, hd2⟩
  · simp [unescModel, hb, hc]
  · simp [unescModel, hb, hd1, hd2]

end steps

theorem unescape_loop_spec (text : Slice Std.U8) (out : alloc.vec.Vec Std.U8) (i : Std.Usize)
    (hi : i.val ≤ text.length) (ho : out.length ≤ i.val)
    (hm : (unescModel (text.val.drop i.val)).map (out.val ++ ·) = unescModel text.val) :
    unescape_loop text out i ⦃ r => r.map (·.val) = unescModel text.val ⦄ := by
  unfold unescape_loop
  apply loop.spec_decr_nat
    (fun (p : alloc.vec.Vec Std.U8 × Std.Usize) => text.length - p.2.val)
    (fun p => p.2.val ≤ text.length ∧ p.1.length ≤ p.2.val ∧
      (unescModel (text.val.drop p.2.val)).map (p.1.val ++ ·) = unescModel text.val)
  · rintro ⟨o, j⟩ ⟨hj, hoj, hmj⟩
    simp only at hj hoj hmj
    unfold unescape_loop.body
    dsimp only
    obtain ⟨hE, hS⟩ := esc_consts
    simp only [hE, hS]
    split
    · rename_i hlt
      have hl : j.val < text.length := by scalar_tac
      step as ⟨ b, hb ⟩
      by_cases h1 : b = 35#u8
      · simp only [h1, ↓reduceIte, WP.spec_ok]
        rw [← hmj, um_sep _ _ hl (by simp [← hb, h1])]
        rfl
      · simp only [h1, ↓reduceIte]
        have hv1 : text.val[j.val].val ≠ 35 :=
          fun h => h1 ((UScalar.eq_equiv _ _).mpr (by simp [hb, h]))
        by_cases h2 : b = 37#u8
        · simp only [h2, ↓reduceIte]
          have hb37 : text.val[j.val].val = 37 := by rw [← hb, h2]; rfl
          step as ⟨ i3, hi3 ⟩
          split
          · simp only [WP.spec_ok]
            rw [← hmj, um_short _ _ hl hb37 (by scalar_tac)]
            rfl
          · have h3 : j.val + 2 < text.val.length := by scalar_tac
            step as ⟨ i4, hi4 ⟩
            step as ⟨ i5, hi5 ⟩
            split
            · rename_i hne
              have : text.val[j.val + 1].val ≠ 50 := by
                intro h; simp only [bne_iff_ne, ne_eq] at hne; apply hne
                apply (UScalar.eq_equiv _ _).mpr; simp [hi5, hi4, h]
              simp only [WP.spec_ok]
              rw [← hmj, um_bad _ _ hl h3 hb37 (Or.inl this)]
              rfl
            · rename_i heq
              have h50 : text.val[j.val + 1].val = 50 := by
                simp only [bne_iff_ne, ne_eq, not_not] at heq
                simp [← hi4, ← hi5, heq]
              step as ⟨ i6, hi6 ⟩
              step as ⟨ c, hc ⟩
              have hcv : c = text.val[j.val + 2] := by simp [hc, hi6]
              by_cases h53 : c = 53#u8
              · simp only [h53, ↓reduceIte]
                have hd : text.val[j.val + 2].val = 53 := by rw [← hcv, h53]; rfl
                have hm := um_escaped _ _ hl h3 hb37 37#u8 h50 (Or.inl ⟨hd, rfl⟩)
                step*
                refine ⟨by scalar_tac, by first | (simp_all; done) | (simp_all; scalar_tac), ?_, by scalar_tac⟩
                rw [← hmj, hm, Option.map_map]
                simp_all [Function.comp_def]
              · by_cases h51 : c = 51#u8
                · simp only [h51, ↓reduceIte]
                  have hd : text.val[j.val + 2].val = 51 := by rw [← hcv, h51]; rfl
                  have hm := um_escaped _ _ hl h3 hb37 35#u8 h50 (Or.inr ⟨hd, rfl⟩)
                  step*
                  refine ⟨by scalar_tac, by first | (simp_all; done) | (simp_all; scalar_tac), ?_, by scalar_tac⟩
                  rw [← hmj, hm, Option.map_map]
                  simp_all [Function.comp_def]
                · simp only [h53, h51, ↓reduceIte, WP.spec_ok]
                  have hd53 : text.val[j.val + 2].val ≠ 53 :=
                    fun h => h53 ((UScalar.eq_equiv _ _).mpr (by simp [hcv, h]))
                  have hd51 : text.val[j.val + 2].val ≠ 51 :=
                    fun h => h51 ((UScalar.eq_equiv _ _).mpr (by simp [hcv, h]))
                  rw [← hmj, um_bad _ _ hl h3 hb37 (Or.inr ⟨hd53, hd51⟩)]
                  rfl
        · simp only [h2, ↓reduceIte]
          have hv2 : text.val[j.val].val ≠ 37 :=
            fun h => h2 ((UScalar.eq_equiv _ _).mpr (by simp [hb, h]))
          have hm := um_plain _ _ hl hv1 hv2
          step*
          refine ⟨by scalar_tac, by simp_all, ?_, by scalar_tac⟩
          rw [← hmj, hm, Option.map_map]
          simp_all [Function.comp_def]
    · rename_i hge
      have : j.val = text.length := by scalar_tac
      simp only [WP.spec_ok]
      rw [← hmj, this, List.drop_length]
      simp [unescModel]
  · exact ⟨hi, ho, hm⟩

theorem unescModel_escModel (l : List Std.U8) : unescModel (escModel l) = some l := by
  induction l with
  | nil => simp [escModel, unescModel]
  | cons b l ih =>
    simp only [escModel, List.flatMap_cons] at *
    by_cases h1 : b.val = 37
    · have : b = 37#u8 := (UScalar.eq_equiv _ _).mpr (by simp [h1])
      subst this
      rw [show escByte 37#u8 = [37#u8, 50#u8, 53#u8] by simp [escByte]]
      simp [unescModel, ih]
    · by_cases h2 : b.val = 35
      · have : b = 35#u8 := (UScalar.eq_equiv _ _).mpr (by simp [h2])
        subst this
        rw [show escByte 35#u8 = [37#u8, 50#u8, 51#u8] by simp [escByte]]
        simp [unescModel, ih]
      · rw [show escByte b = [b] by simp [escByte, h1, h2], List.singleton_append,
          unescModel.eq_def]
        dsimp only
        simp [h1, h2, ih]

theorem escModel_no_sep (l : List Std.U8) : ∀ b ∈ escModel l, b.val ≠ 35 := by
  intro b hb
  simp only [escModel, List.mem_flatMap] at hb
  obtain ⟨a, _, ha⟩ := hb
  unfold escByte at ha
  split_ifs at ha with h1 h2 <;> simp at ha <;> rcases ha with rfl | rfl | rfl <;> simp_all

/-- Escaping is injective: two ids never share an escaped form. -/
theorem escModel_injective (a b : List Std.U8) (h : escModel a = escModel b) : a = b := by
  have := unescModel_escModel a
  rw [h, unescModel_escModel] at this
  exact (Option.some.inj this).symm

@[simp] theorem with_capacity_val (T : Type) (n : Usize) :
    (alloc.vec.Vec.with_capacity T n).val = [] := rfl

theorem escape_spec (id : Slice Std.U8) (h : 3 * id.length < Usize.max) :
    escape id ⦃ r => r.val = escModel id.val ⦄ :=
  escape_loop_spec id _ 0#usize (by simp) (by simp [escModel]) h

theorem unescape_spec (text : Slice Std.U8) :
    unescape text ⦃ r => r.map (·.val) = unescModel text.val ⦄ :=
  unescape_loop_spec text _ 0#usize (by simp) (by simp) (by simp)

/-- `escape` writes no `#`, and `unescape` gives the id back from it. -/
theorem escape_unescape (id : Slice Std.U8) (h : 3 * id.length < Usize.max) :
    escape id ⦃ e => (∀ b ∈ e.val, b.val ≠ 35) ∧
      ∀ text : Slice Std.U8, text.val = e.val →
        unescape text ⦃ r => r.map (·.val) = some id.val ⦄ ⦄ := by
  apply WP.spec_mono (escape_spec id h)
  intro e he
  refine ⟨he ▸ escModel_no_sep _, fun text ht => ?_⟩
  apply WP.spec_mono (unescape_spec text)
  intro r hr
  rw [hr, ht, he, unescModel_escModel]

end grady_proved
