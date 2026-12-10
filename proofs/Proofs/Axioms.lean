import Proofs.Shard
import Proofs.FloatOrder
import Proofs.Escape
import Proofs.Component

/-! The build fails if a headline theorem rests on more than Lean's standard axioms
(no unproved step, no trusted native code). -/

open grady_proved

/-- info: 'grady_proved.shard_spec' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms shard_spec

/-- info: 'grady_proved.float_order_lt_of_lt' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms float_order_lt_of_lt

/-- info: 'grady_proved.float_order_le_of_lt' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms float_order_le_of_lt

/-- info: 'grady_proved.float_order_injective' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms float_order_injective

/-- info: 'grady_proved.escape_unescape' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms escape_unescape

/-- info: 'grady_proved.escModel_injective' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms escModel_injective

/-- info: 'grady_proved.component_spec' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms component_spec

/-- info: 'grady_proved.component_lex' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms component_lex

/-- info: 'grady_proved.component_unique' depends on axioms: [propext, Classical.choice, Quot.sound] -/
#guard_msgs in #print axioms component_unique
