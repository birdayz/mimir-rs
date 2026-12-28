/-
Run at the repo root: lean +leanprover/lean4:v4.37.1 docs/KafkaReplay.lean

Model of ingest_storage.rs (consume_bounded, replay_limits_for_memory),
reader.rs (process_next_fetches) and kafka_client.rs (ClientFetchPages).
Not a translation of Rust. Record IDs stand for valid records in one fetch.
Assume Consumed accounts for its whole prefix, Split has no push effects,
and each attempt returns. The trace is logical order, not concurrent shard
completion order. An error may have partial physical writes; retrying the
fetch is not an exactly-once guarantee. No claim about Kafka retention,
malformed inputs, allocator capacity, process RSS or wall-clock deadlines.
-/
import Std

namespace KafkaReplay

inductive Attempt where
  | consumed | split | error
  deriving DecidableEq

-- The payload scan may select any prefix within the record window. Even if
-- no record fits, the first is tried alone. The Rust initial window is 4096.
abbrev Scan := List Nat → Nat → Nat
abbrev Push := List Nat → Attempt
abbrev Result := List Nat × Bool

def count (xs : List Nat) (w n : Nat) := min xs.length (max 1 (min w n))
def grow (w : Nat) := min 4096 (w + (w + 7) / 8)

private theorem smallerSplit (xs : List Nat) (w k : Nat) (s : count xs w k > 1) :
    xs.length * 4097 + count xs w k / 2 < xs.length * 4097 + w := by
  have h : count xs w k ≤ max 1 (min w k) := Nat.min_le_right _ _
  omega

private theorem smallerTail (xs : List Nat) (w k : Nat) (h : xs.length ≠ 0) :
    (xs.drop (count xs w k)).length * 4097 + grow w < xs.length * 4097 + w := by
  have p : 0 < count xs w k := Nat.lt_min.mpr ⟨by omega, by omega⟩
  have g : grow w ≤ 4096 := Nat.min_le_left _ _
  rw [List.length_drop]
  omega

def run (scan : Scan) (push : Push) (xs : List Nat) (w : Nat) : Result :=
  if _h : xs.length = 0 then ([], true) else
  let n := count xs w (scan xs w)
  match push (xs.take n) with
  | .error => ([], false)
  | .split => if s : n > 1 then run scan push xs (n / 2) else ([], false)
  | .consumed =>
    let tail := run scan push (xs.drop n) (grow w)
    (xs.take n ++ tail.1, tail.2)
termination_by xs.length * 4097 + w
decreasing_by
  · apply smallerSplit; assumption
  · apply smallerTail; assumption


-- The reader enqueues a commit only on Ok; failures leave it unset even
-- when earlier prefixes were successful. Offsets need not be consecutive.
def commit (result : Result) (nextOffset : Nat) : Option Nat :=
  if result.2 then some nextOffset else none

def Safe (input : List Nat) (out : Result) : Prop :=
  (out.2 = true → out.1 = input) ∧
  (out.2 = false → ∃ rest, rest ≠ [] ∧ out.1 ++ rest = input)

theorem ordered (scan : Scan) (push : Push) (xs : List Nat) (w : Nat) :
    Safe xs (run scan push xs w) := by
  rw [run]
  split
  · simp_all [Safe]
  · rename_i h
    have ne : xs ≠ [] := by simp_all
    let n := count xs w (scan xs w)
    dsimp only
    split
    · exact ⟨by simp, fun _ => ⟨xs, ne, rfl⟩⟩
    · split
      · exact ordered scan push xs (n / 2)
      · exact ⟨by simp, fun _ => ⟨xs, ne, rfl⟩⟩
    · have ih := ordered scan push (xs.drop n) (grow w)
      constructor
      · intro ok
        exact (congrArg (xs.take n ++ ·) (ih.1 ok)).trans (List.take_append_drop n xs)
      · intro fail
        obtain ⟨rest, nonempty, eq⟩ := ih.2 fail
        refine ⟨rest, nonempty, ?_⟩
        exact (List.append_assoc _ _ _).trans ((congrArg (xs.take n ++ ·) eq).trans
          (List.take_append_drop n xs))
termination_by xs.length * 4097 + w
decreasing_by
  · apply smallerSplit; assumption
  · apply smallerTail; assumption


theorem commit_requires_full_prefix (scan : Scan) (push : Push) (xs : List Nat)
    (nextOffset k : Nat) (h : commit (run scan push xs 4096) nextOffset = some k) :
    (run scan push xs 4096).1 = xs ∧ k = nextOffset := by
  unfold commit at h
  split at h
  · exact ⟨(ordered scan push xs 4096).1 (by assumption), by simp_all⟩
  · contradiction

-- Not vacuous: if a valid record fits alone and attempts never error,
-- repeated splits cannot prevent a successful result, even with zero payload room.
theorem progress (scan : Scan) (push : Push)
    (noError : ∀ batch, push batch ≠ .error)
    (fits : ∀ id, push [id] = .consumed) (xs : List Nat) (w : Nat) :
    (run scan push xs w).2 = true := by
  rw [run]
  split
  · rfl
  · rename_i h
    let n := count xs w (scan xs w)
    dsimp only
    split
    · exact absurd (by assumption) (noError (xs.take n))
    · rename_i eq
      split
      · exact progress scan push noError fits xs (n / 2)
      · rename_i small
        have p : 0 < n := Nat.lt_min.mpr ⟨by omega, by omega⟩
        have one : count xs w (scan xs w) = 1 := by change n = 1; omega
        rw [one] at eq
        cases xs with
        | nil => contradiction
        | cons x _ => simp [fits] at eq
    · exact progress scan push noError fits (xs.drop n) (grow w)
termination_by xs.length * 4097 + w
decreasing_by
  · apply smallerSplit; assumption
  · apply smallerTail; assumption

-- The old overflow branch treated a skipped record as success. Even a
-- two-record example violates the ordered trace contract.
example : ¬ Safe [41, 42] ([41], true) := by simp [Safe]

-- Byte admission targets, not allocations. Nat subtraction saturates at 0.
abbrev MiB : Nat := 1048576

def budget (limit used : Nat) :=
  min (64 * MiB) (max MiB (min (limit / 32) ((limit - used) / 8)))

theorem pressure (limit low high : Nat) (h : low ≤ high) :
    budget limit high ≤ budget limit low := by unfold budget MiB; omega

theorem budget_bounds (limit used : Nat) :
    MiB ≤ budget limit used ∧ budget limit used ≤ 64 * MiB := by
  unfold budget MiB; omega

theorem headroom (limit used : Nat) (h : used + 8 * MiB ≤ limit) :
    8 * budget limit used ≤ limit - used := by unfold budget; unfold MiB at *; omega

-- No unconditional headroom theorem: the floor intentionally allows progress.
example : budget (192 * MiB) (192 * MiB) > 0 := by decide

-- For multi-record batches the final per-worker admission check charges
-- at most floor(budget / workers). This counts lengths, not Vec capacities.
theorem admitted_workers (charges : List Nat) (b : Nat)
    (ok : ∀ c ∈ charges, c ≤ b / charges.length) : charges.sum ≤ b := by
  have bound (xs : List Nat) (k : Nat) (h : ∀ c ∈ xs, c ≤ k) :
      xs.sum ≤ xs.length * k := by
    induction xs with
    | nil => simp
    | cons x xs ih =>
      simp only [List.mem_cons, forall_eq_or_imp] at h
      rw [List.sum_cons, List.length_cons, Nat.succ_mul, Nat.add_comm x]
      exact Nat.add_le_add (ih h.2) h.1
  exact Nat.le_trans (bound charges _ ok) (Nat.mul_div_le b charges.length)

-- Kafka v2 page cost charges expanded bytes plus record descriptors.
-- The decoder checks remaining bytes AFTER each indivisible frame.
def pageCost (remaining : Nat) : List Nat → Nat
  | [] => 0
  | frame :: tail => frame + if frame < remaining then pageCost (remaining - frame) tail else 0

theorem one_frame_overshoot (frames : List Nat) (b largest : Nat)
    (h : ∀ x ∈ frames, x ≤ largest) : pageCost b frames ≤ b + largest := by
  induction frames generalizing b with
  | nil => simp [pageCost]
  | cons x xs ih =>
    simp only [List.mem_cons, forall_eq_or_imp] at h
    rw [pageCost]
    split
    · have := ih (b - x) h.2
      omega
    · omega

end KafkaReplay
