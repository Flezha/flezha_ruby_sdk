# frozen_string_literal: true

# Twins of the reference's durable structured steps fixtures
# (test/apps/rust_runner/src/steps.rs and steps_loop.rs) under the same
# factory ids, tasklet names, channel names and output bytes.
#
# Entry payloads and plugin frames are UTF-8 text on the wire, as in the
# reference: every entry names the text codec, and a bare `.output(name)` sends a
# String as UTF-8 here as it does there. An inter-tasklet hop between two Ruby
# tasklets carries MessagePack, and the core derives that channel's journal
# codec from the channel's kind, so no fixture declares one.

require "flezha"

require_relative "fixtures_state"

module Fixtures
  # -- the release gate -----------------------------------------------------

  RELEASE_ENV = "FLEZHA_STEPS_E2E_RELEASE"

  # Nothing ever pushes to this queue: it is the park itself, not a handoff.
  RELEASE_GATE = Thread::Queue.new

  # Hold this activation until a runner boots with the release variable set.
  #
  # The harness kills the first runner and launches its replacement with the
  # variable present, so the gate is a boot-time decision: never answering on
  # the first runner, returning at once on the second.
  #
  # A queue rather than a timed wait, for two reasons. `Thread::Queue#pop` is
  # scheduler-aware, so one spelling parks a pool worker under the thread
  # executor and yields the fiber under the fiber one — the runner keeps
  # answering control pings either way, and a sibling tasklet stays
  # dispatchable. And it holds no timer, so nothing here polls.
  def self.block_until_released
    RELEASE_GATE.pop unless ENV.key?(RELEASE_ENV)
  end

  # Park at `point` when this runner was booted to hold there, until the release.
  def self.hold_at(point)
    block_until_released if ENV["FLEZHA_STEPS_E2E_HOLD"] == point
  end

  # Insert into a sorted, de-duplicated array.
  #
  # The reference's `SeenState` is a `BTreeSet<String>`, chosen because a set
  # keeps snapshot bytes deterministic (steps.rs:50). A Set has no durable
  # form here — the codec refuses one where the state is declared — so the twin
  # is the array it would decode to, kept sorted for the same determinism and
  # idempotent on insert for the same re-run after a resume.
  def self.insert_sorted(items, value)
    at = items.index { |item| item >= value }
    return items.push(value) if at.nil?

    items.insert(at, value) unless items[at] == value
    items
  end

  # -- the two shared tasklet shapes --------------------------------------

  # The reference's `durable_step!` macro (steps.rs:66): a String -> String
  # step committing one idempotent Change keyed by its own name, so a re-run
  # after a resume folds to the state it already had.
  #
  # The macro parameterises the emit and the compensation. `recorded` and
  # `gated?` are the two axes the reference varies by hand-writing the
  # tasklet instead — the value journaled, and whether the step waits for the
  # release gate BEFORE recording it. Carrying all four as overridable methods
  # is what lets every durable tasklet here be a subclass with one line.
  class DurableStep < Flezha::Tasklet
    def init_state(_cell_key) = { items: [] }
    def apply_change(state, change) = Fixtures.insert_sorted(state[:items], change[:insert])

    # The value this step journals, or nil for none.
    def recorded(_input) = self.class.tasklet_name
    # Whether it waits for the gate before journaling anything.
    def gated?(_input) = false
    # What it releases, emitted through the ctx.
    def released(input, ctx) = ctx.emit(input)

    def run(input, ctx)
      Fixtures.block_until_released if gated?(input)
      value = recorded(input)
      ctx.change({ insert: value }) unless value.nil?
      released(input, ctx)
    end
  end

  # A durable step that compensates by emitting one undo record. A
  # crash-resumed compensation reconstructs completed stages with EMPTY
  # outputs, so the hook records its undo unconditionally.
  class UndoingStep < DurableStep
    def undo_record = "undone"
    def compensate(_outputs, ctx) = ctx.emit(undo_record)
  end

  # -- echo_steps --------------------------------------------------------
  #
  # One tasklet, run once (steps.rs): its single pass runs on the first
  # message and emits it back, so the pass ends and the controller
  # deregisters the instance.

  class Echo < Flezha::Tasklet
    tasklet_name "echo"
    def run(input, ctx) = ctx.emit("echo:#{input}")
  end

  class EchoSteps < Flezha::Relay
    factory_id "echo_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels { |c| c.input("in", codec: :text).into(Echo).output("out") }
  end

  # -- typed_once_steps --------------------------------------------------
  #
  # A `once` steps relay whose entry decodes JSON: its one pass runs over the
  # message it was spawned or sent with, prints what it read, emits it to the
  # `placed` output and completes with it.

  class OncePlaced < Flezha::Tasklet
    tasklet_name "once_placed"

    def run(input, ctx)
      text = input.fetch(:text).to_s
      puts("once_ran #{text}")
      $stdout.flush
      ctx.complete(text)
      ctx.emit("placed:#{text}")
    end
  end

  class TypedOnceSteps < Flezha::Relay
    factory_id "typed_once_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels { |c| c.input("order", codec: :json).into(OncePlaced).output("placed") }
  end

  # -- commit_block_steps / sync_durable_steps ------------------------
  #
  # Task A commits durable state, task B blocks until the resumed runner sets
  # the release variable — so a SIGKILL lands with A's state already on the WAL
  # and B never finished. `sync_durable_steps` is the same chain declaring
  # SYNCHRONOUS remote durability, which is what lets the kill-the-disk drill
  # destroy the state directory and still resume with A committed.

  class CommitA < DurableStep
    tasklet_name "commit_a"
  end

  class BlockB < Flezha::Tasklet
    tasklet_name "block_b"
    def run(_input, _ctx) = Fixtures.block_until_released
  end

  COMMIT_BLOCK_CHAIN = lambda do |c|
    c.input("in", codec: :text).into(CommitA).named("mid").into(BlockB)
  end

  class CommitBlockSteps < Flezha::Relay
    factory_id "commit_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels(&COMMIT_BLOCK_CHAIN)
  end

  class SyncDurableSteps < Flezha::Relay
    factory_id "sync_durable_steps"
    run :steps
    durable :remote
    channels(&COMMIT_BLOCK_CHAIN)
  end

  # -- effect_block_steps ---------------------------------------------------
  #
  # The one tasklet makes two outside calls side by side through
  # `ctx.effect`, the second blocking in its block until released. The input
  # names a file each block appends one line to per run, so a SIGKILL after the
  # first was kept and a resume on a released runner shows whether either ran
  # again.

  def self.count_run(path)
    File.open(path, "a") { |runs| runs.write("ran\n") }
    "answer"
  end

  class EffectBlock < Flezha::Tasklet
    tasklet_name "effect_block"
    def run(input, ctx)
      search = Thread.new do
        ctx.effect("search") do
          Fixtures.block_until_released
          Fixtures.count_run(input)
        end
      end
      ctx.effect("model") { Fixtures.count_run(input) }
      search.value
    end
  end

  class EffectBlockSteps < Flezha::Relay
    factory_id "effect_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels { |c| c.input("in", codec: :text).into(EffectBlock) }
  end

  # `effect_flow`: the same call in a flow relay at the default tier, which
  # keeps no input log, so nothing re-runs an input and nothing is kept.
  class EffectOnce < Flezha::Tasklet
    tasklet_name "effect_once"
    def run(input, ctx)
      ctx.effect("model") { Fixtures.count_run(input) }
      nil
    end
  end

  class EffectFlow < Flezha::Relay
    factory_id "effect_flow"
    channels { |c| c.input("in", codec: :text).into(EffectOnce) }
  end

  # -- optout_commit_block --------------------------------------------------
  #
  # The opt-out twin with a live mid-chain signal: task A's output also reaches
  # a plugin output, so the crash-resume drill can observe the mid-run point
  # without durable state. A crash re-runs the chain from the top, so the output
  # sees A's marker once per run and no journal file exists.

  class OptoutCommitBlock < Flezha::Relay
    factory_id "optout_commit_block"
    run :steps
    durable false
    channels do |c|
      c.input("in", codec: :text).into(CommitA)
       .output("mid", encode: ->(value) { "a-ran:#{value}" })
       .into(BlockB)
    end
  end

  # -- tier_commit_block_steps -------------------------------------------
  #
  # The keyed hybrid twin. Task A commits durable state AND emits
  # `committed:<input>` under a stable key on a keyed hybrid channel; task B
  # blocks. A SIGKILL lands with A's stage committed and B unfinished, and the
  # resume re-runs B alone.

  class TierCommitA < DurableStep
    tasklet_name "tier_commit_a"
    def released(input, ctx) = ctx.emit("committed:#{input}", key: "job")
  end

  class TierCommitBlockSteps < Flezha::Relay
    factory_id "tier_commit_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(TierCommitA).keyed
       .output("mid")
       .into(BlockB)
    end
  end

  # -- saga_block_steps --------------------------------------------------
  #
  # SA and SB commit durable state and compensate; SC fails, triggering
  # reverse-order rollback (SB then SA). SA's compensation BLOCKS, so a SIGKILL
  # lands mid-rollback with SB's done-marker already durable — the respawn
  # finishes SA and SKIPS the already-done SB.

  class SagaA < DurableStep
    tasklet_name "saga_a"
    def compensate(_outputs, _ctx) = Fixtures.block_until_released
  end

  class SagaB < DurableStep
    tasklet_name "saga_b"
    def compensate(_outputs, _ctx) = nil
  end

  class SagaC < Flezha::Tasklet
    tasklet_name "saga_c"
    def run(_input, _ctx) = raise("saga_c always fails")
  end

  class SagaBlockSteps < Flezha::Relay
    factory_id "saga_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(SagaA).named("s1")
       .into(SagaB).named("s2")
       .into(SagaC)
    end
  end

  # -- keyed_block_steps / keyed_saga_steps ---------------------------
  #
  # The entry's comma-separated key list is split into one value per key, and
  # a `key_by` on that value mints one Cell per key of a durable compensable
  # tasklet that declares no keys; each Cell commits one idempotent change. The
  # third tasklet blocks until the release variable, or fails, so the keyed
  # stage is rolled back once per key.

  class KeySplit < Flezha::Tasklet
    tasklet_name "key_split"

    def run(input, ctx)
      input.split(",").each { |key| ctx.emit(key) }
      nil
    end
  end

  class KeyedCommit < DurableStep
    tasklet_name "keyed_commit"
    def compensate(_outputs, _ctx) = nil
  end

  class KeyedFail < Flezha::Tasklet
    tasklet_name "keyed_fail"
    def run(_input, _ctx) = raise("keyed_fail always fails")
  end

  KEYED_COMMITS = lambda do |c|
    c.input("in", codec: :text).into(KeySplit).named("keys")
     .key_by { |key| key }
     .into(KeyedCommit).named("committed")
  end

  class KeyedBlockSteps < Flezha::Relay
    factory_id "keyed_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels { |c| KEYED_COMMITS.call(c).into(BlockB) }
  end

  class KeyedSagaSteps < Flezha::Relay
    factory_id "keyed_saga_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels { |c| KEYED_COMMITS.call(c).into(KeyedFail) }
  end

  # -- outbox_block_steps ------------------------------------------------
  #
  # A steps output's identity. Task A commits durable state AND emits once,
  # keyed `k` with one metadata pair, on a keyed hybrid channel; the output
  # rides A's Cell record and reaches the output once A's stage commits. Task B
  # blocks, so a SIGKILL lands with A committed and B unfinished.

  class OutboxA < DurableStep
    tasklet_name "commit_a"
    def released(input, ctx) = ctx.emit(input, key: "k", metadata: { "trace" => "t1" })
  end

  class OutboxBlockSteps < Flezha::Relay
    factory_id "outbox_block_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(OutboxA).keyed
       .output("mid", encode: ->(value) { "a-out:#{value}" })
       .into(BlockB)
    end
  end

  # -- undo_outbox_steps -------------------------------------------------
  #
  # A compensation's undo output. Task UA commits, emits its forward output on
  # a hybrid plugin channel, and compensates by EMITTING an undo record, which
  # rides UA's Cell's own record and is released once the `compensated` entry
  # naming it is durable. Task C fails immediately, so the chain always rolls
  # back; the hook BLOCKS, so on the first runner the SIGKILL lands before the
  # undo was written. The respawn re-runs the outstanding hook, whose done
  # marker never landed, and the undo is delivered exactly once.

  class UndoOutboxA < DurableStep
    tasklet_name "undo_outbox_a"

    def compensate(_outputs, ctx)
      Fixtures.block_until_released
      ctx.emit("undone")
    end
  end

  class UndoOutboxC < Flezha::Tasklet
    tasklet_name "undo_outbox_c"
    def run(_input, _ctx) = raise("undo_outbox_c always fails")
  end

  class UndoOutboxSteps < Flezha::Relay
    factory_id "undo_outbox_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(UndoOutboxA)
       .output("mid", encode: ->(value) { "out:#{value}" })
       .into(UndoOutboxC)
    end
  end

  # -- failed_stage_steps ------------------------------------------------
  #
  # A failed stage delivers nothing. The entry's two values reach one
  # `failed_stage` Cell in order: the first emits on a plugin channel, so the
  # Cell's record carries an output; the second fails, so the stage never
  # commits and no marker ever names that record.

  class FailedStage < Flezha::Tasklet
    tasklet_name "failed_stage"

    def run(input, ctx)
      raise "failed_stage fails on b" if input == "b"

      ctx.emit(input)
    end
  end

  class FailedStageSteps < Flezha::Relay
    factory_id "failed_stage_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(KeySplit).into(FailedStage)
       .output("mid", encode: ->(value) { "lost:#{value}" })
    end
  end

  # -- branch_steps ------------------------------------------------------
  #
  #     BranchA ─┬─▶ BranchB ─▶ BranchD
  #              └─▶ BranchC
  #
  # The tasklet TREE (steps.rs:352). Every tasklet commits durable state
  # and compensates by emitting an undo record, so both tree behaviours are
  # observable at one output:
  #
  #   * crash-resume — BranchD BLOCKS, so the SIGKILL lands with A, B and C
  #     committed and only D's subtree outstanding. The respawn re-runs D
  #     alone, seeded from B's journaled edge, so the sibling branch's `c:`
  #     marker appears exactly ONCE across both runs.
  #   * compensation — with FLEZHA_BRANCH_FAIL armed, BranchD fails instead of
  #     blocking. A, B and C have all completed, so the rollback unwinds the
  #     two branches before the root they share: `undo-c`, `undo-b`, `undo-a`.
  #
  # The inter-task channels are hybrid, which is what makes a non-leaf
  # tasklet's forward and undo output visible at the output.

  BRANCH_FAIL_ENV = "FLEZHA_BRANCH_FAIL"

  class BranchA < UndoingStep
    tasklet_name "branch_a"
    def undo_record = "undo-a"
  end

  class BranchB < UndoingStep
    tasklet_name "branch_b"
    def undo_record = "undo-b"
  end

  # The sibling leaf: emits straight to the output, and its undo does too.
  class BranchC < UndoingStep
    tasklet_name "branch_c"
    def undo_record = "undo-c"
    def released(input, ctx) = ctx.emit("c:#{input}")
  end

  # The deep leaf under BranchB: blocks (crash-resume), or fails (compensation).
  class BranchD < Flezha::Tasklet
    tasklet_name "branch_d"

    def run(input, ctx)
      raise "branch_d failed" if ENV.key?(BRANCH_FAIL_ENV)

      Fixtures.block_until_released
      ctx.emit("d:#{input}")
    end
  end

  class BranchSteps < Flezha::Relay
    factory_id "branch_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      # One channel, two consumers: THE fan-out. Both branches read exactly
      # what BranchA released on it (held handle, wired twice).
      mid = c.input("in", codec: :text).into(BranchA)
             .output("mid", encode: ->(value) { "a:#{value}" })
      # Fail fast into the one tasklet that fails: the compensation scenario
      # is about the rollback order, not the ladder that precedes it.
      mid.into(BranchB)
         .output("bmid", encode: ->(value) { "b:#{value}" })
         .retry_max(1)
         .into(BranchD).output("d_out")
      mid.into(BranchC).output("c_out")
    end
  end

  # -- diamond_steps -----------------------------------------------------
  #
  #     DiamA ─┬─▶ DiamB1 ─▶ DiamB2(blocks) ─┬─▶ DiamJoin
  #            └─▶ DiamC ────────────────────┘
  #
  # The fan-in DAG (steps.rs:475). The join accumulates BOTH arms' outputs
  # and is dispatched exactly once, after both commit. DiamB2 blocks one level
  # BELOW its sibling arm — siblings commit at one level barrier — so a SIGKILL
  # lands with A, B1 and C committed and B2 mid-run: the respawn re-runs B2
  # alone, and the join runs once with C's JOURNALED handoff banked and B2's
  # fresh output appended, so `c:` appears exactly once across both runs.

  class DiamA < DurableStep
    tasklet_name "diam_a"
  end

  class DiamB1 < DurableStep
    tasklet_name "diam_b1"
  end

  # Waits BEFORE its change and its emit, so the kill window is deterministic:
  # B2 is always the uncommitted producer while the sibling arm has committed.
  class DiamB2 < DurableStep
    tasklet_name "diam_b2"
    def recorded(_input) = "diam_b"
    def gated?(_input) = true
    def released(input, ctx) = ctx.emit("b:#{input}")
  end

  class DiamC < DurableStep
    tasklet_name "diam_c"
    def released(input, ctx) = ctx.emit("c:#{input}")
  end

  # The join: one `j:`-tagged record per accumulated contribution.
  class DiamJoin < Flezha::Tasklet
    tasklet_name "diam_join"
    def run(input, ctx) = ctx.emit("j:#{input}")
  end

  class DiamondSteps < Flezha::Relay
    factory_id "diamond_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      # Held handle wired twice = the fan-out; two arms naming DiamJoin with no
      # node name = the fan-in, since two unnamed mentions are one node.
      fan = c.input("in", codec: :text).into(DiamA)
             .output("dfan", encode: ->(value) { "a:#{value}" })
      fan.into(DiamB1).named("db1")
         .into(DiamB2).output("db2")
         .into(DiamJoin)
      fan.into(DiamC).output("dc")
         .into(DiamJoin).output("j_out")
    end
  end

  # -- retry_steps -------------------------------------------------------
  #
  # The per-cell retry ladder (steps.rs:607). Task RA commits durable
  # state, forwards on a hybrid channel, and compensates by emitting an undo
  # record; `retry_flaky` fails its first FLEZHA_STEPS_RETRY_FAILS attempts
  # (none by default — each scenario arms it) and then emits
  # `attempt:<n>:<input>`. One armed failure is absorbed by the ladder, so the
  # run completes and the output sees attempt 2; arming more failures than the
  # ladder has attempts exhausts it, RA rolls back and the run reports an error.

  RETRY_FAILS_ENV = "FLEZHA_STEPS_RETRY_FAILS"

  class RetryA < UndoingStep
    tasklet_name "retry_a"
  end

  class RetryFlaky < Flezha::Tasklet
    tasklet_name "retry_flaky"
    # Attempts made in this process. A retry re-runs the tasklet of the same
    # instance in place, so a process-wide counter is the whole ladder's view;
    # every worker thread shares this memory, so a mutex is enough.
    ATTEMPTS = { made: 0 }
    ATTEMPTS_LOCK = Mutex.new

    def run(input, ctx)
      attempt = ATTEMPTS_LOCK.synchronize { ATTEMPTS[:made] += 1 }
      raise "flaky attempt #{attempt}" if attempt <= ENV.fetch(RETRY_FAILS_ENV, "").to_i

      ctx.emit("attempt:#{attempt}:#{input}")
    end
  end

  class RetrySteps < Flezha::Relay
    factory_id "retry_steps"
    run :steps
    durable FIXTURE_DURABLE
    channels do |c|
      c.input("in", codec: :text).into(RetryA)
       .output("mid", encode: ->(value) { "res:#{value}" })
       .into(RetryFlaky).output("out")
    end
  end

  # -- the durable loop family ----------------------------------------------
  #
  # chat_loop_steps is the durable-loop + suspension shape
  # (steps_loop.rs:8). One iteration per inbox item: TURN commits the turn
  # to Cell state, so a resumed iteration is visible in the WAL, and REPLY
  # emits the answer to the output. Between turns the loop finds an empty inbox
  # at a committed boundary and PARKS — the instance is evicted and rehydrated
  # by the next message. The turn whose payload is the crash turn BLOCKS while
  # the release variable is unset, so a SIGKILL lands with the earlier
  # iterations durable and that one in flight. Keying the block on the payload
  # rather than on an invocation count keeps it deterministic across the
  # park/rehydrate cycles, which re-run the driver but not the turns. The turn
  # `bye` records nothing, still reaches REPLY, and completes the instance with
  # the number of turns TURN holds, so the session ends once that iteration
  # commits.
  #
  # stateless_loop_steps is the same loop MINUS its stateful first
  # tasklet: ChatReply alone holds no per-Cell state, so nothing writes an
  # Cell WAL and the instance's task-journal reaches the driver only if it
  # rides the bind itself.
  #
  # chat_rewind_steps is the loop whose replying tasklet can be undone.
  # The undo handle lives in Cell state, because a rewind's compensation is
  # rebuilt from the journal and is handed NO retained outputs, so the hook
  # reads the last thing it said, retracts it and pops it.

  CRASH_TURN = "mid-crash"
  BYE_TURN = "bye"

  class ChatTurn < DurableStep
    tasklet_name "chat_turn"
    # Keyed by the turn, so the record count is the number of DISTINCT turns
    # that ran; a re-run of a committed iteration would show up.
    def recorded(input) = input == BYE_TURN ? nil : input
    def gated?(input) = input == CRASH_TURN

    def released(input, ctx)
      ctx.complete(ctx.state[:items].size.to_s) if input == BYE_TURN
      ctx.emit(input)
    end
  end

  class ChatReply < Flezha::Tasklet
    tasklet_name "chat_reply"
    def run(input, ctx) = ctx.emit("reply:#{input}")
  end

  class ChatReplyUndoable < Flezha::Tasklet
    tasklet_name "chat_reply_undoable"
    def init_state(_cell_key) = { said: [] }

    def apply_change(state, change)
      change.key?(:said) ? state[:said].push(change[:said]) : state[:said].pop
    end

    def run(input, ctx)
      ctx.change({ said: input })
      ctx.emit("reply:#{input}")
    end

    def compensate(_outputs, ctx)
      turn = ctx.state[:said].last
      return if turn.nil?

      ctx.change({ retracted: true })
      ctx.emit("retract:#{turn}")
    end
  end

  # A loop here ends on an external stop, or on `bye` where ChatTurn runs; the
  # duration backstop keeps a stray instance from outliving the test run. The
  # knobs are declared once and inherited; `factory_id` deliberately is not.
  class LoopSteps < Flezha::Relay
    run steps: { each: :per_input }
    durable FIXTURE_DURABLE
    max_duration_ms 600_000
  end

  class ChatLoopSteps < LoopSteps
    factory_id "chat_loop_steps"
    channels do |c|
      c.input("in", codec: :text).into(ChatTurn).named("mid")
       .into(ChatReply).output("out")
    end
  end

  class StatelessLoopSteps < LoopSteps
    factory_id "stateless_loop_steps"
    channels do |c|
      c.input("in", codec: :text).into(ChatReply)
       .output("out")
    end
  end

  # keyed_loop_steps is a durable per-input loop keyed on its entry edge
  # by the text before the first `:`, so one Cell counts one symbol's messages
  # and emits `<symbol>:<count>`: the shape a partition group of steps relay
  # members takes.
  class KeyedLoopCount < Flezha::Tasklet
    tasklet_name "keyed_loop_count"
    def init_state(_cell_key) = { value: 0 }
    def apply_change(state, change) = state[:value] += change[:delta]

    def run(input, ctx)
      symbol = PREFIX.call(input)
      ctx.change({ delta: 1 })
      ctx.emit("#{symbol}:#{ctx.state[:value]}")
      nil
    end
  end

  class KeyedLoopSteps < LoopSteps
    factory_id "keyed_loop_steps"
    channels do |c|
      c.input("trades", codec: :text).key_by { |value| PREFIX.call(value) }
       .into(KeyedLoopCount)
       .output("keyed_loop_steps_out")
    end
  end

  class ChatRewindSteps < LoopSteps
    factory_id "chat_rewind_steps"
    channels do |c|
      c.input("in", codec: :text).into(ChatTurn).named("mid")
       .into(ChatReplyUndoable).output("out")
    end
  end

  # failing_turn_loop_steps: a session whose turn can fail after `note`
  # committed. `note` records each message and its undo moves the latest one to
  # `undone`; `answer` replies `re:<message>` on the output `answer`, and fails on
  # `boom` always, on `boom-once` while the release env is unset (the first
  # runner of a crash drill), and on `boom-until-healed` until a `heal` turn set
  # its state. failing_turn_undo_all_steps is the same under
  # all-or-nothing.
  class Note < Flezha::Tasklet
    tasklet_name "note"
    def init_state(_cell_key) = { notes: [], undone: [] }

    def apply_change(state, change)
      if change.key?(:noted)
        state[:notes].push(change[:noted])
      elsif !state[:notes].empty?
        state[:undone].push(state[:notes].pop)
      end
    end

    def run(input, ctx)
      ctx.change({ noted: input })
      ctx.emit(input)
    end

    def compensate(_outputs, ctx) = ctx.change({ undone: true })
  end

  class Answer < Flezha::Tasklet
    tasklet_name "answer"
    def init_state(_cell_key) = { healed: false }
    def apply_change(state, _change) = state[:healed] = true

    def run(input, ctx)
      raise "answer refused #{input}" if fails?(input, ctx.state)

      ctx.change({ healed: true }) if input == "heal"
      ctx.emit("re:#{input}")
    end

    private

    def fails?(input, state)
      input == "boom" ||
        (input == "boom-once" && !ENV.key?(RELEASE_ENV)) ||
        (input == "boom-until-healed" && !state[:healed])
    end
  end

  class FailingTurnLoopSteps < LoopSteps
    factory_id "failing_turn_loop_steps"
    run steps: { each: :per_input, on_failure: :keep_progress }
    channels do |c|
      c.input("in", codec: :text).into(Note).named("noted")
       .into(Answer).output("answer")
    end
  end

  class FailingTurnUndoAllSteps < LoopSteps
    factory_id "failing_turn_undo_all_steps"
    run steps: { each: :per_input, on_failure: :undo_all }
    channels do |c|
      c.input("in", codec: :text).into(Note).named("noted")
       .into(Answer).output("answer")
    end
  end

  # The reply that blocks on the turn `reply-crash` while the release env is
  # unset, after the root has committed.
  REPLY_CRASH_TURN = "reply-crash"

  class BlockingReply < Flezha::Tasklet
    tasklet_name "blocking_reply"

    def run(input, ctx)
      Fixtures.block_until_released if input == REPLY_CRASH_TURN
      ctx.emit("reply:#{input}")
    end
  end

  # The chat loop with the block moved AFTER the root's commit, so a SIGKILL
  # lands between a root's `task_committed` and the pass's `iter_committed`.
  class ReplyBlockLoopSteps < LoopSteps
    factory_id "reply_block_loop_steps"
    channels do |c|
      c.input("in", codec: :text).into(ChatTurn).named("mid")
       .into(BlockingReply).output("out")
    end
  end

  # -- the bench chains -----------------------------------------------------
  #
  # What `mix bench.steps --scenario chain` drives (steps_loop.rs:232): K
  # durable pass-through steps in a line, the payload unchanged, so the output
  # receives the seed input and the bench reads its own seq and send timestamp
  # back. Each chain position needs its own tasklet, so the sixteen are
  # generated rather than written out; the edge names follow the reference,
  # which spells them from the step TYPE rather than from the tasklet name.

  BENCH_STEPS = (0..15).map do |at|
    Class.new(DurableStep) { tasklet_name "bench_s#{at}" }
  end.freeze

  def self.bench_chain(id, steps, persist)
    Class.new(Flezha::Relay) do
      factory_id id
      run :steps
      durable(persist ? :local : false)
      channels do |c|
        edge = c.input("in", codec: :text).into(BENCH_STEPS[0])
        (1...steps).each { |at| edge = edge.named("edge_BenchS#{at}").into(BENCH_STEPS[at]) }
        edge.output("out")
      end
    end
  end

  BENCH_CHAINS = [
    bench_chain("bench_chain_1", 1, true),
    bench_chain("bench_chain_4", 4, true),
    bench_chain("bench_chain_16", 16, true),
    bench_chain("bench_chain_optout_4", 4, false)
  ].freeze

  # -- bench_loop_steps --------------------------------------------------
  #
  # The long-lived loop the `turns` scenario drives (steps_loop.rs:359): the
  # chat loop's shape with a BOUNDED per-turn state, so a million-turn soak
  # snapshots the same few bytes at every iteration. With
  # `FLEZHA_BENCH_WAKE_AFTER_MS` set each turn arms a timer that far out, whose
  # firing sends the bench's wake marker, `wake:<fired_at>`, for the timer-wake measurements.

  WAKE_AFTER_ENV = "FLEZHA_BENCH_WAKE_AFTER_MS"

  class BenchTurn < Flezha::Tasklet
    tasklet_name "bench_turn"
    def init_state(_cell_key) = { turns: 0, last: "" }

    def apply_change(state, change)
      state[:turns] += 1
      state[:last] = change[:turn]
    end

    def run(input, ctx)
      ctx.change({ turn: input })
      after = Integer(ENV.fetch(WAKE_AFTER_ENV, ""), exception: false)
      ctx.timer_after(after) if after && after >= 0
      ctx.emit(input)
    end

    def on_timer(firing, ctx) = ctx.emit("wake:#{firing[:scheduled_at]}")
  end

  class BenchLoopSteps < LoopSteps
    factory_id "bench_loop_steps"
    # A day, not the chat loop's ten minutes: a soak outlives 600 s.
    max_duration_ms 24 * 3_600_000
    channels do |c|
      c.input("in", codec: :text).into(BenchTurn).named("mid")
       .into(ChatReply).output("out")
    end
  end

  # -- timer_loop_steps --------------------------------------------------
  #
  # `in -> tick -> tock -> out`, a per-input loop whose `tick` arms a
  # processing-time timer of the delay `after:<ms>` names and emits
  # `armed:<at>`; its firing emits `fired:<at>` and opens a pass of its own.
  # `slow:<ms>` holds `tick` that long, for a firing due mid-pass (steps.rs).
  # On a runner booted with `FLEZHA_STEPS_E2E_HOLD` the firing parks at the
  # gate: `timer` inside `on_timer`, before `tick` commits; `tock` in `tock`, after.

  class TimerTick < Flezha::Tasklet
    tasklet_name "tick"
    def init_state(_cell_key) = { items: [] }
    def apply_change(state, change) = Fixtures.insert_sorted(state[:items], change[:insert])

    def run(input, ctx)
      if input.start_with?("after:")
        at = ctx.timer_after(millis(input, "after:"))
        ctx.change({ insert: "armed:#{at}" })
        return ctx.emit("armed:#{at}")
      end
      sleep(millis(input, "slow:") / 1000.0) if input.start_with?("slow:")
      ctx.emit(input)
    end

    def on_timer(firing, ctx)
      Fixtures.hold_at("timer")
      ctx.emit("fired:#{firing[:scheduled_at]}")
    end

    private

    def millis(input, prefix) = Integer(input.delete_prefix(prefix), exception: false) || 0
  end

  class TimerTock < Flezha::Tasklet
    tasklet_name "tock"

    def run(input, ctx)
      Fixtures.hold_at("tock") if input.start_with?("fired:")
      ctx.emit("tock:#{input}")
    end
  end

  class TimerLoopSteps < LoopSteps
    factory_id "timer_loop_steps"
    channels do |c|
      c.input("in", codec: :text).into(TimerTick).named("ticked").into(TimerTock).output("out")
    end
  end

  # -- event_timer_steps -------------------------------------------------
  #
  # An entry-fed tasklet whose clock is the message's leading event time; each
  # message arms an event-time timer 100 later and emits `seen:<t>`, and the
  # firing emits `fired:<at>` (steps.rs).

  class EventTick < Flezha::Tasklet
    tasklet_name "event_tick"
    def init_state(_cell_key) = { items: [] }
    def apply_change(state, change) = Fixtures.insert_sorted(state[:items], change[:insert])
    def event_time(input) = Integer(input.to_s.split(":", 2).first, exception: false) || 0

    def run(_input, ctx)
      at = ctx.timer_at_event_time(ctx.now + 100)
      ctx.change({ insert: "armed:#{at}" })
      ctx.emit("seen:#{ctx.now}")
    end

    def on_timer(firing, ctx) = ctx.emit("fired:#{firing[:scheduled_at]}")
  end

  class EventTimerSteps < LoopSteps
    factory_id "event_timer_steps"
    channels { |c| c.input("in", codec: :text).into(EventTick).output("out") }
  end

  # -- static_cell_steps -------------------------------------------------
  #
  # A per-input loop whose one tasklet declares three static cells and routes
  # every message to two of them; each cell that runs emits `<cell key>:<message>`,
  # so one message yields exactly two outputs (steps.rs).

  class StaticCellStep < Flezha::Tasklet
    tasklet_name "static_cell_step"
    cell_keys "a", "b", "c"

    def cells_for(_input) = %w[a b]

    def run(input, ctx)
      ctx.emit("#{ctx.cell_key}:#{input}")
      nil
    end
  end

  class StaticCellSteps < LoopSteps
    factory_id "static_cell_steps"
    channels { |c| c.input("in", codec: :text).into(StaticCellStep).output("out") }
  end

  # call_turn: a durable per-input loop whose turn's output answers the
  # outside call.
  class CallTurnStep < Flezha::Tasklet
    tasklet_name "call_turn"
    def run(input, ctx) = ctx.emit(input)
  end

  class CallTurn < LoopSteps
    factory_id "call_turn"
    channels { |c| c.input("in", codec: :text).into(CallTurnStep).output }
  end

  # Every steps relay this app registers, in the reference's order.
  STEPS = [
    EchoSteps, TypedOnceSteps, CommitBlockSteps, SyncDurableSteps, EffectBlockSteps, EffectFlow,
    OptoutCommitBlock,
    TierCommitBlockSteps, SagaBlockSteps, KeyedBlockSteps, KeyedSagaSteps,
    OutboxBlockSteps, UndoOutboxSteps, FailedStageSteps,
    ChatLoopSteps, StatelessLoopSteps, KeyedLoopSteps, ChatRewindSteps,
    FailingTurnLoopSteps, FailingTurnUndoAllSteps,
    ReplyBlockLoopSteps,
    RetrySteps,
    BranchSteps, DiamondSteps, *BENCH_CHAINS, BenchLoopSteps,
    StaticCellSteps, TimerLoopSteps, EventTimerSteps, CallTurn
  ].freeze
end
