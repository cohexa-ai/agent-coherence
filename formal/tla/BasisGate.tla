------------------------------ MODULE BasisGate ------------------------------
(* The basis check and the commit under a basis, as the Python coordinator
   runs them (CoordinatorService.check_basis / commit_if_basis). A caller
   records several inputs -- for each, the path, the version read and the
   registration of the record it was read from -- and later asks the
   coordinator whether every one is still what it read (a check), or to write
   ONE target only while every one is (a commit). Proves:

     NoStaleBasisAdmit       a commit under a basis writes its target only
                             while every compared member and the target are
                             at their recorded version (and registration,
                             when one was recorded), whatever landed between
                             the classification and the registry's own
                             transaction. The headline; recipe 20 (drop the
                             compare inside the target's transaction) gives
                             it teeth.
     NoMissedBasisMove       at the compare instant every member off its
                             record is named: a proceed means every member
                             was current then, and a hold names every moved
                             member, never only the first.
     NoMovedTargetCasLeg     the target's compare-and-swap leg never runs on a
                             target that moved or vanished since the
                             classification: a move the registry's compare
                             sees is a basis move, never a version_mismatch
                             refusal. The compare-and-swap preconditions run
                             before that compare; a target gone by then fails
                             them and nothing is written, which
                             TargetPreconditionAction covers as a refusal.
     HoldMeansNothingWritten no answer that says nothing was written (a basis
                             move, a target refusal, the nothing-ran hold) is
                             ever sent for a commit that wrote its target.
     OnlyTargetWritten       (action property) the call writes nothing but its
                             target, once, from the version it recorded.

   THE PROBLEM. An approval written from a plan and a budget is derived from
   inputs the target's own version check cannot see: a peer may commit, delete
   or register again one of those inputs between the read and the act, and
   the target's version is unchanged, so a plain compare-and-swap of the
   target lands on a stale basis. The coordinator closes this with two
   compares: one classification of every member and the target at one
   instant, under one hold of its session lock and then its registry lock;
   then, for a commit, a second compare of every resolved id's VERSION inside
   the registry's own transaction for the target (the in-memory registry's
   lock hold, or one BEGIN IMMEDIATE on SQLite), before any compare-and-swap
   leg.

   WHICH COMPARE CARRIES WHAT (recorded from recipes 20 and 22). The second
   compare reads only the versions of the ids the classification resolved;
   it never compares a registration, and a member the classification found
   no row for is not among its comparands. So the classification carries
   registration identity (a path deleted and registered again, or in memory
   replaced under the same id) and every vanish before the hold; the second
   compare carries every move that lands after the classification. Neither
   alone keeps NoStaleBasisAdmit: dropping the second compare fails it on the
   SQLite arm (recipe 20), and committing on the second compare alone fails
   it on both arms (recipe 22).

   KEY MODELING DECISION (the base choice). STANDALONE -- own state, no
   EXTENDS of the MESI chain, like WorkspaceVersion. The member compare reads
   a row's version and registration and nothing else (classify_member); no
   grant, ownership generation or MESI state enters it. The grant-dependent
   steps belong to the target alone: the compare-and-swap preconditions
   (_admit_cas: the caller's transient state, its M or E grant, the handoff
   fence) and the registry legs other_holder / stale_read_generation. Their
   arbitration is OCC's NoLostUpdate and Fencing's NoStaleApply; here they
   enter as nondeterministic refusals at their code positions. That is SOUND:
   a refusal never writes, so the code's wins are a subset of the model's.
   EXTENDS Fencing would start from its multi-million-state space for no
   hazard the gate can see. NEW here and nowhere in the chain: registration
   identity (Artifacts is a CONSTANT chain-wide), the two compares, and a
   writer outside the coordinator's hold.

   THE TWO ARMS (arm, chosen at Init, constant after).
     memory -- every write takes the registry lock that the hold holds, so no
               write lands while the call is Held (EXACT). Registering a path
               again mints a new registration token, under the same id when
               the record is replaced (the CCSStore delete-and-put) or a new
               id otherwise.
     sqlite -- the registration IS the row id, and a path registered again
               gets a new one. A write may land at ANY moment outside the
               registry's own transaction, including while the call is Held.
               This over-approximates a second read-write handle on the same
               store, which the single-writer lock refuses wherever flock
               exists (SOUND: a superset of the code's interleavings). It is
               the only writer the second compare exists for.

   ABSTRACTIONS.
     A1 (exact) A statement is one step: each lookup, the one basis_rows
        statement, and the registry's transaction (compare plus the target's
        compare-and-swap leg), which excludes every writer for its duration.
     A2 (sound) The SQLite window writer, above.
     A3 (sound) The target preconditions and the registry's grant refusals
        are nondeterministic (a refusal never writes).
     A4 (sound) One door: members are looked up one by one inside the hold
        (the HTTP resolver), then every found id is read in one statement.
        The in-process door finds members by registration in one statement,
        which is this trace with nothing between the lookups and the
        statement; it decides the same (a path names at most one live row and
        a registration at most one record), though a reason label can differ.
        On the in-memory registry a resolve hook finds no row today and holds
        every member as vanished (#768); a hold writes nothing, so the safety
        properties still hold, though the model does not show that hold.
     A5 (exact) The target is compared like a member whether or not the
        basis lists it (basis_comparands, _with_target), so Target \in Paths.
     A6 (exact) Writers are anonymous: no writer identity enters the gate.
     A7 (exact to the contract) "Current" is version equality plus
        registration equality when one was recorded. A member recorded
        without a registration is compared by version only, as the guide
        documents; a rewind that comes back to the recorded version under one
        registration reads as current (the guide's backup-rewind limit).
     A8 (finite-model artifacts) MaxVersion and MaxReregistrations bound the
        writers; the target is recorded below MaxVersion so its win stays in
        bound (GiveUpAction covers a path that cannot be recorded); a removed
        row's version is canonicalised to 1; the call's scratch state is
        cleared when it ends and writers stop then, since every detector is
        set at a gate step; one gate call per behaviour.
     A9 (exact for what ships) A path names at most one live row, and on
        SQLite every registration mints a new id. A caller that registers a
        record again under an id it chose is the guide's documented
        undetected case and is out of the model.

   LIVENESS is not modeled. A caller-supplied deadline bounds each lock wait
   (an in-process call without one waits as long as the lock is held), and
   the watchdog bounds an HTTP call. LockTimeoutAction is enabled whether or
   not a deadline was given, an over-approximation that keeps the safety
   properties sound, so TLC's deadlock check is not liveness evidence: with
   TerminatedAction it shows only that every reachable state has a next
   step.

   DELIBERATELY OUT OF THIS SPEC (owned by tests):
     - bytes, content hashes and their agreement (tests/test_basis_gate_service.py,
       tests/adapters/test_coherent_volume_basis.py);
     - basis_member_unmanaged, which only adds a hold and arises only through
       a resolver (test_a_resolve_hook_answers_unmanaged_vanished_and_replaced);
     - grant, MESI and fence internals of the target's refusals (OCC, Fencing,
       and tests/test_basis_gate_service.py's refusal tests);
     - request validation, the HTTP schema and its 400s, deadline values, the
       answer wire shapes and the recovery map (tests/test_basis_gate_http.py,
       tests/test_basis_vocabulary.py, tests/test_basis_gate_docs.py);
     - what a win does after it writes: landing claims and invalidation
       signals (the commit-landing suites);
     - renames, store resets, backup rewinds, and registries other than the
       in-memory and SQLite ones.

   SENTENCE -> INVARIANT -> MUTANT (formal/tla/README.md, Mutant testing):
     "the commit form compares the basis again inside the target's own
      compare-and-swap"         NoStaleBasisAdmit, NoMovedTargetCasLeg   20, 21
     "compared at one instant, under one hold of the coordinator's locks"
                                NoStaleBasisAdmit                         22, 23
     "it compares versions and registrations"
                                NoMissedBasisMove                         24
     "a hold naming EVERY moved input"
                                NoMissedBasisMove                         25
     an outcome-unknown commit is never told nothing landed
                                HoldMeansNothingWritten                   26
     "a hold writes nothing, and no input is rewritten"
                                OnlyTargetWritten                         27
   Each recipe edits a line carrying a MUTANT BG-n marker below. A change to
   ClassifyAction or RegistryCommitAction, or to the code they stand for
   (_commit_on_held_basis, classify_member, either registry's
   _compare_basis), re-runs recipes 20-25: they are the reachability proofs
   for the branches those actions take.

   CODE CROSS-REFERENCES (the code is authoritative):
     - CoordinatorService.check_basis / commit_if_basis / _commit_on_held_basis
       / _basis_hold / _resolve_basis / _admit_cas, and the helpers
       _classified, _by_registration, _moved_members, _moved_in_transaction,
       _target_refusal -- src/ccs/coordinator/service.py.
     - classify_member, TargetRefusal -- src/ccs/core/basis.py.
     - BasisMoved, basis_comparands, moved_basis_ids --
       src/ccs/coordinator/registry_protocol.py.
     - abort_guard, register_artifact, basis_rows, commit_cas,
       commit_cas_if_basis, _compare_basis -- src/ccs/coordinator/registry.py
       and src/ccs/coordinator/sqlite_registry.py.
     - _basis_resolver, _handle_basis_check, _handle_basis_commit,
       _target_precondition_hold, _run_or_degrade and the basis answer bodies
       -- src/ccs/adapters/claude_code/coordinator_server.py. *)

EXTENDS Naturals

CONSTANTS
    Paths,              \* the paths one call compares: its members and its target (model values)
    Target,             \* the one path a commit writes; compared like a member, listed or not
    MaxVersion,         \* finite version bound (the code is unbounded)
    MaxReregistrations, \* how many times one path may be registered again
    None                \* absent marker (house style)

ASSUME /\ Target \in Paths
       /\ MaxVersion \in Nat /\ MaxVersion >= 2
       /\ MaxReregistrations \in Nat /\ MaxReregistrations >= 1
       \* 0 re-registrations would silently drop every identity trace

VARIABLES
    arm,             \* "memory" | "sqlite"; Init-chosen, constant after
    mode,            \* "check" | "commit"; Init-chosen, constant after
    live,            \* [Paths -> BOOLEAN] -- a row carries the path
    version,         \* [Paths -> 1..MaxVersion] -- the live row's version
    registration,    \* [Paths -> 0..MaxReregistrations] -- the live record's registration
    rowId,           \* [Paths -> 0..MaxReregistrations] -- the live record's id
    phase,           \* the call's step; Held == phase \in {"looking","admitted"}
    recVersion,      \* [Paths -> {None} \cup 1..MaxVersion] -- the recorded version
    recRegistration, \* [Paths -> {None} \cup 0..MaxReregistrations]; None = version-only member
    looked,          \* SUBSET Paths -- members the door has looked up
    foundId,         \* [Paths -> {None} \cup 0..MaxReregistrations] -- the id each lookup found
    answer,          \* the first answer sent (first one wins)
    wrote,           \* this call wrote its target
    staleAdmit,      \* sticky: a target written while a compared path was off its record
    missedMove,      \* sticky: a classification left an off-record member unnamed
    movedTargetLeg   \* sticky: the target's CAS leg ran on a moved or vanished target

storeVars == <<live, version, registration, rowId>>
callVars  == <<phase, recVersion, recRegistration, looked, foundId>>
flagVars  == <<staleAdmit, missedMove, movedTargetLeg>>
bgVars    == <<arm, mode, storeVars, callVars, answer, wrote, flagVars>>

Arms    == {"memory", "sqlite"}
Modes   == {"check", "commit"}
Phases  == {"reading", "recorded", "looking", "admitted", "done"}
Answers == {"none", "proceed", "committed", "rederive", "target_refused",
            "version_unconfirmed", "commit_unconfirmed"}
NothingWritten == {"rederive", "target_refused", "version_unconfirmed"}

NoRecord == [p \in Paths |-> None]
Held == phase \in {"looking", "admitted"}
\* In memory every write takes the registry lock the hold holds.
WriterMayStep == arm = "sqlite" \/ ~Held                         (* MUTANT BG-4 *)
First(a) == IF answer = "none" THEN a ELSE answer
Recordable(p) == live[p] /\ (p = Target => version[p] < MaxVersion)
Current(p) ==
    /\ live[p]
    /\ version[p] = recVersion[p]
    /\ (recRegistration[p] = None \/ registration[p] = recRegistration[p])
RowFor(p, id) == live[p] /\ rowId[p] = id
Found(p) == foundId[p] /= None /\ RowFor(p, foundId[p])
\* classify_member's registration arm
RegistrationDiffers(p) ==
    recRegistration[p] /= None /\ registration[p] /= recRegistration[p]  (* MUTANT BG-5 *)
\* classify_member, first match wins (the unmanaged arm is out of the model)
Classify(p) ==
    IF ~Found(p) THEN "input_vanished"
    ELSE IF RegistrationDiffers(p) THEN "basis_member_replaced"
    ELSE IF version[p] < recVersion[p] THEN "basis_member_replaced"
    ELSE IF version[p] /= recVersion[p] THEN "version_moved"
    ELSE None
\* _classified keeps a member's id only when the statement returned its row
Resolved == [p \in Paths |-> IF Found(p) THEN foundId[p] ELSE None]
\* the version the registry's transaction reads for a resolved id
TxnVersion(p) == IF RowFor(p, foundId[p]) THEN version[p] ELSE None
\* commit_cas's legs before a win: no row raises KeyError; a higher version is
\* version_mismatch, which TargetRefusal refuses to build (ValueError); a
\* lower one is CasCorruption, which the service raises
CasLeg ==
    IF ~RowFor(Target, foundId[Target]) THEN "key_error"
    ELSE IF version[Target] > recVersion[Target] THEN "version_mismatch"
    ELSE IF version[Target] < recVersion[Target] THEN "cas_corruption"
    ELSE "ok"
Finish ==
    /\ phase' = "done"
    /\ recVersion' = NoRecord /\ recRegistration' = NoRecord
    /\ looked' = {} /\ foundId' = NoRecord

--------------------------------------------------------------------
(* Initialization *)
--------------------------------------------------------------------

BGInit ==
    /\ arm \in Arms /\ mode \in Modes
    /\ live = [p \in Paths |-> TRUE]
    /\ version = [p \in Paths |-> 1]
    /\ registration = [p \in Paths |-> 0]
    /\ rowId = [p \in Paths |-> 0]
    /\ phase = "reading"
    /\ recVersion = NoRecord /\ recRegistration = NoRecord
    /\ looked = {} /\ foundId = NoRecord
    /\ answer = "none" /\ wrote = FALSE
    /\ staleAdmit = FALSE /\ missedMove = FALSE /\ movedTargetLeg = FALSE

--------------------------------------------------------------------
(* Writers -- anonymous; a peer's commit, rewind, delete or registration *)
--------------------------------------------------------------------

WriterGuard == phase /= "done" /\ WriterMayStep

\* commit_cas / commit by a peer (through the coordinator, or on SQLite
\* another handle)
WriterCommitAction ==
    /\ WriterGuard
    /\ \E p \in Paths :
        /\ live[p] /\ version[p] < MaxVersion
        /\ version' = [version EXCEPT ![p] = @ + 1]
    /\ UNCHANGED <<arm, mode, live, registration, rowId, callVars, answer, wrote, flagVars>>

\* set_artifact_and_content with an older version (a row's version can drop)
WriterRewindAction ==
    /\ WriterGuard
    /\ \E p \in Paths, v \in 1..MaxVersion :
        /\ live[p] /\ v < version[p]
        /\ version' = [version EXCEPT ![p] = v]
    /\ UNCHANGED <<arm, mode, live, registration, rowId, callVars, answer, wrote, flagVars>>

\* remove_artifact / CoordinatorService.delete
WriterRemoveAction ==
    /\ WriterGuard
    /\ \E p \in Paths :
        /\ live[p]
        /\ live' = [live EXCEPT ![p] = FALSE]
        /\ version' = [version EXCEPT ![p] = 1]
    /\ UNCHANGED <<arm, mode, registration, rowId, callVars, answer, wrote, flagVars>>

\* register_artifact (memory: a new token on every call, under the same id
\* when it replaces a record) / resolve_or_register (SQLite: a new row id)
WriterRegisterAction ==
    /\ WriterGuard
    /\ \E p \in Paths :
        /\ registration[p] < MaxReregistrations
        /\ \/ /\ ~live[p]
              /\ rowId' = [rowId EXCEPT ![p] = registration[p] + 1]
           \/ /\ arm = "memory"
              /\ UNCHANGED rowId
        /\ registration' = [registration EXCEPT ![p] = @ + 1]
        /\ live' = [live EXCEPT ![p] = TRUE]
        /\ version' = [version EXCEPT ![p] = 1]
    /\ UNCHANGED <<arm, mode, callVars, answer, wrote, flagVars>>

--------------------------------------------------------------------
(* The gate call *)
--------------------------------------------------------------------

\* read_for_basis / basis_member: one member, at its own time
RecordAction ==
    /\ phase = "reading"
    /\ \E p \in Paths, withRegistration \in BOOLEAN :
        /\ recVersion[p] = None /\ Recordable(p)
        /\ recVersion' = [recVersion EXCEPT ![p] = version[p]]
        /\ recRegistration' = [recRegistration EXCEPT ![p] =
                                  IF withRegistration THEN registration[p] ELSE None]
        /\ phase' = IF \A q \in Paths \ {p} : recVersion[q] /= None
                    THEN "recorded" ELSE "reading"
    /\ UNCHANGED <<arm, mode, storeVars, looked, foundId, answer, wrote, flagVars>>

\* read_for_basis refuses a path with no row (and the bound artifact)
GiveUpAction ==
    /\ phase = "reading"
    /\ \E p \in Paths : recVersion[p] = None /\ ~Recordable(p)
    /\ Finish
    /\ UNCHANGED <<arm, mode, storeVars, answer, wrote, flagVars>>

\* _basis_hold raises RegistryLockTimeout: nothing was read; the routes
\* answer their nothing-ran hold
LockTimeoutAction ==
    /\ phase = "recorded"
    /\ answer' = First("version_unconfirmed")
    /\ Finish
    /\ UNCHANGED <<arm, mode, storeVars, wrote, flagVars>>

\* _basis_hold: the session lock, then registry.abort_guard
AcquireHoldAction ==
    /\ phase = "recorded"
    /\ phase' = "looking"
    /\ UNCHANGED <<arm, mode, storeVars, recVersion, recRegistration, looked, foundId,
                   answer, wrote, flagVars>>

\* _run_or_degrade: the watchdog answers first. A commit whose abort is set
\* before it wins the guard runs nothing; a check (abort=None) and a commit
\* already inside its hold run on and may still land.
WatchdogAction ==
    /\ answer = "none" /\ phase \in {"recorded", "looking", "admitted"}
    /\ answer' = IF mode = "commit" THEN "commit_unconfirmed"
                 ELSE "version_unconfirmed"                          (* MUTANT BG-7 *)
    /\ IF phase = "recorded" /\ mode = "commit" THEN Finish ELSE UNCHANGED callVars
    /\ UNCHANGED <<arm, mode, storeVars, wrote, flagVars>>

\* the resolver's lookup, once per member inside the hold
LookupAction ==
    /\ phase = "looking"
    /\ \E p \in Paths \ looked :
        /\ foundId' = [foundId EXCEPT ![p] = IF live[p] THEN rowId[p] ELSE None]
        /\ looked' = looked \cup {p}
    /\ UNCHANGED <<arm, mode, storeVars, phase, recVersion, recRegistration,
                   answer, wrote, flagVars>>

\* _resolve_basis's one basis_rows statement, classify_member,
\* _moved_members; a check answers here, a commit holds or goes on
ClassifyAction ==
    /\ phase = "looking" /\ looked = Paths
    /\ LET named == {p \in Paths : Classify(p) /= None}               (* MUTANT BG-6 *)
       IN /\ missedMove' = (missedMove \/ \E p \in Paths : ~Current(p) /\ p \notin named)
          /\ IF named /= {}                                            (* MUTANT BG-3 *)
             THEN /\ answer' = First("rederive")
                  /\ Finish
             ELSE IF mode = "check"
             THEN /\ answer' = First("proceed")
                  /\ Finish
             ELSE /\ phase' = "admitted"
                  /\ foundId' = Resolved
                  /\ UNCHANGED <<recVersion, recRegistration, looked, answer>>
    /\ UNCHANGED <<arm, mode, storeVars, wrote, staleAdmit, movedTargetLeg>>

\* _admit_cas raises (transient caller, M or E caller, handoff fence)
TargetPreconditionAction ==
    /\ phase = "admitted"
    /\ answer' = First("target_refused")
    /\ Finish
    /\ UNCHANGED <<arm, mode, storeVars, wrote, flagVars>>

\* commit_cas's legs, inside the registry's own transaction
CasStep ==
    /\ movedTargetLeg' = (movedTargetLeg \/ CasLeg /= "ok")
    /\ IF CasLeg /= "ok"
       THEN /\ answer' = First("commit_unconfirmed")   \* a raise: outcome unknown over HTTP
            /\ Finish
            /\ UNCHANGED <<storeVars, wrote, staleAdmit, missedMove>>
       ELSE \/ /\ answer' = First("target_refused")    \* other_holder / stale_read_generation
               /\ Finish
               /\ UNCHANGED <<storeVars, wrote, staleAdmit, missedMove>>
            \/ /\ version' = [version EXCEPT ![Target] = @ + 1]       (* MUTANT BG-8 *)
               /\ wrote' = TRUE
               /\ staleAdmit' = (staleAdmit \/ \E p \in Paths : ~Current(p))
               /\ answer' = First("committed")
               /\ Finish
               /\ UNCHANGED <<live, registration, rowId, missedMove>>

\* _commit_on_held_basis -> registry.commit_cas_if_basis: basis_comparands,
\* then _compare_basis over the resolved ids by version only, inside the
\* lock hold (memory) or BEGIN IMMEDIATE (SQLite); BasisMoved -> ROLLBACK ->
\* _moved_in_transaction
RegistryCommitAction ==
    /\ phase = "admitted"
    /\ LET movedTx == {p \in Paths : foundId[p] /= None
                                     /\ TxnVersion(p) /= recVersion[p]}  (* MUTANT BG-1 *)
       IN IF movedTx /= {}
          THEN /\ answer' = First("rederive")
               /\ Finish
               /\ UNCHANGED <<storeVars, wrote, flagVars>>
          ELSE CasStep                                                 (* MUTANT BG-2 *)
    /\ UNCHANGED <<arm, mode>>

TerminatedAction ==
    /\ phase = "done"
    /\ UNCHANGED bgVars

--------------------------------------------------------------------
(* Specification *)
--------------------------------------------------------------------

BGNext ==
    \/ TerminatedAction
    \/ WriterCommitAction \/ WriterRewindAction
    \/ WriterRemoveAction \/ WriterRegisterAction
    \/ RecordAction \/ GiveUpAction \/ LockTimeoutAction \/ AcquireHoldAction
    \/ WatchdogAction \/ LookupAction \/ ClassifyAction
    \/ TargetPreconditionAction \/ RegistryCommitAction

BGSpec == BGInit /\ [][BGNext]_bgVars

--------------------------------------------------------------------
(* Invariants *)
--------------------------------------------------------------------

BGTypeOK ==
    /\ arm \in Arms /\ mode \in Modes
    /\ live \in [Paths -> BOOLEAN]
    /\ version \in [Paths -> 1..MaxVersion]
    /\ registration \in [Paths -> 0..MaxReregistrations]
    /\ rowId \in [Paths -> 0..MaxReregistrations]
    /\ phase \in Phases
    /\ recVersion \in [Paths -> {None} \cup (1..MaxVersion)]
    /\ recRegistration \in [Paths -> {None} \cup (0..MaxReregistrations)]
    /\ looked \subseteq Paths
    /\ foundId \in [Paths -> {None} \cup (0..MaxReregistrations)]
    /\ answer \in Answers /\ wrote \in BOOLEAN
    /\ staleAdmit \in BOOLEAN /\ missedMove \in BOOLEAN /\ movedTargetLeg \in BOOLEAN
    \* well-formedness
    /\ \A p \in Paths : rowId[p] <= registration[p]
    /\ arm = "sqlite" => rowId = registration      \* the registration IS the row id
    /\ phase \in {"recorded", "looking", "admitted"} => \A p \in Paths : recVersion[p] /= None
    /\ phase = "admitted" => mode = "commit"
    /\ wrote => mode = "commit"
    /\ answer = "committed" => wrote
    /\ answer = "proceed" => mode = "check"

\* HEADLINE: the target is written only while every compared path is at its
\* recorded version (and registration, when recorded). Vacuous in the correct
\* spec; recipes 20-23 give it teeth.
NoStaleBasisAdmit == staleAdmit = FALSE

\* At the compare instant every off-record member is named (recipes 24, 25).
NoMissedBasisMove == missedMove = FALSE

\* The target's CAS leg never meets a moved or vanished target (recipes 20-22).
NoMovedTargetCasLeg == movedTargetLeg = FALSE

\* An answer that says nothing was written is never sent for a commit that
\* wrote; wrote is monotone and the answer first-wins, so this state
\* invariant covers every order (recipe 26).
HoldMeansNothingWritten == answer \in NothingWritten => ~wrote

\* Action property (cfg PROPERTY): a step of the call (any step that moves the
\* call's own state) changes no row but the target's, and the target only by
\* the one win, from the recorded version, keeping its record (recipe 27).
CallerStep == <<callVars, answer, wrote>>' /= <<callVars, answer, wrote>>
OnlyTargetWritten ==
    [][ CallerStep =>
          /\ UNCHANGED <<live, registration, rowId>>
          /\ \A p \in Paths \ {Target} : version'[p] = version[p]
          /\ version'[Target] /= version[Target] =>
                 /\ ~wrote /\ wrote'
                 /\ version[Target] = recVersion[Target]
                 /\ version'[Target] = version[Target] + 1 ]_bgVars

==============================================================================
