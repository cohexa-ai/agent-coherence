---------------------------- MODULE EffectRecord ----------------------------
(* An owner lease, a takeover and a fence token for effect records.

   A DESIGN MODEL. The package keeps effect records (effect_begin and
   effect_settle in src/ccs/coordinator/service.py), but it has no lease, no
   takeover and no token yet. This spec is the protocol they are to follow.
   Nothing here is a claim about a released version.

   THE PROBLEM. A worker records an effect as `unknown` under a key, sends one
   write to a destination, and settles the record. If it dies in between, the
   record stays `unknown`, and nobody can tell from the record whether the
   write landed. Another worker may only go on if the first one can no longer
   change the outcome. A timer alone cannot give that: a paused worker comes
   back and sends late.

   THE PROTOCOL.
     - The first worker's begin gives it a lease that it renews while it runs.
     - Once the lease has ended, another worker may take the key over. The
       store counts takeovers per key; the count is the new holder's token.
       The first worker's token is 0, and a write that carries none counts
       as 0.
     - The new holder first raises the destination's fence for the key to its
       token, then looks up whether the write was applied, then settles.
     - The destination refuses a write whose token is below the fence, at the
       moment it applies the write.
     - Only the current holder settles: `confirmed` if the write is there,
       else `rejected`. After its own settle to `rejected` it goes on under
       the next key; a worker whose settle was refused stops.
     - A worker that has asked to settle a key never sends under it again,
       whatever answer it gets. If the answer is lost it asks again, and if it
       is refused then, it reads the record.
     - The next key is the same for every worker.

   SENTENCE -> INVARIANT -> MUTANT (formal/tla/README.md, Mutant testing):
     the effect is applied at most once over all its keys
                                       NoDoubleApply       ER-6..16, 19, 21, 22
     `rejected` means it was not applied, now and later
                                       NoRejectedApply     ER-6..16, 21, 22
     `confirmed` means it was applied
                                       ConfirmedApplied    ER-23
     a worker that runs and renews keeps its key
                                       NoLiveOwnerTaken    ER-2..5
     nobody else settles the key of a worker that runs and renews
                                       NoSettleOverLive    ER-16, 17
     no leased key is `unknown` without its lease fields
                                       UnknownHasLease     ER-1
     a key is used only after the one before it was rejected
                                       NextKeyAfterReject  ER-18, 19
     the state types                   ERTypeOK            ER-20
   Each recipe edits a line carrying a MUTANT ER-n marker below.

   WHICH RULE CARRIES WHAT. NoDoubleApply rests on the fence, on a lookup after
   the raise that shows every applied write, on not sending after asking to
   settle, and on the common next key. If each worker invents its own next key
   (ER-19), the effect is applied twice. Two checks do not carry it: if a
   worker whose key was taken over may still settle (ER-17), or if a worker
   goes on after a refused settle (ER-18), or both, the effect is still applied
   at most once within these bounds. Those checks keep the record right and
   the keys in order, which is why NoSettleOverLive and NextKeyAfterReject are
   stated on their own.

   ASSUMPTIONS.
     - The renewals of a running worker reach the store in time while the store
       serves. Only NoLiveOwnerTaken needs it. ExpireAction encodes it: a lease
       does not end under a worker that renews. With StoreMayStall = TRUE the
       assumption is gone and NoLiveOwnerTaken fails, as it must; every other
       invariant still holds. So a store that hangs can cost a running worker
       its key, and never applies the effect twice.
     - A lookup shows every write that the destination has applied. If it may
       answer from an older copy, such as a search or a list that lags behind,
       the taker settles `rejected` over an applied write and the effect is
       applied twice (ER-22). The fence does not help: that write was applied
       before the raise.

   BOUNDS. EffectRecord_CI.cfg: 3 workers, 3 keys, 2 takeovers per key, any
   number of pauses, and of restarts of a store that keeps its records: a
   complete run of 2,517,739 distinct states. One effect, one destination, one
   write per key. TLC proves nothing beyond them.

   LEFT OUT.
     - Durations. Whether a lease is long enough for its renewal interval is
       a measurement, not a property of this model. "Expired" is a state.
     - Keys without a lease, and a coordinator that names a reconciler.
     - A store that can neither commit nor roll back.
     - A second write under one key: two charges with one key carry one token,
       and the fence admits both. The destination has to know the key.
     - A destination without a fence (ER-6), or one that loses it (ER-15).

   NOTES FOR TLC. Restart and serve are always possible, so the deadlock check
   finds nothing here and is no evidence of progress. The three Never...
   predicates at the end are false on purpose: each one, added to a config,
   makes TLC print a run in which the protocol does its work. SYMMETRY is
   sound here: every checked property is an invariant that treats the workers
   alike. *)

EXTENDS Naturals, TLC

CONSTANTS
    Workers,
    MaxKey,             \* the keys of one effect are 1..MaxKey, used in order
    MaxTakeovers,       \* per key
    StoreMayStall,      \* TRUE drops the assumption above
    None

VARIABLES
    \* the store: durable
    record,             \* per key: none, unknown, confirmed, rejected
    leased,             \* per key: the row carries the lease fields
    count,              \* per key: takeovers so far
    \* the store: in memory, lost at a restart
    lease,              \* per key: absent, live, expired
    serving,            \* the store answers requests
    taking,             \* the takeover under way: its worker and its step
    \* the workers
    pc,                 \* per worker: where it is in the protocol
    key,                \* per worker: the key it works on
    token,              \* per worker: the token it was given, or None
    saw,                \* per worker: what its lookup found
    beat,               \* per worker: on (renews), paused, late (back, not renewed)
    \* the destination
    fence,              \* per key: the lowest token it still accepts
    write,              \* per key: none, sent, accepted, applied, refused
    sentToken,          \* per key: the token on that write, or None
    \* history
    liveTaken,          \* a takeover hit a worker that ran and renewed
    settledOverLive     \* so did another worker's settle

storeVars  == <<record, leased, count, lease, serving, taking>>
workerVars == <<pc, key, token, saw, beat>>
destVars   == <<fence, write, sentToken>>
flags      == <<liveTaken, settledOverLive>>
erVars     == <<storeVars, workerVars, destVars, flags>>

Keys    == 1..MaxKey
Tokens  == 0..MaxTakeovers
Holding == {"owner", "sent", "taker", "raised", "asked"}
Idle    == [worker |-> None, step |-> "none"]

\* The worker holds the key: the token it was given is still the newest one.
Holds(w, k)    == key[w] = k /\ pc[w] \in Holding /\ token[w] = count[k]
LiveHolder(k)  == \E w \in Workers : Holds(w, k) /\ beat[w] = "on"
Runs(w)        == beat[w] /= "paused"

\* One takeover at a time holds the store, from its first check to the moment
\* its lease is in memory; begin and settle wait for it.
Free == serving /\ taking = Idle

ERInit ==
    /\ record = [k \in Keys |-> "none"]
    /\ leased = [k \in Keys |-> FALSE]
    /\ count = [k \in Keys |-> 0]
    /\ lease = [k \in Keys |-> "absent"]
    /\ serving = TRUE
    /\ taking = Idle
    /\ pc = [w \in Workers |-> "idle"]
    /\ key = [w \in Workers |-> 1]
    /\ token = [w \in Workers |-> None]
    /\ saw = [w \in Workers |-> "nothing"]
    /\ beat = [w \in Workers |-> "on"]
    /\ fence = [k \in Keys |-> 0]
    /\ write = [k \in Keys |-> "none"]
    /\ sentToken = [k \in Keys |-> None]
    /\ liveTaken = FALSE
    /\ settledOverLive = FALSE

--------------------------------------------------------------------
(* Begin and the next key *)
--------------------------------------------------------------------

\* The record and its lease fields are one commit. The answer may be lost, and
\* so may the step that puts the lease in memory: GraceAction covers that.
BeginAction(w) ==
    LET k == key[w] IN
    /\ Free /\ pc[w] = "idle" /\ record[k] = "none"
    /\ record' = [record EXCEPT ![k] = "unknown"]
    /\ leased' = [leased EXCEPT ![k] = TRUE]                        (* MUTANT ER-1 *)
    /\ \/ /\ lease' = [lease EXCEPT ![k] = "live"]
          /\ \/ /\ pc' = [pc EXCEPT ![w] = "owner"]
                /\ token' = [token EXCEPT ![w] = 0]
             \/ UNCHANGED <<pc, token>>                  \* the answer is lost
       \/ UNCHANGED <<lease, pc, token>>                 \* committed, not in memory
    /\ UNCHANGED <<count, serving, taking, key, saw, beat, destVars, flags>>

NextKey(w) == key' = [key EXCEPT ![w] = @ + 1]                      (* MUTANT ER-19 *)

Stop(w) == pc' = [pc EXCEPT ![w] = "stopped"] /\ UNCHANGED key

GoOn(w) == IF key[w] < MaxKey
           THEN pc' = [pc EXCEPT ![w] = "idle"] /\ NextKey(w)
           ELSE Stop(w)

\* A worker that finds the key rejected goes on under the next one.
SeeRejectedAction(w) ==
    /\ Free /\ pc[w] = "idle" /\ record[key[w]] = "rejected" /\ key[w] < MaxKey
    /\ NextKey(w)
    /\ UNCHANGED <<storeVars, pc, token, saw, beat, destVars, flags>>

--------------------------------------------------------------------
(* Takeover: checked and marked, committed, published. A restart may cut it
   off between any two of the steps. *)
--------------------------------------------------------------------

TakeMarkAction(w) ==
    LET k == key[w] IN
    /\ Free /\ pc[w] = "idle" /\ record[k] = "unknown"
    /\ count[k] < MaxTakeovers                                      (* MUTANT ER-20 *)
    /\ lease[k] = "expired"                                         (* MUTANT ER-2 *)
    /\ taking' = [worker |-> w, step |-> "marked"]
    /\ UNCHANGED <<record, leased, count, lease, serving, workerVars, destVars, flags>>

TakeCommitAction ==
    LET k == key[taking.worker] IN
    /\ taking.step = "marked"
    /\ liveTaken' = (liveTaken \/ LiveHolder(k))
    /\ count' = [count EXCEPT ![k] = @ + 1]
    /\ taking' = [taking EXCEPT !.step = "committed"]
    /\ UNCHANGED <<record, leased, lease, serving, workerVars, destVars, settledOverLive>>

TakePublishAction ==
    LET w == taking.worker
        k == key[w] IN
    /\ taking.step = "committed"
    /\ taking' = Idle
    /\ \/ /\ lease' = [lease EXCEPT ![k] = "live"]                  (* MUTANT ER-3 *)
          /\ \/ /\ pc' = [pc EXCEPT ![w] = "taker"]
                /\ token' = [token EXCEPT ![w] = count[k]]
             \/ UNCHANGED <<pc, token>>                  \* the answer is lost
       \/ /\ lease' = [lease EXCEPT ![k] = "absent"]     \* committed, not in memory
          /\ UNCHANGED <<pc, token>>
    /\ UNCHANGED <<record, leased, count, serving, key, saw, beat, destVars, flags>>

--------------------------------------------------------------------
(* The lease *)
--------------------------------------------------------------------

ExpireAction(k) ==
    /\ record[k] = "unknown" /\ lease[k] = "live"
    /\ ~LiveHolder(k) \/ ~serving \/ StoreMayStall
    /\ lease' = [lease EXCEPT ![k] = "expired"]
    /\ UNCHANGED <<record, leased, count, serving, taking, workerVars, destVars, flags>>

PauseAction(w) ==
    /\ pc[w] \in Holding /\ beat[w] /= "paused"
    /\ beat' = [beat EXCEPT ![w] = "paused"]
    /\ UNCHANGED <<storeVars, pc, key, token, saw, destVars, flags>>

ResumeAction(w) ==
    /\ beat[w] = "paused"
    /\ beat' = [beat EXCEPT ![w] = "late"]
    /\ UNCHANGED <<storeVars, pc, key, token, saw, destVars, flags>>

\* A late holder gets its lease back, also after it expired, if nobody has
\* taken the key over and nobody is doing so.
RenewAction(w) ==
    LET k == key[w] IN
    /\ serving /\ beat[w] = "late" /\ record[k] = "unknown"
    /\ Holds(w, k)
    /\ ~(taking /= Idle /\ key[taking.worker] = k)                  (* MUTANT ER-4 *)
    /\ lease' = [lease EXCEPT ![k] = "live"]
    /\ beat' = [beat EXCEPT ![w] = "on"]
    /\ UNCHANGED <<record, leased, count, serving, taking, pc, key, token, saw, destVars, flags>>

--------------------------------------------------------------------
(* The store restarts. What was in memory is gone, and no expiry is known. An
   absent lease is not an expired one: once the store serves, every unknown
   key gets one full lease. *)
--------------------------------------------------------------------

RestartAction ==
    /\ serving
    /\ serving' = FALSE
    /\ lease' = [k \in Keys |-> "absent"]
    /\ taking' = Idle
    /\ UNCHANGED <<record, leased, count, workerVars, destVars, flags>>

ServeAction ==
    /\ ~serving
    /\ serving' = TRUE
    /\ UNCHANGED <<record, leased, count, lease, taking, workerVars, destVars, flags>>

GraceAction(k) ==
    /\ serving                                                      (* MUTANT ER-5 *)
    /\ record[k] = "unknown" /\ lease[k] = "absent" /\ taking = Idle
    /\ lease' = [lease EXCEPT ![k] = "live"]
    /\ UNCHANGED <<record, leased, count, serving, taking, workerVars, destVars, flags>>

--------------------------------------------------------------------
(* The destination *)
--------------------------------------------------------------------

\* The owner sends with the token its begin gave it, or with none. A worker
\* that has asked to settle is no longer in this state.
SendAction(w) ==
    LET k == key[w] IN
    /\ pc[w] \in {"owner"} /\ Runs(w)                              (* MUTANT ER-21 *)
    /\ pc' = [pc EXCEPT ![w] = "sent"]
    /\ write' = [write EXCEPT ![k] = "sent"]
    /\ \E t \in {token[w], None} : sentToken' = [sentToken EXCEPT ![k] = t]  (* MUTANT ER-14 *)
    /\ UNCHANGED <<storeVars, key, token, saw, beat, fence, flags>>

Passes(k) == (IF sentToken[k] = None THEN 0 ELSE sentToken[k]) >= fence[k]   (* MUTANT ER-7 *)

\* Accepting a write and applying it are two steps, and the check belongs to
\* the second one.
AcceptAction(k) ==
    /\ write[k] = "sent"
    /\ write' = [write EXCEPT ![k] = "accepted"]                    (* MUTANT ER-8 *)
    /\ UNCHANGED <<storeVars, workerVars, fence, sentToken, flags>>

ApplyAction(k) ==
    /\ write[k] = "accepted"
    /\ write' = [write EXCEPT ![k] = IF Passes(k) THEN "applied" ELSE "refused"]  (* MUTANT ER-6, ER-8 *)
    /\ UNCHANGED <<storeVars, workerVars, fence, sentToken, flags>>

RaiseAction(w) ==
    LET k == key[w] IN
    /\ pc[w] = "taker" /\ Runs(w)
    /\ IF fence[k] > token[w]
       THEN pc' = [pc EXCEPT ![w] = "stopped"] /\ UNCHANGED fence
       ELSE pc' = [pc EXCEPT ![w] = "raised"]
            /\ fence' = [fence EXCEPT ![k] = token[w]]              (* MUTANT ER-9, ER-10 *)
    /\ UNCHANGED <<storeVars, key, token, saw, beat, write, sentToken, flags>>

--------------------------------------------------------------------
(* Looking up and settling *)
--------------------------------------------------------------------

\* The owner learns the outcome only from the destination's own answer.
SeeOutcomeAction(w) ==
    /\ pc[w] = "sent" /\ Runs(w) /\ saw[w] = "nothing"
    /\ \/ /\ write[key[w]] = "applied"
          /\ saw' = [saw EXCEPT ![w] = "applied"] /\ UNCHANGED pc
       \/ /\ write[key[w]] = "refused"
          /\ pc' = [pc EXCEPT ![w] = "stopped"] /\ UNCHANGED saw
    /\ UNCHANGED <<storeVars, key, token, beat, destVars, flags>>

\* A taker asks the destination, after its raise, about the key it took over.
LookupAction(w) ==
    /\ pc[w] \in {"raised"} /\ Runs(w) /\ saw[w] = "nothing"        (* MUTANT ER-11, ER-13 *)
    /\ LET k == key[w] IN                                           (* MUTANT ER-12 *)
       \E x \in {IF write[k] = "applied" THEN "applied" ELSE "missing"} :  (* MUTANT ER-22, ER-23 *)
           saw' = [saw EXCEPT ![w] = x]
    /\ UNCHANGED <<storeVars, pc, key, token, beat, destVars, flags>>

\* A worker that took nothing over also looks, finds no write, and tries to
\* settle.
PeekAction(w) ==
    /\ pc[w] = "idle" /\ taking.worker /= w
    /\ record[key[w]] = "unknown" /\ write[key[w]] /= "applied"
    /\ pc' = [pc EXCEPT ![w] = "peeked"]
    /\ UNCHANGED <<storeVars, key, token, saw, beat, destVars, flags>>

ReadyToSettle(w) ==
    \/ pc[w] \in {"owner", "peeked", "asked"}            \* sent nothing, or asked before
    \/ pc[w] \in {"sent", "raised"} /\ saw[w] /= "nothing"

MaySettle(w, k) == record[k] = "unknown" /\ Holds(w, k)             (* MUTANT ER-16, ER-17 *)

Outcome(w) == IF saw[w] = "applied" THEN "confirmed" ELSE "rejected"

\* The store's side of an accepted settle.
CommitSettle(w, k) ==
    /\ record' = [record EXCEPT ![k] = Outcome(w)]
    /\ lease' = [lease EXCEPT ![k] = "absent"]
    /\ settledOverLive' = (settledOverLive
         \/ \E x \in Workers \ {w} : Holds(x, k) /\ beat[x] = "on")

\* The worker lets the key go and forgets what it held.
LetGo(w) ==
    /\ token' = [token EXCEPT ![w] = None]
    /\ saw' = [saw EXCEPT ![w] = "nothing"]
    /\ beat' = [beat EXCEPT ![w] = "on"]

SettleAction(w) ==
    LET k == key[w] IN
    /\ Free /\ Runs(w) /\ ReadyToSettle(w)
    /\ IF MaySettle(w, k)
       THEN /\ CommitSettle(w, k)
            /\ IF Outcome(w) = "rejected" THEN GoOn(w) ELSE Stop(w)
       ELSE /\ UNCHANGED <<record, lease, settledOverLive>>
            /\ IF pc[w] \in {"peeked", "asked"}
               THEN pc' = [pc EXCEPT ![w] = "idle"] /\ UNCHANGED key
               ELSE Stop(w)                                         (* MUTANT ER-18 *)
    /\ LetGo(w)
    /\ UNCHANGED <<leased, count, serving, taking, destVars, liveTaken>>

\* The answer to a settle is lost. The store committed it or did not, and the
\* worker cannot tell which.
SettleLostAction(w) ==
    LET k == key[w] IN
    /\ Free /\ Runs(w) /\ ReadyToSettle(w)
    /\ \/ \* It has sent nothing yet. From here on it only asks again.
          /\ pc[w] \in {"owner", "asked"}
          /\ \/ MaySettle(w, k) /\ CommitSettle(w, k)
             \/ UNCHANGED <<record, lease, settledOverLive>>
          /\ pc' = [pc EXCEPT ![w] = "asked"]
          /\ UNCHANGED <<token, saw, beat>>
       \/ \* It cannot send any more. If the store did not commit, nothing has
          \* changed; if it did, asking again is refused and it reads the record.
          /\ pc[w] \in {"sent", "raised"}
          /\ MaySettle(w, k) /\ CommitSettle(w, k)
          /\ pc' = [pc EXCEPT ![w] = "idle"]
          /\ LetGo(w)
    /\ UNCHANGED <<leased, count, serving, taking, key, destVars, liveTaken>>

ERNext ==
    \/ \E w \in Workers :
        \/ BeginAction(w) \/ SeeRejectedAction(w) \/ TakeMarkAction(w)
        \/ PauseAction(w) \/ ResumeAction(w) \/ RenewAction(w)
        \/ SendAction(w) \/ SeeOutcomeAction(w)
        \/ RaiseAction(w) \/ LookupAction(w) \/ PeekAction(w)
        \/ SettleAction(w) \/ SettleLostAction(w)
    \/ TakeCommitAction \/ TakePublishAction \/ RestartAction \/ ServeAction
    \/ \E k \in Keys : ExpireAction(k) \/ GraceAction(k) \/ AcceptAction(k) \/ ApplyAction(k)  (* MUTANT ER-15 *)

ERSpec == ERInit /\ [][ERNext]_erVars

WorkerSymmetry == Permutations(Workers)

--------------------------------------------------------------------
(* Invariants *)
--------------------------------------------------------------------

ERTypeOK ==
    /\ record \in [Keys -> {"none", "unknown", "confirmed", "rejected"}]
    /\ leased \in [Keys -> BOOLEAN]
    /\ count \in [Keys -> Tokens]
    /\ lease \in [Keys -> {"absent", "live", "expired"}]
    /\ serving \in BOOLEAN
    /\ taking \in [worker : Workers \cup {None}, step : {"none", "marked", "committed"}]
    /\ pc \in [Workers -> Holding \cup {"idle", "peeked", "stopped"}]
    /\ key \in [Workers -> Keys]
    /\ token \in [Workers -> Tokens \cup {None}]
    /\ saw \in [Workers -> {"nothing", "applied", "missing"}]
    /\ beat \in [Workers -> {"on", "paused", "late"}]
    /\ fence \in [Keys -> Tokens]
    /\ write \in [Keys -> {"none", "sent", "accepted", "applied", "refused"}]
    /\ sentToken \in [Keys -> Tokens \cup {None}]
    /\ liveTaken \in BOOLEAN /\ settledOverLive \in BOOLEAN

\* HEADLINE: the effect is applied at most once, whatever key it went under.
NoDoubleApply ==
    \A j, k \in Keys : write[j] = "applied" /\ write[k] = "applied" => j = k

\* A key settled `rejected` was not applied, and never will be.
NoRejectedApply == \A k \in Keys : record[k] = "rejected" => write[k] /= "applied"

\* A key settled `confirmed` was applied.
ConfirmedApplied == \A k \in Keys : record[k] = "confirmed" => write[k] = "applied"

\* No takeover hits a worker that runs and renews (see ASSUMPTIONS).
NoLiveOwnerTaken == ~liveTaken

\* Nobody settles the key of another worker that runs and renews.
NoSettleOverLive == ~settledOverLive

\* No key is `unknown` without the fields a takeover needs.
UnknownHasLease == \A k \in Keys : record[k] = "unknown" => leased[k]

\* The keys of the effect are used in order, each after the last was rejected.
NextKeyAfterReject ==
    \A k \in Keys : k > 1 /\ record[k] /= "none" => record[k - 1] = "rejected"

--------------------------------------------------------------------
(* Reachability. Each predicate is FALSE in some run, on purpose: add one to a
   config and TLC prints that run. They show that the invariants above do not
   hold because nothing happens. *)
--------------------------------------------------------------------

\* An owner sends, its write is applied, and it settles `confirmed`.
NeverOwnerConfirms ==
    ~(record[1] = "confirmed" /\ count[1] = 0 /\ write[1] = "applied")

\* An owner sends and falls silent. Its key is taken over and rejected, its
\* late write is refused, and the effect is applied under the next key.
NeverNextKeyApplied ==
    ~(record[1] = "rejected" /\ count[1] > 0 /\ write[1] = "refused" /\ write[2] = "applied")

\* A takeover's answer is lost, so no worker holds the key, and another
\* takeover follows (an action property: put it under PROPERTY).
NeverTakenAgainAfterLostAnswer ==
    [][ \A k \in Keys : ~(/\ record[k] = "unknown" /\ count[k] = 1 /\ count'[k] = 2
                          /\ \A w \in Workers : ~Holds(w, k)) ]_erVars

=============================================================================
