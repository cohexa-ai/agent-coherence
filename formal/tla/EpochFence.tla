----------------------------- MODULE EpochFence -----------------------------
(* The coordinator-epoch fence: a sibling amendment to Fencing.tla (which it
   EXTENDS). The Postgres store makes this check on a commit; the SQLite and
   the in-memory registry make none.

   Fencing.tla refuses a writer whose own claim was taken back. This module
   covers a second way for a claim to end: the coordinator that gave it is
   deposed, which ends that coordinator's authority over the store. A depose
   moves ONE number, the coordinator epoch kept in the shared store. It moves
   no version, no generation and no grant, so neither the version compare
   (OCC.tla) nor the generation fence can see it. The writer therefore carries
   the epoch it read, its token, and the store compares the token inside the
   commit.

   Two epochs meet here and must not be confused: ownerGeneration (Fencing) is
   per artifact and moves when a write claim is revoked; coordinatorEpoch is
   one number for the whole store and moves when a coordinator is deposed.

   Adds:
     - coordinatorEpoch : the shared store's epoch. Only DeposeAction moves it,
                          and only up.
     - tokenEpoch       : the coordinatorEpoch each agent captured with its
                          claim on an artifact, None until captured. Captured
                          in the same two steps as readGeneration and in no
                          other: the agent's own read and its own write acquire
                          (NoUnearnedToken). It is kept per agent AND artifact:
                          a client that kept one latest epoch could read B after
                          a depose and then commit A on what it read before
                          (EpochFence_TwoArtifacts_CI.cfg checks the keying).
     - DeposeAction     : advances coordinatorEpoch, and changes nothing else.
     - EFCommitAction   : FencingCommitAction plus the epoch check. A token that
                          was sent must equal coordinatorEpoch. A token that was
                          not sent is refused on the routed path (a commit sent to
                          a coordinator on a non-loopback address) and admitted
                          on the local one (loopback), where the version compare
                          arbitrates.
     - staleEpochApply  : sticky history flag, TRUE iff a commit was ever applied
                          on a token older than coordinatorEpoch.
     - absentRoutedAdmit: sticky history flag, TRUE iff a routed commit was ever
                          applied without a token.

   KEY MODELING DECISION. Two things are chosen freely at every commit and kept
   in no variable: whether the commit came over the routed path, and whether the
   writer sent its token. Any mix a deployment can produce is one of those
   choices, an older client that knows no token included, and the state space
   does not grow. It is also why NoAbsentRoutedAdmit is needed beside
   NoStaleEpochApply: a deposed writer that leaves its token out has nothing
   stale to compare, so only the refusal of an absent token stops it.

   WHAT THE CHECK LEANS ON. The version compare is not in this module, as it is
   not in Fencing, so a win here means only that the two fences let the commit
   through. The pin on a revoke that was issued under a superseded epoch is in
   ZombieRevoke.tla. That rule leans on this check, not the other way round;
   see there.

   LEFT OUT: a token this store never issued (one above coordinatorEpoch, or a
   label of another kind). In the model a token is always an epoch that was
   read, so EFTypeOK bounds it by coordinatorEpoch; refusing the rest is left to
   tests of the code. Also left out: the order in which a refusal names its
   reason, and how a deposed coordinator learns that it was deposed.

   LIVENESS is discharged as safety + prose, per the repo's safety-only TLC
   convention. *)

EXTENDS Fencing

(* The last epoch a run reaches. The bound disables DeposeAction and no other
   action, so it limits only how many deposes are explored. *)
CONSTANT MaxEpoch

VARIABLES coordinatorEpoch, tokenEpoch, staleEpochApply, absentRoutedAdmit

epochFlags == <<staleEpochApply, absentRoutedAdmit>>
epochVars  == <<coordinatorEpoch, tokenEpoch, epochFlags>>
efVars     == <<fenceVars, epochVars>>

--------------------------------------------------------------------
(* Initialization *)
--------------------------------------------------------------------

EFInit ==
    /\ FencingInit
    /\ coordinatorEpoch = 1
    /\ tokenEpoch = [ag \in Agents |-> [art \in Artifacts |-> None]]
    /\ staleEpochApply = FALSE
    /\ absentRoutedAdmit = FALSE

--------------------------------------------------------------------
(* DeposeAction: the whole effect of a depose on the store. Grants survive it
   on purpose: a holder keeps its state, and until it reads again a commit that
   sends its old token is refused. *)
--------------------------------------------------------------------

DeposeAction ==
    /\ coordinatorEpoch < MaxEpoch
    /\ coordinatorEpoch' = coordinatorEpoch + 1
    /\ UNCHANGED <<fenceVars, tokenEpoch, epochFlags>>    (* MUTANT EF-3 *)

--------------------------------------------------------------------
(* The two captures. EFObserveAction is ObserveGenAction plus the token,
   written out because the token needs the agent bound inside that action.
   EFWriteAction keys on the acquire, as FencingWriteAction does. *)
--------------------------------------------------------------------

EFObserveAction ==
    \E ag \in Agents, art \in Artifacts :
        /\ mesiState[art][ag] /= "I"
        /\ readGeneration' = [readGeneration EXCEPT ![ag][art] = ownerGeneration[art]]
        /\ tokenEpoch' = [tokenEpoch EXCEPT ![ag][art] = coordinatorEpoch]
        /\ UNCHANGED <<baseVars, crVars, ownerGeneration, staleApply,
                       silentRevoke, coordinatorEpoch, epochFlags>>

EFWriteAction ==
    /\ FencingWriteAction
    /\ tokenEpoch' = [ag \in Agents |-> [art \in Artifacts |->
         IF mesiState[art][ag] \notin MorE /\ mesiState'[art][ag] \in MorE
         THEN coordinatorEpoch
         ELSE tokenEpoch[ag][art]]]
    /\ UNCHANGED <<coordinatorEpoch, epochFlags>>

--------------------------------------------------------------------
(* EFCommitAction: both fences in one atomic step. Written out, not conjoined,
   because the epoch check needs the agent bound inside FencingCommitAction.
   A refusal changes nothing, so it is a stutter and has no branch here.

   The flags record what the guards let through. Under the guards as written
   each added disjunct is FALSE; a mutant that drops one makes it reachable. *)
--------------------------------------------------------------------

EFCommitAction ==
    \E ag \in Agents, art \in Artifacts, routed \in BOOLEAN, sent \in BOOLEAN :
        LET rg    == readGeneration[ag][art]
            og    == ownerGeneration[art]
            token == IF sent THEN tokenEpoch[ag][art] ELSE None
        IN /\ version[art] < MaxVersion                (* finite bound *)
           /\ (rg = None \/ rg = og)
           /\ \/ /\ token = None
                 /\ ~routed                            (* MUTANT EF-2 *)
              \/ /\ token /= None
                 /\ token = coordinatorEpoch           (* MUTANT EF-1 *)
           /\ version' = [version EXCEPT ![art] = version[art] + 1]
           /\ staleApply' = (staleApply \/ (rg /= None /\ rg < og))
           /\ staleEpochApply' = (staleEpochApply
                                  \/ (token /= None /\ token < coordinatorEpoch))
           /\ absentRoutedAdmit' = (absentRoutedAdmit \/ (routed /\ token = None))
           /\ UNCHANGED <<clock, mesiState, crVars, ownerGeneration,
                          readGeneration, silentRevoke, coordinatorEpoch,
                          tokenEpoch>>

--------------------------------------------------------------------
(* Specification. Mirrors FencingNext, with the observe, the write acquire and
   the commit replaced by the ones above, and DeposeAction added. *)
--------------------------------------------------------------------

EFNext ==
    \/ ((CRFetchAction \/ CRTickAction \/ HeartbeatAction)
         /\ UNCHANGED <<ownerGeneration, readGeneration, staleApply,
                        silentRevoke, epochVars>>)
    \/ EFWriteAction
    \/ (FencingInvalidateAction      /\ UNCHANGED epochVars)
    \/ (FencingReleaseToReaderAction /\ UNCHANGED epochVars)
    \/ (FencingSweepAction           /\ UNCHANGED epochVars)
    \/ EFObserveAction
    \/ EFCommitAction
    \/ DeposeAction

EFSpec == EFInit /\ [][EFNext]_efVars

--------------------------------------------------------------------
(* Invariants *)
--------------------------------------------------------------------

EFTypeOK ==
    /\ FencingTypeOK
    /\ coordinatorEpoch \in 1..MaxEpoch
    /\ staleEpochApply \in BOOLEAN
    /\ absentRoutedAdmit \in BOOLEAN
    /\ \A ag \in Agents, art \in Artifacts :
         tokenEpoch[ag][art] \in ({None} \cup (1..coordinatorEpoch))

(* No commit was ever applied on a token from before the last depose. *)
NoStaleEpochApply == staleEpochApply = FALSE

(* No routed commit was ever applied without a token. *)
NoAbsentRoutedAdmit == absentRoutedAdmit = FALSE

(* The capture rule, an ACTION PROPERTY (cfg: PROPERTY) for the reason
   NoUnearnedCapture is one: a token refreshed by a step in which its agent
   read nothing equals one that a real read captured, so no state invariant can
   tell them apart, and both invariants above stay green. The step may change
   that one slot only. The own read is written out for this agent instead of
   naming EFObserveAction, because a fault inside a named action would excuse
   itself: a read that also refreshed a peer's token would pass. *)
NoUnearnedToken ==
    [][\A ag \in Agents, art \in Artifacts :
         tokenEpoch'[ag][art] /= tokenEpoch[ag][art]
             => /\ tokenEpoch' = [tokenEpoch EXCEPT ![ag][art] = coordinatorEpoch]
                /\ \/ /\ mesiState[art][ag] \notin MorE      \* own write acquire
                      /\ mesiState'[art][ag] \in MorE
                   \/ /\ mesiState[art][ag] /= "I"            \* own read
                      /\ readGeneration' = [readGeneration EXCEPT
                                              ![ag][art] = ownerGeneration[art]]
                      /\ UNCHANGED <<baseVars, crVars, ownerGeneration>>]_efVars

==========================================================================
