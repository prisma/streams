------------------------ MODULE MC_QueueReclamation ------------------------
(***************************************************************************)
(* Model-checking wrapper for TLA-QR (QueueReclamation).  Baseline and     *)
(* witness cfgs load this module without overrides; each negative-control  *)
(* cfg substitutes exactly one baseline operator with a Mut* operator      *)
(* below (Op <- MutOp).  The numbers are S3b-DESIGN §11.2's.               *)
(***************************************************************************)
EXTENDS QueueReclamation

\* NC 1: retirement without the reference check: a chunk behind the frontier
\* is given back while a delivery still holds it.
MutUnreferenced(o, rows) == TRUE

\* NC 2: retirement by the taken messages' rows alone: a message still
\* waiting for its time (an 'm' row) no longer holds its chunk.
MutUnreferencedCoarse(o, rows) == o \notin rows.leases \cup rows.unl

\* NC 3: purge_due acting on a Trimming row: a live queue's chunks below its
\* frontier reclaimed as if it were dead.
MutPurgeActsOn(s) == s \in {"Requested", "Purged", "Trimming"}

\* NC 4: a consolidation (or the cleaner) moving a queue chunk, counting the
\* old object down without reading 'H'.
MutQueueChunksMove == TRUE

\* NC 5: the trim reading the frontier after the references: an offset
\* leased between the two reads is given back.
MutFrontierAtCommit == TRUE

\* NC 6: the index's view ignoring the prefix: the folds keep released chunks
\* and the split's recount counts them again.
MutEntryDropped(o) == FALSE

\* NC 6, by state: the view reading the prefix only while Trimming: a split
\* between the purge's request and its reclaim counts the released chunks
\* again.
MutEntryDroppedTrimmingOnly(o) == hstate = "Trimming" /\ o < reclaimed

\* NC 7: the leases read before the snapshot that holds the other rows: a
\* message claimed again in between is in neither, and its chunk is given back
\* while it is leased.
MutLeasesReadFirst == TRUE

\* NC 8: the purge's request starting the prefix over: every chunk the trim
\* released counts as unreleased again, and the reclaim would decrement it a
\* second time.
MutRequestDropsPrefix == FALSE

\* NC 9: the cleaner's commit reading the 'H' state again but not the prefix: a
\* chunk the trim released past `reclaimed` meanwhile is moved, its old object
\* counted down a second time.
MutStillLivePrefix(o) == alive /\ hstate \in {"none", "Trimming"}

\* NC 11: the purge's last step never taken: the purge stops in "rows", a
\* stuck state that is not Settled, so Terminated must not mask it.
MutReclaimLast == FALSE

\* NC 10: the cursor advancing past an unconsumed hint.
MutCursorAfter(taken) == nextHint
=============================================================================
