------------------------- MODULE MC_QueueDelivery -------------------------
(***************************************************************************)
(* Model-checking wrapper for TLA-QD (QueueDelivery).  Baseline and        *)
(* witness cfgs load this module without overrides; each negative-control  *)
(* cfg substitutes exactly one baseline operator with a Mut* operator      *)
(* below (Op <- MutOp).  The numbers are S3b-DESIGN §11.1's.               *)
(***************************************************************************)
EXTENDS QueueDelivery

\* NC 1: an extension that writes no redirect: the lease moved to its new
\* deadline, and the receipt, which names the first one, no longer finds it.
MutExtendRedirects(o, row) == redir

\* NC 2: the frontier passing an unleased immediate offset: a live page
\* counts as not live, so LanePass takes it into the gap untaken.
MutHeadLive(f) == FALSE

\* NC 3: a cancel that marks nothing, so the frontier leases it later.
MutCancelMarks(o) == cancel

\* NC 4: a scheduled send into the stream that marks nothing: the frontier
\* takes its page for an immediate message's and leases it before its time.
MutSkipMarks(o) == skip

\* NC 5: a settle without the generation check: a replayed receipt acts on
\* the lease its deadline or the redirect finds, whoever holds it now.
MutGenOK(o, g, dl) == LeaseAt(o, dl) \/ redir[o].st = "X"

\* NC 6: an internal unlease that spends a release.
MutUnleaseReleases(row) == row.rel + 1

\* NC 7: the lane served from a prepared page behind the frontier: a window
\* read at an older frontier leases a message the frontier already took.
MutLaneServes(o) == o = frontier \/ (o \in prep /\ o < frontier)

\* NC 8: an internal unlease with no row counter: a poison body is leased
\* without bound.
MutUnleaseCounts(row) == row.iu

\* NC 9: the lease of an inline message without its page: its entry is gone,
\* and nothing else holds the body.
MutLeaseCarriesPage(o) == IF Inline(o) THEN [page EXCEPT ![o] = FALSE] ELSE page
=============================================================================
