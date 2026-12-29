#![cfg(test)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::Body;
use axum::response::Response;
use bytes::Bytes;
use hyper::body::Body as _;

use super::{Claim, READ_MEMORY_WAIT, READ_REQUEST_STATE_BYTES, ReadHold, ReadRefusal};
use crate::admission::{AdmissionController, AdmissionKnobs, SubscriptionCapacity};
use crate::project_policy::ProjectQuotas;
use crate::quota::QuotaRegistry;
use crate::tenant::ProjectId;

const KIB: u64 = 1 << 10;
const MIB: u64 = 1 << 20;

/// A controller whose read memory is a quarter of `rss_shed_mb`.
fn ctl(rss_shed_mb: u64) -> AdmissionController {
    AdmissionController::new(AdmissionKnobs {
        max_inflight: 0,
        per_stream_cap: 0,
        rss_shed_mb,
        project_memory_pressure_bytes: 0,
        project_memory_release_pct: 75,
        subscriptions: SubscriptionCapacity {
            effective: 0,
            configured: 0,
        },
        record_ceiling_bytes: 0,
    })
}

fn project(registry: &QuotaRegistry) -> ProjectId {
    let id = ProjectId::new("proj-a").unwrap();
    drop(registry.admit(&id, &ProjectQuotas::default(), 0).unwrap());
    id
}

/// The instance's read memory is a quarter of the RSS shed line, and none
/// without one.
#[test]
fn the_read_memory_is_a_quarter_of_the_shed_line() {
    assert_eq!(ctl(500).read_memory(), (0, 125 * MIB));
    assert_eq!(ctl(0).read_memory(), (0, 0));
}

/// A hold's two ledgers move together: the reservation, its release while
/// the request waits, the first rendered page replacing it exactly, a
/// second page adding to it, and the drop releasing everything.
#[tokio::test(crate = "crate::test_rt")]
async fn a_hold_reserves_releases_while_waiting_and_settles_to_its_pages() {
    let ctl = ctl(500);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let hold = ReadHold::reserve(&ctl, registry.read_bytes(&id), 0, 8 * MIB)
        .await
        .unwrap();
    assert_eq!(ledgers(), (8 * MIB, 8 * MIB), "reserved");
    hold.unreserve();
    assert_eq!(ledgers(), (0, 0), "waiting");
    hold.settle(1_000);
    assert_eq!(ledgers(), (1_000, 1_000), "the first page");
    hold.unreserve();
    assert_eq!(ledgers(), (1_000, 1_000), "a rendered page stays held");
    hold.settle(500);
    assert_eq!(ledgers(), (1_500, 1_500), "a second page");
    drop(hold);
    assert_eq!(ledgers(), (0, 0), "dropped");
}

/// Over a 1 MiB budget, a 768 KiB read waits while another holds 512 KiB
/// and is admitted when it releases; a read alone is admitted whatever its
/// size.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_read_waits_for_the_instance_memory_another_read_releases() {
    let ctl = ctl(4);
    assert_eq!(ctl.read_memory(), (0, MIB));
    let first = ReadHold::reserve(&ctl, None, 0, 512 * KIB).await.unwrap();
    let release = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(first);
    };
    let started = tokio::time::Instant::now();
    let (second, ()) =
        futures_util::future::join(ReadHold::reserve(&ctl, None, 0, 768 * KIB), release).await;
    assert_eq!(started.elapsed(), Duration::from_millis(300));
    assert_eq!(ctl.read_memory().0, 768 * KIB);
    drop(second);
    let alone = ReadHold::reserve(&ctl, None, 0, 8 * MIB).await.unwrap();
    assert_eq!(ctl.read_memory().0, 8 * MIB, "alone, over the budget");
    drop(alone);
}

/// A read that finds either ledger full for the whole wait is refused for
/// that ledger, with nothing reserved in either: the instance's memory
/// held by another read, or its project's line held by its own. A refusal
/// at the line is one of the project's memory sheds.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_read_is_refused_for_the_ledger_that_stayed_full_for_the_wait() {
    let ctl = ctl(4);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let held = ReadHold::reserve(&ctl, None, 0, 900 * KIB).await.unwrap();
    let started = tokio::time::Instant::now();
    let refused = ReadHold::reserve(&ctl, registry.read_bytes(&id), 0, 200 * KIB).await;
    assert_eq!(refused.err(), Some(ReadRefusal::Instance));
    assert_eq!(started.elapsed(), READ_MEMORY_WAIT);
    assert_eq!(ledgers(), (900 * KIB, 0));
    drop(held);
    let line = MIB;
    let own = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 768 * KIB)
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    let refused = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 512 * KIB).await;
    assert_eq!(refused.err(), Some(ReadRefusal::Project));
    assert_eq!(started.elapsed(), READ_MEMORY_WAIT);
    assert_eq!(ledgers(), (768 * KIB, 768 * KIB));
    let shed = &registry.memory_pressure_json(1, 8)["project_memory_shed_total"];
    assert_eq!(shed.as_u64(), Some(1));
    assert_eq!(
        (ctl.read_memory_refusals(), ctl.instance_refusals()),
        (2, 2),
        "both refusals count as the instance's, which the fleet scales on"
    );
    drop(own);
}

/// A reservation that does not wait (a settle's dead-letter handoff) takes
/// its bytes in both ledgers, or nothing when either has no room: the
/// instance's memory held by another read, or its project's line held by
/// its own. It counts no memory shed (its caller defers the read), and its
/// hold's drop releases both ledgers.
#[test]
fn a_reservation_that_does_not_wait_takes_both_ledgers_or_neither() {
    let ctl = ctl(4);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let held = ReadHold::try_reserve(&ctl, None, 0, 900 * KIB).expect("room");
    let full = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), 0, 200 * KIB);
    assert!(full.is_none(), "the instance's memory is held");
    assert_eq!(ledgers(), (900 * KIB, 0));
    drop(held);
    let line = MIB;
    let own = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 768 * KIB);
    assert_eq!(ledgers(), (768 * KIB, 768 * KIB));
    let past = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 512 * KIB);
    assert!(past.is_none(), "past its project's line");
    assert_eq!(ledgers(), (768 * KIB, 768 * KIB));
    let shed = &registry.memory_pressure_json(1, 8)["project_memory_shed_total"];
    assert_eq!(shed.as_u64(), Some(0), "no memory shed");
    drop(own);
    assert_eq!(ledgers(), (0, 0), "dropped");
}

/// A read waiting at its project's line is admitted when the project's own
/// read releases, and only then.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_read_waits_at_its_projects_line_for_its_own_reads() {
    let ctl = ctl(500);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let line = 12 * MIB;
    let first = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    let release = async {
        tokio::time::sleep(Duration::from_millis(700)).await;
        drop(first);
    };
    let started = tokio::time::Instant::now();
    let (second, ()) = futures_util::future::join(
        ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB),
        release,
    )
    .await;
    assert!(second.is_ok());
    assert_eq!(started.elapsed(), Duration::from_millis(700));
    assert_eq!(ctl.read_memory().0, 8 * MIB);
}

/// A woken wait takes its admission reservation again before it renders:
/// at once while it fits, when a release makes room while it waits, and
/// not at all when no room comes by its deadline, which takes nothing and
/// counts one memory shed when the project's line refused it. A rendered
/// hold, and one no admission reserved, take nothing.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_woken_wait_takes_its_reservation_again_or_ends_at_its_deadline() {
    let ctl = ctl(500);
    let line = 12 * MIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let woken = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    woken.unreserve();
    assert!(
        woken
            .resume_with(tokio::time::Instant::now(), || None)
            .await,
        "room"
    );
    assert_eq!(ledgers(), (8 * MIB, 8 * MIB), "taken again");

    woken.unreserve();
    let other = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    let release = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        drop(other);
    };
    let started = tokio::time::Instant::now();
    let deadline = started + READ_MEMORY_WAIT;
    let (resumed, ()) =
        futures_util::future::join(woken.resume_with(deadline, || None), release).await;
    assert_eq!(
        (resumed, started.elapsed()),
        (true, Duration::from_millis(400))
    );
    assert_eq!(ledgers(), (8 * MIB, 8 * MIB), "taken when room came");

    woken.unreserve();
    let other = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(1_500);
    assert!(
        !woken.resume_with(deadline, || None).await,
        "no room by the deadline"
    );
    assert_eq!(started.elapsed(), Duration::from_millis(1_500));
    assert_eq!(ledgers(), (8 * MIB, 8 * MIB), "nothing taken");
    let shed = &registry.memory_pressure_json(1, 8)["project_memory_shed_total"];
    assert_eq!(shed.as_u64(), Some(1));
    drop(other);

    woken.settle(1_000);
    assert!(
        woken
            .resume_with(tokio::time::Instant::now(), || None)
            .await
    );
    assert_eq!(ledgers(), (1_000, 1_000), "a rendered hold takes nothing");
    let unreserved = ReadHold::unreserved(&ctl, registry.read_bytes(&id));
    assert!(
        unreserved
            .resume_with(tokio::time::Instant::now(), || None)
            .await
    );
    assert_eq!(ledgers(), (1_000, 1_000), "nor one no admission reserved");
}

/// A woken wait that measures its page (a long-poll, public-beta phase B
/// item B8) takes what its measure asks, at most its budget, and measures
/// again on every attempt: a release with room for what it asked when it
/// woke but not for what arrived since leaves it waiting, so its project
/// never passes its line, and a release with room for all of it lets it
/// take all of it.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_woken_wait_takes_what_its_measure_asks_when_room_comes() {
    let ctl = ctl(500);
    let line = 12 * MIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let woken = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    woken.unreserve();
    let measure = AtomicU64::new(2 * MIB);
    let measured = || Some(measure.load(Ordering::Relaxed));
    assert!(
        woken
            .resume_with(tokio::time::Instant::now(), measured)
            .await
    );
    assert_eq!(ledgers(), (2 * MIB, 2 * MIB), "what it measured");
    woken.unreserve();
    measure.store(20 * MIB, Ordering::Relaxed);
    assert!(
        woken
            .resume_with(tokio::time::Instant::now(), measured)
            .await
    );
    assert_eq!(ledgers(), (8 * MIB, 8 * MIB), "at most its budget");

    woken.unreserve();
    measure.store(5 * MIB, Ordering::Relaxed);
    let other = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB)
        .await
        .unwrap();
    let grows = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        measure.store(7 * MIB, Ordering::Relaxed);
        other.settle(6 * MIB);
    };
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(1_500);
    let (resumed, ()) =
        futures_util::future::join(woken.resume_with(deadline, measured), grows).await;
    assert_eq!(
        (resumed, started.elapsed(), ledgers()),
        (false, Duration::from_millis(1_500), (6 * MIB, 6 * MIB)),
        "room for the 5 MiB it asked when it woke, not for the 7 MiB it asks since"
    );

    let release = async {
        tokio::time::sleep(Duration::from_millis(400)).await;
        drop(other);
    };
    let started = tokio::time::Instant::now();
    let deadline = started + Duration::from_millis(1_500);
    let (resumed, ()) =
        futures_util::future::join(woken.resume_with(deadline, measured), release).await;
    assert_eq!(
        (resumed, started.elapsed(), ledgers()),
        (true, Duration::from_millis(400), (7 * MIB, 7 * MIB)),
        "what it asks when room came"
    );
}

/// A rendered page's hold rides its body: the body keeps its exact length,
/// yields frames of at most 64 KiB, and releases the hold only when it is
/// dropped. A hold that rendered nothing is released when the response is
/// answered.
#[tokio::test(crate = "crate::test_rt")]
async fn a_rendered_hold_rides_its_body_and_an_unrendered_one_is_released() {
    let ctl = ctl(500);
    let page = Bytes::from(vec![7u8; 200 * 1024]);
    let hold = ReadHold::reserve(&ctl, None, 0, 8 * MIB).await.unwrap();
    hold.settle(page.len() as u64);
    let response = hold.attach(Response::new(Body::from(page.clone())));
    let mut body = response.into_body();
    assert_eq!(body.size_hint().exact(), Some(200 * 1024));
    let mut frames = Vec::new();
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
    {
        frames.push(frame.unwrap().into_data().unwrap());
        assert_eq!(ctl.read_memory().0, 200 * KIB, "held while it streams");
    }
    let sizes: Vec<usize> = frames.iter().map(Bytes::len).collect();
    assert_eq!(sizes, vec![65_536, 65_536, 65_536, 8_192]);
    assert_eq!(frames.concat(), page.to_vec());
    drop(body);
    assert_eq!(ctl.read_memory().0, 0, "released with the body");
    let unrendered = ReadHold::reserve(&ctl, None, 0, 8 * MIB).await.unwrap();
    let response = unrendered.attach(Response::new(Body::from("refused")));
    assert_eq!(ctl.read_memory().0, 0, "a refusal holds nothing");
    drop(response);
}

/// The shared-cell profile's memory line, `CONTAINER_MEMORY_PRESSURE_BYTES`
/// in `deploy/profiles/shared-cell.env`.
fn shared_cell_profile_line() -> u64 {
    include_str!("../../../deploy/profiles/shared-cell.env")
        .lines()
        .find_map(|line| line.strip_prefix("CONTAINER_MEMORY_PRESSURE_BYTES="))
        .expect("the shared-cell profile sets a memory line")
        .parse()
        .expect("the memory line is a byte count")
}

/// Capacity review C5, as the owner sized it (README "Shared cells Q1"
/// (A)): the shared-cell profile's memory line holds four default page
/// budgets (4 x 8 MiB) of one project at once, so a compliant project
/// reads four default pages together; a fifth, with the four still held
/// (cold reads), waits its 2 s and is refused as the project's.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn the_shared_cell_line_admits_four_default_reads_of_one_project_at_once() {
    let line = shared_cell_profile_line();
    let ctl = ctl(500);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let mut held = Vec::new();
    for read in 1..=4 {
        let hold = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB).await;
        held.push(hold.unwrap_or_else(|refusal| panic!("default read {read}: {refusal:?}")));
    }
    let fifth = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 8 * MIB).await;
    assert_eq!(
        fifth.err(),
        Some(ReadRefusal::Project),
        "a fifth default read"
    );
    drop(held);
}

/// A hold grows to cover what its read claims, without waiting: the larger
/// of what it fetched and what it decoded, in both ledgers, its initial
/// reservation counting toward it; a claim that does not fit is refused and
/// leaves both ledgers and its claims as they were; a forced claim is taken
/// whatever the room; a wait releases the hold and its claims start again;
/// a rendered hold claims nothing; the drop releases everything.
#[test]
fn a_hold_grows_to_cover_its_claims_without_waiting() {
    let ctl = ctl(4);
    assert_eq!(ctl.read_memory(), (0, MIB));
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());
    let both = |bytes: u64| (bytes, bytes);
    let hold = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), 0, 256 * KIB).unwrap();
    assert_eq!(ledgers(), both(256 * KIB), "the initial reservation");
    assert!(hold.claim(Claim::Fetched, 100 * KIB, false));
    assert_eq!(ledgers(), both(256 * KIB), "fetched within the reservation");
    assert!(hold.claim(Claim::Decoded, 300 * KIB, false));
    assert_eq!(ledgers(), both(300 * KIB), "decoded past it: grown");
    assert!(hold.claim(Claim::Fetched, 150 * KIB, false));
    assert_eq!(
        ledgers(),
        both(300 * KIB),
        "fetched 250 KiB under decoded 300 KiB"
    );
    assert!(hold.claim(Claim::Decoded, 600 * KIB, false));
    assert_eq!(ledgers(), both(900 * KIB), "decoded 900 KiB");
    assert!(
        !hold.claim(Claim::Decoded, 200 * KIB, false),
        "1,100 KiB in 1 MiB"
    );
    assert_eq!(ledgers(), both(900 * KIB), "a refused claim takes nothing");
    assert!(
        hold.claim(Claim::Decoded, 100 * KIB, false),
        "the refused claim was undone"
    );
    assert_eq!(ledgers(), both(1000 * KIB));
    assert!(
        !hold.claim(Claim::Fetched, 1100 * KIB, false),
        "fetched past decoded and the room"
    );
    assert_eq!(ledgers(), both(1000 * KIB));
    assert!(hold.claim(Claim::Decoded, 200 * KIB, true), "forced");
    assert_eq!(
        ledgers(),
        both(1200 * KIB),
        "a forced claim passes the room"
    );
    hold.unreserve();
    assert_eq!(ledgers(), both(0), "a wait releases the hold");
    assert!(hold.claim(Claim::Fetched, 64 * KIB, false));
    assert_eq!(ledgers(), both(64 * KIB), "claims start again after a wait");
    hold.settle(10 * KIB);
    assert_eq!(ledgers(), both(10 * KIB), "the rendered page");
    assert!(hold.claim(Claim::Decoded, 900 * KIB, false));
    assert_eq!(ledgers(), both(10 * KIB), "a rendered hold claims nothing");
    drop(hold);
    assert_eq!(ledgers(), both(0));
}

/// A read's first chunk claims as admission reserves (Fable 5.1's
/// condition on #240): with no room it waits `READ_MEMORY_WAIT` and is
/// refused for the instance, its claim undone and nothing taken; a release
/// during its wait gives it the room.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_first_chunk_claim_waits_for_room_and_is_refused_after_the_wait() {
    let ctl = ctl(4);
    let other = ReadHold::try_reserve(&ctl, None, 0, 900 * KIB).unwrap();
    let hold = ReadHold::try_reserve(&ctl, None, 0, 100 * KIB).unwrap();
    let started = tokio::time::Instant::now();
    let refused = hold
        .claim_until(Claim::Fetched, 300 * KIB, started + READ_MEMORY_WAIT)
        .await;
    assert_eq!(refused, Err(ReadRefusal::Instance));
    assert_eq!(
        tokio::time::Instant::now() - started,
        READ_MEMORY_WAIT,
        "after the wait"
    );
    assert_eq!(ctl.read_memory().0, 900 * KIB, "unused reserve released");
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    let claim = hold.claim_until(Claim::Fetched, 300 * KIB, deadline);
    let release = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        drop(other);
    };
    let (claimed, ()) = futures_util::future::join(claim, release).await;
    assert_eq!(claimed, Ok(()), "the release gave it room");
    assert_eq!(ctl.read_memory().0, 300 * KIB, "its hold covers its claim");
    drop(hold);
    assert_eq!(ctl.read_memory().0, 0);
}

/// In a served request, the first chunk's claim (`park::claim_read_until`)
/// grows the request's hold to cover the chunk, waiting the full
/// `READ_MEMORY_WAIT` for room: refused, it answers false at exactly the
/// wait and keeps the refusal for the read's failure (`read_refused`); a
/// release during the wait gives it the room.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_served_requests_first_chunk_claim_covers_it_waits_and_keeps_its_refusal() {
    use crate::admission::park::{bind_read, claim_read_until, read_refused};
    let ctl = ctl(4);
    let response = ctl
        .enter(true)
        .serve(false, async {
            let other = ReadHold::try_reserve(&ctl, None, 0, 900 * KIB).unwrap();
            bind_read(ReadHold::try_reserve(&ctl, None, 0, 100 * KIB).unwrap());
            let started = tokio::time::Instant::now();
            assert!(
                !claim_read_until(Claim::Fetched, 300 * KIB).await,
                "refused"
            );
            assert_eq!(tokio::time::Instant::now() - started, READ_MEMORY_WAIT);
            assert_eq!(read_refused(), Some(ReadRefusal::Instance), "kept");
            assert_eq!(ctl.read_memory().0, 900 * KIB, "unused reserve released");
            let release = async {
                tokio::time::sleep(Duration::from_millis(500)).await;
                drop(other);
            };
            let (claimed, ()) =
                futures_util::future::join(claim_read_until(Claim::Fetched, 300 * KIB), release)
                    .await;
            assert!(claimed, "the release gave it room");
            assert_eq!(ctl.read_memory().0, 300 * KIB, "the hold covers the chunk");
            Response::new(Body::empty())
        })
        .await;
    drop(response);
    assert_eq!(ctl.read_memory().0, 0);
}

/// A deep (sealed-tier) read charges `READ_REQUEST_STATE_BYTES` (512 KiB)
/// into its project's read ledger beside its page on its first sealed chunk
/// (`claim_until(Claim::Fetched, ...)`), keeps it while decoding, charges it
/// only once across multiple `claim_until` calls, never charges it for
/// `Claim::Decoded`, leaves the instance's read memory holding only page
/// bytes, and releases it on `settle`, `unreserve`, or `drop` (edge #280).
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_deep_read_charges_request_state_beside_its_page() {
    let state = READ_REQUEST_STATE_BYTES;
    let ctl = ctl(16); // 4 MiB read memory
    let line = 2 * MIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());

    // Decoded claim_until does not charge deep-read request state.
    let decoded_only =
        ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).expect("initial");
    let now = tokio::time::Instant::now();
    assert_eq!(
        decoded_only
            .claim_until(Claim::Decoded, 300 * KIB, now + READ_MEMORY_WAIT)
            .await,
        Ok(())
    );
    assert_eq!(ledgers(), (300 * KIB, 300 * KIB), "decoded adds no state");
    drop(decoded_only);
    assert_eq!(ledgers(), (0, 0));

    // A failed first sealed-chunk claim rolls back fetched and adds no state.
    let blocker = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 1500 * KIB).unwrap();
    let deep = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        deep.claim_until(Claim::Fetched, 300 * KIB, deadline).await,
        Err(ReadRefusal::Project),
        "1500 + (512 + 300) > 2048 KiB"
    );
    assert_eq!(
        ledgers(),
        (1500 * KIB, 1500 * KIB),
        "unused reserve released on wait"
    );
    drop(deep);
    drop(blocker);

    // First sealed chunk (even tiny, page_short == 0) charges 512 KiB state
    // in the project ledger while instance read memory stays at page bytes.
    let deep = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        deep.claim_until(Claim::Fetched, 64 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(
        ledgers(),
        (256 * KIB, 256 * KIB + state),
        "tiny sealed chunk still charges 512 KiB state in project ledger"
    );
    assert!(deep.claim(Claim::Decoded, MIB, false));
    assert_eq!(
        ledgers(),
        (MIB, MIB + state),
        "decoded 1 MiB page holds 1.5 MiB in project ledger"
    );
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        deep.claim_until(Claim::Fetched, 100 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(ledgers(), (MIB, MIB + state), "state charged once");

    // unreserve releases state and page; settle releases state and keeps page;
    // drop releases state even without settle.
    deep.unreserve();
    assert_eq!(ledgers(), (0, 0), "unreserve clears state and page");
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        deep.claim_until(Claim::Fetched, 300 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(ledgers(), (300 * KIB, 300 * KIB + state));
    deep.settle(200 * KIB);
    assert_eq!(
        ledgers(),
        (200 * KIB, 200 * KIB),
        "settle releases request state and holds rendered page"
    );
    drop(deep);
    assert_eq!(ledgers(), (0, 0));
}

/// A hold that already reserved above `READ_INITIAL_RESERVE` (such as a
/// consumer pull's 4 MiB coverage) is not charged extra request state on
/// top, and releasing deep-read state (`settle` or `drop`) wakes a read
/// waiting on the project's memory line.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn deep_read_state_skips_pre_budgeted_holds_and_wakes_waiters_on_release() {
    let state = READ_REQUEST_STATE_BYTES;
    let ctl = ctl(16);
    let line = MIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());

    let pull = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), 0, 512 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        pull.claim_until(Claim::Fetched, 64 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(
        ledgers(),
        (512 * KIB, 512 * KIB),
        "no extra state over budget"
    );
    drop(pull);
    assert_eq!(ledgers(), (0, 0));

    // Settling a deep read whose page size equals its initial reserve
    // releases ONLY `state_bytes` (no `resize` shrink); that release must
    // still wake a waiting read on the project's memory line.
    let first = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        first.claim_until(Claim::Fetched, 64 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(ledgers(), (256 * KIB, 256 * KIB + state));
    let waiter = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 512 * KIB);
    let wake = async {
        tokio::time::sleep(Duration::from_millis(500)).await;
        first.settle(256 * KIB);
    };
    let (res, ()) = futures_util::future::join(waiter, wake).await;
    let second = res.expect("woken when first released deep-read state");
    assert_eq!(ledgers(), (768 * KIB, 768 * KIB));
    drop((first, second));
    assert_eq!(ledgers(), (0, 0));

    // Dropping an unsettled deep read releases both page and state.
    let unsettled = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        unsettled
            .claim_until(Claim::Fetched, 300 * KIB, deadline)
            .await,
        Ok(())
    );
    assert_eq!(ledgers(), (300 * KIB, 300 * KIB + state));
    drop(unsettled);
    assert_eq!(ledgers(), (0, 0));

    // A tiny sealed chunk (mem_bytes == 0, proj_bytes == state) still fits
    // when instance read memory is strictly over capacity (forced claim),
    // because it adds 0 to ReadMemory.
    let tiny = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let over = ReadHold::try_reserve(&ctl, None, 0, 256 * KIB).unwrap();
    assert!(over.claim(Claim::Decoded, 5 * MIB, true));
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        tiny.claim_until(Claim::Fetched, 64 * KIB, deadline).await,
        Ok(()),
        "mem_bytes == 0 does not block on over-capacity instance read memory"
    );
    assert_eq!(ledgers(), (5 * MIB + 256 * KIB, 256 * KIB + state));
    drop((tiny, over));
    assert_eq!(ledgers(), (0, 0));
}

/// A read alone in its project always fits, even when its deep-read
/// request state takes it past a small project memory line (e.g. a 256 KiB
/// line in `project_memory_pressure_throttles_new_appends_only`); a second
/// concurrent read of the same project is still refused `ReadRefusal::Project`.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn a_sole_deep_read_fits_under_a_small_project_line_while_a_second_is_refused() {
    let state = READ_REQUEST_STATE_BYTES;
    let ctl = ctl(16);
    let line = 256 * KIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();
    let ledgers = || (ctl.read_memory().0, entry.estimated_pressure_bytes());

    let sole = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB)
        .await
        .expect("sole initial reserve");
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    assert_eq!(
        sole.claim_until(Claim::Fetched, 64 * KIB, deadline).await,
        Ok(()),
        "sole deep read fits past the 256 KiB project line"
    );
    assert_eq!(ledgers(), (256 * KIB, 256 * KIB + state));
    // Growing page bytes on the same sole read after state_bytes is already
    // held must count both page bytes and state_bytes as its own holding.
    assert_eq!(
        sole.claim_until(Claim::Fetched, 512 * KIB, deadline).await,
        Ok(()),
        "sole deep read still grows past its initial reserve while holding state"
    );
    assert_eq!(ledgers(), (576 * KIB, 576 * KIB + state));
    // A second concurrent read of the same project is still refused.
    assert_eq!(
        ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB)
            .await
            .err(),
        Some(ReadRefusal::Project)
    );
    drop(sole);
    assert_eq!(ledgers(), (0, 0));
}

/// Concurrent reads that each hold their 256 KiB initial reservation up to
/// the project or instance line must not deadlock each other in `claim_until`
/// when claiming deep-read request state or a larger first chunk: waiting
/// reads release their unused pre-reservation so peers make progress and
/// settle without hitting `READ_MEMORY_WAIT`.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn concurrent_deep_reads_at_a_full_line_release_unused_reserve_and_never_deadlock() {
    let pc = ctl(64); // 16 MiB instance read memory
    let line = 4 * MIB;
    pc.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();

    // 16 x 256 KiB = 4 MiB: 0 B free under the project line.
    let holds: Vec<_> = (0..16)
        .map(|_| ReadHold::try_reserve(&pc, registry.read_bytes(&id), line, 256 * KIB).unwrap())
        .collect();
    assert_eq!(entry.estimated_pressure_bytes(), line);
    let started = tokio::time::Instant::now();
    let futs = holds.into_iter().map(|hold| async move {
        let deadline = started + READ_MEMORY_WAIT;
        let res = hold.claim_until(Claim::Fetched, 512 * KIB, deadline).await;
        if res.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
            hold.settle(512 * KIB);
        }
        drop(hold);
        res
    });
    let results = futures_util::future::join_all(futs).await;
    assert!(
        results.iter().all(Result::is_ok),
        "all 16 concurrent deep reads must finish without deadlock: {results:?}"
    );
    assert!(
        tokio::time::Instant::now() - started < READ_MEMORY_WAIT,
        "must complete well before READ_MEMORY_WAIT"
    );
    assert_eq!(
        (pc.read_memory().0, entry.estimated_pressure_bytes()),
        (0, 0)
    );

    // Same on the instance read-memory ledger (8 x 256 KiB = 2 MiB capacity).
    let ic = ctl(8); // 2 MiB read memory
    let iholds: Vec<_> = (0..8)
        .map(|_| ReadHold::try_reserve(&ic, None, 0, 256 * KIB).unwrap())
        .collect();
    let started = tokio::time::Instant::now();
    let ifuts = iholds.into_iter().map(|hold| async move {
        let deadline = started + READ_MEMORY_WAIT;
        let res = hold.claim_until(Claim::Fetched, 512 * KIB, deadline).await;
        if res.is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        drop(hold);
        res
    });
    let iresults = futures_util::future::join_all(ifuts).await;
    assert!(
        iresults.iter().all(Result::is_ok),
        "all 8 concurrent instance-bound reads must finish without deadlock: {iresults:?}"
    );
    assert!(tokio::time::Instant::now() - started < READ_MEMORY_WAIT);
    assert_eq!(ic.read_memory().0, 0);
}

/// Slow-path `claim_until` with already-backed bytes (`backed > 0`, `state_bytes > 0`)
/// releases only the unused portion of `self.bytes` while waiting, and still fits
/// once a peer releases even when `line` is smaller than this sole reader's total.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn slow_path_claim_until_keeps_backed_bytes_and_sole_reader_progress() {
    let state = READ_REQUEST_STATE_BYTES;
    let ctl = ctl(16);
    let line = 700 * KIB;
    ctl.set_project_memory_pressure_bytes(line);
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let entry = registry.pressure_handle(&id).unwrap();

    let sole = ReadHold::try_reserve(&ctl, registry.read_bytes(&id), line, 256 * KIB).unwrap();
    let deadline = tokio::time::Instant::now() + READ_MEMORY_WAIT;
    // First claim fits on fast path (sole reader): bytes=256 KiB, fetched=100 KiB, state=512 KiB.
    assert_eq!(
        sole.claim_until(Claim::Fetched, 100 * KIB, deadline).await,
        Ok(())
    );
    assert_eq!(
        (ctl.read_memory().0, entry.estimated_pressure_bytes()),
        (256 * KIB, 256 * KIB + state)
    );

    // A peer holds 64 KiB so the second claim fails the fast path, enters the slow path,
    // releases only the 156 KiB unused portion (leaving 100 KiB backed + 512 KiB state),
    // and succeeds once the peer drops even though 400 KiB + 512 KiB > 700 KiB line.
    let peer = ReadHold::unreserved(&ctl, registry.read_bytes(&id));
    peer.settle(64 * KIB);
    let wait = sole.claim_until(Claim::Fetched, 300 * KIB, deadline);
    let drop_peer = async {
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(
            ctl.read_memory().0,
            100 * KIB + 64 * KIB,
            "unused 156 KiB released while waiting; 100 KiB backed kept"
        );
        drop(peer);
    };
    let (res, ()) = futures_util::future::join(wait, drop_peer).await;
    assert_eq!(
        res,
        Ok(()),
        "sole remaining reader fits past small line on slow path"
    );
    assert_eq!(
        (ctl.read_memory().0, entry.estimated_pressure_bytes()),
        (400 * KIB, 400 * KIB + state)
    );
    drop(sole);
    assert_eq!(
        (ctl.read_memory().0, entry.estimated_pressure_bytes()),
        (0, 0)
    );
}

/// Releasing project read bytes (as `ReadHold::take_split` does when rolling
/// back a project reservation after an instance refusal) must immediately wake
/// a sibling waiter blocked on `ReadRefusal::Project` without waiting for an
/// unrelated instance release (`W-4`), and must not spin an instance-blocked
/// waiter.
#[tokio::test(start_paused = true, crate = "crate::test_rt")]
async fn project_release_wakes_project_blocked_waiter_immediately() {
    let ctl = ctl(4); // 1 MiB instance read memory
    let registry = QuotaRegistry::default();
    let id = project(&registry);
    let line = MIB;

    // 900 KiB held in instance memory by another tenant; 124 KiB free.
    let other = ReadHold::try_reserve(&ctl, None, 0, 900 * KIB).unwrap();
    let proj = registry.read_bytes(&id).unwrap();
    // Transient project reservation (mirrors A holding project bytes before
    // failing instance try_take and rolling back via `project.release`).
    assert!(proj.try_reserve(1000 * KIB, line));

    let started = tokio::time::Instant::now();
    let wait_b = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 64 * KIB);
    let rollback_a = async {
        tokio::task::yield_now().await;
        proj.release(1000 * KIB);
    };
    let (res_b, ()) = futures_util::future::join(wait_b, rollback_a).await;
    let hold_b = res_b.expect("B fits both ledgers once A rolls back project bytes");
    assert_eq!(
        started.elapsed(),
        Duration::ZERO,
        "B must wake on project release instead of timing out"
    );
    drop(hold_b);

    // An instance-blocked waiter (A asking for 200 KiB while 900 KiB is held)
    // must stay parked on instance memory and not spin on project releases.
    let started_a = tokio::time::Instant::now();
    let res_a = ReadHold::reserve(&ctl, registry.read_bytes(&id), line, 200 * KIB).await;
    assert_eq!(res_a.err(), Some(ReadRefusal::Instance));
    assert_eq!(started_a.elapsed(), READ_MEMORY_WAIT);
    drop(other);
}
