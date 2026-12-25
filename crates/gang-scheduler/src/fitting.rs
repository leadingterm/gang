//! Catalog admission validation, `ADR-14` fleet fitting, configured minima enforcement, and
//! authoritative physical-memory fitting (`§5.3`).

use std::collections::BTreeMap;

use gang_config::{ColdStartTuning, DiskMinReservation, MinReservation};
use gang_types::{ActionResources, Bytes, Capability, FleetCatalog, FleetSet, Refusal, property};

use crate::sketch::{Entry, LiveUsage, MemoryDemand, ResourceSketch, SketchKey};

/// Immutable original client resource floors extracted at admission time.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ClientFloors {
    /// Minimum CPU millicores requested by the client (`max(cpu_count * 1000, cpu_millicores)`).
    pub cpu_millicores: Option<u64>,
    /// Minimum memory in `KiB` requested by the client.
    pub memory_kb: Option<u64>,
    /// Minimum disk in `KiB` requested by the client.
    pub disk_kb: Option<u64>,
}

impl ClientFloors {
    /// Returns `true` when `fleet` in `catalog` satisfies every original floor.
    #[must_use]
    pub fn fits_fleet(self, catalog: &FleetCatalog, fleet: usize) -> bool {
        let Some(props) = catalog.fleets().get(fleet) else {
            return false;
        };
        if let Some(cpu) = self.cpu_millicores
            && props
                .limit(property::CPU_MILLICORES)
                .is_none_or(|limit| cpu > limit)
        {
            return false;
        }
        if let Some(memory) = self.memory_kb
            && props
                .limit(property::MEMORY_KB)
                .is_none_or(|limit| memory > limit)
        {
            return false;
        }
        if let Some(disk) = self.disk_kb
            && props
                .limit(property::DISK_KB)
                .is_none_or(|limit| disk > limit)
        {
            return false;
        }
        true
    }
}

/// Validated client request properties separated into exact/capability selectors and original
/// resource floors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedProperties {
    /// Admitted candidate fleets in catalog preference order.
    pub candidates: FleetSet,
    /// Normalized exact and capability selectors (excludes resource minimums and harmless metadata).
    pub selectors: BTreeMap<String, String>,
    /// Original client numeric resource floors.
    pub floors: ClientFloors,
}

/// Result of fitting learned/cold-start reservations to the admitted fleet set and current
/// physical capacity facts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FittedPlan {
    /// Catalog index of the fitted fleet.
    pub fleet: usize,
    /// Final reservation to reserve on the worker ledger (includes whole-worker CPU promotion if
    /// memory filled physical capacity without a lower policy cap).
    pub reservation: ActionResources,
    /// Desired reservation after configured minima and the largest eligible memory ceiling,
    /// before fitting to a particular fleet.
    pub desired: ActionResources,
    /// CPU reservation in millicores after catalog fitting and before whole-worker CPU promotion.
    pub cpu_before_memory_fit: u64,
    /// Pre-fit learned reservation exposed when `desired` CPU or memory exceeded `reservation`.
    pub learned_reservation: Option<ActionResources>,
    /// The CPU the attempt is expected to use, in millicores: the learned demand, never above the
    /// reservation, and the reservation itself when nothing has measured the action.
    pub expected_cpu_millicores: u64,
}

/// Learned or cold-start resources and optional CPU demand passed into [`fit_reservation`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LearnedDemand {
    /// Desired reservation before fitting: measured demand plus headroom, or cold-start defaults.
    pub resources: ActionResources,
    /// Measured CPU demand before headroom; `None` while nothing has measured it.
    pub cpu_demand: Option<u64>,
}

/// A learned or cold-start reservation with the measured memory demand it was shaped from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct LearnedReservation {
    /// Reservation before fitting: measured demand plus headroom, or cold-start defaults.
    pub(crate) resources: ActionResources,
    /// The CPU the key's attempts use, before headroom; `None` while nothing has measured it.
    pub(crate) cpu_demand: Option<u64>,
    /// Measured memory demand before headroom; zero when unmeasured.
    pub(crate) memory_demand: MemoryDemand,
}

/// Narrows an action's `admitted` fleets to those that may hold its learned memory `demand`
/// (ADR-70): those whose usable memory per instance holds it, and those whose size is not yet
/// `observed`, whose configured estimate may be low. When none may, every admitted fleet stays.
/// Learned demand never refuses an action: fitting then clamps it at the largest candidate's
/// usable ceiling, and only a kill at that ceiling ends the operation.
#[must_use]
pub fn fleets_holding(
    catalog: &FleetCatalog,
    admitted: FleetSet,
    demand: MemoryDemand,
    observed: FleetSet,
) -> FleetSet {
    let mut holding = FleetSet::EMPTY;
    for fleet in admitted {
        let usable_kb = catalog
            .fleets()
            .get(fleet)
            .and_then(|properties| properties.capacity(property::MEMORY_KB))
            .unwrap_or(0);
        if !observed.contains(fleet) || demand.fits(usable_kb) {
            holding.insert(fleet);
        }
    }
    if holding.is_empty() {
        admitted
    } else {
        holding
    }
}

/// The candidates of a live operation among its `admitted` fleets (ADR-70): those whose action
/// ceilings hold the memory and disk its own escalation reached, when any does, then of those the
/// fleets that may hold its learned memory `demand` ([`fleets_holding`]). An escalated operation
/// so keeps its escalation wherever a fleet can hold it.
#[must_use]
pub fn candidate_fleets(
    catalog: &FleetCatalog,
    admitted: FleetSet,
    demand: MemoryDemand,
    observed: FleetSet,
    escalated: (Bytes, Bytes),
) -> FleetSet {
    let (memory, disk) = escalated;
    let mut holding_escalation = FleetSet::EMPTY;
    for fleet in admitted {
        let Some(properties) = catalog.fleets().get(fleet) else {
            continue;
        };
        let holds = |key, bytes: Bytes| {
            properties
                .limit(key)
                .is_some_and(|limit_kb| bytes.get().div_ceil(1024) <= limit_kb)
        };
        if holds(property::MEMORY_KB, memory) && holds(property::DISK_KB, disk) {
            holding_escalation.insert(fleet);
        }
    }
    let base = if holding_escalation.is_empty() {
        admitted
    } else {
        holding_escalation
    };
    fleets_holding(catalog, base, demand, observed)
}

/// Computes the millicore reservation implied by an explicit `cpu_count` and optional
/// `cpu_millicores`.
#[must_use]
pub fn normalized_cpu_millicores(
    cpu_count: Option<u64>,
    cpu_millicores: Option<u64>,
) -> Option<u64> {
    let from_count = cpu_count
        .filter(|&count| count > 0)
        .map(|count| count.saturating_mul(property::MILLICORES_PER_CORE));
    match (from_count, cpu_millicores) {
        (Some(count_mc), Some(existing)) => Some(count_mc.max(existing)),
        (Some(count_mc), None) => Some(count_mc),
        (None, Some(existing)) => Some(existing),
        (None, None) => None,
    }
}

/// Validates original client `platform_properties` against `catalog` and extracts candidate
/// fleets, normalized selectors, and immutable resource floors (`§5.3` steps 1–2).
///
/// # Errors
///
/// Returns [`Refusal`] when any property is unknown, malformed, ungranted, exceeds every fleet's
/// effective ceiling, or no single fleet satisfies all properties together.
pub fn validate_properties<'a>(
    catalog: &FleetCatalog,
    properties: impl IntoIterator<Item = (&'a str, &'a str)>,
    serving: FleetSet,
) -> Result<ValidatedProperties, Refusal> {
    let mut normalized: BTreeMap<String, String> = BTreeMap::new();
    for (key, value) in properties {
        if Capability::is_unrequested(key, value) {
            continue;
        }
        normalized.insert(key.to_owned(), value.to_owned());
    }

    let candidates = catalog.admit(
        normalized
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str())),
    )? & serving;
    if candidates.is_empty() {
        return Err(Refusal::Combination);
    }

    let cpu_count = normalized
        .get(property::CPU_COUNT)
        .and_then(|v| v.parse::<u64>().ok());
    let cpu_millicores_raw = normalized
        .get(property::CPU_MILLICORES)
        .and_then(|v| v.parse::<u64>().ok());
    let cpu_millicores = normalized_cpu_millicores(cpu_count, cpu_millicores_raw);
    let memory_kb = normalized
        .get(property::MEMORY_KB)
        .and_then(|v| v.parse::<u64>().ok());
    let disk_kb = normalized
        .get(property::DISK_KB)
        .and_then(|v| v.parse::<u64>().ok());

    let floors = ClientFloors {
        cpu_millicores,
        memory_kb,
        disk_kb,
    };

    // Ensure normalized CPU (e.g. `cpu_count * 1000`) also fits at least one candidate fleet.
    let mut valid_candidates = FleetSet::EMPTY;
    for fleet in candidates {
        if floors.fits_fleet(catalog, fleet) {
            valid_candidates.insert(fleet);
        }
    }
    if valid_candidates.is_empty() {
        if let Some(cpu) = cpu_millicores {
            let largest = candidates
                .iter()
                .filter_map(|f| catalog.fleets().get(f))
                .filter_map(|f| f.limit(property::CPU_MILLICORES))
                .max()
                .unwrap_or(0);
            if cpu > largest {
                return Err(Refusal::Minimum {
                    key: property::CPU_MILLICORES,
                    requested: cpu.to_string(),
                    largest,
                });
            }
        }
        return Err(Refusal::Combination);
    }

    let selectors = normalized
        .into_iter()
        .filter(|(key, _)| {
            !property::is_unmatched(key)
                && !matches!(
                    key.as_str(),
                    property::CPU_COUNT
                        | property::CPU_MILLICORES
                        | property::MEMORY_KB
                        | property::DISK_KB
                )
        })
        .collect();

    Ok(ValidatedProperties {
        candidates: valid_candidates,
        selectors,
        floors,
    })
}

/// Original request floors and the current eligible ceiling for a learned lookup.
#[derive(Debug, Clone, Copy)]
pub(crate) struct LearnedBounds {
    /// Original client resource floors.
    pub(crate) floors: ClientFloors,
    /// Largest effective ceiling among the action's eligible fleets, when known.
    pub(crate) memory_ceiling_kb: Option<u64>,
    /// Largest effective CPU ceiling among the admitted fleets.
    pub(crate) cpu_ceiling_millicores: Option<u64>,
}

impl LearnedBounds {
    /// Derives lookup bounds from the current catalog and validated request.
    #[must_use]
    pub(crate) fn for_candidates(catalog: &FleetCatalog, validated: &ValidatedProperties) -> Self {
        Self::for_admitted(catalog, validated.candidates, validated.floors)
    }

    /// Derives lookup bounds for an action admitted to `admitted` with `floors`.
    #[must_use]
    pub(crate) fn for_admitted(
        catalog: &FleetCatalog,
        admitted: FleetSet,
        floors: ClientFloors,
    ) -> Self {
        Self {
            floors,
            memory_ceiling_kb: largest_eligible_memory_kb(catalog, admitted, floors),
            cpu_ceiling_millicores: admitted
                .iter()
                .filter_map(|fleet| catalog.fleets().get(fleet))
                .filter_map(|fleet| fleet.limit(property::CPU_MILLICORES))
                .max(),
        }
    }
}

/// Resolves each dimension across exact keys, with no attempt running. Actions without exact
/// history use sibling CPU and cold-start defaults (§5.3 step 4).
#[must_use]
pub fn lookup_learned_or_cold_start(
    sketch: &mut ResourceSketch,
    target: Option<&str>,
    mnemonic: Option<&str>,
    command_digest: &str,
    now_s: u64,
    cold_start: &ColdStartTuning,
    floors: ClientFloors,
) -> ActionResources {
    lookup_bounded_history(
        sketch,
        target,
        mnemonic,
        command_digest,
        now_s,
        cold_start,
        LearnedBounds {
            floors,
            memory_ceiling_kb: None,
            cpu_ceiling_millicores: None,
        },
    )
    .resources
}

/// Resolves history, with no attempt running, using the current eligible ceiling without
/// changing shared measurements.
#[must_use]
pub(crate) fn lookup_bounded_history(
    sketch: &mut ResourceSketch,
    target: Option<&str>,
    mnemonic: Option<&str>,
    command_digest: &str,
    now_s: u64,
    cold_start: &ColdStartTuning,
    bounds: LearnedBounds,
) -> LearnedReservation {
    lookup_history_keys(
        sketch,
        &HistoryKeys::for_request(target, mnemonic, command_digest),
        LiveUsage::default(),
        now_s,
        cold_start,
        bounds,
    )
}

/// The exact history keys an action's reservation is learned from, most specific first: the
/// target with its mnemonic, then the target alone; or, without a target, the mnemonic, then
/// the command digest. Admission and every refit resolve the same keys, so a refit fits what a
/// fresh admission would.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryKeys {
    exact: [Option<SketchKey>; 2],
}

impl HistoryKeys {
    /// The keys of a request with these optional `target` and `mnemonic` and `command_digest`.
    /// Empty strings count as absent.
    #[must_use]
    pub fn for_request(target: Option<&str>, mnemonic: Option<&str>, command_digest: &str) -> Self {
        let target = target.filter(|s| !s.is_empty());
        let mnemonic = mnemonic.filter(|s| !s.is_empty());
        let command = (!command_digest.is_empty()).then_some(command_digest);
        let exact = if let Some(target) = target {
            [
                mnemonic.map(|mnemonic| SketchKey::for_attempt(Some(target), Some(mnemonic), "")),
                Some(SketchKey::for_attempt(Some(target), None, "")),
            ]
        } else {
            [
                mnemonic.map(|mnemonic| SketchKey::for_attempt(None, Some(mnemonic), "")),
                command.map(|command| SketchKey::for_attempt(None, None, command)),
            ]
        };
        Self { exact }
    }

    /// No history: what a profile carries when its keys are unknown.
    pub const NONE: Self = Self {
        exact: [None, None],
    };

    /// The most specific key, which identifies the action's own resource history.
    #[must_use]
    pub fn key(&self) -> Option<&SketchKey> {
        self.exact.iter().flatten().next()
    }

    /// The target and mnemonic whose siblings may lend CPU history, when both are present.
    fn sibling(&self) -> Option<(&str, &str)> {
        match &self.exact[0] {
            Some(SketchKey::Target {
                target,
                mnemonic: Some(mnemonic),
            }) => Some((target, mnemonic)),
            _ => None,
        }
    }
}

/// Resolves `keys`' history, bounded by the `live` usage of the running attempts of its most
/// specific key, using the current eligible ceiling without changing shared measurements.
#[must_use]
pub(crate) fn lookup_history_keys(
    sketch: &mut ResourceSketch,
    keys: &HistoryKeys,
    live: LiveUsage,
    now_s: u64,
    cold_start: &ColdStartTuning,
    bounds: LearnedBounds,
) -> LearnedReservation {
    let mut cpu = None;
    let mut cpu_demand = None;
    let mut memory_kb = 0;
    let mut memory_demand = MemoryDemand::default();
    let mut disk_kb = 0;
    let mut live = live;
    for key in keys.exact.iter().flatten() {
        // Running attempts report against the most specific key alone.
        let live = std::mem::take(&mut live);
        let entry = sketch.lookup(key, now_s);
        let Some(entry) = entry.or_else(|| (live != LiveUsage::default()).then(Entry::default))
        else {
            continue;
        };
        let shaped = sketch.shape(&entry, live);
        if cpu.is_none() {
            cpu = shaped.cpu_count;
            cpu_demand = shaped.cpu_demand;
        }
        if memory_kb == 0 {
            memory_kb = shaped
                .memory_kb
                .min(bounds.memory_ceiling_kb.unwrap_or(u64::MAX));
            memory_demand = shaped.memory_demand;
        }
        if disk_kb == 0 {
            disk_kb = shaped.disk_kb;
        }
        if cpu.is_some() && memory_kb > 0 && disk_kb > 0 {
            break;
        }
    }
    if cpu.is_none()
        && let Some((target, mnemonic)) = keys.sibling()
    {
        cpu = sketch
            .sibling_cpu(target, mnemonic, now_s)
            .map(|cpu| cpu.min(bounds.cpu_ceiling_millicores.unwrap_or(u64::MAX)));
        cpu_demand = cpu;
    }
    LearnedReservation {
        resources: with_cold_defaults((cpu, memory_kb, disk_kb), cold_start, bounds.floors),
        cpu_demand,
        memory_demand,
    }
}

/// Completes learned CPU, memory and disk with cold-start defaults (`§5.3` step 4), the one rule
/// shared by admission and every refit. A dimension with a client floor never takes a default.
///
/// CPU is learned only from natural exits, and memory and disk only from natural exits and from
/// kills of that resource, so other history says nothing about them: each takes its own cold
/// default whenever it learned nothing. Learned CPU is `None` when no natural exit measured it;
/// a measured CPU is already floored at the minimum reservation. Memory and disk samples are
/// recorded only when positive, so zero means unlearned.
#[must_use]
pub(crate) fn with_cold_defaults(
    (cpu_millicores, memory_kb, disk_kb): (Option<u64>, u64, u64),
    cold_start: &ColdStartTuning,
    floors: ClientFloors,
) -> ActionResources {
    let cold = |learned: Option<u64>, floor: Option<u64>, default: u64| {
        learned.unwrap_or(if cold_start.enabled && floor.is_none() {
            default
        } else {
            0
        })
    };
    let measured = |value: u64| (value > 0).then_some(value);
    ActionResources {
        cpu_millicores: cold(
            cpu_millicores,
            floors.cpu_millicores,
            u64::from(cold_start.cpu_millicores.get()),
        ),
        memory: Bytes::kib(cold(
            measured(memory_kb),
            floors.memory_kb,
            cold_start.memory.as_units(),
        )),
        disk: Bytes::kib(cold(
            measured(disk_kb),
            floors.disk_kb,
            cold_start.disk.as_units(),
        )),
    }
}

/// Fits a learned/cold-start reservation onto `admitted` fleets in `catalog` while preserving
/// `floors` and applying configured minima (`min_memory`, `min_disk`) plus authoritative
/// physical-memory fitting (`§5.3` steps 4–5).
///
/// # Errors
///
/// Returns [`Refusal`] if no fleet in `admitted` satisfies `floors` under `catalog`.
pub fn fit_reservation(
    catalog: &FleetCatalog,
    admitted: FleetSet,
    selectors: &BTreeMap<String, String>,
    floors: ClientFloors,
    learned: LearnedDemand,
    min_memory: MinReservation,
    min_disk: DiskMinReservation,
) -> Result<FittedPlan, Refusal> {
    let eligible = filter_eligible_fleets(catalog, admitted, floors)?;
    let mut desired = compute_desired(learned.resources, floors, min_memory, min_disk);
    let fit_mem_kb = clamp_memory_to_largest(catalog, eligible, desired.memory.get() / 1024);
    desired.memory = Bytes::kib(fit_mem_kb);
    let fit_disk_kb =
        clamp_disk_to_largest(catalog, eligible, fit_mem_kb, desired.disk.get() / 1024);

    let cpu = (desired.cpu_millicores > 0 || floors.cpu_millicores.is_some())
        .then_some(desired.cpu_millicores);
    let memory_kb = (fit_mem_kb > 0 || floors.memory_kb.is_some()).then_some(fit_mem_kb);
    let disk_kb = (fit_disk_kb > 0 || floors.disk_kb.is_some()).then_some(fit_disk_kb);

    let fit = catalog
        .fit(
            eligible,
            |key| selectors.get(key).map(String::as_str),
            |key| match key {
                property::CPU_MILLICORES => cpu,
                property::MEMORY_KB => memory_kb,
                property::DISK_KB => disk_kb,
                _ => None,
            },
        )
        .ok_or(Refusal::Combination)?;

    let (mut fitted_cpu, mut fitted_mem_kb, mut fitted_disk_kb) = apply_lowered(
        desired.cpu_millicores,
        fit_mem_kb,
        fit_disk_kb,
        &fit.lowered,
    );

    if let Some(floor) = floors.cpu_millicores {
        fitted_cpu = fitted_cpu.max(floor);
    }
    if let Some(floor) = floors.memory_kb {
        fitted_mem_kb = fitted_mem_kb.max(floor);
    }
    if let Some(floor) = floors.disk_kb {
        fitted_disk_kb = fitted_disk_kb.max(floor);
    }

    let cpu_before_memory_fit = fitted_cpu;
    fitted_cpu = promote_whole_worker_cpu(catalog, fit.fleet, fitted_mem_kb, fitted_cpu);

    let reservation = ActionResources {
        cpu_millicores: fitted_cpu,
        memory: Bytes::kib(fitted_mem_kb),
        disk: Bytes::kib(fitted_disk_kb),
    };
    let learned_reservation = (desired.cpu_millicores > reservation.cpu_millicores
        || desired.memory > reservation.memory)
        .then_some(desired);

    let expected_cpu_millicores = learned
        .cpu_demand
        .map_or(reservation.cpu_millicores, |demand| {
            demand.min(reservation.cpu_millicores)
        });
    Ok(FittedPlan {
        fleet: fit.fleet,
        reservation,
        desired,
        cpu_before_memory_fit,
        learned_reservation,
        expected_cpu_millicores,
    })
}

fn filter_eligible_fleets(
    catalog: &FleetCatalog,
    admitted: FleetSet,
    floors: ClientFloors,
) -> Result<FleetSet, Refusal> {
    let mut eligible = FleetSet::EMPTY;
    for fleet in admitted {
        if floors.fits_fleet(catalog, fleet) {
            eligible.insert(fleet);
        }
    }
    if eligible.is_empty() {
        return Err(floor_refusal(catalog, admitted, floors));
    }
    Ok(eligible)
}

fn compute_desired(
    learned: ActionResources,
    floors: ClientFloors,
    min_memory: MinReservation,
    min_disk: DiskMinReservation,
) -> ActionResources {
    let desired_cpu = learned
        .cpu_millicores
        .max(floors.cpu_millicores.unwrap_or(0));
    let mut desired_mem_kb = learned
        .memory
        .get()
        .div_ceil(1024)
        .max(floors.memory_kb.unwrap_or(0));
    let mut desired_disk_kb = learned
        .disk
        .get()
        .div_ceil(1024)
        .max(floors.disk_kb.unwrap_or(0));

    if desired_mem_kb > 0 && desired_mem_kb < min_memory.as_units() {
        desired_mem_kb = min_memory.as_units();
    }
    if desired_disk_kb > 0 && desired_disk_kb < min_disk.as_units() {
        desired_disk_kb = min_disk.as_units();
    }
    ActionResources {
        cpu_millicores: desired_cpu,
        memory: Bytes::kib(desired_mem_kb),
        disk: Bytes::kib(desired_disk_kb),
    }
}

fn clamp_memory_to_largest(catalog: &FleetCatalog, eligible: FleetSet, mem_kb: u64) -> u64 {
    if mem_kb == 0 {
        return 0;
    }
    largest_eligible_memory_kb(catalog, eligible, ClientFloors::default())
        .map_or(mem_kb, |largest| mem_kb.min(largest))
}

/// Largest effective memory ceiling among candidate fleets satisfying the original floors.
fn largest_eligible_memory_kb(
    catalog: &FleetCatalog,
    candidates: FleetSet,
    floors: ClientFloors,
) -> Option<u64> {
    candidates
        .iter()
        .filter(|&fleet| floors.fits_fleet(catalog, fleet))
        .filter_map(|f| catalog.fleets().get(f))
        .filter_map(|f| f.limit(property::MEMORY_KB))
        .max()
}

fn clamp_disk_to_largest(
    catalog: &FleetCatalog,
    eligible: FleetSet,
    fit_mem_kb: u64,
    disk_kb: u64,
) -> u64 {
    if disk_kb == 0 {
        return 0;
    }
    let largest = eligible
        .iter()
        .filter(|&f| {
            fit_mem_kb == 0
                || catalog
                    .fleets()
                    .get(f)
                    .and_then(|fleet| fleet.limit(property::MEMORY_KB))
                    .is_some_and(|limit| limit >= fit_mem_kb)
        })
        .filter_map(|f| catalog.fleets().get(f))
        .filter_map(|f| f.limit(property::DISK_KB))
        .max()
        .or_else(|| {
            eligible
                .iter()
                .filter_map(|f| catalog.fleets().get(f))
                .filter_map(|f| f.limit(property::DISK_KB))
                .max()
        });
    largest.map_or(disk_kb, |limit| disk_kb.min(limit))
}

fn apply_lowered(
    mut cpu: u64,
    mut mem_kb: u64,
    mut disk_kb: u64,
    lowered: &[(&'static str, u64)],
) -> (u64, u64, u64) {
    for &(key, limit) in lowered {
        match key {
            property::CPU_MILLICORES => cpu = limit,
            property::MEMORY_KB => mem_kb = limit,
            property::DISK_KB => disk_kb = limit,
            _ => {}
        }
    }
    (cpu, mem_kb, disk_kb)
}

fn promote_whole_worker_cpu(
    catalog: &FleetCatalog,
    fleet_idx: usize,
    fitted_mem_kb: u64,
    fitted_cpu: u64,
) -> u64 {
    // Authoritative physical-memory fitting: when memory equals or is clamped to the fleet's full
    // physical capacity (and no lower policy memory cap is configured), reserve whole-worker CPU
    // bounded by the fleet's effective CPU action ceiling.
    if fitted_mem_kb > 0
        && let Some(fleet) = catalog.fleets().get(fleet_idx)
        && let (Some(phys_mem), Some(limit_mem)) = (
            fleet.capacity(property::MEMORY_KB),
            fleet.limit(property::MEMORY_KB),
        )
        && limit_mem == phys_mem
        && fitted_mem_kb >= phys_mem
        && let Some(cpu_ceiling) = fleet.limit(property::CPU_MILLICORES)
    {
        return cpu_ceiling;
    }
    fitted_cpu
}

fn floor_refusal(catalog: &FleetCatalog, admitted: FleetSet, floors: ClientFloors) -> Refusal {
    for (key, floor) in [
        (property::MEMORY_KB, floors.memory_kb),
        (property::DISK_KB, floors.disk_kb),
        (property::CPU_MILLICORES, floors.cpu_millicores),
    ] {
        let Some(requested) = floor else {
            continue;
        };
        let largest = admitted
            .iter()
            .filter_map(|f| catalog.fleets().get(f))
            .filter_map(|f| f.limit(key))
            .max()
            .unwrap_or(0);
        if requested > largest {
            return Refusal::Minimum {
                key,
                requested: requested.to_string(),
                largest,
            };
        }
    }
    Refusal::Combination
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use gang_types::{
        Capability, FleetActionPolicy, FleetName, FleetProperties, Isa, NonZeroBytes, Percent,
        Resources,
    };

    use std::num::NonZeroU64;

    use super::*;
    use crate::escalation::KillResource;
    use crate::sketch::{Budget, Ending, Observation, OperationPeaks, Policy};

    fn fleet(
        name: &str,
        isa: Isa,
        vcpus: u32,
        mem_gib: u64,
        disk_gib: u64,
        mem_ceiling_gib: Option<u64>,
        network: bool,
    ) -> FleetProperties {
        let mut actions = FleetActionPolicy::default();
        actions.resources.memory = mem_ceiling_gib.map(NonZeroBytes::gib);
        if network {
            actions.grants.insert(Capability::Network);
        }
        FleetProperties::new(
            &FleetName::try_new(name).expect("fleet"),
            isa,
            &"bwrap",
            &"host:test".parse().expect("env"),
            Resources {
                vcpus,
                memory: Bytes::gib(mem_gib),
                disk: Bytes::gib(disk_gib),
            },
            &actions,
            std::iter::empty(),
        )
    }

    fn test_sketch() -> ResourceSketch {
        test_sketch_with_percentile(50)
    }

    fn test_sketch_with_percentile(percentile: u8) -> ResourceSketch {
        ResourceSketch::with_shards(
            Policy {
                headroom_percent: 20,
                cpu_reservation_percentile: Percent::from_percent(percentile),
                classes: Vec::new(),
                reserve_cpu: true,
                reserve_memory: true,
                reserve_disk: true,
                min_cpu_millicores: NonZeroU64::new(25).expect("nonzero"),
            },
            Budget {
                target: 16,
                mnemonic: 16,
                command: 16,
                probation: 16,
            },
            Duration::from_hours(24),
            Duration::from_hours(24),
            1,
        )
    }

    #[test]
    fn validate_properties_enforces_selectors_capabilities_and_harmless_metadata() {
        let cat = FleetCatalog::try_new(vec![
            fleet("x86", Isa::X86_64, 8, 16, 100, None, false),
            fleet("x86-net", Isa::X86_64, 8, 16, 100, None, true),
        ])
        .expect("catalog");

        // Harmless metadata and `network = not-requested` are stripped/allowed.
        let validated = validate_properties(
            &cat,
            [
                (property::ISA, "x86-64"),
                (property::SUPPORTS_WORKERS, "1"),
                (property::ACTION_ENVIRONMENT, "host:legacy"),
                (property::NETWORK, "not-requested"),
                (property::CPU_COUNT, "2"),
            ],
            cat.all_fleets(),
        )
        .expect("valid");
        assert_eq!(validated.candidates.len(), 2);
        assert_eq!(validated.floors.cpu_millicores, Some(2_000));
        assert_eq!(
            validated.selectors.get(property::ISA).map(String::as_str),
            Some("x86-64")
        );
        assert!(!validated.selectors.contains_key(property::SUPPORTS_WORKERS));
        assert!(!validated.selectors.contains_key(property::NETWORK));

        // Requesting network restricts candidates to `x86-net`.
        let net = validate_properties(&cat, [(property::NETWORK, "requested")], cat.all_fleets())
            .expect("net");
        assert_eq!(net.candidates.iter().collect::<Vec<_>>(), vec![1]);

        // Unknown key is refused.
        assert!(matches!(
            validate_properties(&cat, [("bogus_key", "1")], cat.all_fleets()),
            Err(Refusal::Unknown { .. })
        ));

        // Over-ceiling request is refused.
        assert!(matches!(
            validate_properties(&cat, [(property::CPU_COUNT, "9")], cat.all_fleets()),
            Err(Refusal::Incompatible {
                key: property::CPU_COUNT,
                ..
            })
        ));
    }

    #[test]
    fn eligible_lookup_bounds_history_without_reducing_other_fleets_history() {
        let mut sketch = test_sketch();
        let key = SketchKey::for_attempt(Some("//pkg:bounded"), None, "");
        let half = sketch.window().as_secs() / 2;
        let second_half = half * 2 + 10;
        for second in [half + 10, second_half] {
            assert!(sketch.observe(
                key.clone(),
                &Observation {
                    peak_memory_kb: 64 * 1024 * 1024,
                    now_s: second,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
            assert!(sketch.observe(
                key.clone(),
                &Observation {
                    ending: Ending::Killed {
                        resource: KillResource::Memory,
                        exceeded_kb: NonZeroU64::new(64 * 1024 * 1024).expect("nonzero"),
                    },
                    now_s: second,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let memory_ceiling_kb = 4 * 1024 * 1024;
        let learned = lookup_bounded_history(
            &mut sketch,
            Some("//pkg:bounded"),
            None,
            "",
            second_half,
            &ColdStartTuning::default(),
            LearnedBounds {
                floors: ClientFloors::default(),
                memory_ceiling_kb: Some(memory_ceiling_kb),
                cpu_ceiling_millicores: None,
            },
        );
        assert_eq!(learned.resources.memory, Bytes::gib(4));
        assert_eq!(
            learned.memory_demand,
            MemoryDemand {
                kb: 64 * 1024 * 1024 + 1,
            },
            "the measured demand is not bounded by the ceiling"
        );
        let retained = sketch.lookup(&key, second_half).expect("retained history");
        assert_eq!(retained.current.max_memory_kb, 64 * 1024 * 1024 + 1);
        assert_eq!(retained.previous.max_memory_kb, 64 * 1024 * 1024 + 1);
    }

    #[test]
    fn sketch_fallback_stays_within_the_actions_identity() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();

        // Cold start when nothing exists and client left dimensions untagged.
        let cs = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:a"),
            Some("CppCompile"),
            "cmd1",
            100,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(cs.cpu_millicores, 250);
        assert_eq!(cs.memory, Bytes::gib(4));
        assert_eq!(cs.disk, Bytes::gib(4));

        // Seed mnemonic + command + target + target+mnemonic with distinct memory values.
        sketch.observe(
            SketchKey::for_attempt(None, None, "cmd1"),
            &Observation {
                now_s: 10,
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(100_000).expect("nonzero"),
                },
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        sketch.observe(
            SketchKey::for_attempt(None, Some("CppLink"), ""),
            &Observation {
                now_s: 10,
                peak_memory_kb: 200_000,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        sketch.observe(
            SketchKey::for_attempt(Some("//pkg:a"), None, ""),
            &Observation {
                now_s: 10,
                peak_memory_kb: 300_000,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );
        sketch.observe(
            SketchKey::for_attempt(Some("//pkg:a"), Some("CppCompile"), ""),
            &Observation {
                now_s: 10,
                peak_memory_kb: 400_000,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        );

        let by_target_mnemonic = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:a"),
            Some("CppCompile"),
            "cmd1",
            11,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(by_target_mnemonic.memory, Bytes::kib(480_000)); // 400_000 * 1.2

        let by_target_only = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:a"),
            Some("OtherMnemonic"),
            "cmd1",
            11,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(by_target_only.memory, Bytes::kib(360_000));

        let by_mnemonic_only = lookup_learned_or_cold_start(
            &mut sketch,
            None,
            Some("CppLink"),
            "cmd1",
            11,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(by_mnemonic_only.memory, Bytes::kib(240_000));

        let by_command_only = lookup_learned_or_cold_start(
            &mut sketch,
            None,
            Some("MissingMnemonic"),
            "cmd1",
            11,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(by_command_only.memory, Bytes::kib(120_002)); // (100_000 + 1) * 1.2
    }

    #[test]
    fn a_kill_reaches_no_sibling_target_and_no_mnemonic() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();
        // Five sibling targets with CPU history, so a sibling lookup takes the fallback path.
        for index in 0..5 {
            assert!(sketch.observe(
                SketchKey::for_attempt(
                    Some(&format!("//pkg:cell_{index}")),
                    Some("TestRunner"),
                    ""
                ),
                &Observation {
                    cpu_millicores: Some(2_000),
                    peak_memory_kb: 2 * 1024 * 1024,
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        assert!(sketch.observe(
            SketchKey::for_attempt(Some("//pkg:cell_0"), Some("TestRunner"), ""),
            &Observation {
                cpu_millicores: Some(2_000),
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(127 * 1024 * 1024).expect("nonzero"),
                },
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let lookup = |sketch: &mut ResourceSketch, target| {
            lookup_learned_or_cold_start(
                sketch,
                target,
                Some("TestRunner"),
                "cmd",
                11,
                &cold,
                ClientFloors::default(),
            )
        };
        let killed = lookup(&mut sketch, Some("//pkg:cell_0"));
        assert!(killed.memory > Bytes::gib(127), "{killed:?}");
        let sibling = lookup(&mut sketch, Some("//pkg:new"));
        assert!(
            sibling.cpu_millicores > 250,
            "CPU from siblings: {sibling:?}"
        );
        assert_eq!(
            sibling.memory,
            Bytes::gib(4),
            "the cold default, no sibling memory"
        );
        let mnemonic = lookup(&mut sketch, None);
        assert_eq!(
            mnemonic.memory,
            Bytes::gib(4),
            "the cold default, no mnemonic memory"
        );
    }

    /// Five healthy siblings of `//pkg:cell` on `Tlc`, each learning 9,000m from a natural exit.
    fn sketch_with_cpu_siblings() -> ResourceSketch {
        let mut sketch = test_sketch_with_percentile(100);
        for index in 0..5 {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:sibling_{index}")), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(9_000),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        sketch
    }

    fn estimate_for_cell(sketch: &mut ResourceSketch) -> ActionResources {
        lookup_learned_or_cold_start(
            sketch,
            Some("//pkg:cell"),
            Some("Tlc"),
            "",
            11,
            &ColdStartTuning::default(),
            ClientFloors::default(),
        )
    }

    #[test]
    fn a_target_with_only_killed_attempts_takes_sibling_cpu_before_the_cold_default() {
        let mut sketch = sketch_with_cpu_siblings();
        assert!(sketch.observe(
            SketchKey::for_attempt(Some("//pkg:cell"), Some("Tlc"), ""),
            &Observation {
                cpu_millicores: Some(40_000),
                ending: Ending::Killed {
                    resource: KillResource::Memory,
                    exceeded_kb: NonZeroU64::new(5 * 1024 * 1024).expect("nonzero"),
                },
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let sibling = sketch
            .sibling_cpu("//pkg:cell", "Tlc", 11)
            .expect("siblings");
        let estimate = estimate_for_cell(&mut sketch);
        assert_eq!(
            estimate.cpu_millicores, sibling,
            "the killed attempt's own CPU is not learned; its siblings' is"
        );
        assert!(
            estimate.memory >= Bytes::gib(5),
            "its memory kill sample holds"
        );
    }

    #[test]
    fn a_target_whose_natural_exits_measured_zero_cpu_reserves_the_minimum() {
        let mut sketch = sketch_with_cpu_siblings();
        assert!(sketch.observe(
            SketchKey::for_attempt(Some("//pkg:cell"), Some("Tlc"), ""),
            &Observation {
                cpu_millicores: Some(0),
                peak_memory_kb: 1024 * 1024,
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        assert!(
            sketch
                .sibling_cpu("//pkg:cell", "Tlc", 11)
                .is_some_and(|cpu| cpu > 0),
            "the siblings have CPU to wrongly inherit"
        );
        assert_eq!(
            estimate_for_cell(&mut sketch).cpu_millicores,
            25,
            "a measured zero is learned and floored: not a sibling's CPU, not the cold default"
        );
    }

    #[test]
    fn cpu_history_falls_back_from_target_to_package_to_mnemonic() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();
        for (package, cpu) in [("//pkg", 1_800), ("//other", 8_000)] {
            for index in 0..5 {
                sketch.observe(
                    SketchKey::for_attempt(
                        Some(&format!("{package}:cell_{index}")),
                        Some("Tlc"),
                        "",
                    ),
                    &Observation {
                        cpu_millicores: Some(cpu),
                        peak_memory_kb: 512,
                        now_s: 10,
                        ..Observation::default()
                    },
                    &mut OperationPeaks::default(),
                );
            }
        }
        let mut cpu_for = |target, mnemonic| {
            lookup_learned_or_cold_start(
                &mut sketch,
                Some(target),
                Some(mnemonic),
                "",
                11,
                &cold,
                ClientFloors::default(),
            )
        };
        assert_eq!(cpu_for("//other:cell_0", "Tlc").cpu_millicores, 9_600);
        assert_eq!(cpu_for("//other:cell_c", "Tlc").cpu_millicores, 8_000);
        assert_eq!(cpu_for("//new:cell_d", "Tlc").cpu_millicores, 1_800);
        assert_eq!(cpu_for("//other:cell_e", "Other").cpu_millicores, 250);
        assert_eq!(
            cpu_for("//other:cell_f", "Tlc").memory,
            Bytes::kib(cold.memory.as_units()),
            "cross-target CPU history must not replace the memory default"
        );
    }

    #[test]
    fn sibling_cpu_history_requires_distinct_targets() {
        let mut sketch = test_sketch();
        for second in 1..=10 {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some("//pkg:large"), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(80_000),
                    now_s: second,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        for target in ["//pkg:new", "//other:new"] {
            let estimate = lookup_learned_or_cold_start(
                &mut sketch,
                Some(target),
                Some("Tlc"),
                "",
                11,
                &ColdStartTuning::default(),
                ClientFloors::default(),
            );
            assert_eq!(estimate.cpu_millicores, 250, "{target}");
        }
    }

    #[test]
    fn sibling_cpu_ignores_a_lone_outlier_and_respects_admitted_worker_size() {
        let mut sketch = test_sketch_with_percentile(100);
        for (index, cpu) in [9_000, 9_000, 9_000, 9_000, 80_000].into_iter().enumerate() {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:cell_{index}")), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(cpu),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let cold = ColdStartTuning::default();
        let catalog =
            FleetCatalog::try_new(vec![fleet("small", Isa::X86_64, 8, 16, 100, None, false)])
                .expect("catalog");
        let validated = validate_properties(&catalog, std::iter::empty(), catalog.all_fleets())
            .expect("admitted");
        let bounds = LearnedBounds::for_candidates(&catalog, &validated);
        for target in ["//pkg:new", "//other:new"] {
            // The bucket midpoint of the four 9000m samples, not the sample itself; the 80000m
            // outlier does not move it.
            assert_eq!(sketch.sibling_cpu(target, "Tlc", 11), Some(8_723));
            let capped = lookup_bounded_history(
                &mut sketch,
                Some(target),
                Some("Tlc"),
                "",
                11,
                &cold,
                bounds,
            );
            assert_eq!(capped.resources.cpu_millicores, 8_000);
        }
    }

    #[test]
    fn empty_exact_history_uses_cold_defaults() {
        let mut sketch = test_sketch();
        assert!(sketch.observe(
            SketchKey::for_attempt(Some("//pkg:cell"), Some("Tlc"), ""),
            &Observation {
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let estimate = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:cell"),
            Some("Tlc"),
            "",
            11,
            &ColdStartTuning::default(),
            ClientFloors::default(),
        );
        assert_eq!(
            estimate,
            ActionResources {
                cpu_millicores: 250,
                memory: Bytes::gib(4),
                disk: Bytes::gib(4),
            }
        );
    }

    #[test]
    fn dimensions_learned_only_from_a_stop_and_a_disk_kill_take_their_cold_defaults() {
        let mut sketch = test_sketch();
        let key = SketchKey::for_attempt(Some("//pkg:cell"), Some("Tlc"), "");
        assert!(sketch.observe(
            key.clone(),
            &Observation {
                cpu_millicores: Some(2_000),
                peak_memory_kb: 2 * 1024 * 1024,
                ending: Ending::Stopped,
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        assert!(sketch.observe(
            key,
            &Observation {
                ending: Ending::Killed {
                    resource: KillResource::Disk,
                    exceeded_kb: NonZeroU64::new(5 * 1024 * 1024).expect("nonzero"),
                },
                now_s: 10,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let estimate = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:cell"),
            Some("Tlc"),
            "",
            11,
            &ColdStartTuning::default(),
            ClientFloors::default(),
        );
        assert_eq!(
            estimate.memory,
            Bytes::gib(4),
            "nothing measured memory: the cold default, never zero"
        );
        assert_eq!(
            estimate.cpu_millicores, 250,
            "no natural exit measured CPU: the cold default, never zero ({estimate:?})"
        );
        assert!(
            estimate.disk >= Bytes::gib(5),
            "disk learns from its kill: {estimate:?}"
        );
    }

    #[test]
    fn targetless_actions_preserve_legacy_exact_history_and_cold_misses() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();
        let command = SketchKey::for_attempt(None, None, "cmd1");
        let command_sample = Observation {
            cpu_millicores: Some(1_000),
            peak_memory_kb: 100_000,
            now_s: 10,
            ..Observation::default()
        };
        assert!(!sketch.observe(
            command.clone(),
            &command_sample,
            &mut OperationPeaks::default()
        ));
        assert!(sketch.observe(command, &command_sample, &mut OperationPeaks::default()));
        for index in 0..5 {
            assert!(sketch.observe(
                SketchKey::for_attempt(Some(&format!("//pkg:cell_{index}")), Some("Tlc"), ""),
                &Observation {
                    cpu_millicores: Some(8_000),
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            ));
        }
        let mut estimate = |command| {
            lookup_learned_or_cold_start(
                &mut sketch,
                None,
                Some("Tlc"),
                command,
                11,
                &cold,
                ClientFloors::default(),
            )
        };
        let known = estimate("cmd1");
        assert_eq!(known.cpu_millicores, 1_200);
        assert_eq!(known.memory, Bytes::kib(120_000));
        assert_eq!(
            known.disk,
            Bytes::gib(4),
            "exact history without a disk measurement takes the disk cold default"
        );
        let catalog =
            FleetCatalog::try_new(vec![fleet("worker", Isa::X86_64, 8, 16, 100, None, false)])
                .expect("catalog");
        let admitted = catalog.admit(std::iter::empty()).expect("admitted");
        let fit = fit_reservation(
            &catalog,
            admitted,
            &BTreeMap::new(),
            ClientFloors::default(),
            LearnedDemand {
                resources: known,
                cpu_demand: None,
            },
            MinReservation::from_units(64 * 1024),
            DiskMinReservation::from_units(1024 * 1024),
        )
        .expect("legacy action fits");
        assert_eq!(fit.reservation.disk, Bytes::gib(4));
        let unknown = estimate("cmd2");
        assert_eq!(unknown.cpu_millicores, 250);
        assert_eq!(unknown.memory, Bytes::gib(4));
        assert_eq!(unknown.disk, Bytes::gib(4));

        assert!(sketch.observe(
            SketchKey::for_attempt(None, Some("Tlc"), ""),
            &Observation {
                peak_disk_kb: 200_000,
                now_s: 11,
                ..Observation::default()
            },
            &mut OperationPeaks::default(),
        ));
        let combined = lookup_learned_or_cold_start(
            &mut sketch,
            None,
            Some("Tlc"),
            "cmd1",
            12,
            &cold,
            ClientFloors::default(),
        );
        assert_eq!(combined.cpu_millicores, 1_200);
        assert_eq!(combined.memory, Bytes::kib(120_000));
        assert_eq!(combined.disk, Bytes::kib(240_000));
    }

    #[test]
    fn unseen_targets_ignore_mnemonic_and_command_history() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();
        for key in [
            SketchKey::for_attempt(None, Some("CppLink"), ""),
            SketchKey::for_attempt(None, None, "cmd1"),
        ] {
            sketch.observe(
                key,
                &Observation {
                    ending: Ending::Killed {
                        resource: KillResource::Memory,
                        exceeded_kb: NonZeroU64::new(122 * 1024 * 1024).expect("nonzero"),
                    },
                    now_s: 10,
                    ..Observation::default()
                },
                &mut OperationPeaks::default(),
            );
        }
        for mnemonic in [Some("CppLink"), None] {
            let unseen = lookup_learned_or_cold_start(
                &mut sketch,
                Some("//pkg:missing"),
                mnemonic,
                "cmd1",
                11,
                &cold,
                ClientFloors::default(),
            );
            assert_eq!(
                unseen.memory,
                Bytes::kib(cold.memory.as_units()),
                "target-bearing actions must ignore mnemonic and command history"
            );
        }
    }

    #[test]
    fn fitting_clamps_to_largest_fleet_and_promotes_whole_cpu_only_without_lower_policy_cap() {
        let cat = FleetCatalog::try_new(vec![
            fleet("small", Isa::X86_64, 4, 8, 50, None, false),
            fleet("large", Isa::X86_64, 16, 32, 100, None, false),
        ])
        .expect("catalog");
        let admitted = cat.admit(std::iter::empty()).expect("admitted");

        // A desired 40 GiB, the headroom overshoot of a measured demand that admission found to
        // fit, exceeds large (32 GiB): clamps to large's physical 32 GiB and promotes CPU to
        // large's whole 16_000 millicores, preserving cpu_before_memory_fit.
        let plan = fit_reservation(
            &cat,
            admitted,
            &BTreeMap::new(),
            ClientFloors {
                cpu_millicores: Some(1_500),
                memory_kb: Some(2 * 1024 * 1024),
                disk_kb: None,
            },
            LearnedDemand {
                resources: ActionResources {
                    cpu_millicores: 1_500,
                    memory: Bytes::gib(40),
                    disk: Bytes::gib(1),
                },
                cpu_demand: None,
            },
            MinReservation::from_units(64 * 1024),
            DiskMinReservation::from_units(1024 * 1024),
        )
        .expect("fit");
        assert_eq!(plan.fleet, 1);
        assert_eq!(plan.reservation.memory, Bytes::gib(32));
        assert_eq!(plan.reservation.cpu_millicores, 16_000);
        assert_eq!(plan.cpu_before_memory_fit, 1_500);
        assert_eq!(plan.desired.memory, Bytes::gib(32));
        assert!(plan.learned_reservation.is_none());

        // When a policy memory ceiling (4 GiB) is strictly below physical RAM (32 GiB), clamping to
        // 4 GiB must NOT promote whole-worker CPU.
        let capped_cat = FleetCatalog::try_new(vec![fleet(
            "capped",
            Isa::X86_64,
            16,
            32,
            100,
            Some(4),
            false,
        )])
        .expect("capped");
        let capped_admitted = capped_cat.admit(std::iter::empty()).expect("admitted");
        let capped_plan = fit_reservation(
            &capped_cat,
            capped_admitted,
            &BTreeMap::new(),
            ClientFloors::default(),
            LearnedDemand {
                resources: ActionResources {
                    cpu_millicores: 1_500,
                    memory: Bytes::gib(10),
                    disk: Bytes::mib(512), // raised to 1 GiB minimum
                },
                cpu_demand: None,
            },
            MinReservation::from_units(64 * 1024),
            DiskMinReservation::from_units(1024 * 1024),
        )
        .expect("capped fit");
        assert_eq!(capped_plan.reservation.memory, Bytes::gib(4));
        assert_eq!(capped_plan.reservation.disk, Bytes::gib(1));
        assert_eq!(capped_plan.reservation.cpu_millicores, 1_500);
        assert_eq!(capped_plan.cpu_before_memory_fit, 1_500);
    }

    #[test]
    fn floor_exceeding_shrunk_capacity_refuses_instead_of_clamping() {
        let cat = FleetCatalog::try_new(vec![fleet("a", Isa::X86_64, 8, 16, 100, None, false)])
            .expect("catalog");
        let admitted = cat.admit(std::iter::empty()).expect("admitted");
        let err = fit_reservation(
            &cat,
            admitted,
            &BTreeMap::new(),
            ClientFloors {
                cpu_millicores: None,
                memory_kb: Some(20 * 1024 * 1024),
                disk_kb: None,
            },
            LearnedDemand::default(),
            MinReservation::from_units(64 * 1024),
            DiskMinReservation::from_units(1024 * 1024),
        )
        .expect_err("floor above capacity must fail");
        assert!(matches!(
            err,
            Refusal::Minimum {
                key: property::MEMORY_KB,
                ..
            }
        ));
    }

    #[test]
    fn cold_start_skips_explicitly_tagged_client_dimensions() {
        let mut sketch = test_sketch();
        let cold = ColdStartTuning::default();
        let tagged = lookup_learned_or_cold_start(
            &mut sketch,
            Some("//pkg:a"),
            Some("CppCompile"),
            "cmd1",
            100,
            &cold,
            ClientFloors {
                cpu_millicores: None,
                memory_kb: Some(252),
                disk_kb: None,
            },
        );
        assert_eq!(tagged.cpu_millicores, 250);
        assert_eq!(tagged.memory, Bytes::new(0));
        assert_eq!(tagged.disk, Bytes::gib(4));
    }
}
