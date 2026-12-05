# Business product discovery

Conductor recognises Cora, Foresight, Verity and Relay as separate services and
repositories. `continuum_tenant_business_suite` is deployment automation shared
by them, not a fifth runtime service. Discovery expands the role's selected
`continuum_business_products`, deduplicates suite/individual playbooks, and
retains the product's repository, namespace, service port, capabilities and
operational dependencies. It does not invent a public ingress.

The product's own `/readyz` must report database readiness. Generic fallback to
Continuum's URL or credential is forbidden for these products: controller
health is not product health, and a controller token is not a product token.
Readiness does not qualify a forecast, approve an action or bypass release
policy. Existing actor/source permissions and Conductor approvals remain in force.

Run `cargo fmt --all -- --check` and `cargo test --locked --lib`. Regression
coverage exercises shared/per-product playbooks, deduplication, exact coordinates
and dependencies, and a deliberately incorrect Continuum URL/token that must
never receive the product probe. The source also retains the previously deployed
reset-investigation/recovery changes; replacing that runtime with older clean
main would remove existing operational behavior.

After rollout, POST the existing administrator discovery endpoint, then inspect
`GET /api/v1/services`, `/api/v1/repositories` and `/api/v1/topology`. Each product
must appear once with its own probe endpoint and source repository. A missing
source checkout is not a reason to fabricate a branch or runtime observation.

## AMES (not a business product)

AMES web (`ames-web`, FPAA circuit provenance, SPICE, waveforms, PCB layouts and
FPAA capacity) is an internal estate service, so it is not in the business
product catalogue and does not use the shared `/readyz` identity contract.
Discovery maps the SwarmHPC role `ames_web` to service key `ames` (kind
`host_service`, deployed as a native systemd service, repository `aarnn_rust`
through the `aarnn_repo` hint, dependency `customers`). Variables come from the
role defaults, then `ames_*` group vars, then play vars. The public URL defaults
to AMES's own host `https://ames.neuralmimicry.ai/` (vega edge, Customers
`service_access` gate; override with `ames_web_public_url`). No cluster-local URL
is invented; `ames_web_internal_url` (set in the `ames_web` role defaults, for
example `http://192.168.1.63:8096`) is the internal endpoint, and the probe uses
`integrations.ames.base_url`, then that, then the public host. Prometheus jobs
named `ames_web` (or `ames-web`) are attributed to the service.

The probe reads `/healthz` and `/readyz` concurrently without a token: both ok is
healthy, live but not ready is degraded, and a transport failure is unreachable.
Only when `integrations.ames.bearer_token` (`AMES_BEARER_TOKEN`, a Customers
service-account token with `ames:observe`) is set does it also read
`/api/ames/v1/capacity` into the probe metrics; a failure there is recorded as
`capacity_state: unavailable` and never fails the probe.

FPAA recommendations from the estate capacity planner (`[manual-procurement]`
titles, `plan.kind` `hardware_procurement`, `pcb_fabrication` or
`circuit_change`) are ordinary work items. The `manual-procurement` blocked
action keyword keeps them out of every approval, scheduling and execution path.
