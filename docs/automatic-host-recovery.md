# Automatic physical-host recovery

Conductor provides a persistent automatic host-recovery loop when
`host_recovery.enabled` is true and one or more device IDs are explicitly
allowlisted. Continuum remains the infrastructure control plane: Conductor
collects its typed inventory, DHCP, Tracey, controller and Gail trainer-status
observations, then submits eligible restarts only through Continuum's audited
controller-action API.

The loop evaluates each configured host on a bounded interval. It requires a
fresh verified device/controller relationship, fresh Tracey offline evidence,
no current DHCP lease, fresh BMC chassis and complete sensor data, a readable
system event log, a known mapping for every hosted service, failed live probes for
those services, a complete configured dependency map with healthy live
probes, healthy or explicitly unavailable Prometheus/Grafana observations,
and a successful Gail trainer-status read showing no active job requesting the
host. Missing, stale, ambiguous or contradictory inputs suppress the action
and are exposed as blockers. A critical `SYS_V3_Battery` reading is a warning
for a warm restart but blocks a cold restart; other critical sensors and an
unavailable system event log block either restart.

Each allowlisted target maps Continuum's exact service labels to Conductor
`service_key` values. Dependencies map exact Continuum device IDs to one or
more Conductor service keys. An empty dependency list is accepted only when
`allow_empty_dependencies` is explicitly true and the target declares no
dependency evidence. The selected action must be
`warm_restart` or `cold_restart`; the loop never silently escalates from one
to the other. Continuum performs its own fresh identity, inventory, power,
dependency, monitoring and audit checks before touching the BMC.

Host-native services (Slurm, native model servers, the AARNN node agent) have
no Conductor service snapshot bound to the host. For these, `service_ports`
maps the exact Continuum service label to TCP ports. Conductor probes those
ports only on the target's own Continuum inventory addresses, which must be
literal private or loopback IPs, so the evidence cannot be redirected to
another machine. A service is unavailable only when no address accepts a
connection on any listed port, so a multi-homed host with an unused second
interface is not mistaken for a dead one. `dependency_ports` does the same
for a dependency device such as a switch, probing the dependency's own
inventory addresses; it is healthy only when a connection succeeds. Every
registered service and every declared dependency must be covered by exactly
one evidence source, and the probe timeout is
`host_recovery.port_probe_timeout_seconds` (default 3 s).

```yaml
host_recovery:
  targets:
    - device_id: qc04
      action: warm_restart
      service_ports:
        Slurm node: [6818]
        aarnn-node: [50051]
        native llama.cpp/Ollama: [11434, 18080]
      dependency_ports:
        swrack: [80]
```

BMC diagnostics run several IPMI sessions, so they are read only after Tracey
reports the exact host offline and stale. Safety history, rate limits and the
offline-episode replay guard read host-recovery events by type, so unrelated
Conductor events cannot make that history look incomplete. A steady
assessment is recorded when its decision-relevant content changes and at
least every 15 minutes, rather than on every cycle.

Before an action, Conductor durably records the request ID, payload digest,
inventory revision, typed preflight, scheduler evidence and offline-episode
identity. Request IDs are stable for the same host, inventory revision,
selected action and last-seen timestamp. An action intent or uncertain result
is never replayed for that offline episode. The loop waits for the host to
return and verifies mapped services, dependencies and monitoring before
reporting recovery. The authenticated read-only status endpoint is
`GET /api/v1/host-recovery`.

The code defaults to disabled and dry-run. qc04's critical `SYS_V3_Battery`
sensor blocks a cold restart. The owner has requested a warm restart as the
interim recovery candidate; it remains blocked until current Gail/Slurm,
service, dependency, monitoring, Tracey and Continuum controller evidence is
complete. On 29 Nov 2026 Gail trainer status was fresh, but the qc00, qc02,
qc03 and qc04 system event logs were full (3,639 entries, overflow), so their
`sel list` and `sensor list` reads exceeded Continuum's IPMI deadline. That
blocks both actions for those hosts until the logs are archived and cleared.
No live controller action is claimed by this document.

Battery replacement is a different operation from host recovery. qc04 and
qc05 share chassis power, so maintenance must be planned for both modules.
See [shared-chassis maintenance planning](SHARED_CHASSIS_MAINTENANCE.md) for
the dashboard, approval state and the still-missing Continuum evacuation and
restore operation.
