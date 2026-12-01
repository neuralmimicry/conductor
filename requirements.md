Overview: Improve Conductor through the Conductor execution loop.

Delivery Context:
- Current stage: development
- Validated stages: none
- Rollout strategy: canary

Requirements Register:
- REQ-001: Inspect and record current repository, runtime, or job evidence before selecting an operation.
- REQ-002: Implement only the scoped change, job update, or progress-monitoring action supported by that evidence.
- REQ-003: Preserve secure, resilient behaviour and avoid destructive commands.
- REQ-004: Update or add tests covering the changed path, or provide the relevant live operational check.
- REQ-005: Run verification commands and report the outcome.
- REQ-006: Leave unrelated files untouched.
- REQ-007: Record rollback/recovery steps and the acceptance signal proving the gap is closed.
- REQ-008: Preserve staged progression and rollout governance metadata.
- REQ-013: When runtime rollout or restart work is needed, use the available Ansible automation context: {"ansible_root":"/srv/swarmhpc/ansible","config_path":"/srv/swarmhpc/ansible/ansible.cfg","host_targets":["rk1"],"hosts":["spirit"],"inventory_path":"/srv/swarmhpc/ansible/inventory/hosts.ini","playbooks":["continuum_tenant_conductor_site.yml"],"repo_root":"/srv/swarmhpc","roles_path":"/srv/swarmhpc/ansible/roles","secrets_root":"/srv/swarmhpc/ansible/.secrets"}.

Work Item Summary:
Conductor self-tests are failing or incomplete. Latest result: independent validation failed: 1 passed, 2 failed, 0 unavailable.

Authoritative delivery constraints (mandatory; implement and verify these, do not merely describe them):
- No structured delivery constraints were supplied; follow the work-item summary exactly.

Plan JSON:
{"action":"restore_conductor_self_tests","repository":"conductor","self_test":{"commands":[{"command":"cargo check","duration_ms":1200002,"exit_code":null,"reason":"cargo check exceeded the validation timeout of 1200 seconds","status":"timeout","stderr_excerpt":null,"stdout_excerpt":null},{"command":"cargo test","duration_ms":1200001,"exit_code":null,"reason":"cargo test exceeded the validation timeout of 1200 seconds","status":"timeout","stderr_excerpt":null,"stdout_excerpt":null}],"completeness":"full","failure_reasons":["cargo check exceeded the validation timeout of 1200 seconds","cargo test exceeded the validation timeout of 1200 seconds"],"planned_commands":["cargo fmt --check","cargo check","cargo test"],"repo_path":"/srv/neuralmimicry/conductor","required_checks":["cargo fmt --check","cargo check","cargo test"],"summary":"independent validation failed: 1 passed, 2 failed, 0 unavailable"}}