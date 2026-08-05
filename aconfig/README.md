# SDV Telemetry Feature Flags

This directory contains feature flag definitions (`flags.aconfig`) for the SDV Telemetry Service (`com.android.sdv.telemetry.flags`).

## Namespace Policy (`car_sdv`)

All feature flags declared for SDV Telemetry **MUST** use the `car_sdv` namespace.

### Why `car_sdv`?

Feature flag release automation categorizes rollout policies based on the namespace prefix:
- **Normal / Mobile**: Standard Android platform flags (phones, tablets).
- **AAOS**: Automotive Infotainment (IVI) flags (`car_*`), which enforce physical IVI hardware test bench validation.
- **SDV**: Software-Defined Vehicle flags (`car_sdv`), designed for virtualized and headless multi-VM compute environments. SDV rollouts bypass physical IVI hardware bench requirements, preventing unrelated IVI hardware test failures from blocking SDV flag rollouts.

Do not use `car_telemetry` (defaults to AAOS/IVI validation) or `aaos_sdv` (deprecated legacy namespace).

## Critical Invariants

1. **Namespace Immutability**:
   - Once a flag is defined in `flags.aconfig` and registered with feature flag rollout management systems, **the flag's `namespace` CANNOT be changed**.
   - Attempting to update the namespace of an existing flag breaks rollout management pipelines.

2. **Renaming Flags on Rollout Failures (`2` Suffix)**:
   - If a flag's namespace was previously modified or corrupted in rollout management systems, reverting the namespace change in `.aconfig` alone will **not** restore the rollout state.
   - The flag name itself must be changed (e.g., adding a numeric suffix such as `array_subscript_enabled2` or `message_builder_node_enabled2`).
