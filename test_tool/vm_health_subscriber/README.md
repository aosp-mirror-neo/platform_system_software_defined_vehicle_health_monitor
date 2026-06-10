# VM Health Subscriber Test Tool

This tool is a lightweight binary that subscribes to VM health reports.

## Usage

It is intended for E2E testing, specifically in scenarios where VM health monitoring is required before the standard service bundles have started up. Because it is a binary, it can be launched earlier in the boot process than a full service bundle.

It shares the subscription and logging logic with the `VmHMBundle` service bundle via `libsample_vm_health_monitoring` to ensure consistent reporting.
