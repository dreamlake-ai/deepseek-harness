---
description: "Records a persistence type transition and its compatibility acknowledgement."
kind: persistence-change
---

# 2026-12-24-managed-command-record

English | [中文](2026-12-24-managed-command-record.zh.md)

## Summary

Register managed-command/record as a required root Session ledger event with the existing version 1 closed payload. It records command identity, admitted operations, attributed turns, stop evidence and tracked-operation cuts without adding model-visible surface input.

## Table of Contents

- [Declaration](#declaration)
- [Compatibility](#compatibility)
- [Verification](#verification)
- [Dev Note](#dev-note)

<a id="declaration"></a>
## Declaration

```yaml persistence-change
schemaVersion: 1
id: 2026-12-24-managed-command-record
baseline: false
changes:
  - root: "event:managed-command/record"
    previous: null
    after: "183495cc835814c669870fbadfb241b75b12fac58c0426cb755a2ab4d77706ee"
    decision: same-version
```

<a id="compatibility"></a>
## Compatibility

Keep physical Session format V4. Existing V4 readers whose installed known-type set predates this discriminator refuse it as an unknown required event; they do not skip or reinterpret the ledger. Current readers restore the ordinary Session before the bounded owning journal checks managed causality. The event is neither ignorable nor an experimental plugin record.

<a id="verification"></a>
## Verification

Owning source tests round-trip actual none and zstd files through persisted-data and SessionStore restoration, prepared managed appends, exact fsync acknowledgements and fresh recovery. The released V4 codec with the prior known-type set refuses this event, while the current catalog accepts it. Unresolved history, child participation, stale preparation, cancellation and failed durability remain refused. These tests do not qualify a complete runtime or provider execution.

<a id="dev-note"></a>
## Dev Note

None.
